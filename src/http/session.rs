//! Port of `HTTPSession`: one incoming TLS connection, one request, `Connection: close`.

use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;

use super::response::HttpResponse;
use super::{HttpHost, Inner};
use crate::settings::{self, CLIENT_VERSION, TCP_PACKET_SIZE};
use crate::{out, stats};

const READ_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_LINE: usize = 1000;

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// What the server's timeout check needs to know about a running session.
pub(crate) struct SessionInfo {
    pub start: Instant,
    pub last_packet_send: AtomicI64,
    pub has_response: AtomicBool,
    pub servercmd: AtomicBool,
    pub abort: std::sync::OnceLock<tokio::task::AbortHandle>,
}

impl SessionInfo {
    pub fn new() -> Self {
        SessionInfo {
            start: Instant::now(),
            last_packet_send: AtomicI64::new(0),
            has_response: AtomicBool::new(false),
            servercmd: AtomicBool::new(false),
            abort: std::sync::OnceLock::new(),
        }
    }

    /// Port of `doTimeoutCheck`: whether the session is stuck and should be killed.
    pub fn timed_out(&self) -> bool {
        let start_timeout = if self.has_response.load(Ordering::Relaxed) {
            if self.servercmd.load(Ordering::Relaxed) {
                1_800_000
            } else {
                180_000
            }
        } else {
            30_000
        };
        let last = self.last_packet_send.load(Ordering::Relaxed);
        self.start.elapsed() > Duration::from_millis(start_timeout)
            || (last > 0 && last < now_millis() - 30_000)
    }
}

/// `{connId/ip}` padded the way the Java client prints it.
pub(crate) fn session_name(conn_id: u32, ip: IpAddr) -> String {
    format!("{{{conn_id}{:<17}", format!("/{ip}}}"))
}

fn status_line(code: u16) -> &'static str {
    match code {
        200 => "HTTP/1.1 200 OK\r\n",
        301 => "HTTP/1.1 301 Moved Permanently\r\n",
        400 => "HTTP/1.1 400 Bad Request\r\n",
        403 => "HTTP/1.1 403 Permission Denied\r\n",
        404 => "HTTP/1.1 404 Not Found\r\n",
        405 => "HTTP/1.1 405 Method Not Allowed\r\n",
        418 => "HTTP/1.1 418 I'm a teapot\r\n",
        501 => "HTTP/1.1 501 Not Implemented\r\n",
        502 => "HTTP/1.1 502 Bad Gateway\r\n",
        _ => "HTTP/1.1 500 Internal Server Error\r\n",
    }
}

fn http_date() -> String {
    let fmt = time::macros::format_description!(
        "[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second]"
    );
    time::OffsetDateTime::now_utc()
        .format(&fmt)
        .unwrap_or_default()
        + " GMT"
}

/// Reads one header line, at most 1000 bytes, as `HTTPStreamReader.readLine` does:
/// CR, LF and CRLF all end a line; a longer line is returned in 1000-byte pieces.
/// `None` at end of stream with nothing read.
pub(crate) async fn read_line<R: AsyncBufRead + Unpin>(
    r: &mut R,
) -> std::io::Result<Option<String>> {
    let mut line = String::new();
    let mut ended = false;
    let mut read_any = false;

    while line.len() < MAX_LINE {
        let buf = r.fill_buf().await?;
        let Some(&c) = buf.first() else { break };
        r.consume(1);
        read_any = true;
        if c == b'\r' {
            if r.fill_buf().await?.first() == Some(&b'\n') {
                r.consume(1);
            }
            ended = true;
            break;
        } else if c == b'\n' {
            ended = true;
            break;
        }
        line.push(c as char); // ISO-8859-1
    }

    if !ended && line.len() >= MAX_LINE {
        // at the limit: drop a line break that directly follows
        let next = r.fill_buf().await?.first().copied();
        if next == Some(b'\r') {
            r.consume(1);
            if r.fill_buf().await?.first() == Some(&b'\n') {
                r.consume(1);
            }
        } else if next == Some(b'\n') {
            r.consume(1);
        }
    }

    Ok(if !read_any && line.is_empty() {
        None
    } else {
        Some(line)
    })
}

async fn timed<T>(f: impl Future<Output = std::io::Result<T>>) -> std::io::Result<T> {
    tokio::time::timeout(READ_TIMEOUT, f)
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "Read timed out"))?
}

pub(crate) async fn handle<H: HttpHost>(
    inner: Arc<Inner<H>>,
    acceptor: TlsAcceptor,
    tcp: TcpStream,
    conn_id: u32,
    peer: IpAddr,
    local: bool,
    info: Arc<SessionInfo>,
) {
    let name = session_name(conn_id, peer);
    if let Err(e) = run(&inner, acceptor, tcp, peer, local, &info, &name).await {
        out::debug(&format!(
            "{name} The connection was interrupted or closed by the remote host."
        ));
        out::debug(&e.to_string());
    }
}

async fn run<H: HttpHost>(
    inner: &Arc<Inner<H>>,
    acceptor: TlsAcceptor,
    tcp: TcpStream,
    peer: IpAddr,
    local: bool,
    info: &SessionInfo,
    name: &str,
) -> std::io::Result<()> {
    let tls = timed(acceptor.accept(tcp)).await?;
    let mut stream = BufReader::new(tls);

    // look for the GET or HEAD line; everything else in the header is ignored. Give up
    // after 100 lines or 10000 bytes.
    let mut request: Option<String> = None;
    let (mut rcvd, mut lines) = (0usize, 0usize);
    loop {
        let Some(line) = timed(read_line(&mut stream)).await? else {
            break;
        };
        rcvd += line.len();
        let upper = line.get(..4).unwrap_or(&line).to_ascii_uppercase();
        if upper.starts_with("GET") || upper.starts_with("HEAD") {
            request = Some(line);
        } else if line.is_empty() {
            break;
        }
        lines += 1;
        if lines >= 100 || rcvd >= 10000 {
            break;
        }
    }

    let mut hr = HttpResponse::parse(&inner.host, request.as_deref(), peer, name).await;
    info.servercmd.store(hr.servercmd, Ordering::Relaxed);
    info.has_response.store(true, Ordering::Relaxed);
    let mut hpc = hr.take_processor().await;
    let status = hr.status;
    let content_length = hpc.content_length();

    let mut header = String::with_capacity(300);
    header.push_str(status_line(status));
    header.push_str(&hr.extra_headers);
    header.push_str(&format!("Date: {}\r\n", http_date()));
    header.push_str(&format!(
        "Server: Genetic Lifeform and Distributed Open Server {CLIENT_VERSION}\r\n"
    ));
    header.push_str("Connection: close\r\n");
    header.push_str(&format!("Content-Type: {}\r\n", hpc.content_type()));
    if content_length > 0 {
        header.push_str("Cache-Control: public, max-age=31536000\r\n");
        header.push_str(&format!("Content-Length: {content_length}\r\n"));
    }
    header.push_str("\r\n");
    let header: Vec<u8> = header.chars().map(|c| c as u8).collect();

    if request.is_some() && content_length > 0 {
        let limit = if settings::is_use_less_memory() {
            131_072
        } else {
            524_288
        };
        let size = (content_length + header.len() + 32)
            .min(limit)
            .min((0.2 * settings::throttle_bytes_per_sec() as f64).round() as usize);
        let tcp = stream.get_ref().get_ref().0;
        if let Err(e) = socket2::SockRef::from(tcp).set_send_buffer_size(size) {
            out::info(&e.to_string());
        }
    }

    let bwm = if local { None } else { inner.bwm.clone() };
    if let Some(b) = &bwm {
        b.wait_for_quota(header.len()).await;
    }
    stream.write_all(&header).await?;
    if !local {
        stats::bytes_sent(header.len());
    }

    let req_text = request.as_deref().unwrap_or("Invalid Request");

    if hr.head_only {
        stream.flush().await?;
        out::info(&format!("{name} Code={status} {req_text}"));
    } else {
        let prefix = format!("{name} Code={status} Bytes={content_length:<8} ");
        if let Some(r) = &request {
            out::info(&format!("{prefix}{r}"));
        }

        let start = Instant::now();
        let mut written = 0;
        let mut buf = [0u8; TCP_PACKET_SIZE];

        while written < content_length {
            info.last_packet_send.store(now_millis(), Ordering::Relaxed);
            let n = hpc.next_chunk(&mut buf).await?;
            if n == 0 {
                return Err(std::io::Error::other("response body ended early"));
            }
            if let Some(b) = &bwm {
                b.wait_for_quota(n).await;
            }
            stream.write_all(&buf[..n]).await?;
            written += n;
            if !local {
                stats::bytes_sent(n);
            }
        }

        stream.flush().await?;

        let ms = start.elapsed().as_millis() as f64;
        out::info(&format!(
            "{prefix}Finished processing request in {:.2} seconds{}",
            ms / 1000.0,
            if ms >= 10.0 {
                format!(" ({:.2} KB/s)", content_length as f64 / ms)
            } else {
                String::new()
            }
        ));
    }

    let _ = stream.get_mut().shutdown().await;
    drop(hpc);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn line_reader() {
        let data: &[u8] = b"GET / HTTP/1.1\r\nA: b\nC\rD\r\n\r\n";
        let mut r = BufReader::new(data);
        let mut got = vec![];
        while let Some(l) = read_line(&mut r).await.unwrap() {
            got.push(l);
        }
        assert_eq!(got, vec!["GET / HTTP/1.1", "A: b", "C", "D", ""]);

        let long = format!("{}\r\nx", "a".repeat(1000));
        let mut r = BufReader::new(long.as_bytes());
        assert_eq!(read_line(&mut r).await.unwrap().unwrap().len(), 1000);
        assert_eq!(read_line(&mut r).await.unwrap().as_deref(), Some("x"));
        assert_eq!(read_line(&mut r).await.unwrap(), None);
    }

    #[test]
    fn name_format() {
        assert_eq!(
            session_name(5, "1.2.3.4".parse().unwrap()),
            format!("{{5/1.2.3.4}}{}", " ".repeat(8))
        );
    }
}
