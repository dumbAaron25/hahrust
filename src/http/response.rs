//! Port of `HTTPResponse` and the `HTTPResponseProcessor*` classes: turns the request
//! line into a status code and a body source.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;

use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, BufReader};

use super::HttpHost;
use crate::cache::HVFile;
use crate::download::{FileDownloader, ProxyFileDownloader, random_u64};
use crate::settings::{self, CONTENT_TYPE_DEFAULT, MAX_KEY_TIME_DRIFT};
use crate::{out, stats, tools};

/// How much of the body is written at a time: one full-size TLS record, so each write
/// is one record and one system call instead of one per 1460-byte packet.
pub const SEND_CHUNK: usize = 16 * 1024;

/// Size of the random block speed test data is cut from; must exceed `SEND_CHUNK`.
const RANDOM_LENGTH: usize = 64 * 1024;

/// Where the body of a response comes from.
pub enum Processor<H: HttpHost> {
    Text {
        bytes: Vec<u8>,
        content_type: String,
        writeoff: usize,
    },
    File(FileProcessor<H>),
    Proxy(ProxyFileDownloader<H>),
    Speedtest {
        size: usize,
        writeoff: usize,
        random: Box<[u8]>,
    },
}

impl<H: HttpHost> Processor<H> {
    pub fn text(body: &str) -> Self {
        Self::text_typed(body, "text/html")
    }

    /// Text sent as ISO-8859-1, as in `HTTPResponseProcessorText`.
    pub fn text_typed(body: &str, mime: &str) -> Self {
        if !body.is_empty() {
            out::debug("Response Written:");
            if body.len() < 10000 {
                out::debug(body);
            } else {
                out::debug("tl;dw");
            }
        }
        let bytes = body
            .chars()
            .map(|c| if (c as u32) < 256 { c as u8 } else { b'?' })
            .collect();
        Processor::Text {
            bytes,
            content_type: format!("{mime}; charset=ISO-8859-1"),
            writeoff: 0,
        }
    }

    pub fn speedtest(size: usize) -> Self {
        let mut random = vec![0u8; RANDOM_LENGTH].into_boxed_slice();
        let mut x = random_u64() | 1;
        for b in random.iter_mut() {
            // xorshift64
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            *b = x as u8;
        }
        Processor::Speedtest {
            size,
            writeoff: 0,
            random,
        }
    }

    pub fn content_type(&self) -> String {
        match self {
            Processor::Text { content_type, .. } => content_type.clone(),
            Processor::File(f) => f.hv.mime_type().to_string(),
            Processor::Proxy(p) => p.content_type().to_string(),
            Processor::Speedtest { .. } => CONTENT_TYPE_DEFAULT.to_string(),
        }
    }

    pub fn content_length(&self) -> usize {
        match self {
            Processor::Text { bytes, .. } => bytes.len(),
            Processor::File(f) => f.content_length(),
            Processor::Proxy(p) => p.content_length(),
            Processor::Speedtest { size, .. } => *size,
        }
    }

    /// Writes the next part of the body into `buf` (at most `buf.len()` bytes) and
    /// returns its length.
    pub async fn next_chunk(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Processor::Text {
                bytes, writeoff, ..
            } => {
                let n = (bytes.len() - *writeoff).min(buf.len());
                buf[..n].copy_from_slice(&bytes[*writeoff..*writeoff + n]);
                *writeoff += n;
                Ok(n)
            }
            Processor::File(f) => f.next_chunk(buf).await,
            Processor::Proxy(p) => p.next_chunk(buf).await,
            Processor::Speedtest {
                size,
                writeoff,
                random,
            } => {
                let n = (*size - *writeoff).min(buf.len()).min(RANDOM_LENGTH);
                let start = (random_u64() as usize) % (RANDOM_LENGTH - n).max(1);
                buf[..n].copy_from_slice(&random[start..start + n]);
                *writeoff += n;
                Ok(n)
            }
        }
    }
}

/// Port of `HTTPResponseProcessorFile`: sends a cached file, checking its SHA-1 hash
/// along the way when asked to.
pub struct FileProcessor<H: HttpHost> {
    host: Arc<H>,
    hv: HVFile,
    file: Option<BufReader<tokio::fs::File>>,
    sha1: Option<Sha1>,
    readoff: usize,
}

impl<H: HttpHost> FileProcessor<H> {
    fn new(host: Arc<H>, hv: HVFile, verify: bool) -> Self {
        FileProcessor {
            host,
            hv,
            file: None,
            sha1: verify.then(Sha1::new),
            readoff: 0,
        }
    }

    async fn initialize(&mut self) -> u16 {
        let path = self.host.cache_file_path(&self.hv);
        match tokio::fs::File::open(&path).await {
            Ok(f) => {
                let cap = if settings::is_use_less_memory() {
                    8192
                } else {
                    65536
                };
                self.file = Some(BufReader::with_capacity(cap, f));
                stats::file_sent();
                200
            }
            Err(_) => {
                out::warning(&format!("Failed reading content from {}", path.display()));
                500
            }
        }
    }

    fn content_length(&self) -> usize {
        if self.file.is_some() {
            self.hv.size() as usize
        } else {
            0
        }
    }

    async fn next_chunk(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = (self.content_length() - self.readoff).min(buf.len());
        let f = self
            .file
            .as_mut()
            .ok_or_else(|| std::io::Error::other("file not open"))?;
        f.read_exact(&mut buf[..n]).await?;
        self.readoff += n;
        if let Some(d) = self.sha1.as_mut() {
            d.update(&buf[..n]);
        }
        Ok(n)
    }
}

impl<H: HttpHost> Drop for FileProcessor<H> {
    /// The Java `cleanup()`: if the whole file was read, compare the hash.
    fn drop(&mut self) {
        let fully_read = self.file.is_some() && self.readoff == self.content_length();
        self.file = None;
        if let Some(d) = self.sha1.take()
            && fully_read
        {
            let hash = tools::binary_to_hex(&d.finalize());
            let fileid = self.hv.fileid();
            if self.hv.hash() == hash {
                out::debug(&format!(
                    "Checked integrity of file {fileid}, found expected digest={hash}"
                ));
            } else {
                out::warning(&format!(
                    "Checked integrity of file {fileid}, found mismatching digest={hash}; corrupt file will be deleted from the cache"
                ));
                // deleting is file I/O; run it on the blocking pool when there is a runtime
                let (host, hv) = (Arc::clone(&self.host), self.hv.clone());
                match tokio::runtime::Handle::try_current() {
                    Ok(rt) => {
                        rt.spawn_blocking(move || host.delete_file_from_cache(&hv));
                    }
                    Err(_) => host.delete_file_from_cache(&hv),
                }
            }
        }
    }
}

/// The outcome of parsing a request: port of `HTTPResponse`.
pub struct HttpResponse<H: HttpHost> {
    pub status: u16,
    pub head_only: bool,
    pub servercmd: bool,
    /// Extra header lines, each ending in CRLF.
    pub extra_headers: String,
    processor: Option<Processor<H>>,
}

fn is_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn is_xres(s: &str) -> bool {
    s == "org" || is_digits(s)
}

/// `String.split("/")` as Java does it: trailing empty strings are dropped.
fn java_split(s: &str, sep: char) -> Vec<&str> {
    let mut v: Vec<&str> = s.split(sep).collect();
    while v.last() == Some(&"") {
        v.pop();
    }
    v
}

fn strip_absolute_uri(uri: &str) -> String {
    // ^http://[^/]+/  (case insensitive) -> /
    // compare bytes: the request line may hold non-ASCII characters, and slicing the
    // string at byte 7 would panic inside one of them
    if uri.len() >= 7 && uri.as_bytes()[..7].eq_ignore_ascii_case(b"http://") {
        let rest = &uri[7..];
        if let Some(i) = rest.find('/')
            && i > 0
        {
            return rest[i..].to_string();
        }
    }
    uri.to_string()
}

impl<H: HttpHost> HttpResponse<H> {
    fn with_status(status: u16) -> Self {
        HttpResponse {
            status,
            head_only: false,
            servercmd: false,
            extra_headers: String::new(),
            processor: None,
        }
    }

    /// Parses the GET/HEAD request line. `session` is used in log lines.
    pub async fn parse(host: &Arc<H>, request: Option<&str>, peer: IpAddr, session: &str) -> Self {
        let mut r = Self::with_status(500);
        r.parse_request(host, request, peer, session).await;
        r
    }

    async fn parse_request(
        &mut self,
        host: &Arc<H>,
        request: Option<&str>,
        peer: IpAddr,
        session: &str,
    ) {
        let Some(request) = request else {
            out::debug(&format!("{session} Client did not send a request."));
            self.status = 400;
            return;
        };

        let parts: Vec<&str> = request.trim().splitn(3, ' ').collect();
        if parts.len() != 3 {
            out::debug(&format!("{session} Invalid HTTP request form."));
            self.status = 400;
            return;
        }

        let method = parts[0];
        if !(method.eq_ignore_ascii_case("GET") || method.eq_ignore_ascii_case("HEAD"))
            || !parts[2].starts_with("HTTP/")
        {
            out::debug(&format!("{session} HTTP request is not GET or HEAD."));
            self.status = 405;
            return;
        }

        // the URI may be an absolute path or an absolute URI (RFC 2616 section 5.1.2)
        let uri = strip_absolute_uri(parts[1]).replace("%3d", "=");
        let urlparts = java_split(&uri, '/');

        if urlparts.len() < 2 || !urlparts[0].is_empty() {
            out::debug(&format!(
                "{session} The requested URL is invalid or not supported."
            ));
            self.status = 404;
            return;
        }

        self.head_only = method.eq_ignore_ascii_case("HEAD");

        match urlparts[1] {
            "h" => self.parse_file_request(host, &urlparts, session).await,
            "servercmd" => self.parse_servercmd(host, &urlparts, peer, session).await,
            "t" => self.parse_speedtest(&urlparts, session),
            "favicon.ico" if urlparts.len() == 2 => {
                // redirect to the main site icon, which should already be in the browser cache
                self.processor = Some(Processor::text(""));
                self.extra_headers
                    .push_str("Location: https://e-hentai.org/favicon.ico\r\n");
                self.status = 301;
            }
            "robots.txt" if urlparts.len() == 2 => {
                // bots are not welcome
                self.processor = Some(Processor::text_typed(
                    "User-agent: *\nDisallow: /",
                    "text/plain",
                ));
                self.status = 200;
            }
            other => {
                out::debug(&format!("{session} Invalid request type '{other}"));
                self.status = 404;
            }
        }
    }

    /// `/h/$fileid/$additional/$filename`
    async fn parse_file_request(&mut self, host: &Arc<H>, urlparts: &[&str], session: &str) {
        if urlparts.len() < 4 {
            self.status = 400;
            return;
        }

        let fileid = urlparts[2];
        let hv = HVFile::from_fileid(fileid);
        let additional = tools::parse_additional(urlparts[3]);

        if !keystamp_ok(&additional, fileid) {
            self.status = 403;
            return;
        }

        let fileindex = additional.get("fileindex").map(String::as_str);
        let xres = additional.get("xres").map(String::as_str);

        let (Some(hv), Some(fileindex), Some(xres)) = (hv, fileindex, xres) else {
            out::debug(&format!("{session} Invalid or missing arguments."));
            self.status = 404;
            return;
        };
        if !is_digits(fileindex) || !is_xres(xres) {
            out::debug(&format!("{session} Invalid or missing arguments."));
            self.status = 404;
            return;
        }

        let path = host.cache_file_path(&hv);
        let on_disk = tokio::fs::metadata(&path)
            .await
            .map(|m| m.is_file() && m.len() == hv.size() as u64)
            .unwrap_or(false);

        if on_disk {
            // marking may touch the file's mtime, so keep it off the async worker
            let marked = {
                let (host, hv) = (Arc::clone(host), hv.clone());
                tokio::task::spawn_blocking(move || host.mark_recently_accessed(&hv))
                    .await
                    .unwrap_or(false)
            };
            // if the file has not been read for some time and verification is not on
            // cooldown, check the hash while sending it, which is cheap
            let verify = marked
                && !settings::is_disable_file_verification()
                && !host.is_file_verification_on_cooldown();
            // initialize() sets the status
            self.processor = Some(Processor::File(FileProcessor::new(
                Arc::clone(host),
                hv,
                verify,
            )));
        } else {
            // not in the cache, or the wrong size: fetch it from the image servers
            match host.static_range_fetch_urls(fileindex, xres, fileid).await {
                None => {
                    out::debug(&format!(
                        "{session} Sources was empty for fileindex={fileindex} xres={xres} fileid={fileid}"
                    ));
                    self.status = 404;
                }
                Some(sources) => {
                    self.processor = Some(Processor::Proxy(ProxyFileDownloader::new(
                        Arc::clone(host),
                        fileid,
                        sources,
                    )));
                }
            }
        }
    }

    /// `/servercmd/$command/$additional/$time/$key`
    async fn parse_servercmd(
        &mut self,
        host: &Arc<H>,
        urlparts: &[&str],
        peer: IpAddr,
        session: &str,
    ) {
        if !settings::is_valid_rpc_server(peer) {
            out::debug(&format!(
                "{session} Got a servercmd from an unauthorized IP address"
            ));
            self.status = 403;
            return;
        }
        if urlparts.len() < 6 {
            out::debug(&format!("{session} Got a malformed servercmd"));
            self.status = 403;
            return;
        }

        let (command, additional, key) = (urlparts[2], urlparts[3], urlparts[5]);
        let Ok(command_time) = urlparts[4].parse::<i64>() else {
            self.status = 400;
            return;
        };

        let expected = tools::sha1_hex(&format!(
            "hentai@home-servercmd-{command}-{additional}-{}-{command_time}-{}",
            settings::client_id(),
            settings::client_key()
        ));
        if (command_time - settings::server_time()).abs() > MAX_KEY_TIME_DRIFT || expected != key {
            out::debug(&format!(
                "{session} Got a servercmd with expired or incorrect key"
            ));
            self.status = 403;
            return;
        }

        self.status = 200;
        self.servercmd = true;
        self.processor = Some(process_remote_api_command(host, command, additional, session).await);
    }

    /// `/t/$testsize/$testtime/$testkey`: random data for speed tests.
    fn parse_speedtest(&mut self, urlparts: &[&str], session: &str) {
        if urlparts.len() < 5 {
            self.status = 400;
            return;
        }
        let (Ok(testsize), Ok(testtime)) =
            (urlparts[2].parse::<usize>(), urlparts[3].parse::<i64>())
        else {
            self.status = 400;
            return;
        };
        let testkey = urlparts[4];

        if (testtime - settings::server_time()).abs() > MAX_KEY_TIME_DRIFT {
            out::debug(&format!(
                "{session} Got a speedtest request with expired key"
            ));
            self.status = 403;
            return;
        }
        let expected = tools::sha1_hex(&format!(
            "hentai@home-speedtest-{testsize}-{testtime}-{}-{}",
            settings::client_id(),
            settings::client_key()
        ));
        if expected != testkey {
            out::debug(&format!(
                "{session} Got a speedtest request with invalid key"
            ));
            self.status = 403;
            return;
        }

        out::debug(&format!(
            "Sending threaded proxy test with testsize={testsize} testtime={testtime} testkey={testkey}"
        ));
        self.status = 200;
        self.processor = Some(Processor::speedtest(testsize));
    }

    /// Returns the body source, setting up files and proxy downloads (which may change
    /// the status code). Port of `getHTTPResponseProcessor`.
    pub async fn take_processor(&mut self) -> Processor<H> {
        match self.processor.take() {
            None => {
                if self.status == 405 {
                    self.extra_headers.push_str("Allow: GET,HEAD\r\n");
                }
                Processor::text(&format!("An error has occurred. ({})", self.status))
            }
            Some(Processor::File(mut f)) => {
                self.status = f.initialize().await;
                Processor::File(f)
            }
            Some(Processor::Proxy(mut p)) => {
                self.status = p.initialize().await;
                Processor::Proxy(p)
            }
            Some(p @ Processor::Speedtest { .. }) => {
                stats::set_program_status("Running speed tests...");
                p
            }
            Some(p) => p,
        }
    }
}

fn keystamp_ok(additional: &HashMap<String, String>, fileid: &str) -> bool {
    let Some(ks) = additional.get("keystamp") else {
        return false;
    };
    let parts: Vec<&str> = ks.split('-').collect();
    if parts.len() != 2 {
        return false;
    }
    let Ok(time) = parts[0].parse::<i64>() else {
        return false;
    };
    if (settings::server_time() - time).abs() >= 900 {
        return false;
    }
    let expected = tools::sha1_hex(&format!(
        "{time}-{fileid}-{}-hotlinkthis",
        settings::client_key()
    ));
    parts[1].eq_ignore_ascii_case(&expected[..10])
}

async fn process_remote_api_command<H: HttpHost>(
    host: &Arc<H>,
    command: &str,
    additional: &str,
    session: &str,
) -> Processor<H> {
    let add = tools::parse_additional(additional);
    let cmd = command.to_ascii_lowercase();

    let result = match cmd.as_str() {
        "still_alive" => Some(Processor::text("I feel FANTASTIC and I'm still alive")),
        "threaded_proxy_test" => threaded_proxy_test(&add).await.map(|s| Processor::text(&s)),
        "speed_test" => match add.get("testsize") {
            None => Some(Processor::speedtest(1_000_000)),
            Some(s) => s.parse().ok().map(Processor::speedtest),
        },
        "refresh_settings" => {
            host.refresh_settings().await;
            Some(Processor::text(""))
        }
        "start_downloader" => {
            host.start_downloader();
            Some(Processor::text(""))
        }
        "refresh_certs" => {
            host.set_cert_refresh();
            Some(Processor::text(""))
        }
        _ => None,
    };

    result.unwrap_or_else(|| {
        if matches!(cmd.as_str(), "threaded_proxy_test" | "speed_test") {
            out::warning(&format!("{session} Failed to process command"));
        }
        Processor::text("INVALID_COMMAND")
    })
}

/// Downloads `testcount` speed test files from another client at once and reports how
/// many arrived and how long they took. `None` when an argument is missing or invalid.
async fn threaded_proxy_test(add: &HashMap<String, String>) -> Option<String> {
    let hostname = add.get("hostname")?.clone();
    let protocol = add
        .get("protocol")
        .cloned()
        .unwrap_or_else(|| "http".into());
    let port: u16 = add.get("port")?.parse().ok()?;
    let testsize: u64 = add.get("testsize")?.parse().ok()?;
    let testcount: u32 = add.get("testcount")?.parse().ok()?;
    let testtime: i64 = add.get("testtime")?.parse().ok()?;
    let testkey = add.get("testkey")?.clone();

    out::debug(&format!(
        "Running speedtest against hostname={hostname} protocol={protocol} port={port} testsize={testsize} testcount={testcount} testtime={testtime} testkey={testkey}"
    ));

    let tasks: Vec<_> = (0..testcount)
        .map(|_| {
            let url = format!(
                "{protocol}://{hostname}:{port}/t/{testsize}/{testtime}/{testkey}/{}",
                random_u64() % i32::MAX as u64
            );
            tokio::spawn(async move {
                let mut d = FileDownloader::discarding(&url, 10_000, 60_000);
                let ok = d.download_file().await;
                (ok, d.content_length(), d.download_time_millis())
            })
        })
        .collect();

    let (mut successful, mut total_millis) = (0u32, 0i64);
    for t in tasks {
        if let Ok((true, len, millis)) = t.await
            && len >= testsize
        {
            successful += 1;
            total_millis += millis;
        }
    }

    out::debug(&format!(
        "Ran speedtest against hostname={hostname} testsize={testsize} testcount={testcount}, reporting successfulTests={successful} totalTimeMillis={total_millis}"
    ));
    Some(format!("OK:{successful}-{total_millis}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helpers() {
        assert_eq!(java_split("/h/a/", '/'), vec!["", "h", "a"]);
        assert!(java_split("/", '/').is_empty());
        assert_eq!(
            strip_absolute_uri("HTTP://host:80/robots.txt"),
            "/robots.txt"
        );
        assert_eq!(strip_absolute_uri("/x"), "/x");
        // a multi-byte character across byte 7 must not panic
        assert_eq!(strip_absolute_uri("abcdef\u{e9}x"), "abcdef\u{e9}x");
        assert_eq!(strip_absolute_uri("http:/\u{e9}/a"), "http:/\u{e9}/a");
        assert!(is_xres("org") && is_xres("780") && !is_xres("org1") && !is_xres(""));
    }
}
