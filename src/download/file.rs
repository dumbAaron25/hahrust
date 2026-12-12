//! Port of `FileDownloader`: fetches a URL into memory, into a file, or nowhere (for
//! speed tests), with up to three attempts.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::io::AsyncWriteExt;

use super::{http_client, url_host};
use crate::http::BandwidthMonitor;
use crate::{out, settings, stats};

const MEMORY_LIMIT: u64 = 10_485_760;

enum Sink {
    Memory(Vec<u8>),
    Discard,
    File(PathBuf),
}

enum Attempt {
    Done(bool),
    /// 404 or 410: do not retry.
    NotFound,
}

pub struct FileDownloader {
    source: String,
    timeout: Duration,
    max_dl_time: Duration,
    sink: Sink,
    allow_proxy: bool,
    limiter: Option<Arc<BandwidthMonitor>>,
    content_length: u64,
    time_download_start: i64,
    time_first_byte: i64,
    time_download_finish: i64,
    successful: bool,
    started: bool,
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl FileDownloader {
    fn with_sink(
        source: &str,
        timeout_ms: u64,
        max_dl_time_ms: u64,
        sink: Sink,
        allow_proxy: bool,
    ) -> Self {
        FileDownloader {
            source: source.to_string(),
            timeout: Duration::from_millis(timeout_ms),
            max_dl_time: Duration::from_millis(max_dl_time_ms),
            sink,
            allow_proxy,
            limiter: None,
            content_length: 0,
            time_download_start: 0,
            time_first_byte: 0,
            time_download_finish: 0,
            successful: false,
            started: false,
        }
    }

    /// Downloads into memory (at most 10 MB); read it with [`Self::response_as_string`].
    pub fn new(source: &str, timeout_ms: u64, max_dl_time_ms: u64) -> Self {
        Self::with_sink(
            source,
            timeout_ms,
            max_dl_time_ms,
            Sink::Memory(Vec::new()),
            false,
        )
    }

    /// Downloads and throws the data away (speed tests).
    pub fn discarding(source: &str, timeout_ms: u64, max_dl_time_ms: u64) -> Self {
        Self::with_sink(source, timeout_ms, max_dl_time_ms, Sink::Discard, false)
    }

    /// Downloads into `output`, which is deleted if the download fails.
    pub fn to_file(
        source: &str,
        timeout_ms: u64,
        max_dl_time_ms: u64,
        output: PathBuf,
        allow_proxy: bool,
    ) -> Self {
        Self::with_sink(
            source,
            timeout_ms,
            max_dl_time_ms,
            Sink::File(output),
            allow_proxy,
        )
    }

    pub fn set_download_limiter(&mut self, limiter: Option<Arc<BandwidthMonitor>>) {
        self.limiter = limiter;
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn content_length(&self) -> u64 {
        self.content_length
    }

    pub fn is_successful(&self) -> bool {
        self.successful
    }

    /// Time from the first byte to the end of the download.
    pub fn download_time_millis(&self) -> i64 {
        if self.time_first_byte > 0 {
            self.time_download_finish - self.time_first_byte
        } else {
            0
        }
    }

    /// Downloads into memory and returns the body as text (invalid UTF-8 replaced).
    pub async fn response_as_string(&mut self) -> Option<String> {
        if self.download_file().await
            && let Sink::Memory(buf) = &self.sink
        {
            return Some(String::from_utf8_lossy(buf).into_owned());
        }
        None
    }

    /// Runs the download (once) and returns whether it succeeded.
    pub async fn download_file(&mut self) -> bool {
        if self.started {
            return self.successful;
        }
        self.started = true;

        let mut retries = 3;
        while !self.successful && retries > 0 {
            retries -= 1;
            match self.attempt().await {
                Ok(Attempt::Done(ok)) => self.successful = ok,
                Ok(Attempt::NotFound) => {
                    out::warning("Server returned: 404 Not Found");
                    break;
                }
                Err(e) => {
                    out::warning(&e);
                    out::warning(&format!("Retrying.. ({retries} tries left)"));
                }
            }
        }

        if !self.successful {
            if let Sink::File(path) = &self.sink {
                let _ = tokio::fs::remove_file(path).await;
            }
            out::warning(&format!(
                "Exhaused retries or aborted getting {}",
                self.source
            ));
        }

        out::debug(&format!(
            "Finished async wait for source={} with timeDownloadStart={} timeFirstByte={} timeDownloadFinish={} successful={}",
            self.source,
            self.time_download_start,
            self.time_first_byte,
            self.time_download_finish,
            self.successful
        ));

        self.successful
    }

    async fn attempt(&mut self) -> Result<Attempt, String> {
        out::debug(&format!("Connecting to {}...", url_host(&self.source)));
        let deadline = Instant::now() + self.max_dl_time;

        let client = http_client(self.timeout, self.allow_proxy).map_err(|e| e.to_string())?;
        let mut resp = tokio::time::timeout_at(
            deadline.into(),
            client
                .get(&self.source)
                .header(reqwest::header::CONNECTION, "Close")
                .send(),
        )
        .await
        .map_err(|_| "Download timed out".to_string())?
        .map_err(|e| e.to_string())?;

        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND || status == reqwest::StatusCode::GONE {
            return Ok(Attempt::NotFound);
        }
        if !status.is_success() {
            return Err(format!(
                "Server returned HTTP response code: {} for URL: {}",
                status.as_u16(),
                self.source
            ));
        }

        let Some(len) = resp.content_length() else {
            out::warning(&format!(
                "Request host did not send Content-Length, aborting transfer. ({})",
                self.source
            ));
            out::warning(
                "Note: A common reason for this is running firewalls with outgoing restrictions or programs like PeerGuardian/PeerBlock. Verify that the remote host is not blocked.",
            );
            return Err("Invalid or missing Content-Length".into());
        };
        self.content_length = len;

        if len > MEMORY_LIMIT && matches!(self.sink, Sink::Memory(_)) {
            out::warning(&format!(
                "Reported contentLength {len} exceeds max allowed size for memory buffer download"
            ));
            return Err("Reply exceeds expected length".into());
        } else if len > settings::max_allowed_file_size().max(0) as u64 {
            out::warning(&format!(
                "Reported contentLength {len} exceeds currently max allowed filesize {}",
                settings::max_allowed_file_size()
            ));
            return Err("Reply exceeds expected length".into());
        }

        let mut file = match &mut self.sink {
            Sink::Memory(buf) => {
                buf.clear();
                buf.reserve(len as usize);
                None
            }
            Sink::Discard => None,
            Sink::File(path) => Some(
                tokio::fs::File::create(&*path)
                    .await
                    .map_err(|e| e.to_string())?,
            ),
        };

        out::debug(&format!("Reading {len} bytes from {}", self.source));
        self.time_download_start = now_millis();
        let mut writeoff: u64 = 0;

        loop {
            let chunk = tokio::time::timeout_at(deadline.into(), resp.chunk())
                .await
                .map_err(|_| "Download timed out".to_string())?
                .map_err(|e| e.to_string())?;
            let Some(chunk) = chunk else { break };
            if chunk.is_empty() {
                continue;
            }
            if self.time_first_byte == 0 {
                self.time_first_byte = now_millis();
            }

            match &mut self.sink {
                Sink::Memory(buf) => buf.extend_from_slice(&chunk),
                Sink::Discard => {}
                Sink::File(_) => {
                    if let Some(f) = file.as_mut() {
                        f.write_all(&chunk).await.map_err(|e| e.to_string())?;
                    }
                }
            }
            writeoff += chunk.len() as u64;

            if let Some(l) = &self.limiter {
                l.wait_for_quota(chunk.len()).await;
            }
        }

        if let Some(mut f) = file {
            f.flush().await.map_err(|e| e.to_string())?;
            f.sync_all().await.ok();
        }

        let ok = writeoff == len;
        self.time_download_finish = now_millis();
        let dltime = self.download_time_millis();
        out::debug(&format!(
            "Finished download for {} in {dltime} ms{}, writeoff={writeoff}, successful={}",
            self.source,
            if dltime > 0 {
                format!(", speed={}KB/s", writeoff as i64 / dltime)
            } else {
                String::new()
            },
            if ok { "yes" } else { "no" }
        ));
        stats::bytes_rcvd(len as usize);
        Ok(Attempt::Done(ok))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::serve_once;

    #[tokio::test]
    async fn memory_and_file_and_404() {
        let (url, h) = serve_once(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello".to_vec());
        let mut d = FileDownloader::new(&url, 5000, 5000);
        assert_eq!(d.response_as_string().await.as_deref(), Some("hello"));
        assert_eq!(d.content_length(), 5);
        h.join().unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x.bin");
        let (url, h) = serve_once(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc".to_vec());
        let mut d = FileDownloader::to_file(&url, 5000, 5000, path.clone(), false);
        assert!(d.download_file().await);
        assert_eq!(std::fs::read(&path).unwrap(), b"abc");
        h.join().unwrap();

        let (url, h) = serve_once(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_vec());
        let mut d = FileDownloader::to_file(&url, 5000, 5000, path.clone(), false);
        assert!(!d.download_file().await);
        assert!(!path.exists());
        h.join().unwrap();
    }
}
