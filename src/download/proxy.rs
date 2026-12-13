//! Port of `ProxyFileDownloader`: fetches a file the cache does not have from the image
//! servers and passes it to the requesting client while it downloads. The data goes
//! through a temporary file, which is imported into the cache once both the download
//! and the response are done and the SHA-1 hash matches.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::watch;

use super::{http_client, random_u64};
use crate::cache::HVFile;
use crate::http::HttpHost;
use crate::{out, settings, stats, tools};

const READ_TIMEOUT: Duration = Duration::from_secs(30);
const DOWNLOAD_TIME_LIMIT: Duration = Duration::from_secs(300);
/// How long the response side waits for data before giving up (Java: 30000 x 10 ms).
const PROXY_WAIT: Duration = Duration::from_secs(300);

struct Shared<H> {
    host: Arc<H>,
    hv: HVFile,
    fileid: String,
    content_length: usize,
    temp_path: PathBuf,
    /// Bytes written to the temporary file so far.
    writeoff: watch::Sender<usize>,
    stream_complete: AtomicBool,
    stream_success: AtomicBool,
    proxy_complete: AtomicBool,
    finalized: AtomicBool,
    sha1: Mutex<Option<String>>,
}

pub struct ProxyFileDownloader<H: HttpHost> {
    host: Arc<H>,
    fileid: String,
    hv: Option<HVFile>,
    sources: Vec<String>,
    shared: Option<Arc<Shared<H>>>,
    reader: Option<tokio::fs::File>,
    readoff: usize,
}

impl<H: HttpHost> ProxyFileDownloader<H> {
    pub fn new(host: Arc<H>, fileid: &str, sources: Vec<String>) -> Self {
        ProxyFileDownloader {
            host,
            fileid: fileid.to_string(),
            hv: HVFile::from_fileid(fileid),
            sources,
            shared: None,
            reader: None,
            readoff: 0,
        }
    }

    pub fn content_type(&self) -> &'static str {
        self.hv
            .as_ref()
            .map_or("application/octet-stream", |h| h.mime_type())
    }

    pub fn content_length(&self) -> usize {
        self.hv.as_ref().map_or(0, |h| h.size() as usize)
    }

    /// Connects to the first source that answers properly and starts the download in
    /// the background. Returns the HTTP status for the response: 200, 502 or 500.
    pub async fn initialize(&mut self) -> u16 {
        out::debug(&format!(
            "ProxyFileDownloader::initialize with fileid={} sources={:?}",
            self.fileid, self.sources
        ));
        let Some(hv) = self.hv.clone() else {
            return 500;
        };
        let mut retval = 500;

        for source in self.sources.clone() {
            out::debug(&format!(
                "ProxyFileDownloader: Requesting file download from {source}"
            ));
            match self.connect(&source, &hv).await {
                Ok(Some(resp)) => match self.start(resp, source, hv.clone()).await {
                    Ok(()) => return 200,
                    Err(e) => out::warning(&e.to_string()),
                },
                Ok(None) => retval = 502,
                Err(e) => out::warning(&e),
            }
        }

        retval
    }

    /// `Ok(None)` when the upstream answer is unusable (wrong or missing length).
    async fn connect(
        &self,
        source: &str,
        hv: &HVFile,
    ) -> Result<Option<reqwest::Response>, String> {
        request(source, &self.fileid, hv).await
    }

    async fn start(
        &mut self,
        resp: reqwest::Response,
        source: String,
        hv: HVFile,
    ) -> std::io::Result<()> {
        let temp_dir = settings::temp_dir();
        let (temp_path, writer) = loop {
            let p = temp_dir.join(format!("proxyfile_{}", random_u64()));
            match tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&p)
                .await
            {
                Ok(f) => break (p, f),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        };
        let reader = tokio::fs::File::open(&temp_path).await?;

        let shared = Arc::new(Shared {
            host: Arc::clone(&self.host),
            content_length: hv.size() as usize,
            hv,
            fileid: self.fileid.clone(),
            temp_path,
            writeoff: watch::Sender::new(0),
            stream_complete: AtomicBool::new(false),
            stream_success: AtomicBool::new(false),
            proxy_complete: AtomicBool::new(false),
            finalized: AtomicBool::new(false),
            sha1: Mutex::new(None),
        });

        self.reader = Some(reader);
        self.shared = Some(Arc::clone(&shared));
        tokio::spawn(stream_thread(shared, resp, source, writer));
        Ok(())
    }

    /// Fills `buf` with the next part of the file (at most `TCP_PACKET_SIZE` bytes),
    /// waiting for the download to get far enough.
    pub async fn next_chunk(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let (Some(shared), Some(reader)) = (&self.shared, self.reader.as_mut()) else {
            return Err(std::io::Error::other("proxy request was not initialized"));
        };
        let want = (shared.content_length - self.readoff).min(buf.len());
        let target = self.readoff + want;
        let mut rx = shared.writeoff.subscribe();

        let waited = tokio::time::timeout(PROXY_WAIT, async {
            loop {
                if *rx.borrow_and_update() >= target {
                    return Ok(());
                }
                if shared.stream_complete.load(Ordering::SeqCst)
                    && !shared.stream_success.load(Ordering::SeqCst)
                {
                    return Err(std::io::Error::other("Proxy download failed."));
                }
                if rx.changed().await.is_err() {
                    return Err(std::io::Error::other("Proxy download went away."));
                }
            }
        })
        .await;

        match waited {
            Err(_) => {
                return Err(std::io::Error::other(
                    "Timeout while waiting for proxy request.",
                ));
            }
            Ok(Err(e)) => return Err(e),
            Ok(Ok(())) => {}
        }

        reader.read_exact(&mut buf[..want]).await?;
        self.readoff += want;
        Ok(want)
    }
}

impl<H: HttpHost> Drop for ProxyFileDownloader<H> {
    /// The Java `proxyThreadCompleted`, run when the response is done (or aborted).
    fn drop(&mut self) {
        stats::file_sent();
        drop(self.reader.take());
        if let Some(shared) = &self.shared {
            shared.proxy_complete.store(true, Ordering::SeqCst);
            check_finalize(shared);
        }
    }
}

async fn request(
    source: &str,
    fileid: &str,
    hv: &HVFile,
) -> Result<Option<reqwest::Response>, String> {
    let client = http_client(READ_TIMEOUT, true).map_err(|e| e.to_string())?;
    let resp = client
        .get(source)
        .header(
            "Hath-Request",
            format!(
                "{}-{}",
                settings::client_id(),
                tools::sha1_hex(&format!("{}{fileid}", settings::client_key()))
            ),
        )
        .send()
        .await
        .map_err(|e| e.to_string())?;

    let len = resp.content_length();
    match len {
        _ if !resp.status().is_success() => {
            out::warning(&format!(
                "Upstream server returned {} for {fileid} ({source})",
                resp.status()
            ));
            Ok(None)
        }
        None => {
            out::warning(&format!(
                "Request host did not send Content-Length, aborting transfer. ({source})"
            ));
            out::warning(
                "Note: A common reason for this is running firewalls with outgoing restrictions or programs like PeerGuardian/PeerBlock. Verify that the remote host is not blocked.",
            );
            Ok(None)
        }
        Some(l) if l > settings::max_allowed_file_size().max(0) as u64 => {
            out::warning(&format!(
                "Reported contentLength {l} exceeds currently max allowed filesize {}",
                settings::max_allowed_file_size()
            ));
            Ok(None)
        }
        Some(l) if l != hv.size() as u64 => {
            out::warning(&format!(
                "Reported contentLength {l} does not match expected length of file {fileid} ({source})"
            ));
            Ok(None)
        }
        Some(_) => Ok(Some(resp)),
    }
}

async fn stream_thread<H: HttpHost>(
    shared: Arc<Shared<H>>,
    first: reqwest::Response,
    source: String,
    mut file: tokio::fs::File,
) {
    let mut resp = Some(first);
    let mut trycounter = 3;

    loop {
        let r = match resp.take() {
            Some(r) => Some(r),
            None => request(&source, &shared.fileid, &shared.hv)
                .await
                .ok()
                .flatten(),
        };

        let result = match r {
            Some(r) => stream_into(&shared, r, &mut file).await,
            None => Err("could not reconnect to upstream server".to_string()),
        };

        match result {
            Ok(sha1) => {
                *shared.sha1.lock().unwrap() = Some(sha1);
                stats::file_rcvd();
                shared.stream_success.store(true, Ordering::SeqCst);
                break;
            }
            Err(e) => {
                out::debug(&e);
                shared.writeoff.send_replace(0);
                let _ = file.seek(std::io::SeekFrom::Start(0)).await;
                trycounter -= 1;
                if trycounter <= 0 {
                    break;
                }
                out::debug(&format!("Retrying.. ({trycounter} tries left)"));
            }
        }
    }

    drop(file);
    shared.stream_complete.store(true, Ordering::SeqCst);
    // wake up a waiting response so it sees the failure
    shared.writeoff.send_modify(|_| {});
    check_finalize(&shared);
}

async fn stream_into<H: HttpHost>(
    shared: &Shared<H>,
    mut resp: reqwest::Response,
    file: &mut tokio::fs::File,
) -> Result<String, String> {
    let start = Instant::now();
    let mut digest = Sha1::new();
    let mut writeoff = 0usize;

    while writeoff < shared.content_length {
        let left = DOWNLOAD_TIME_LIMIT.saturating_sub(start.elapsed());
        let chunk = match tokio::time::timeout(left.min(READ_TIMEOUT), resp.chunk()).await {
            Err(_) if left <= READ_TIMEOUT => {
                out::warning("\nDownload time limit has expired, aborting...");
                return Err("Download timed out".into());
            }
            Err(_) => {
                out::warning(&format!(
                    "\nTimeout detected waiting for byte {writeoff}, aborting.."
                ));
                return Err("Read timed out".into());
            }
            Ok(r) => r.map_err(|e| e.to_string())?,
        };
        let Some(chunk) = chunk else {
            out::warning(&format!(
                "\nServer sent premature EOF, aborting.. ({writeoff} of {} bytes received)",
                shared.content_length
            ));
            return Err("Unexpected end of file from server".into());
        };
        let chunk = &chunk[..chunk.len().min(shared.content_length - writeoff)];

        file.write_all(chunk).await.map_err(|e| e.to_string())?;
        // tokio writes in the background; wait for it so the reader sees the data
        file.flush().await.map_err(|e| e.to_string())?;
        digest.update(chunk);
        writeoff += chunk.len();
        stats::bytes_rcvd(chunk.len());
        shared.writeoff.send_replace(writeoff);
    }

    Ok(tools::binary_to_hex(&digest.finalize()))
}

fn check_finalize<H: HttpHost>(shared: &Arc<Shared<H>>) {
    if !shared.stream_complete.load(Ordering::SeqCst)
        || !shared.proxy_complete.load(Ordering::SeqCst)
    {
        // both the download and the response have to be done before the file is closed
        return;
    }
    if shared.finalized.swap(true, Ordering::SeqCst) {
        return;
    }

    // importing renames the file into the cache, or copies all of it when the temp
    // directory is on another filesystem: keep that off the async workers
    match tokio::runtime::Handle::try_current() {
        Ok(rt) => {
            let shared = Arc::clone(shared);
            rt.spawn_blocking(move || finalize(&shared));
        }
        Err(_) => finalize(shared),
    }
}

/// Imports the downloaded file into the cache if it is complete and intact, and removes
/// the temporary file. Blocking file I/O.
fn finalize<H: HttpHost>(shared: &Shared<H>) {
    let fileid = &shared.fileid;
    let len = std::fs::metadata(&shared.temp_path)
        .map(|m| m.len())
        .unwrap_or(0);

    if !shared.stream_success.load(Ordering::SeqCst) || len != shared.content_length as u64 {
        out::debug(&format!(
            "Proxy-downloaded file {fileid} is incomplete, and will not be stored. (bytes={len})"
        ));
    } else {
        let sha1 = shared.sha1.lock().unwrap().clone().unwrap_or_default();
        if shared.hv.hash() != sha1 {
            out::debug(&format!(
                "Proxy-downloaded file {fileid} is corrupt, and will not be stored. (digest={sha1})"
            ));
        } else if shared
            .host
            .import_file_to_cache(&shared.temp_path, &shared.hv)
        {
            out::debug(&format!(
                "Proxy-downloaded file {fileid} was successfully stored in cache."
            ));
        } else {
            out::debug(&format!(
                "Proxy-downloaded file {fileid} exists or could not be imported to the cache."
            ));
        }
    }

    if shared.temp_path.exists() {
        let _ = std::fs::remove_file(&shared.temp_path);
    }
}
