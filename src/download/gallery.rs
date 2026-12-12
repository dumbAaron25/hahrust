//! Port of `GalleryDownloader`: downloads the galleries the user queued on the site
//! into the download directory, one at a time, until the queue is empty.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use super::FileDownloader;
use crate::cache::FileValidator;
use crate::http::BandwidthMonitor;
use crate::{out, settings, stats, tools};

/// What the gallery downloader needs from the client and the server handler.
pub trait GalleryHost: Send + Sync + 'static {
    fn is_shutting_down(&self) -> bool;
    fn is_suspended(&self) -> bool;
    /// The signed `/16/dl?...` URL for act `fetchqueue` with the given `add`.
    fn meta_url(&self, add: &str) -> String;
    fn downloader_fetch_url(
        &self,
        gid: i32,
        page: i32,
        fileindex: i32,
        xres: &str,
        fileretry: i32,
    ) -> impl Future<Output = Option<String>> + Send;
    fn report_downloader_failures(&self, failures: Vec<String>) -> impl Future<Output = ()> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileState {
    Failed,
    Successful,
    AlreadyDownloaded,
}

struct GalleryFile {
    tofile: PathBuf,
    filetype: String,
    filename: String,
    xres: String,
    expected_sha1: Option<String>,
    page: i32,
    fileindex: i32,
    fileretry: i32,
    complete: bool,
}

#[derive(Default)]
struct Meta {
    gid: i32,
    filecount: usize,
    minxres: Option<String>,
    title: Option<String>,
    information: String,
    files: Vec<Option<GalleryFile>>,
    todir: Option<PathBuf>,
}

pub struct GalleryDownloader<H: GalleryHost> {
    host: Arc<H>,
    validator: FileValidator,
    limiter: Option<Arc<BandwidthMonitor>>,
    meta: Meta,
    pending: bool,
    mark_downloaded: bool,
    failures: Vec<String>,
    download_dir: PathBuf,
}

fn is_xres(s: &str) -> bool {
    s == "org" || (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
}

/// The title cleanup the Java client does. Note that its regex removes `:|?` only as a
/// three-character sequence, so that is what happens here too.
pub(crate) fn clean_title(raw: &str) -> String {
    let t: String = raw
        .replace(":|?", "")
        .chars()
        .filter(|c| !matches!(c, '*' | '"' | '\\' | '<' | '>'))
        .collect();
    t.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Cuts `title` so that, with `postfix` and "...", it fits in `max` UTF-16 units.
pub(crate) fn dir_name(title: &str, postfix: &str, max: usize) -> String {
    let title_len: usize = title.encode_utf16().count();
    let postfix_len = postfix.encode_utf16().count();
    if title_len + postfix_len <= max {
        return format!("{title}{postfix}");
    }
    let limit = max.saturating_sub(postfix_len + 3);
    // keep every code point that starts before the limit (as codePointCount does)
    let mut units = 0;
    let truncated: String = title
        .chars()
        .take_while(|c| {
            let keep = units < limit;
            units += c.len_utf16();
            keep
        })
        .collect();
    out::debug(&format!(
        "Truncated title with titleLength={title_len} postfixLength={postfix_len} truncatedTitle={truncated}"
    ));
    format!("{truncated}...{postfix}")
}

impl<H: GalleryHost> GalleryDownloader<H> {
    pub fn new(host: Arc<H>) -> Self {
        Self::with_download_dir(host, settings::download_dir())
    }

    pub fn with_download_dir(host: Arc<H>, download_dir: PathBuf) -> Self {
        GalleryDownloader {
            host,
            validator: FileValidator::new(),
            limiter: (!settings::is_disable_download_bwm())
                .then(|| Arc::new(BandwidthMonitor::new())),
            meta: Meta::default(),
            pending: false,
            mark_downloaded: false,
            failures: Vec::new(),
            download_dir,
        }
    }

    /// Works through the download queue, then returns.
    pub async fn run(mut self) {
        while !self.host.is_shutting_down() {
            if !self.pending {
                self.pending = self.initialize_new_gallery_meta().await;
            }
            if !self.pending {
                break;
            }

            let title = self.meta.title.clone().unwrap_or_default();
            out::info(&format!(
                "GalleryDownloader: Starting download of gallery: {title}"
            ));

            let filecount = self.meta.filecount;
            let (mut galleryretry, mut total_failed) = (0, 0);
            let mut success = false;

            loop {
                galleryretry += 1;
                if success || galleryretry >= 10 || total_failed >= filecount * 2 {
                    break;
                }
                let mut successful = 0;

                for i in 0..self.meta.files.len() {
                    if self.host.is_shutting_down() {
                        break;
                    }

                    let sleep_ms = if self.host.is_suspended() {
                        60_000
                    } else if self.download_directory_has_low_space() {
                        out::warning(
                            "GalleryDownloader: Download suspended; there is less than the minimum allowed space left on the storage device.",
                        );
                        300_000
                    } else {
                        match self.download_file(i).await {
                            FileState::Successful => {
                                successful += 1;
                                1000
                            }
                            FileState::AlreadyDownloaded => {
                                successful += 1;
                                0
                            }
                            FileState::Failed => {
                                total_failed += 1;
                                5000
                            }
                        }
                    };

                    if sleep_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                    }
                }

                if successful == filecount {
                    success = true;
                }
            }

            self.finalize_gallery_download(success);
        }

        out::info("GalleryDownloader: Download thread finished.");
    }

    fn download_directory_has_low_space(&self) -> bool {
        !settings::is_skip_free_space_check()
            && (fs4::available_space(&self.download_dir).unwrap_or(0) as i64)
                < settings::disk_min_remaining_bytes() + 1_048_576_000
    }

    fn finalize_gallery_download(&mut self, success: bool) {
        self.pending = false;
        self.mark_downloaded = true;
        let title = self.meta.title.clone().unwrap_or_default();

        if success {
            out::info(&format!(
                "GalleryDownloader: Finished download of gallery: {title}"
            ));
            if let Some(dir) = &self.meta.todir
                && tools::put_string_file_contents(
                    dir.join("galleryinfo.txt"),
                    &self.meta.information,
                )
                .is_err()
            {
                out::warning("GalleryDownloader: Could not write galleryinfo file");
            }
        } else {
            out::warning(&format!(
                "GalleryDownloader: Permanently failed downloading gallery: {title}"
            ));
        }
    }

    /// Marks the last gallery as done and fetches the metadata of the next one.
    async fn initialize_new_gallery_meta(&mut self) -> bool {
        if self.mark_downloaded && !self.failures.is_empty() {
            // tattletale
            self.host
                .report_downloader_failures(std::mem::take(&mut self.failures))
                .await;
        }

        let add = if self.mark_downloaded {
            format!(
                "{};{}",
                self.meta.gid,
                self.meta.minxres.clone().unwrap_or_default()
            )
        } else {
            String::new()
        };
        let mut dl = FileDownloader::new(&self.host.meta_url(&add), 30_000, 30_000);
        let Some(text) = dl.response_as_string().await else {
            return false;
        };

        if text == "INVALID_REQUEST" {
            out::warning("GalleryDownloader: Request was rejected by the server");
            return false;
        }
        if text == "NO_PENDING_DOWNLOADS" {
            return false;
        }

        out::debug("GalleryDownloader: Started gallery metadata parsing");
        self.meta = Meta::default();
        self.mark_downloaded = false;
        self.failures.clear();

        match parse_meta(&text, &self.download_dir) {
            Ok(m) => {
                self.meta = m;
                true
            }
            Err(e) => {
                out::warning(&format!("GalleryDownloader: {e}"));
                false
            }
        }
    }

    async fn download_file(&mut self, index: usize) -> FileState {
        let gid = self.meta.gid;
        let Some(f) = self.meta.files[index].as_mut() else {
            return FileState::Failed;
        };
        if f.complete {
            return FileState::AlreadyDownloaded;
        }

        if f.tofile.is_file() {
            let mut verified = false;
            if std::fs::metadata(&f.tofile).map(|m| m.len()).unwrap_or(0) > 0 {
                match &f.expected_sha1 {
                    // generated on demand for this download, so the hash is unknown
                    None => verified = true,
                    Some(h) => match self.validator.validate_file(&f.tofile, h) {
                        Ok(true) => {
                            verified = true;
                            out::debug(&format!(
                                "GalleryDownloader: Verified SHA-1 hash for {}: {h}",
                                f.describe(gid)
                            ));
                        }
                        Ok(false) => {}
                        Err(_) => out::warning(&format!(
                            "GalleryDownloader: Encountered error while validating {}",
                            f.tofile.display()
                        )),
                    },
                }
            }
            if verified {
                f.complete = true;
                return FileState::AlreadyDownloaded;
            }
            let _ = std::fs::remove_file(&f.tofile);
        }

        // if this client can serve the file itself, the link points to localhost and goes
        // through the normal static range fetch
        f.fileretry += 1;
        let source = self
            .host
            .downloader_fetch_url(gid, f.page, f.fileindex, &f.xres, f.fileretry)
            .await;

        match source {
            None => out::warning(&format!("Failed to fetch source URL for page={}", f.page)),
            Some(s) if !s.starts_with("http://") && !s.starts_with("https://") => out::warning(
                &format!("Invalid protocol for source URL for page={}", f.page),
            ),
            Some(source) => {
                let mut dl = FileDownloader::to_file(
                    &source,
                    10_000,
                    300_000,
                    f.tofile.clone(),
                    f.fileretry > 1,
                );
                dl.set_download_limiter(self.limiter.clone());
                f.complete = dl.download_file().await;

                if f.complete
                    && let Some(h) = &f.expected_sha1
                {
                    if self.validator.validate_file(&f.tofile, h).unwrap_or(false) {
                        out::debug(&format!(
                            "GalleryDownloader: Verified SHA-1 hash for {}: {h}",
                            f.describe(gid)
                        ));
                    } else {
                        f.complete = false;
                        out::debug(&format!(
                            "GalleryDownloader: Corrupted download for {}, forcing retry",
                            f.describe(gid)
                        ));
                    }
                }

                out::debug(&format!(
                    "GalleryDownloader: Download of {} {} (attempt={})",
                    f.describe(gid),
                    if f.complete { "successful" } else { "FAILED" },
                    f.fileretry
                ));

                if f.complete {
                    stats::file_rcvd();
                    out::info(&format!(
                        "GalleryDownloader: Finished downloading gid={gid} page={}: {}.{}",
                        f.page, f.filename, f.filetype
                    ));
                } else {
                    let fail = format!(
                        "{}-{}-{}",
                        super::url_host(&source).split(':').next().unwrap_or(""),
                        f.fileindex,
                        f.xres
                    );
                    if !self.failures.contains(&fail) {
                        self.failures.push(fail);
                    }
                }
            }
        }

        if !f.complete && f.tofile.is_file() {
            let _ = std::fs::remove_file(&f.tofile);
        }

        if f.complete {
            FileState::Successful
        } else {
            FileState::Failed
        }
    }
}

impl GalleryFile {
    fn describe(&self, gid: i32) -> String {
        format!(
            "gid={gid} page={} fileindex={} xres={} filetype={} filename={}",
            self.page, self.fileindex, self.xres, self.filetype, self.filename
        )
    }
}

fn valid_filename(s: &str) -> bool {
    (1..=250).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        && !s.contains("..")
}

/// Parses the gallery metadata (a hathdl file with a newer file list format) and
/// creates the gallery directory.
fn parse_meta(text: &str, download_dir: &Path) -> Result<Meta, String> {
    let mut m = Meta::default();
    let mut dlhash: Option<String> = None;
    let mut state = 0;
    // the server signs the file list with the client key so tampering is detected
    let mut checked = settings::client_key();

    let mut lines: Vec<&str> = text.split('\n').collect();
    while lines.last() == Some(&"") {
        lines.pop();
    }

    for s in lines {
        if s == "FILELIST" && state == 0 {
            state = 1;
            continue;
        }
        if s == "INFORMATION" && state == 1 {
            state = 2;
            continue;
        }
        if state < 2 && s.is_empty() {
            continue;
        }

        match state {
            0 => {
                let (key, value) = s
                    .split_once(' ')
                    .ok_or("Failed to parse metadata for new gallery")?;
                match key {
                    "GID" => {
                        m.gid = value
                            .parse()
                            .map_err(|_| "Failed to parse metadata for new gallery")?;
                        out::debug(&format!("GalleryDownloader: Parsed gid={}", m.gid));
                    }
                    "FILECOUNT" => {
                        m.filecount = value
                            .parse()
                            .map_err(|_| "Failed to parse metadata for new gallery")?;
                        m.files = (0..m.filecount).map(|_| None).collect();
                        out::debug(&format!(
                            "GalleryDownloader: Parsed filecount={}",
                            m.filecount
                        ));
                    }
                    "MINXRES" => {
                        if !is_xres(value) {
                            return Err("Encountered invalid minxres".into());
                        }
                        m.minxres = Some(value.to_string());
                    }
                    "DLHASH" => {
                        if !(value.len() == 40
                            && value
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
                        {
                            return Err("Encountered invalid dlhash".into());
                        }
                        dlhash = Some(value.to_string());
                    }
                    "TITLE" => {
                        let title = clean_title(value);
                        out::debug(&format!("GalleryDownloader: Parsed title={title}"));
                        // MINXRES has to come before TITLE; it only makes titles distinct
                        let minxres = m
                            .minxres
                            .as_deref()
                            .ok_or("Failed to parse metadata for new gallery")?;
                        let xres_title = if minxres == "org" {
                            String::new()
                        } else {
                            format!("-{minxres}x")
                        };
                        let postfix = format!(" [{}{xres_title}]", m.gid);
                        let max = settings::max_filename_length().max(0) as usize;
                        let mut todir = download_dir.join(dir_name(&title, &postfix, max));
                        m.title = Some(title);

                        // just in case, check for directory traversal
                        if todir.parent() != Some(download_dir) {
                            out::warning("GalleryDownloader: Unexpected download location.");
                            break;
                        }
                        let _ = tools::check_and_create_dir(&todir);
                        if !todir.is_dir() {
                            out::warning(&format!(
                                "GalleryDownloader: Could not create gallery download directory \"{}\". Your filesystem may not support Unicode. Attempting fallback.",
                                todir
                                    .file_name()
                                    .map(|n| n.to_string_lossy())
                                    .unwrap_or_default()
                            ));
                            todir = download_dir.join(format!("{}{xres_title}", m.gid));
                            tools::check_and_create_dir(&todir).map_err(|e| e.to_string())?;
                        }
                        out::debug(&format!(
                            "GalleryDownloader: Created directory {}",
                            todir.display()
                        ));
                        m.todir = Some(todir);
                    }
                    _ => {}
                }
            }
            1 => {
                // page fileindex xres sha1hash filetype filename
                checked.push('\n');
                checked.push_str(s);
                let f: Vec<&str> = s.splitn(6, ' ').collect();
                if f.len() < 6 {
                    return Err("Failed to parse metadata for new gallery".into());
                }
                let bad = || "Failed to parse metadata for new gallery".to_string();
                let page: i32 = f[0].parse().map_err(|_| bad())?;
                let fileindex: i32 = f[1].parse().map_err(|_| bad())?;
                let (xres, filetype, filename) = (f[2], f[4], f[5]);
                // the hash is "unknown" if the file has not been generated yet
                let sha1 = (f[3] != "unknown").then(|| f[3].to_string());

                if !valid_filename(filename) {
                    return Err(format!("Invalid filename for page={page}"));
                }
                if !matches!(filetype, "jpg" | "gif" | "png" | "webp") {
                    return Err(format!("Invalid filetype for page={page}"));
                }
                let todir = m.todir.as_ref().ok_or_else(bad)?;
                let tofile = todir.join(format!("{filename}.{filetype}"));
                if tofile.parent() != Some(todir.as_path()) {
                    return Err(format!(
                        "Attempted creating file {} outside of its parent directory",
                        tofile.display()
                    ));
                }
                let slot = usize::try_from(page - 1)
                    .ok()
                    .and_then(|i| m.files.get_mut(i))
                    .ok_or_else(bad)?;
                let gf = GalleryFile {
                    tofile,
                    filetype: filetype.to_string(),
                    filename: filename.to_string(),
                    xres: xres.to_string(),
                    expected_sha1: sha1,
                    page,
                    fileindex,
                    fileretry: 0,
                    complete: false,
                };
                out::debug(&format!(
                    "GalleryDownloader: Parsed file {}",
                    gf.describe(m.gid)
                ));
                *slot = Some(gf);
            }
            _ => {
                m.information.push_str(s);
                m.information.push_str(settings::NEWLINE);
            }
        }
    }

    let checked_hash = tools::sha1_hex(&checked);
    if dlhash.as_deref() != Some(checked_hash.as_str()) {
        return Err(format!(
            "Aborted download; checkedHash={checked_hash} does not match expected dlhash={}",
            dlhash.as_deref().unwrap_or("null")
        ));
    }

    if m.gid > 0 && m.filecount > 0 && m.minxres.is_some() && m.title.is_some() && m.todir.is_some()
    {
        Ok(m)
    } else {
        Err("Failed to parse metadata for new gallery".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha1::Sha1;

    #[test]
    fn title_and_dir_name() {
        assert_eq!(clean_title("  a*b \"c\"  <d>\te:|?f "), "ab c d ef");
        assert_eq!(dir_name("abc", " [1]", 125), "abc [1]");
        let long = "x".repeat(200);
        let d = dir_name(&long, " [1]", 125);
        assert_eq!(d.encode_utf16().count(), 125);
        assert!(d.ends_with("... [1]"));
        // a surrogate pair straddling the limit is kept whole
        let t = format!("{}😀tail", "y".repeat(117));
        let d = dir_name(&t, " [1]", 125);
        assert!(d.starts_with(&format!("{}😀...", "y".repeat(117))), "{d}");
    }

    #[test]
    fn meta_parsing_checks_hash_and_names() {
        let _g = crate::settings::test_lock();
        crate::settings::set_client_login_for_test(1, "abcdefghij0123456789");
        let dir = tempfile::tempdir().unwrap();
        let list =
            "1 100 org unknown jpg 001\n2 101 org 0123456789abcdef0123456789abcdef01234567 png 002";
        let hash = tools::sha1_hex(&format!("abcdefghij0123456789\n{list}"));
        let meta = format!(
            "GID 42\nFILECOUNT 2\nMINXRES org\nDLHASH {hash}\nTITLE My  Gallery\n\nFILELIST\n{list}\nINFORMATION\nhello\n"
        );
        let m = parse_meta(&meta, dir.path()).unwrap();
        assert_eq!(m.gid, 42);
        assert_eq!(
            m.todir.as_deref(),
            Some(dir.path().join("My Gallery [42]").as_path())
        );
        assert!(m.files.iter().all(Option::is_some));
        assert_eq!(m.information, format!("hello{}", settings::NEWLINE));

        let tampered = meta.replace("001", "003");
        assert!(parse_meta(&tampered, dir.path()).is_err());
        let bad = meta.replace("jpg 001", "jpg ../x");
        assert!(parse_meta(&bad, dir.path()).is_err());
    }

    struct MockGallery {
        base: String,
        reported: std::sync::Mutex<Vec<String>>,
    }

    impl GalleryHost for MockGallery {
        fn is_shutting_down(&self) -> bool {
            false
        }
        fn is_suspended(&self) -> bool {
            false
        }
        fn meta_url(&self, add: &str) -> String {
            format!("{}/16/dl?add={add}", self.base)
        }
        async fn downloader_fetch_url(
            &self,
            _: i32,
            page: i32,
            _: i32,
            _: &str,
            _: i32,
        ) -> Option<String> {
            Some(format!("{}/file/{page}", self.base))
        }
        async fn report_downloader_failures(&self, failures: Vec<String>) {
            self.reported.lock().unwrap().extend(failures);
        }
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // settings are global; tests take turns
    async fn downloads_a_gallery() {
        let _g = crate::settings::test_lock();
        crate::settings::set_client_login_for_test(1, "abcdefghij0123456789");
        crate::settings::update_setting("skip_free_space_check", "true");
        crate::settings::update_setting("disable_download_bwm", "true");

        let image = b"image data";
        let hash = tools::binary_to_hex(&<Sha1 as sha1::Digest>::digest(image));
        let list = format!("1 100 org {hash} jpg 001");
        let dlhash = tools::sha1_hex(&format!("abcdefghij0123456789\n{list}"));
        let meta = format!(
            "GID 7\nFILECOUNT 1\nMINXRES org\nDLHASH {dlhash}\nTITLE T\nFILELIST\n{list}\nINFORMATION\ninfo"
        );

        use crate::test_util::{ok_response, serve_seq};
        let (base, server) = serve_seq(vec![
            ok_response(meta.as_bytes()),
            ok_response(image),
            ok_response(b"NO_PENDING_DOWNLOADS"),
        ]);
        let dir = tempfile::tempdir().unwrap();
        let host = Arc::new(MockGallery {
            base,
            reported: Default::default(),
        });
        GalleryDownloader::with_download_dir(Arc::clone(&host), dir.path().to_path_buf())
            .run()
            .await;

        let reqs = server.join().unwrap();
        assert!(reqs[0].starts_with("GET /16/dl?add= "), "{}", reqs[0]);
        assert!(reqs[2].starts_with("GET /16/dl?add=7;org "), "{}", reqs[2]);
        let gdir = dir.path().join("T [7]");
        assert_eq!(std::fs::read(gdir.join("001.jpg")).unwrap(), image);
        assert!(
            std::fs::read_to_string(gdir.join("galleryinfo.txt"))
                .unwrap()
                .starts_with("info")
        );
        assert!(host.reported.lock().unwrap().is_empty());
    }
}
