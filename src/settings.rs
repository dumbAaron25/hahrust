//! Port of `hath.base.Settings`: the client's global configuration.
//!
//! Like the Java class this is process-wide state. Read it through the free functions here;
//! settings come from command-line arguments (`--name=value`) and from the server.

use std::collections::HashSet;
use std::io;
use std::net::{IpAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{out, tools};

/// Used by the server to determine the client's capabilities. Forks should keep the mainline
/// build number to signal compatibility rather than use an internal one.
pub const CLIENT_BUILD: i32 = 181;
pub const CLIENT_KEY_LENGTH: usize = 20;
pub const MAX_KEY_TIME_DRIFT: i64 = 300;
pub const MAX_CONNECTION_BASE: i32 = 20;
pub const TCP_PACKET_SIZE: usize = 1460;

pub const CLIENT_VERSION: &str = "1.6.6";
pub const CLIENT_RPC_PROTOCOL: &str = "http://";
pub const CLIENT_RPC_HOST: &str = "rpc.hentaiathome.net";
pub const CLIENT_LOGIN_FILENAME: &str = "client_login";
pub const CONTENT_TYPE_DEFAULT: &str = "text/html; charset=iso-8859-1";

#[cfg(windows)]
pub const NEWLINE: &str = "\r\n";
#[cfg(not(windows))]
pub const NEWLINE: &str = "\n";

/// Asks the person running the client for a value (the CLI reads stdin).
pub trait InputQueryHandler {
    /// Returns `None` when input has ended, e.g. on Ctrl-D.
    fn query_string(&self, query: &str) -> Option<String>;
}

/// Reads answers from standard input.
pub struct InputQueryHandlerCli;

impl InputQueryHandler for InputQueryHandlerCli {
    fn query_string(&self, query: &str) -> Option<String> {
        use std::io::{BufRead, Write};
        print!("{query}: ");
        let _ = io::stdout().flush();
        let mut s = String::new();
        match io::stdin().lock().read_line(&mut s) {
            Ok(0) | Err(_) => {
                print!("Interrupted");
                None
            }
            Ok(_) => Some(s.trim_end_matches(['\r', '\n']).to_string()),
        }
    }
}

/// Port of `HathGUI`: lets the client show the graphical client's message boxes.
pub trait HathGui: Send + Sync {
    fn notify_warning(&self, title: &str, text: &str);
    /// May block until the message is dismissed; the client exits right after.
    fn notify_error(&self, reason: &str);
}

static ACTIVE_GUI: RwLock<Option<Arc<dyn HathGui>>> = RwLock::new(None);
static INPUT_QUERY_HANDLER: RwLock<Option<Arc<dyn InputQueryHandler + Send + Sync>>> =
    RwLock::new(None);

/// `Settings.setActiveGUI`.
pub fn set_active_gui(gui: Arc<dyn HathGui>) {
    *ACTIVE_GUI.write().unwrap_or_else(|e| e.into_inner()) = Some(gui);
}

/// `Settings.getActiveGUI`: the graphical client, if one is running.
pub fn active_gui() -> Option<Arc<dyn HathGui>> {
    ACTIVE_GUI.read().unwrap_or_else(|e| e.into_inner()).clone()
}

/// Sets the handler that asks for the client ID and key when the server rejects them
/// (the Java client passed its handler to `HentaiAtHomeClient`). Defaults to stdin.
pub fn set_input_query_handler(iqh: Arc<dyn InputQueryHandler + Send + Sync>) {
    *INPUT_QUERY_HANDLER
        .write()
        .unwrap_or_else(|e| e.into_inner()) = Some(iqh);
}

/// The handler set with [`set_input_query_handler`], or [`InputQueryHandlerCli`].
pub fn input_query_handler() -> Arc<dyn InputQueryHandler + Send + Sync> {
    INPUT_QUERY_HANDLER
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .unwrap_or_else(|| Arc::new(InputQueryHandlerCli))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyKind {
    Socks,
    Http,
}

/// The proxy used to fetch images from upstream, from `--image_proxy_*`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageProxy {
    pub kind: ProxyKind,
    pub host: String,
    pub port: u16,
}

impl ImageProxy {
    /// URL form understood by `reqwest::Proxy::all`.
    pub fn url(&self) -> String {
        let scheme = match self.kind {
            ProxyKind::Socks => "socks5",
            ProxyKind::Http => "http",
        };
        format!("{scheme}://{}:{}", self.host, self.port)
    }

    pub fn to_reqwest(&self) -> reqwest::Result<reqwest::Proxy> {
        reqwest::Proxy::all(self.url())
    }
}

#[derive(Debug)]
struct State {
    rpc_servers: Option<Vec<IpAddr>>,
    rpc_server_current: Option<String>,
    rpc_server_last_failed: Option<String>,
    rpc_server_port: u16,
    rpc_path: String,

    image_proxy_type: Option<String>,
    image_proxy_host: Option<String>,
    image_proxy_port: u16,

    static_ranges: Option<HashSet<String>>,
    current_static_range_count: i32,

    data_dir_path: String,
    log_dir_path: String,
    cache_dir_path: String,
    temp_dir_path: String,
    download_dir_path: String,
    data_dir: Option<PathBuf>,
    log_dir: Option<PathBuf>,
    cache_dir: Option<PathBuf>,
    temp_dir: Option<PathBuf>,
    download_dir: Option<PathBuf>,

    client_id: i32,
    client_key: String,
    client_host: String,
    client_port: u16,
    throttle_bytes: i32,
    override_conns: i32,
    server_time_delta: i64,
    max_allowed_file_size: i32,
    max_filename_length: i32,
    gallery_download_threads: i32,

    disklimit_bytes: i64,
    diskremaining_bytes: i64,
    file_system_blocksize: i64,

    verify_cache: bool,
    rescan_cache: bool,
    skip_free_space_check: bool,
    warn_new_client: bool,
    use_less_memory: bool,
    disable_bwm: bool,
    disable_download_bwm: bool,
    disable_file_verification: bool,
    disable_logs: bool,
    flush_logs: bool,
    disable_ip_origin_check: bool,
    disable_flood_control: bool,
}

impl Default for State {
    fn default() -> Self {
        State {
            rpc_servers: None,
            rpc_server_current: None,
            rpc_server_last_failed: None,
            rpc_server_port: 80,
            rpc_path: "16/rpc?".into(),
            image_proxy_type: None,
            image_proxy_host: None,
            image_proxy_port: 0,
            static_ranges: None,
            current_static_range_count: 0,
            data_dir_path: "data".into(),
            log_dir_path: "log".into(),
            cache_dir_path: "cache".into(),
            temp_dir_path: "tmp".into(),
            download_dir_path: "download".into(),
            data_dir: None,
            log_dir: None,
            cache_dir: None,
            temp_dir: None,
            download_dir: None,
            client_id: 0,
            client_key: String::new(),
            client_host: String::new(),
            client_port: 0,
            throttle_bytes: 0,
            override_conns: 0,
            server_time_delta: 0,
            max_allowed_file_size: 1_073_741_824,
            max_filename_length: 125,
            gallery_download_threads: DEFAULT_GALLERY_DOWNLOAD_THREADS,
            disklimit_bytes: 0,
            diskremaining_bytes: 0,
            file_system_blocksize: 4096,
            verify_cache: false,
            rescan_cache: false,
            skip_free_space_check: false,
            warn_new_client: false,
            use_less_memory: false,
            disable_bwm: false,
            disable_download_bwm: false,
            disable_file_verification: false,
            disable_logs: false,
            flush_logs: false,
            disable_ip_origin_check: false,
            disable_flood_control: false,
        }
    }
}

static STATE: LazyLock<RwLock<State>> = LazyLock::new(|| RwLock::new(State::default()));

fn read() -> RwLockReadGuard<'static, State> {
    STATE.read().unwrap_or_else(|e| e.into_inner())
}

fn write() -> RwLockWriteGuard<'static, State> {
    STATE.write().unwrap_or_else(|e| e.into_inner())
}

/// Puts every setting back to its default. Meant for tests.
pub fn reset() {
    *write() = State::default();
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn key_is_syntax_valid(key: &str) -> bool {
    key.len() == CLIENT_KEY_LENGTH && key.bytes().all(|b| b.is_ascii_alphanumeric())
}

pub fn login_credentials_are_syntax_valid() -> bool {
    let s = read();
    s.client_id > 0 && key_is_syntax_valid(&s.client_key)
}

fn client_login_path() -> PathBuf {
    data_dir().join(CLIENT_LOGIN_FILENAME)
}

/// Reads `id-key` from `data/client_login`. Returns whether a login was found.
pub fn load_client_login_from_file() -> bool {
    let path = client_login_path();
    if !path.exists() {
        return false;
    }

    match tools::get_string_file_contents(&path) {
        Ok(content) => {
            if let Some((id, key)) = content.split_once('-') {
                match id.parse::<i32>() {
                    Ok(id) => {
                        {
                            let mut s = write();
                            s.client_id = id;
                            s.client_key = key.to_string();
                        }
                        out::info(&format!(
                            "Loaded login settings from {CLIENT_LOGIN_FILENAME}"
                        ));
                        return true;
                    }
                    Err(e) => out::warning(&format!(
                        "Encountered error when reading {CLIENT_LOGIN_FILENAME}: {e}"
                    )),
                }
            }
        }
        Err(e) => out::warning(&format!(
            "Encountered error when reading {CLIENT_LOGIN_FILENAME}: {e}"
        )),
    }

    false
}

/// Asks for the client ID and key until both are valid, then saves them to `client_login`.
/// Fails with `ErrorKind::Interrupted` if input ends first.
pub fn prompt_for_id_and_key(iqh: &dyn InputQueryHandler) -> io::Result<()> {
    out::info(
        "Before you can use this client, you will have to register it at https://e-hentai.org/hentaiathome.php",
    );
    out::info("IMPORTANT: YOU NEED A SEPARATE IDENT FOR EACH CLIENT YOU WANT TO RUN.");
    out::info(
        "DO NOT ENTER AN IDENT THAT WAS ASSIGNED FOR A DIFFERENT CLIENT UNLESS IT HAS BEEN RETIRED.",
    );
    out::info("After registering, enter your ID and Key below to start your client.");
    out::info("(You will only have to do this once.)\n");

    let interrupted = || io::Error::new(io::ErrorKind::Interrupted, "input ended");

    let mut id = 0;
    while id < 1000 {
        let answer = iqh
            .query_string("Enter Client ID")
            .ok_or_else(interrupted)?;
        match answer.trim().parse::<i32>() {
            Ok(v) => id = v,
            Err(_) => out::warning("Invalid Client ID. Please try again."),
        }
    }

    let key = loop {
        let key = iqh
            .query_string("Enter Client Key")
            .ok_or_else(interrupted)?
            .trim()
            .to_string();
        if key_is_syntax_valid(&key) {
            break key;
        }
        out::warning(
            "Invalid Client Key, it must be exactly 20 alphanumerical characters. Please try again.",
        );
    };

    {
        let mut s = write();
        s.client_id = id;
        s.client_key = key.clone();
    }

    if let Err(e) = tools::put_string_file_contents(client_login_path(), &format!("{id}-{key}")) {
        out::warning(&format!(
            "Error encountered when writing {CLIENT_LOGIN_FILENAME}: {e}"
        ));
    }

    Ok(())
}

/// Applies `name=value` lines, as sent by the server.
pub fn parse_and_update_settings<S: AsRef<str>>(settings: &[S]) -> bool {
    for s in settings {
        if let Some((k, v)) = s.as_ref().split_once('=') {
            update_setting(&k.to_lowercase(), v);
        }
    }
    true
}

/// Applies `--name=value` (or `--flag`, meaning `true`) command-line arguments.
///
/// These are overwritten by equal settings read from the server, so they cannot override
/// server-side settings.
pub fn parse_args<S: AsRef<str>>(args: &[S]) -> bool {
    for s in args {
        let s = s.as_ref();
        match s.strip_prefix("--") {
            Some(rest) => match rest.split_once('=') {
                Some((k, v)) => {
                    update_setting(&k.to_lowercase(), v);
                }
                None => {
                    update_setting(&rest.to_lowercase(), "true");
                }
            },
            None => out::warning(&format!("Invalid command argument: {s}")),
        }
    }
    true
}

enum Outcome {
    Altered,
    /// Altered, and already logged its own debug line.
    AlteredQuiet,
    Unknown,
}

fn resolve_host(s: &str) -> Result<IpAddr, String> {
    if let Ok(ip) = s.parse::<IpAddr>() {
        return Ok(ip);
    }
    (s, 0)
        .to_socket_addrs()
        .map_err(|e| e.to_string())?
        .next()
        .map(|a| a.ip())
        .ok_or_else(|| format!("no address for {s}"))
}

fn ip_string(ip: &IpAddr) -> String {
    ip.to_string().to_lowercase()
}

/// Changes one setting. Hyphens in `setting` count as underscores. Returns whether the
/// setting was known and its value valid.
pub fn update_setting(setting: &str, value: &str) -> bool {
    let setting = setting.replace('-', "_");

    match apply_setting(&setting, value) {
        Ok(Outcome::Altered) => {
            out::debug(&format!("Setting altered: {setting}={value}"));
            true
        }
        Ok(Outcome::AlteredQuiet) => true,
        Ok(Outcome::Unknown) => {
            out::warning(&format!("Unknown setting {setting} = {value}"));
            false
        }
        Err(()) => {
            out::warning(&format!("Failed parsing setting {setting} = {value}"));
            false
        }
    }
}

fn int<T: std::str::FromStr>(v: &str) -> Result<T, ()> {
    v.parse::<T>().map_err(|_| ())
}

fn apply_setting(setting: &str, value: &str) -> Result<Outcome, ()> {
    let is_true = value == "true";
    // Log lines are collected and written after the lock is released, since Out reads
    // settings too.
    let mut warnings: Vec<String> = Vec::new();
    let mut debugs: Vec<String> = Vec::new();
    let mut die: Option<&str> = None;
    let mut disable_logging = false;
    let mut outcome = Outcome::Altered;

    {
        let mut s = write();
        match setting {
            "min_client_build" => {
                if int::<i32>(value)? > CLIENT_BUILD {
                    die = Some(
                        "Your client is too old to connect to the Hentai@Home Network. Please download the new version of the client from http://hentaiathome.net/",
                    );
                }
            }
            "cur_client_build" => {
                if int::<i32>(value)? > CLIENT_BUILD {
                    s.warn_new_client = true;
                }
            }
            "server_time" => {
                s.server_time_delta = int::<i64>(value)? - now_secs();
                debugs.push(format!(
                    "Setting altered: serverTimeDelta={}",
                    s.server_time_delta
                ));
                outcome = Outcome::AlteredQuiet;
            }
            "rpc_server_port" => s.rpc_server_port = int(value)?,
            "rpc_server_ip" => {
                let mut servers = Vec::new();
                let mut keep_current = false;
                for part in value.split(';') {
                    let ip = resolve_host(part).map_err(|_| ())?;
                    if s.rpc_server_current.as_deref() == Some(ip_string(&ip).as_str()) {
                        keep_current = true;
                    }
                    servers.push(ip);
                }
                s.rpc_servers = Some(servers);
                if keep_current {
                    debugs.push(format!(
                        "Keeping current rpcServerCurrent={}",
                        s.rpc_server_current.as_deref().unwrap_or("")
                    ));
                } else {
                    s.rpc_server_current = None;
                }
            }
            "rpc_path" => s.rpc_path = value.to_string(),
            "host" => s.client_host = value.to_string(),
            "port" => {
                if s.client_port == 0 {
                    s.client_port = int(value)?;
                }
            }
            // Should not be altered by the client after startup: the website updates the
            // dispatcher first, and the client learns of it on the next stillAlive test.
            "throttle_bytes" => s.throttle_bytes = int(value)?,
            "disklimit_bytes" => {
                let new_limit: i64 = int(value)?;
                if new_limit >= s.disklimit_bytes {
                    s.disklimit_bytes = new_limit;
                } else {
                    warnings.push("The disk limit has been reduced. However, this change will not take effect until you restart your client.".into());
                }
            }
            "diskremaining_bytes" => s.diskremaining_bytes = int(value)?,
            "filesystem_blocksize" => {
                let bs: i64 = int(value)?;
                if !(0..=65536).contains(&bs) {
                    warnings.push(format!("A filesystem blocksize of {bs} bytes is not sane. Using the default of 4096 bytes."));
                    s.file_system_blocksize = 4096;
                } else {
                    s.file_system_blocksize = bs;
                }
            }
            "rescan_cache" => s.rescan_cache = is_true,
            "verify_cache" => {
                s.verify_cache = is_true;
                s.rescan_cache = is_true;
            }
            "use_less_memory" => s.use_less_memory = is_true,
            "disable_logging" => {
                s.disable_logs = is_true;
                disable_logging = true;
            }
            "disable_bwm" => {
                s.disable_bwm = is_true;
                s.disable_download_bwm = is_true;
            }
            "disable_download_bwm" => s.disable_download_bwm = is_true,
            "disable_file_verification" => s.disable_file_verification = is_true,
            "disable_ip_origin_check" => s.disable_ip_origin_check = is_true,
            "disable_flood_control" => s.disable_flood_control = is_true,
            "skip_free_space_check" => s.skip_free_space_check = is_true,
            "max_connections" => s.override_conns = int(value)?,
            "max_allowed_filesize" => s.max_allowed_file_size = int(value)?,
            "max_filename_length" => s.max_filename_length = int(value)?,
            // not in the Java client, which downloads gallery files one at a time
            "gallery_download_threads" => {
                let n: i32 = int(value)?;
                let clamped = n.clamp(1, MAX_GALLERY_DOWNLOAD_THREADS);
                if clamped != n {
                    warnings.push(format!("gallery_download_threads must be between 1 and {MAX_GALLERY_DOWNLOAD_THREADS}; using {clamped}."));
                }
                s.gallery_download_threads = clamped;
            }
            "static_ranges" => {
                // since build 174 these are only sent on startup, for the startup cache pruning
                let ranges: HashSet<String> = value
                    .split(';')
                    .filter(|r| r.chars().count() == 4)
                    .map(str::to_string)
                    .collect();
                s.current_static_range_count =
                    value.split(';').filter(|r| r.chars().count() == 4).count() as i32;
                s.static_ranges = Some(ranges);
            }
            // ... but the readout of how many ranges are assigned is still updated
            "static_range_count" => s.current_static_range_count = int(value)?,
            "cache_dir" => s.cache_dir_path = value.to_string(),
            "temp_dir" => s.temp_dir_path = value.to_string(),
            "data_dir" => s.data_dir_path = value.to_string(),
            "log_dir" => s.log_dir_path = value.to_string(),
            "download_dir" => s.download_dir_path = value.to_string(),
            "image_proxy_type" => s.image_proxy_type = Some(value.to_lowercase()),
            "image_proxy_host" => s.image_proxy_host = Some(value.to_lowercase()),
            "image_proxy_port" => s.image_proxy_port = int(value)?,
            "flush_logs" => s.flush_logs = is_true,
            // handled by the GUI; not an error
            "silentstart" => {}
            _ => outcome = Outcome::Unknown,
        }
    }

    for d in &debugs {
        out::debug(d);
    }
    for w in &warnings {
        out::warning(w);
    }
    if disable_logging {
        out::disable_logging();
    }
    if let Some(msg) = die {
        crate::die_with_error(msg);
    }

    Ok(outcome)
}

/// Creates the data, log, cache, temp and download directories.
pub fn initialize_directories() -> io::Result<()> {
    let paths = {
        let s = read();
        [
            ("data", s.data_dir_path.clone()),
            ("log", s.log_dir_path.clone()),
            ("cache", s.cache_dir_path.clone()),
            ("temp", s.temp_dir_path.clone()),
            ("download", s.download_dir_path.clone()),
        ]
    };

    let mut made = Vec::with_capacity(paths.len());
    for (name, path) in &paths {
        out::debug(&format!("Using --{name}-dir={path}"));
        made.push(tools::check_and_create_dir(Path::new(path))?);
    }

    let mut s = write();
    let mut it = made.into_iter();
    s.data_dir = it.next();
    s.log_dir = it.next();
    s.cache_dir = it.next();
    s.temp_dir = it.next();
    s.download_dir = it.next();
    Ok(())
}

// accessors

pub fn data_dir() -> PathBuf {
    let s = read();
    s.data_dir
        .clone()
        .unwrap_or_else(|| s.data_dir_path.clone().into())
}

pub fn log_dir() -> PathBuf {
    let s = read();
    s.log_dir
        .clone()
        .unwrap_or_else(|| s.log_dir_path.clone().into())
}

pub fn cache_dir() -> PathBuf {
    let s = read();
    s.cache_dir
        .clone()
        .unwrap_or_else(|| s.cache_dir_path.clone().into())
}

pub fn temp_dir() -> PathBuf {
    let s = read();
    s.temp_dir
        .clone()
        .unwrap_or_else(|| s.temp_dir_path.clone().into())
}

pub fn download_dir() -> PathBuf {
    let s = read();
    s.download_dir
        .clone()
        .unwrap_or_else(|| s.download_dir_path.clone().into())
}

pub fn client_id() -> i32 {
    read().client_id
}

pub fn client_key() -> String {
    read().client_key.clone()
}

pub fn client_host() -> String {
    read().client_host.clone()
}

pub fn client_port() -> u16 {
    read().client_port
}

pub fn throttle_bytes_per_sec() -> i32 {
    read().throttle_bytes
}

pub fn max_allowed_file_size() -> i32 {
    read().max_allowed_file_size
}

pub fn disk_limit_bytes() -> i64 {
    read().disklimit_bytes
}

pub fn disk_min_remaining_bytes() -> i64 {
    read().diskremaining_bytes
}

pub fn file_system_block_size() -> i64 {
    read().file_system_blocksize
}

pub fn max_filename_length() -> i32 {
    read().max_filename_length
}

/// Default for `--gallery_download_threads`.
pub const DEFAULT_GALLERY_DOWNLOAD_THREADS: i32 = 4;
/// Upper limit for `--gallery_download_threads`.
pub const MAX_GALLERY_DOWNLOAD_THREADS: i32 = 32;

/// How many files of a gallery the gallery downloader fetches at the same time
/// (`--gallery_download_threads`, 1 to 32, default 4; 1 is the Java client's behaviour).
pub fn gallery_download_threads() -> usize {
    read().gallery_download_threads.max(1) as usize
}

/// Current time in seconds, corrected to the server's clock.
pub fn server_time() -> i64 {
    now_secs() + read().server_time_delta
}

pub fn server_time_delta() -> i64 {
    read().server_time_delta
}

pub fn output_log_path() -> String {
    format!("{}/log_out", log_dir().display())
}

pub fn error_log_path() -> String {
    format!("{}/log_err", log_dir().display())
}

pub fn is_flush_logs() -> bool {
    read().flush_logs
}

pub fn is_rescan_cache() -> bool {
    read().rescan_cache
}

pub fn is_verify_cache() -> bool {
    read().verify_cache
}

pub fn is_use_less_memory() -> bool {
    read().use_less_memory
}

pub fn is_skip_free_space_check() -> bool {
    read().skip_free_space_check
}

pub fn is_warn_new_client() -> bool {
    read().warn_new_client
}

pub fn is_disable_bwm() -> bool {
    read().disable_bwm
}

pub fn is_disable_download_bwm() -> bool {
    read().disable_download_bwm
}

pub fn is_disable_file_verification() -> bool {
    read().disable_file_verification
}

pub fn is_disable_logs() -> bool {
    read().disable_logs
}

pub fn is_disable_ip_origin_check() -> bool {
    read().disable_ip_origin_check
}

pub fn is_disable_flood_control() -> bool {
    read().disable_flood_control
}

pub fn is_image_proxy_enabled() -> bool {
    read().image_proxy_host.is_some()
}

pub fn image_proxy_host() -> Option<String> {
    read().image_proxy_host.clone()
}

/// `socks` unless set otherwise.
pub fn image_proxy_type() -> String {
    read()
        .image_proxy_type
        .clone()
        .unwrap_or_else(|| "socks".into())
}

/// The configured port, or 1080 for socks and 8080 for http when unset.
pub fn image_proxy_port() -> u16 {
    let port = read().image_proxy_port;
    if port == 0 {
        match image_proxy_type().as_str() {
            "socks" => return 1080,
            "http" => return 8080,
            _ => {}
        }
    }
    port
}

/// The image proxy, or `None` when none is set or its type is neither socks nor http.
pub fn image_proxy() -> Option<ImageProxy> {
    let host = image_proxy_host()?;
    let kind = match image_proxy_type().as_str() {
        "socks" => ProxyKind::Socks,
        "http" => ProxyKind::Http,
        _ => return None,
    };
    Some(ImageProxy {
        kind,
        host,
        port: image_proxy_port(),
    })
}

/// Whether a connection from `addr` comes from one of the server's RPC hosts.
pub fn is_valid_rpc_server(addr: IpAddr) -> bool {
    let s = read();
    if s.disable_ip_origin_check {
        return true;
    }
    let addr = match addr {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(addr),
        v4 => v4,
    };
    s.rpc_servers.as_ref().is_some_and(|v| v.contains(&addr))
}

pub fn rpc_path() -> String {
    read().rpc_path.clone()
}

fn random_below(n: usize) -> usize {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
    );
    (h.finish() % n as u64) as usize
}

/// The RPC server to talk to, as `host` or `host:port`. Picks one at random from those the
/// server sent, avoiding the last one that failed.
pub fn rpc_server_host() -> String {
    let mut debugs = Vec::new();
    let result = {
        let mut s = write();
        if s.rpc_server_current.is_none() {
            let servers = match s.rpc_servers.as_ref() {
                Some(v) if !v.is_empty() => v.clone(),
                _ => return CLIENT_RPC_HOST.to_string(),
            };

            if servers.len() == 1 {
                s.rpc_server_current = Some(ip_string(&servers[0]));
            } else {
                let len = servers.len() as isize;
                let mut selector = random_below(servers.len()) as isize;
                let direction: isize = if random_below(2) == 0 { -1 } else { 1 };
                loop {
                    let candidate = ip_string(&servers[selector.rem_euclid(len) as usize]);
                    if s.rpc_server_last_failed.as_deref() == Some(candidate.as_str()) {
                        debugs.push(format!("{candidate} was marked as last failed"));
                        selector += direction;
                        continue;
                    }
                    debugs.push(format!("Selected rpcServerCurrent={candidate}"));
                    s.rpc_server_current = Some(candidate);
                    break;
                }
            }
        }

        let current = s.rpc_server_current.clone().unwrap_or_default();
        if s.rpc_server_port == 80 {
            current
        } else {
            format!("{current}:{}", s.rpc_server_port)
        }
    };
    for d in &debugs {
        out::debug(d);
    }
    result
}

/// Forgets the last failed RPC server, so load evens out again after an outage.
pub fn clear_rpc_server_failure() {
    let cleared = {
        let mut s = write();
        if s.rpc_server_last_failed.is_some() {
            s.rpc_server_last_failed = None;
            s.rpc_server_current = None;
            true
        } else {
            false
        }
    };
    if cleared {
        out::debug("Cleared rpcServerLastFailed");
    }
}

pub fn mark_rpc_server_failure(fail_host: &str) {
    let marked = {
        let mut s = write();
        if s.rpc_server_current.is_some() {
            s.rpc_server_last_failed = Some(fail_host.to_string());
            s.rpc_server_current = None;
            true
        } else {
            false
        }
    };
    if marked {
        out::debug(&format!("Marking {fail_host} as rpcServerLastFailed"));
    }
}

pub fn max_connections() -> i32 {
    let s = read();
    if s.override_conns > 0 {
        s.override_conns
    } else {
        MAX_CONNECTION_BASE + 480.min(s.throttle_bytes / 10000)
    }
}

/// Whether the file's 4-character prefix is one of this client's static ranges.
pub fn is_static_range(fileid: &str) -> bool {
    let s = read();
    match (&s.static_ranges, fileid.get(0..4)) {
        (Some(r), Some(prefix)) => r.contains(prefix),
        _ => false,
    }
}

pub fn static_range_count() -> i32 {
    read().current_static_range_count
}

/// Settings are global, so tests that touch them take turns: hold this guard, which
/// also resets every setting.
#[cfg(test)]
pub(crate) fn test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    reset();
    g
}

#[cfg(test)]
pub(crate) fn set_client_login_for_test(id: i32, key: &str) {
    let mut s = write();
    s.client_id = id;
    s.client_key = key.to_string();
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Mutex;

    fn fresh() -> std::sync::MutexGuard<'static, ()> {
        test_lock()
    }

    #[test]
    fn args_and_server_settings() {
        let _g = fresh();
        parse_args(&["--port=4444", "--Disable-BWM", "--cache-dir=/x/c", "bogus"]);
        assert_eq!(client_port(), 4444);
        assert!(is_disable_bwm() && is_disable_download_bwm());
        assert_eq!(cache_dir(), PathBuf::from("/x/c"));

        // port is only taken the first time
        parse_and_update_settings(&["PORT=5555", "throttle_bytes=1000000", "nonsense"]);
        assert_eq!(client_port(), 4444);
        assert_eq!(throttle_bytes_per_sec(), 1_000_000);
        assert_eq!(max_connections(), 120);
        assert!(update_setting("max_connections", "7"));
        assert_eq!(max_connections(), 7);

        assert!(!update_setting("no_such_setting", "1"));
        assert!(!update_setting("throttle_bytes", "abc"));
        assert!(update_setting("silentstart", "true"));
    }

    #[test]
    fn gallery_download_threads_setting() {
        let _g = fresh();
        assert_eq!(gallery_download_threads(), 4);
        parse_args(&["--gallery-download-threads=8"]);
        assert_eq!(gallery_download_threads(), 8);
        assert!(update_setting("gallery_download_threads", "1"));
        assert_eq!(gallery_download_threads(), 1);
        // out of range values are clamped, garbage is refused
        assert!(update_setting("gallery_download_threads", "0"));
        assert_eq!(gallery_download_threads(), 1);
        assert!(update_setting("gallery_download_threads", "1000"));
        assert_eq!(gallery_download_threads(), 32);
        assert!(!update_setting("gallery_download_threads", "many"));
        assert_eq!(gallery_download_threads(), 32);
    }

    #[test]
    fn disk_limit_only_grows_and_blocksize_is_sane() {
        let _g = fresh();
        update_setting("disklimit_bytes", "1000");
        update_setting("disklimit_bytes", "10");
        assert_eq!(disk_limit_bytes(), 1000);
        update_setting("filesystem_blocksize", "999999");
        assert_eq!(file_system_block_size(), 4096);
        update_setting("filesystem_blocksize", "512");
        assert_eq!(file_system_block_size(), 512);
    }

    #[test]
    fn server_time_and_client_build() {
        let _g = fresh();
        let t = now_secs() + 100;
        update_setting("server_time", &t.to_string());
        assert!((server_time_delta() - 100).abs() <= 1);
        assert!((server_time() - t).abs() <= 1);
        update_setting("cur_client_build", "999");
        assert!(is_warn_new_client());
    }

    #[test]
    fn static_ranges() {
        let _g = fresh();
        update_setting("static_ranges", "abcd;ef01;toolong;x");
        assert_eq!(static_range_count(), 2);
        assert!(is_static_range("abcd1234"));
        assert!(!is_static_range("zzzz1234"));
        assert!(!is_static_range("ab"));
        update_setting("static_range_count", "9");
        assert_eq!(static_range_count(), 9);
    }

    #[test]
    fn rpc_server_selection_avoids_last_failure() {
        let _g = fresh();
        assert_eq!(rpc_server_host(), CLIENT_RPC_HOST);
        assert!(update_setting("rpc_server_ip", "10.0.0.1;10.0.0.2"));
        assert!(is_valid_rpc_server("10.0.0.2".parse().unwrap()));
        assert!(is_valid_rpc_server("::ffff:10.0.0.1".parse().unwrap()));
        assert!(!is_valid_rpc_server("10.0.0.3".parse().unwrap()));

        for _ in 0..20 {
            let first = rpc_server_host();
            mark_rpc_server_failure(&first);
            let second = rpc_server_host();
            assert_ne!(first, second);
            clear_rpc_server_failure();
        }

        update_setting("rpc_server_port", "8080");
        assert!(rpc_server_host().ends_with(":8080"));
        assert!(!update_setting("rpc_server_port", "70000"));
    }

    #[test]
    fn image_proxy_defaults() {
        let _g = fresh();
        assert!(image_proxy().is_none());
        update_setting("image_proxy_host", "Proxy.Local");
        assert_eq!(image_proxy().unwrap().url(), "socks5://proxy.local:1080");
        update_setting("image_proxy_type", "HTTP");
        assert_eq!(image_proxy().unwrap().url(), "http://proxy.local:8080");
        update_setting("image_proxy_port", "3128");
        assert_eq!(image_proxy_port(), 3128);
        update_setting("image_proxy_type", "ftp");
        assert!(image_proxy().is_none());
    }

    struct Scripted(Mutex<Vec<&'static str>>);
    impl InputQueryHandler for Scripted {
        fn query_string(&self, _q: &str) -> Option<String> {
            let mut v = self.0.lock().unwrap();
            if v.is_empty() {
                None
            } else {
                Some(v.remove(0).to_string())
            }
        }
    }

    #[test]
    fn login_prompt_and_file() {
        let _g = fresh();
        let dir = tempfile::tempdir().unwrap();
        update_setting("data_dir", dir.path().to_str().unwrap());
        assert!(!load_client_login_from_file());

        let iqh = Scripted(Mutex::new(vec![
            "abc",
            "12",
            " 1234 ",
            "short",
            "abcdefghij0123456789",
        ]));
        prompt_for_id_and_key(&iqh).unwrap();
        assert!(login_credentials_are_syntax_valid());
        assert_eq!(
            fs::read_to_string(dir.path().join(CLIENT_LOGIN_FILENAME)).unwrap(),
            "1234-abcdefghij0123456789"
        );

        reset();
        update_setting("data_dir", dir.path().to_str().unwrap());
        assert!(load_client_login_from_file());
        assert_eq!(client_id(), 1234);
        assert_eq!(client_key(), "abcdefghij0123456789");

        let iqh = Scripted(Mutex::new(vec!["5000"]));
        assert_eq!(
            prompt_for_id_and_key(&iqh).unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );
    }

    use std::fs;
}
