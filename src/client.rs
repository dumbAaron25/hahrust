//! Port of `HentaiAtHomeClient` (and `ClientAPI`): starts every part of the client and
//! runs the main loop of regularly scheduled tasks.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::Notify;

use crate::cache::{CacheError, CacheHandler, CachePruner, HVFile, SettingsEnv};
use crate::download::{GalleryDownloader, GalleryHost};
use crate::http::{HttpHost, HttpServer};
use crate::server::{
    ACT_GET_CERTIFICATE, GlobalSettings, HttpTransport, ServerContext, ServerError, ServerHandler,
    url_query_string,
};
use crate::settings::{self, CLIENT_RPC_PROTOCOL};
use crate::{out, stats};

/// Waits for one of the signals that make the JVM run its shutdown hooks: SIGINT, SIGTERM
/// and SIGHUP on Unix; Ctrl+C, Ctrl+Break, closing the console, logoff and system shutdown
/// on Windows. Returns the signal's name. If a handler cannot be installed, that signal is
/// left with its default action.
pub async fn shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        async fn wait(kind: SignalKind, name: &'static str) -> &'static str {
            match signal(kind) {
                Ok(mut s) => {
                    s.recv().await;
                    name
                }
                Err(e) => {
                    out::warning(&format!("Could not install a {name} handler: {e}"));
                    std::future::pending().await
                }
            }
        }

        tokio::select! {
            n = wait(SignalKind::interrupt(), "SIGINT") => n,
            n = wait(SignalKind::terminate(), "SIGTERM") => n,
            n = wait(SignalKind::hangup(), "SIGHUP") => n,
        }
    }

    #[cfg(windows)]
    {
        use tokio::signal::windows;

        macro_rules! wait {
            ($f:path, $name:literal) => {
                async {
                    match $f() {
                        Ok(mut s) => {
                            s.recv().await;
                            $name
                        }
                        Err(e) => {
                            out::warning(&format!("Could not install a {} handler: {e}", $name));
                            std::future::pending().await
                        }
                    }
                }
            };
        }

        tokio::select! {
            n = wait!(windows::ctrl_c, "Ctrl+C") => n,
            n = wait!(windows::ctrl_break, "Ctrl+Break") => n,
            n = wait!(windows::ctrl_close, "console close") => n,
            n = wait!(windows::ctrl_logoff, "logoff") => n,
            n = wait!(windows::ctrl_shutdown, "system shutdown") => n,
        }
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "Ctrl+C"
    }
}

/// The global settings, with the stats hooks the server handler calls.
#[derive(Debug, Default, Clone, Copy)]
pub struct ClientContext;

impl ServerContext for ClientContext {
    fn client_id(&self) -> i32 {
        GlobalSettings.client_id()
    }
    fn client_key(&self) -> String {
        GlobalSettings.client_key()
    }
    fn server_time(&self) -> i64 {
        GlobalSettings.server_time()
    }
    fn rpc_server_host(&self) -> String {
        GlobalSettings.rpc_server_host()
    }
    fn rpc_path(&self) -> String {
        GlobalSettings.rpc_path()
    }
    fn mark_rpc_server_failure(&self, fail_host: &str) {
        GlobalSettings.mark_rpc_server_failure(fail_host)
    }
    fn parse_and_update_settings(&self, lines: &[String]) -> bool {
        GlobalSettings.parse_and_update_settings(lines)
    }
    fn client_host(&self) -> String {
        GlobalSettings.client_host()
    }
    fn client_port(&self) -> u16 {
        GlobalSettings.client_port()
    }
    fn prompt_for_id_and_key(&self) -> Result<(), String> {
        GlobalSettings.prompt_for_id_and_key()
    }
    fn server_contact(&self) {
        stats::server_contact()
    }
    fn set_program_status(&self, status: &str) {
        stats::set_program_status(status)
    }
}

type Server = ServerHandler<ClientContext, HttpTransport>;

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub struct Client {
    me: Weak<Client>,
    server: Arc<Server>,
    cache: OnceLock<Arc<CacheHandler>>,
    http: Mutex<Option<Arc<HttpServer<Client>>>>,
    shutdown: AtomicBool,
    report_shutdown: AtomicBool,
    fast_shutdown: AtomicBool,
    cert_refresh: AtomicBool,
    suspended_until: AtomicI64,
    /// Reset to 0 on resume, as in Java.
    thread_skip_counter: AtomicI64,
    downloader_running: AtomicBool,
    /// Shown by the graphical client when the client dies.
    shutdown_error: Mutex<Option<String>>,
    wake: Notify,
}

impl Client {
    pub fn new() -> std::io::Result<Arc<Client>> {
        let transport = HttpTransport::new().map_err(std::io::Error::other)?;
        let server = Arc::new(ServerHandler::new(Arc::new(ClientContext), transport));
        Ok(Arc::new_cyclic(|me| Client {
            me: me.clone(),
            server,
            cache: OnceLock::new(),
            http: Mutex::new(None),
            shutdown: AtomicBool::new(false),
            report_shutdown: AtomicBool::new(false),
            fast_shutdown: AtomicBool::new(false),
            cert_refresh: AtomicBool::new(false),
            suspended_until: AtomicI64::new(0),
            thread_skip_counter: AtomicI64::new(1),
            downloader_running: AtomicBool::new(false),
            shutdown_error: Mutex::new(None),
            wake: Notify::new(),
        }))
    }

    fn arc(&self) -> Arc<Client> {
        self.me.upgrade().expect("client dropped")
    }

    pub fn server_handler(&self) -> &Arc<Server> {
        &self.server
    }

    pub fn cache_handler(&self) -> Option<&Arc<CacheHandler>> {
        self.cache.get()
    }

    fn cache(&self) -> &Arc<CacheHandler> {
        self.cache.get().expect("cache handler not initialized")
    }

    fn http_server(&self) -> Option<Arc<HttpServer<Client>>> {
        self.http.lock().unwrap().clone()
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    pub fn is_suspended(&self) -> bool {
        self.suspended_until.load(Ordering::SeqCst) > now_millis()
    }

    pub fn set_fast_shutdown(&self) {
        out::flush_logs();
        self.fast_shutdown.store(true, Ordering::SeqCst);
    }

    /// Port of `dieWithError`: logs, then shuts down in the background.
    pub fn die_with_error(&self, error: &str) {
        out::error(&format!("Critical Error: {error}"));
        self.die_quietly(error);
    }

    /// `dieWithError` once the error is already logged (by [`crate::die_with_error`]).
    fn die_quietly(&self, error: &str) {
        self.shutdown_error
            .lock()
            .unwrap()
            .get_or_insert_with(|| error.to_string());
        stats::set_program_status("Died");
        let me = self.arc();
        tokio::spawn(async move { me.shutdown().await });
    }

    /// Starts the client and runs the main loop until shutdown. Assumes settings,
    /// directories, loggers and the login are already set up (see `main.rs`).
    pub async fn run(self: &Arc<Self>) {
        // a fatal error anywhere ends in a clean shutdown
        let weak = self.me.clone();
        let handle = tokio::runtime::Handle::current();
        crate::set_fatal_handler(move |error| {
            if let Some(c) = weak.upgrade() {
                let _guard = handle.enter();
                c.die_quietly(error);
            }
        });

        // the signals that run the Java shutdown hook trigger a clean shutdown
        let me = Arc::clone(self);
        tokio::spawn(async move {
            let signal = shutdown_signal().await;
            out::info(&format!("Received {signal}"));
            me.shutdown().await;
        });

        if let Err(ServerError::Fatal(e)) = self.server.load_client_settings_from_server().await {
            self.set_fast_shutdown();
            self.die_with_error(&e);
            return self.wait_for_exit().await;
        }

        stats::set_program_status("Initializing cache handler...");
        let env = {
            let weak = self.me.clone();
            let server = Arc::clone(&self.server);
            let handle = tokio::runtime::Handle::current();
            SettingsEnv {
                is_shutting_down: Box::new(move || {
                    weak.upgrade().is_none_or(|c| c.is_shutting_down())
                }),
                // only called from blocking threads, so blocking on the runtime is fine
                get_blacklist: Box::new(move |delta| handle.block_on(server.get_blacklist(delta))),
                set_cache_stats: Box::new(|count, size| {
                    stats::set_cache_count(count);
                    stats::set_cache_size(size);
                }),
            }
        };
        let cache =
            match tokio::task::spawn_blocking(move || CacheHandler::new(Arc::new(env))).await {
                Ok(Ok(c)) => Arc::new(c),
                Ok(Err(CacheError::ShuttingDown)) => return self.wait_for_exit().await,
                Ok(Err(CacheError::Fatal {
                    message,
                    fast_shutdown,
                })) => {
                    if fast_shutdown {
                        self.set_fast_shutdown();
                    }
                    self.die_with_error(&message);
                    return self.wait_for_exit().await;
                }
                Err(e) => {
                    self.set_fast_shutdown();
                    self.die_with_error(&e.to_string());
                    return self.wait_for_exit().await;
                }
            };
        let _ = self.cache.set(Arc::clone(&cache));
        CachePruner::spawn(Arc::clone(&cache));

        if self.is_shutting_down() {
            return self.wait_for_exit().await;
        }

        stats::set_program_status("Starting HTTP server...");
        if !self.start_http_server().await {
            self.set_fast_shutdown();
            self.die_with_error("Failed to initialize HTTPServer");
            return self.wait_for_exit().await;
        }

        stats::set_program_status("Sending startup notification...");
        out::info("Notifying the server that we have finished starting up the client...");

        match self.server.notify_start().await {
            Ok(true) => {}
            Ok(false) => {
                // the HTTP server keeps running so connectivity problems can be diagnosed
                self.set_fast_shutdown();
                out::info("Startup notification failed.");
                return self.wait_for_exit().await;
            }
            Err(ServerError::Fatal(e)) => {
                self.set_fast_shutdown();
                self.die_with_error(&e);
                return self.wait_for_exit().await;
            }
        }

        if let Some(h) = self.http_server() {
            h.allow_normal_connections();
        }
        self.report_shutdown.store(true, Ordering::SeqCst);

        if settings::is_warn_new_client() {
            let warning = "A new client version is available. Please download it from http://hentaiathome.net/ at your convenience.";
            out::warning(warning);
            if let Some(gui) = settings::active_gui() {
                gui.notify_warning("New Version Available", warning);
            }
        }

        if cache.cache_count() < 1 {
            out::info(
                "IMPORTANT: Your cache does not yet contain any files. You will not see any traffic for some time.",
            );
            out::info(
                "For a brand new client, it can take several days to a few weeks before your client has any notable traffic.",
            );
        }

        // check if we're in an active schedule
        self.server.refresh_server_settings().await;

        stats::reset_bytes_sent_history();
        stats::program_started();

        let c = Arc::clone(&cache);
        let _ = tokio::task::spawn_blocking(move || c.process_blacklist(259_200)).await;

        self.suspended_until.store(0, Ordering::SeqCst);
        self.thread_skip_counter.store(1, Ordering::SeqCst);

        out::info("Startup completed successfully. Starting normal operation");
        self.main_loop().await;
        self.wait_for_exit().await
    }

    async fn start_http_server(&self) -> bool {
        let http = Arc::new(HttpServer::new(self.arc()));
        *self.http.lock().unwrap() = Some(Arc::clone(&http));
        http.start_connection_listener(settings::client_port())
            .await
    }

    /// The shutdown path ends the process; until then, just wait.
    async fn wait_for_exit(&self) {
        std::future::pending::<()>().await
    }

    async fn main_loop(&self) {
        let mut last_thread_time: u64 = 0;

        while !self.is_shutting_down() {
            let sleeptime = 10_000u64
                .saturating_sub(last_thread_time)
                .clamp(1000, 10_000);
            out::debug(&format!(
                "Main thread sleeping with lastThreadTime={last_thread_time} sleeptime={sleeptime}"
            ));
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(sleeptime)) => {}
                _ = self.wake.notified() => out::debug("Main thread sleep was interrupted"),
            }

            let start = Instant::now();

            if !self.is_shutting_down()
                && self.suspended_until.load(Ordering::SeqCst) < now_millis()
            {
                stats::set_program_status("Running");
                if self.suspended_until.load(Ordering::SeqCst) > 0 {
                    self.resume_master_thread().await;
                }
                if !self.cycle().await {
                    return;
                }
                self.thread_skip_counter.fetch_add(1, Ordering::SeqCst);
            } else {
                out::debug(&format!(
                    "Main thread is inactive (suspendedUntil={} shutdown={})",
                    self.suspended_until.load(Ordering::SeqCst),
                    self.is_shutting_down()
                ));
            }

            last_thread_time = start.elapsed().as_millis() as u64;
        }
    }

    /// One pass of the regular tasks. Returns `false` if the client must stop.
    async fn cycle(&self) -> bool {
        let counter = self.thread_skip_counter.load(Ordering::SeqCst);
        let Some(mut http) = self.http_server() else {
            return false;
        };

        if self.cert_refresh.load(Ordering::SeqCst) {
            out::info("Doing internal restart of HTTP server to refresh certs");
            if !self.server.notify_suspend().await {
                out::warning("Failed to contact server to suspend client traffic; will retry");
            } else {
                tokio::time::sleep(Duration::from_secs(5)).await;
                self.http_server_shutdown(&http).await;

                let mut waited = 0;
                loop {
                    out::info(&format!(
                        "Waiting for HTTPServer thread to fully terminate...{}",
                        if waited > 1 {
                            format!(" (waited {} seconds)", waited * 5)
                        } else {
                            String::new()
                        }
                    ));
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    waited += 1;
                    if http.is_thread_terminated() || waited >= 60 {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;

                if !self.start_http_server().await {
                    self.set_fast_shutdown();
                    self.die_with_error("Failed to reinitialize HTTPServer");
                    return false;
                }
                http = self.http_server().expect("just started");
                http.allow_normal_connections();
                self.spawn_still_alive(true);
                self.cert_refresh.store(false, Ordering::SeqCst);
                out::info("Internal HTTP server was successfully restarted");
            }
        } else if counter % 11 == 0 {
            self.spawn_still_alive(false);
        }

        if counter % 30 == 1 {
            if settings::server_time_delta().abs() > 86_400 {
                out::warning(
                    "Your system time seems to be off by more than 24 hours. You should shut down the client and correct your system time to ensure correct operation.",
                );
            }
            if http.is_cert_expired() {
                self.die_with_error("Either the system clock is significantly wrong, or something has gone wrong with certificate renewal. Check your system clock and internet connection, then restart the client manually.");
                return false;
            }
        }

        if counter % 6 == 2 {
            http.prune_flood_control_table();
        }
        if counter % 1440 == 1439 {
            settings::clear_rpc_server_failure();
        }

        let cache = Arc::clone(self.cache());
        let blacklist = counter % 2160 == 2159;
        let _ = tokio::task::spawn_blocking(move || {
            if blacklist {
                cache.process_blacklist(43_200);
            }
            cache.cycle_lru_cache_table();
        })
        .await;

        http.nuke_old_connections();
        stats::shift_bytes_sent_history();
        true
    }

    fn spawn_still_alive(&self, resume: bool) {
        let me = self.arc();
        tokio::spawn(async move {
            if let Err(ServerError::Fatal(e)) = me.server.still_alive(resume).await {
                me.die_with_error(&e);
            }
        });
    }

    /// Stops accepting connections and waits up to 25 seconds for open ones to finish.
    async fn http_server_shutdown(&self, http: &HttpServer<Client>) {
        tokio::time::sleep(Duration::from_secs(5)).await;
        http.stop_connection_listener();

        let max_wait = 25;
        let mut cycles = 0;
        loop {
            cycles += 1;
            if cycles >= max_wait || http.session_count() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            if cycles % 5 == 0 {
                out::info(&format!(
                    "Waiting for {} request(s) to finish; will wait for another {} seconds",
                    http.session_count(),
                    max_wait - cycles
                ));
            }
        }
    }

    /// Port of `shutdown`: tells the server, lets requests finish, saves the cache
    /// state and exits the process.
    pub async fn shutdown(&self) {
        out::flush_logs();

        if !self.shutdown.swap(true, Ordering::SeqCst) {
            out::info("Shutting down...");
            self.wake.notify_waiters();

            if self.report_shutdown.load(Ordering::SeqCst) {
                self.server.notify_shutdown().await;
                if !self.fast_shutdown.load(Ordering::SeqCst)
                    && let Some(h) = self.http_server()
                {
                    out::info("Shutdown in progress - please wait up to 30 seconds");
                    self.http_server_shutdown(&h).await;
                }
            }

            let sd = [
                "I don't hate you",
                "Whyyyyyyyy...",
                "No hard feelings",
                "Your business is appreciated",
                "Good-night",
            ];
            out::info(sd[(crate::download::random_u64() % sd.len() as u64) as usize]);

            if let Some(c) = self.cache.get() {
                let c = Arc::clone(c);
                let _ = tokio::task::spawn_blocking(move || c.terminate_cache()).await;
            }

            let error = self.shutdown_error.lock().unwrap().clone();
            if let (Some(error), Some(gui)) = (error, settings::active_gui()) {
                let _ = tokio::task::spawn_blocking(move || gui.notify_error(&error)).await;
            }

            out::disable_logging();
            out::flush_logs();
            std::process::exit(0);
        }
    }

    pub fn set_cert_refresh(&self) {
        self.cert_refresh.store(true, Ordering::SeqCst);
    }

    /// `ClientAPI.clientSuspend`: pauses the main loop for up to a day.
    pub async fn suspend_master_thread(&self, suspend_secs: i64) -> bool {
        if suspend_secs > 0
            && suspend_secs <= 86_400
            && self.suspended_until.load(Ordering::SeqCst) < now_millis()
        {
            stats::program_suspended();
            self.suspended_until
                .store(now_millis() + suspend_secs * 1000, Ordering::SeqCst);
            out::debug(&format!(
                "Master thread suppressed for {suspend_secs} seconds."
            ));
            self.server.notify_suspend().await
        } else {
            false
        }
    }

    /// `ClientAPI.clientResume`.
    pub async fn resume_master_thread(&self) -> bool {
        self.suspended_until.store(0, Ordering::SeqCst);
        self.thread_skip_counter.store(0, Ordering::SeqCst);
        stats::program_resumed();
        self.server.notify_resume().await
    }

    pub fn start_downloader(&self) {
        if !self.downloader_running.swap(true, Ordering::SeqCst) {
            let me = self.arc();
            tokio::spawn(async move {
                GalleryDownloader::new(Arc::clone(&me)).run().await;
                me.downloader_running.store(false, Ordering::SeqCst);
            });
        }
    }
}

impl HttpHost for Client {
    fn cache_file_path(&self, hv: &HVFile) -> PathBuf {
        self.cache().local_path(hv)
    }
    fn mark_recently_accessed(&self, hv: &HVFile) -> bool {
        self.cache().mark_recently_accessed(hv)
    }
    fn is_file_verification_on_cooldown(&self) -> bool {
        self.cache().is_file_verification_on_cooldown()
    }
    fn delete_file_from_cache(&self, hv: &HVFile) {
        self.cache().delete_file_from_cache(hv)
    }
    fn import_file_to_cache(&self, temp: &Path, hv: &HVFile) -> bool {
        self.cache().import_file_to_cache(temp, hv)
    }
    async fn static_range_fetch_urls(
        &self,
        fileindex: &str,
        xres: &str,
        fileid: &str,
    ) -> Option<Vec<String>> {
        self.server
            .get_static_range_fetch_urls(fileindex, xres, fileid)
            .await
    }
    fn notify_overload(&self) {
        let server = Arc::clone(&self.server);
        tokio::spawn(async move { server.notify_overload().await });
    }
    async fn refresh_settings(&self) -> bool {
        self.server.refresh_server_settings().await
    }
    fn start_downloader(&self) {
        Client::start_downloader(self)
    }
    fn set_cert_refresh(&self) {
        Client::set_cert_refresh(self)
    }
    fn certificate_url(&self) -> String {
        self.server.connection_url(ACT_GET_CERTIFICATE, "")
    }
}

impl GalleryHost for Client {
    fn is_shutting_down(&self) -> bool {
        Client::is_shutting_down(self)
    }
    fn is_suspended(&self) -> bool {
        Client::is_suspended(self)
    }
    fn meta_url(&self, add: &str) -> String {
        format!(
            "{CLIENT_RPC_PROTOCOL}{}/16/dl?{}",
            settings::rpc_server_host(),
            url_query_string(
                "fetchqueue",
                add,
                settings::client_id(),
                settings::server_time(),
                &settings::client_key()
            )
        )
    }
    async fn downloader_fetch_url(
        &self,
        gid: i32,
        page: i32,
        fileindex: i32,
        xres: &str,
        fileretry: i32,
    ) -> Option<String> {
        self.server
            .get_downloader_fetch_url(gid, page, fileindex, xres, fileretry)
            .await
    }
    async fn report_downloader_failures(&self, failures: Vec<String>) {
        self.server.report_downloader_failures(&failures).await
    }
}
