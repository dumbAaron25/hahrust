use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tracing::{debug, info, warn};

use super::*;

const BANNER: &str = "************************************************************************************************************************************";
const OVERLOAD_INTERVAL: Duration = Duration::from_secs(30);

/// 需要终止客户端的错误，对应 Java 里的 `dieWithError(...)`。
/// 由调用方（客户端主循环）决定如何关闭。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerError {
    Fatal(String),
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ServerError::Fatal(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for ServerError {}

fn fatal<T>(msg: impl Into<String>) -> Result<T, ServerError> {
    Err(ServerError::Fatal(msg.into()))
}

fn banner(lines: &[&str]) {
    info!("");
    info!("{BANNER}");
    for l in lines {
        info!("{l}");
    }
    info!("{BANNER}");
    info!("");
}

/// 与 RPC 服务器的全部通信，对应 Java 的 `ServerHandler`（含 `CakeSphere` 心跳）。
pub struct ServerHandler<C, T> {
    ctx: Arc<C>,
    transport: T,
    login_validated: AtomicBool,
    last_overload_notification: Mutex<Option<Instant>>,
}

impl<C: ServerContext, T: Transport> ServerHandler<C, T> {
    pub fn new(ctx: Arc<C>, transport: T) -> Self {
        Self {
            ctx,
            transport,
            login_validated: AtomicBool::new(false),
            last_overload_notification: Mutex::new(None),
        }
    }

    pub fn context(&self) -> &Arc<C> {
        &self.ctx
    }

    pub fn is_login_validated(&self) -> bool {
        self.login_validated.load(Ordering::SeqCst)
    }

    /// 构造带签名的 RPC URL。
    pub fn connection_url(&self, act: &str, add: &str) -> String {
        server_connection_url(&*self.ctx, act, add)
    }

    async fn fetch_url(&self, url: &str) -> ServerResponse {
        let body = self.transport.get_string(url).await;
        ServerResponse::parse(body.as_deref(), &url_host(url), &self.ctx.client_key())
    }

    /// 发送请求。`retry_on_expired` 对应 Java 中按 act 名调用的重载：
    /// 收到 `KEY_EXPIRED` 时先刷新服务器时间再重试一次。
    async fn request(&self, act: &str, add: &str, retry_on_expired: bool) -> ServerResponse {
        let sr = self.fetch_url(&self.connection_url(act, add)).await;

        if retry_on_expired
            && sr.status() == ResponseStatus::Fail
            && sr.fail_code() == "KEY_EXPIRED"
        {
            warn!(
                "Server reported expired key; attempting to refresh time from server and retrying"
            );
            self.server_stat(false).await;
            return self.fetch_url(&self.connection_url(act, add)).await;
        }

        sr
    }

    fn mark_failure_if_null(&self, sr: &ServerResponse) {
        if sr.status() == ResponseStatus::Null {
            self.ctx.mark_rpc_server_failure(sr.fail_host());
        }
    }

    async fn simple_notification(&self, act: &str, human_readable: &str) -> bool {
        let sr = self.request(act, "", true).await;
        self.mark_failure_if_null(&sr);

        if sr.is_ok() {
            debug!("{human_readable} notification successful.");
            true
        } else {
            warn!("{human_readable} notification failed.");
            false
        }
    }

    pub async fn notify_suspend(&self) -> bool {
        self.simple_notification(ACT_CLIENT_SUSPEND, "Suspend")
            .await
    }

    pub async fn notify_resume(&self) -> bool {
        self.simple_notification(ACT_CLIENT_RESUME, "Resume").await
    }

    pub async fn notify_shutdown(&self) -> bool {
        self.simple_notification(ACT_CLIENT_STOP, "Shutdown").await
    }

    /// 30 秒内最多发送一次过载通知。
    pub async fn notify_overload(&self) -> bool {
        {
            let mut last = self.last_overload_notification.lock().unwrap();
            let now = Instant::now();
            if last.is_some_and(|t| now.duration_since(t) <= OVERLOAD_INTERVAL) {
                return false;
            }
            *last = Some(now);
        }
        self.simple_notification(ACT_OVERLOAD, "Overload").await
    }

    /// 启动通知。返回 `Ok(false)` 表示失败但客户端可继续运行（例如连通性测试失败），
    /// `Err` 表示必须终止。
    pub async fn notify_start(&self) -> Result<bool, ServerError> {
        let sr = self.request(ACT_CLIENT_START, "", true).await;
        self.mark_failure_if_null(&sr);

        if sr.is_ok() {
            info!(
                "Start notification successful. There may be a short wait before the server registers this client on the network."
            );
            self.ctx.server_contact();
            return Ok(true);
        }

        let failcode = sr.fail_code();
        warn!("Startup Failure: {failcode}");
        debug!("{sr}");

        if failcode.starts_with("FAIL_CONNECT_TEST") {
            let port = format!(
                "If you are behind a NAT and/or firewall, check that port {} is open and forwarded to this computer.",
                self.ctx.client_port()
            );
            let host = format!(
                "You may also want to check that {} matches your public IPv4 address.",
                self.ctx.client_host().replace("::ffff:", "")
            );
            banner(&[
                "The client has failed the external connectivity test.",
                "The server could not connect to the client, which usually means it is not publicly reachable from the internet.",
                &port,
                "If you need assistance with forwarding a port to this client, locate a guide for your particular router at https://portforward.com/",
                &host,
                "Your outgoing and incoming IP address must be the same; the address above is your current outgoing IP as seen by the server.",
                "If your setup is using a non-transparent proxy, you may be able to fix this by starting the client with --disable-ip-origin-check",
                "This is mostly applicable if you are seeing 'Rejecting connection request during startup' errors referencing a local network IP.",
                "The client will remain running so you can diagnose firewall and port forwarding issues.",
                "Use Program -> Exit in windowed mode or hit Ctrl+C in console mode to exit the program.",
            ]);
        } else if failcode.starts_with("FAIL_OTHER_CLIENT_CONNECTED") {
            banner(&[
                "The server detected that another client was already connected from this computer or local network.",
                "You can only have one client running per public IPv4 address.",
                "The program will now terminate.",
            ]);
            return fatal("FAIL_OTHER_CLIENT_CONNECTED");
        } else if failcode.starts_with("FAIL_CID_IN_USE") {
            banner(&[
                "The server detected that another client is already using this Client ID.",
                "If the client was not shut down properly and your IP changed, you may have to wait up to 24 hours for the old session to time out.",
                "If you want to run more than one client, you have to apply for additional Client IDs.",
                "The program will now terminate.",
            ]);
            return fatal("FAIL_CID_IN_USE");
        }

        Ok(false)
    }

    /// 取黑名单，对应 `getBlacklist(deltatime)`。
    pub async fn get_blacklist(&self, deltatime: i64) -> Option<Vec<String>> {
        let sr = self
            .request(ACT_GET_BLACKLIST, &deltatime.to_string(), false)
            .await;
        self.mark_failure_if_null(&sr);
        sr.is_ok().then(|| sr.text().unwrap_or_default().to_vec())
    }

    /// 心跳（still_alive），对应 `CakeSphere.run()`。
    /// 只有服务器回报 `TERM_BAD_NETWORK` 时返回 `Err`。
    pub async fn still_alive(&self, resume: bool) -> Result<(), ServerError> {
        let sr = self
            .request(ACT_STILL_ALIVE, if resume { "resume" } else { "" }, false)
            .await;

        match sr.status() {
            ResponseStatus::Ok => {
                debug!("Successfully performed a stillAlive test for the server.");
                self.ctx.server_contact();
            }
            ResponseStatus::Null => {
                self.ctx.mark_rpc_server_failure(sr.fail_host());
                warn!(
                    "Failed to connect to the server for the stillAlive test. This is probably a temporary connection problem."
                );
            }
            ResponseStatus::Fail if sr.fail_code().starts_with("TERM_BAD_NETWORK") => {
                return fatal(
                    "Client is shutting down since the network is misconfigured; correct firewall/forwarding settings then restart the client.",
                );
            }
            ResponseStatus::Fail => {
                warn!(
                    "Failed stillAlive test: ({}) - will retry later",
                    sr.fail_code()
                );
            }
        }
        Ok(())
    }

    /// 在后台任务里执行心跳，对应 `stillAliveTest(resume)` 新开线程的做法。
    pub fn spawn_still_alive(
        self: &Arc<Self>,
        resume: bool,
    ) -> tokio::task::JoinHandle<Result<(), ServerError>>
    where
        C: 'static,
        T: 'static,
    {
        let this = Arc::clone(self);
        tokio::spawn(async move { this.still_alive(resume).await })
    }

    /// 启动时登录并加载服务器下发的设置，对应 `loadClientSettingsFromServer()`。
    ///
    /// 只能在客户端启动前调用：它会在服务器端重置客户端状态。
    pub async fn load_client_settings_from_server(&self) -> Result<(), ServerError> {
        self.ctx
            .set_program_status("Loading settings from server...");
        info!(
            "Connecting to the Hentai@Home Server to register client with ID {}...",
            self.ctx.client_id()
        );

        let mut failed_initial = false;

        while !self.is_login_validated() {
            if !self.refresh_server_stat().await {
                if failed_initial {
                    return fatal("Failed to get initial stats from server.");
                }
                failed_initial = true;
                warn!("\nAuthentication failed; please re-enter your Client ID and Key");
                self.ctx
                    .prompt_for_id_and_key()
                    .map_err(ServerError::Fatal)?;
                continue;
            }

            info!("Reading Hentai@Home client settings from server...");
            let sr = self.request(ACT_CLIENT_LOGIN, "", true).await;

            if sr.is_ok() {
                self.login_validated.store(true, Ordering::SeqCst);
                info!("Applying settings...");
                self.ctx
                    .parse_and_update_settings(sr.text().unwrap_or_default());
                info!("Finished applying settings");
            } else if sr.status() == ResponseStatus::Null {
                return fatal("Failed to get a login response from server.");
            } else if sr.fail_code().starts_with("FAIL_STARTUP_LOOP") {
                banner(&[
                    "The server detected that the client is stuck in a startup loop, and has blocked it for 15 minutes.",
                    "Fix whatever is preventing the client from starting, and try again in a bit.",
                    "The program will now terminate.",
                ]);
                return fatal(
                    "The client has failed too many recent startup attempts; wait 15 minutes and try again.",
                );
            } else if sr.fail_code().starts_with("FAIL_UNSUPPORTED_LOCATION") {
                let detail = sr.response_string();
                banner(&[
                    "The server detected that the client is located in a country that H@H does not support.",
                    &detail,
                    "The program will now terminate.",
                ]);
                return fatal(
                    "The client appears to be located in a country that H@H does not support.",
                );
            } else {
                warn!(
                    "\nAuthentication failed; please re-enter your Client ID and Key (Code: {})",
                    sr.fail_code()
                );
                self.ctx
                    .prompt_for_id_and_key()
                    .map_err(ServerError::Fatal)?;
            }
        }

        Ok(())
    }

    /// 运行中刷新设置，对应 `refreshServerSettings()`。
    pub async fn refresh_server_settings(&self) -> bool {
        info!("Refreshing Hentai@Home client settings from server...");
        let sr = self.request(ACT_CLIENT_SETTINGS, "", true).await;
        self.mark_failure_if_null(&sr);

        if sr.is_ok() {
            self.ctx
                .parse_and_update_settings(sr.text().unwrap_or_default());
            info!("Finished applying settings");
            true
        } else {
            warn!("Failed to refresh settings");
            false
        }
    }

    /// 获取服务器时间与最低客户端版本等，对应 `refreshServerStat()`。
    pub async fn refresh_server_stat(&self) -> bool {
        self.server_stat(true).await
    }

    // KEY_EXPIRED 重试路径里调用时不再重试，避免无限递归
    async fn server_stat(&self, retry_on_expired: bool) -> bool {
        self.ctx
            .set_program_status("Getting initial stats from server...");
        let sr = if retry_on_expired {
            Box::pin(self.request(ACT_SERVER_STAT, "", true)).await
        } else {
            self.fetch_url(&self.connection_url(ACT_SERVER_STAT, ""))
                .await
        };
        self.mark_failure_if_null(&sr);

        if sr.is_ok() {
            self.ctx
                .parse_and_update_settings(sr.text().unwrap_or_default());
            true
        } else {
            false
        }
    }

    /// 静态区段文件的下载地址，对应 `getStaticRangeFetchURL`。
    pub async fn get_static_range_fetch_urls(
        &self,
        fileindex: &str,
        xres: &str,
        fileid: &str,
    ) -> Option<Vec<String>> {
        let sr = self
            .request(
                ACT_STATIC_RANGE_FETCH,
                &format!("{fileindex};{xres};{fileid}"),
                false,
            )
            .await;
        self.mark_failure_if_null(&sr);

        if let Some(lines) = sr.text().filter(|_| sr.is_ok()) {
            let urls: Vec<String> = lines.iter().filter(|s| !s.is_empty()).cloned().collect();
            if !urls.is_empty() && urls.iter().all(|u| is_http_url(u)) {
                return Some(urls);
            }
        }

        info!("Failed to request static range download link for {fileid}.");
        None
    }

    /// 图库下载器的文件地址，对应 `getDownloaderFetchURL`。
    pub async fn get_downloader_fetch_url(
        &self,
        gid: i32,
        page: i32,
        fileindex: i32,
        xres: &str,
        fileretry: i32,
    ) -> Option<String> {
        let add = format!("{gid};{page};{fileindex};{xres};{fileretry}");
        let sr = self.request(ACT_DOWNLOADER_FETCH, &add, false).await;
        self.mark_failure_if_null(&sr);

        if let Some(url) = sr.text().filter(|_| sr.is_ok()).and_then(|t| t.first())
            && is_http_url(url)
        {
            return Some(url.clone());
        }

        info!("Failed to request gallery file url for fileindex={fileindex}.");
        None
    }

    /// 汇报下载失败，对应 `reportDownloaderFailures`。超过 50 条时不汇报。
    pub async fn report_downloader_failures(&self, failures: &[String]) {
        let count = failures.len();
        if !(1..=50).contains(&count) {
            return;
        }

        let sr = self
            .request(ACT_DOWNLOADER_FAILREPORT, &failures.join(";"), false)
            .await;
        self.mark_failure_if_null(&sr);
        debug!(
            "Reported {count} download failures with response {}",
            if sr.is_ok() { "OK" } else { "FAIL" }
        );
    }
}

fn is_http_url(s: &str) -> bool {
    let rest = s
        .strip_prefix("http://")
        .or_else(|| s.strip_prefix("https://"));
    rest.is_some_and(|r| !r.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::response::signed_body;
    use std::collections::VecDeque;

    const KEY: &str = "abcdefghij0123456789";

    #[derive(Default)]
    struct MockCtx {
        settings: Mutex<Vec<String>>,
        failures: Mutex<Vec<String>>,
        prompts: Mutex<u32>,
        contacts: Mutex<u32>,
    }

    impl ServerContext for MockCtx {
        fn client_id(&self) -> i32 {
            4242
        }
        fn client_key(&self) -> String {
            KEY.into()
        }
        fn server_time(&self) -> i64 {
            1_700_000_000
        }
        fn rpc_server_host(&self) -> String {
            "RPC.test:8080".into()
        }
        fn rpc_path(&self) -> String {
            "15/rpc?".into()
        }
        fn mark_rpc_server_failure(&self, h: &str) {
            self.failures.lock().unwrap().push(h.into());
        }
        fn parse_and_update_settings(&self, l: &[String]) -> bool {
            self.settings.lock().unwrap().extend_from_slice(l);
            true
        }
        fn client_host(&self) -> String {
            "::ffff:1.2.3.4".into()
        }
        fn client_port(&self) -> u16 {
            443
        }
        fn prompt_for_id_and_key(&self) -> Result<(), String> {
            *self.prompts.lock().unwrap() += 1;
            Ok(())
        }
        fn server_contact(&self) {
            *self.contacts.lock().unwrap() += 1;
        }
    }

    /// 按顺序返回预设响应，并记录请求过的 URL。
    #[derive(Default)]
    struct MockTransport {
        replies: Mutex<VecDeque<Option<String>>>,
        urls: Mutex<Vec<String>>,
    }

    impl MockTransport {
        fn with(replies: Vec<Option<String>>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                urls: Mutex::default(),
            }
        }
    }

    impl Transport for MockTransport {
        async fn get_string(&self, url: &str) -> Option<String> {
            self.urls.lock().unwrap().push(url.into());
            self.replies.lock().unwrap().pop_front().flatten()
        }
    }

    fn ok(lines: &[&str]) -> Option<String> {
        Some(signed_body(1_700_000_000, KEY, lines))
    }

    fn handler(replies: Vec<Option<String>>) -> ServerHandler<MockCtx, MockTransport> {
        ServerHandler::new(Arc::new(MockCtx::default()), MockTransport::with(replies))
    }

    fn acts(h: &ServerHandler<MockCtx, MockTransport>) -> Vec<String> {
        h.transport
            .urls
            .lock()
            .unwrap()
            .iter()
            .map(|u| {
                u.split("&act=")
                    .nth(1)
                    .unwrap()
                    .split('&')
                    .next()
                    .unwrap()
                    .to_owned()
            })
            .collect()
    }

    #[test]
    fn url_is_signed() {
        let h = handler(vec![]);
        let url = h.connection_url(ACT_STILL_ALIVE, "resume");
        let key = sha1_hex(&format!(
            "hentai@home-still_alive-resume-4242-1700000000-{KEY}"
        ));
        assert_eq!(
            url,
            format!(
                "http://RPC.test:8080/15/rpc?clientbuild=181&act=still_alive&add=resume&cid=4242&acttime=1700000000&actkey={key}"
            )
        );
    }

    #[tokio::test]
    async fn login_success() {
        let h = handler(vec![
            ok(&["server_time=1"]),
            ok(&["host=1.2.3.4", "port=443"]),
        ]);
        h.load_client_settings_from_server().await.unwrap();
        assert!(h.is_login_validated());
        assert_eq!(acts(&h), [ACT_SERVER_STAT, ACT_CLIENT_LOGIN]);
        assert_eq!(
            *h.ctx.settings.lock().unwrap(),
            ["server_time=1", "host=1.2.3.4", "port=443"]
        );
    }

    #[tokio::test]
    async fn login_bad_key_prompts_then_succeeds() {
        let h = handler(vec![
            ok(&[]),
            Some("FAIL_INVALID_KEY".into()),
            ok(&[]),
            ok(&["a=b"]),
        ]);
        h.load_client_settings_from_server().await.unwrap();
        assert_eq!(*h.ctx.prompts.lock().unwrap(), 1);
        assert_eq!(acts(&h).len(), 4);
    }

    #[tokio::test]
    async fn login_stat_fails_twice_is_fatal() {
        let h = handler(vec![Some("FAIL".into()), Some("FAIL".into())]);
        let err = h.load_client_settings_from_server().await.unwrap_err();
        assert_eq!(
            err,
            ServerError::Fatal("Failed to get initial stats from server.".into())
        );
    }

    #[tokio::test]
    async fn login_no_response_is_fatal() {
        let h = handler(vec![ok(&[]), None]);
        assert!(h.load_client_settings_from_server().await.is_err());
    }

    #[tokio::test]
    async fn login_startup_loop_is_fatal() {
        let h = handler(vec![ok(&[]), Some("FAIL_STARTUP_LOOP".into())]);
        let ServerError::Fatal(m) = h.load_client_settings_from_server().await.unwrap_err();
        assert!(m.contains("15 minutes"));
    }

    #[tokio::test]
    async fn key_expired_refreshes_time_and_retries() {
        let h = handler(vec![
            Some("KEY_EXPIRED".into()),
            ok(&["server_time=2"]),
            ok(&[]),
        ]);
        assert!(h.notify_start().await.unwrap());
        assert_eq!(
            acts(&h),
            [ACT_CLIENT_START, ACT_SERVER_STAT, ACT_CLIENT_START]
        );
        assert_eq!(*h.ctx.contacts.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn start_connect_test_failure_keeps_running() {
        let h = handler(vec![Some("FAIL_CONNECT_TEST".into())]);
        assert_eq!(h.notify_start().await, Ok(false));
    }

    #[tokio::test]
    async fn start_cid_in_use_is_fatal() {
        let h = handler(vec![Some("FAIL_CID_IN_USE".into())]);
        assert_eq!(
            h.notify_start().await,
            Err(ServerError::Fatal("FAIL_CID_IN_USE".into()))
        );
    }

    #[tokio::test]
    async fn null_response_marks_rpc_failure_with_host() {
        let h = handler(vec![None]);
        assert!(!h.notify_suspend().await);
        assert_eq!(*h.ctx.failures.lock().unwrap(), ["rpc.test"]);
    }

    #[tokio::test]
    async fn still_alive_paths() {
        let h = Arc::new(handler(vec![
            ok(&[]),
            None,
            Some("SOMETHING".into()),
            Some("TERM_BAD_NETWORK".into()),
        ]));
        assert!(h.spawn_still_alive(true).await.unwrap().is_ok());
        assert_eq!(*h.ctx.contacts.lock().unwrap(), 1);
        assert!(h.still_alive(false).await.is_ok());
        assert_eq!(h.ctx.failures.lock().unwrap().len(), 1);
        assert!(h.still_alive(false).await.is_ok());
        assert!(h.still_alive(false).await.is_err());
        assert!(h.transport.urls.lock().unwrap()[0].contains("&add=resume&"));
    }

    #[tokio::test]
    async fn still_alive_does_not_retry_key_expired() {
        let h = handler(vec![Some("KEY_EXPIRED".into())]);
        assert!(h.still_alive(false).await.is_ok());
        assert_eq!(acts(&h), [ACT_STILL_ALIVE]);
    }

    #[tokio::test]
    async fn overload_is_rate_limited() {
        let h = handler(vec![ok(&[]), ok(&[])]);
        assert!(h.notify_overload().await);
        assert!(!h.notify_overload().await);
        assert_eq!(acts(&h).len(), 1);
    }

    #[tokio::test]
    async fn fetch_urls() {
        let h = handler(vec![
            ok(&["http://a/1", "", "https://b/2"]),
            ok(&["not a url"]),
            ok(&["http://c/3"]),
        ]);
        assert_eq!(
            h.get_static_range_fetch_urls("1", "org", "abcd")
                .await
                .unwrap(),
            ["http://a/1", "https://b/2"]
        );
        assert_eq!(
            h.get_static_range_fetch_urls("1", "org", "abcd").await,
            None
        );
        assert_eq!(
            h.get_downloader_fetch_url(1, 2, 3, "org", 0).await.unwrap(),
            "http://c/3"
        );
        assert!(h.transport.urls.lock().unwrap()[2].contains("&add=1;2;3;org;0&"));
    }

    #[tokio::test]
    async fn failure_report_limits() {
        let h = handler(vec![ok(&[])]);
        h.report_downloader_failures(&[]).await;
        h.report_downloader_failures(&vec!["x".to_string(); 51])
            .await;
        h.report_downloader_failures(&["a".into(), "b".into()])
            .await;
        let urls = h.transport.urls.lock().unwrap();
        assert_eq!(urls.len(), 1);
        assert!(urls[0].contains("&add=a;b&"));
    }

    #[tokio::test]
    async fn blacklist() {
        let h = handler(vec![ok(&["f1", "f2"]), Some("FAIL".into())]);
        assert_eq!(h.get_blacklist(3600).await.unwrap(), ["f1", "f2"]);
        assert_eq!(h.get_blacklist(3600).await, None);
    }
}
