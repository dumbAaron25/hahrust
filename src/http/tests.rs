use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use super::*;
use crate::tools::sha1_hex;

const KEY: &str = "abcdefghij0123456789";
const CID: i32 = 4242;

struct MockHost {
    dir: PathBuf,
    sources: Option<Vec<String>>,
    imported: Mutex<Vec<String>>,
    deleted: Mutex<Vec<String>>,
    commands: Mutex<Vec<&'static str>>,
}

impl HttpHost for MockHost {
    fn cache_file_path(&self, hv: &HVFile) -> PathBuf {
        self.dir.join(hv.fileid())
    }
    fn mark_recently_accessed(&self, _: &HVFile) -> bool {
        true
    }
    fn is_file_verification_on_cooldown(&self) -> bool {
        false
    }
    fn delete_file_from_cache(&self, hv: &HVFile) {
        self.deleted.lock().unwrap().push(hv.fileid());
    }
    fn import_file_to_cache(&self, temp: &Path, hv: &HVFile) -> bool {
        std::fs::rename(temp, self.cache_file_path(hv)).unwrap();
        self.imported.lock().unwrap().push(hv.fileid());
        true
    }
    async fn static_range_fetch_urls(&self, _: &str, _: &str, _: &str) -> Option<Vec<String>> {
        self.sources.clone()
    }
    fn notify_overload(&self) {
        self.commands.lock().unwrap().push("overload");
    }
    async fn refresh_settings(&self) -> bool {
        self.commands.lock().unwrap().push("refresh_settings");
        true
    }
    fn start_downloader(&self) {
        self.commands.lock().unwrap().push("start_downloader");
    }
    fn set_cert_refresh(&self) {
        self.commands.lock().unwrap().push("refresh_certs");
    }
    fn certificate_url(&self) -> String {
        String::new()
    }
}

fn fileid_for(data: &[u8]) -> String {
    let hash = crate::tools::binary_to_hex(&<sha1::Sha1 as sha1::Digest>::digest(data));
    format!("{hash}-{}-10-10-jpg", data.len())
}

fn keystamp(fileid: &str) -> String {
    let t = settings::server_time();
    let h = sha1_hex(&format!("{t}-{fileid}-{KEY}-hotlinkthis"));
    format!("{t}-{}", &h[..10])
}

async fn start(host: Arc<MockHost>) -> (HttpServer<MockHost>, String) {
    let p12 = tls::test_pkcs12(KEY, (2099, 1, 1));
    let cert = tls::load_pkcs12_bytes(&p12, KEY).unwrap();
    let server = HttpServer::new(host);
    assert!(server.start_with_config(0, cert.config).await);
    server.allow_normal_connections();
    let port = server.local_addr().unwrap().port();
    (server, format!("https://127.0.0.1:{port}"))
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .tls_danger_accept_invalid_certs(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::await_holding_lock)] // settings are global; tests take turns
async fn serves_requests_over_tls() {
    let _g = settings::test_lock();
    settings::set_client_login_for_test(CID, KEY);
    settings::update_setting("disable_ip_origin_check", "true");
    settings::update_setting("disable_bwm", "true");

    let dir = tempfile::tempdir().unwrap();
    let tmp = tempfile::tempdir().unwrap();
    settings::update_setting("temp_dir", tmp.path().to_str().unwrap());
    crate::settings::initialize_directories().ok();

    // upstream for the proxied file
    let proxied = b"proxied image bytes".repeat(500);
    let proxied_id = fileid_for(&proxied);
    let mut resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
        proxied.len()
    )
    .into_bytes();
    resp.extend_from_slice(&proxied);
    let (upstream, upstream_join) = crate::test_util::serve_once(resp);

    let host = Arc::new(MockHost {
        dir: dir.path().to_path_buf(),
        sources: Some(vec![upstream]),
        imported: Mutex::new(vec![]),
        deleted: Mutex::new(vec![]),
        commands: Mutex::new(vec![]),
    });
    let (server, base) = start(Arc::clone(&host)).await;
    let c = client();

    let r = c.get(format!("{base}/robots.txt")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(
        r.headers()["content-type"],
        "text/plain; charset=ISO-8859-1"
    );
    assert_eq!(r.text().await.unwrap(), "User-agent: *\nDisallow: /");

    let r = c.get(format!("{base}/favicon.ico")).send().await.unwrap();
    assert_eq!(r.status(), 301);
    assert_eq!(r.headers()["location"], "https://e-hentai.org/favicon.ico");

    // as in Java, only GET and HEAD lines count as a request at all
    let r = c.post(format!("{base}/robots.txt")).send().await.unwrap();
    assert_eq!(r.status(), 400);

    // a cached file, checked inline
    let data = b"cached file contents".repeat(1000);
    let fileid = fileid_for(&data);
    std::fs::write(dir.path().join(&fileid), &data).unwrap();
    let url = format!(
        "{base}/h/{fileid}/keystamp={};fileindex=1;xres=org/x.jpg",
        keystamp(&fileid)
    );
    let r = c.get(&url).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["content-type"], "image/jpeg");
    assert_eq!(r.bytes().await.unwrap().as_ref(), data.as_slice());

    let r = c.head(&url).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["content-length"], data.len().to_string());

    let bad = format!("{base}/h/{fileid}/keystamp=1-abc;fileindex=1;xres=org/x.jpg");
    assert_eq!(c.get(&bad).send().await.unwrap().status(), 403);

    // not cached: proxied from upstream, then imported
    let url = format!(
        "{base}/h/{proxied_id}/keystamp={};fileindex=1;xres=org/x.jpg",
        keystamp(&proxied_id)
    );
    let r = c.get(&url).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.bytes().await.unwrap().as_ref(), proxied.as_slice());
    let req = upstream_join.join().unwrap().to_lowercase();
    assert!(
        req.contains(&format!(
            "hath-request: {CID}-{}",
            sha1_hex(&format!("{KEY}{proxied_id}"))
        )),
        "{req}"
    );
    for _ in 0..50 {
        if !host.imported.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(*host.imported.lock().unwrap(), vec![proxied_id.clone()]);
    assert_eq!(
        std::fs::read(dir.path().join(&proxied_id)).unwrap(),
        proxied
    );

    // speed test
    let t = settings::server_time();
    let key = sha1_hex(&format!("hentai@home-speedtest-5000-{t}-{CID}-{KEY}"));
    let r = c
        .get(format!("{base}/t/5000/{t}/{key}/1"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.bytes().await.unwrap().len(), 5000);
    let r = c
        .get(format!("{base}/t/5000/{t}/wrong/1"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);

    // server commands
    for cmd in ["still_alive", "refresh_certs", "nonsense"] {
        let key = sha1_hex(&format!("hentai@home-servercmd-{cmd}--{CID}-{t}-{KEY}"));
        let r = c
            .get(format!("{base}/servercmd/{cmd}//{t}/{key}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        let body = r.text().await.unwrap();
        match cmd {
            "still_alive" => assert_eq!(body, "I feel FANTASTIC and I'm still alive"),
            "refresh_certs" => assert_eq!(body, ""),
            _ => assert_eq!(body, "INVALID_COMMAND"),
        }
    }
    assert_eq!(*host.commands.lock().unwrap(), vec!["refresh_certs"]);
    let r = c
        .get(format!("{base}/servercmd/still_alive//{t}/badkey"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);

    assert!(host.deleted.lock().unwrap().is_empty());
    server.stop_connection_listener();
    for _ in 0..50 {
        if server.is_thread_terminated() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(server.is_thread_terminated());
}

#[test]
fn local_networks_and_flood_control() {
    for a in [
        "127.0.0.1",
        "10.1.2.3",
        "192.168.0.1",
        "172.16.0.1",
        "172.31.9.9",
        "::1",
        "fd00::1",
        "169.254.1.1",
    ] {
        assert!(is_local_network(a), "{a}");
    }
    for a in ["8.8.8.8", "172.32.0.1", "172.15.0.1", "2001:db8::1"] {
        assert!(!is_local_network(a), "{a}");
    }

    let mut e = FloodControlEntry {
        connect_count: 0,
        last_connect: 0,
        blocktime: 0,
    };
    let now = 1_000_000;
    for _ in 0..10 {
        assert!(e.hit(now));
    }
    assert!(!e.hit(now));
    assert!(e.is_blocked(now + 59_000) && !e.is_blocked(now + 61_000));
    assert!(e.is_stale(now + 61_000));
}
