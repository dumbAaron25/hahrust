//! The client's HTTPS server: port of `HTTPServer`, `HTTPSession`, `HTTPSessionKiller`,
//! `HTTPResponse`, the `HTTPResponseProcessor*` classes and `HTTPBandwidthMonitor`.
//!
//! The server talks to the rest of the client only through [`HttpHost`].

pub mod bandwidth;
pub mod response;
pub mod session;
pub mod tls;

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

pub use bandwidth::BandwidthMonitor;

use crate::cache::HVFile;
use crate::download::FileDownloader;
use crate::{out, settings, stats};

use session::SessionInfo;

/// What the HTTP server needs from the rest of the client (cache, server handler,
/// main loop).
pub trait HttpHost: Send + Sync + 'static {
    /// Where a file lives in the cache.
    fn cache_file_path(&self, hv: &HVFile) -> PathBuf;
    fn mark_recently_accessed(&self, hv: &HVFile) -> bool;
    fn is_file_verification_on_cooldown(&self) -> bool;
    fn delete_file_from_cache(&self, hv: &HVFile);
    fn import_file_to_cache(&self, temp: &Path, hv: &HVFile) -> bool;
    /// `ServerHandler.getStaticRangeFetchURL`.
    fn static_range_fetch_urls(
        &self,
        fileindex: &str,
        xres: &str,
        fileid: &str,
    ) -> impl Future<Output = Option<Vec<String>>> + Send;
    /// Tells the server we are close to the connection limit (in the background).
    fn notify_overload(&self);
    fn refresh_settings(&self) -> impl Future<Output = bool> + Send;
    fn start_downloader(&self);
    fn set_cert_refresh(&self);
    /// The signed RPC URL to fetch the certificate from.
    fn certificate_url(&self) -> String;
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Stops a client from opening more than ten connections over a (roughly) five-second
/// floating window, and blocks it for 60 seconds if it does.
struct FloodControlEntry {
    connect_count: i64,
    last_connect: i64,
    blocktime: i64,
}

impl FloodControlEntry {
    fn is_stale(&self, now: i64) -> bool {
        self.last_connect < now - 60_000
    }

    fn is_blocked(&self, now: i64) -> bool {
        self.blocktime > now
    }

    fn hit(&mut self, now: i64) -> bool {
        self.connect_count = (self.connect_count - (now - self.last_connect) / 1000).max(0) + 1;
        self.last_connect = now;
        if self.connect_count > 10 {
            self.blocktime = now + 60_000;
            false
        } else {
            true
        }
    }
}

pub(crate) struct Inner<H> {
    pub host: Arc<H>,
    pub bwm: Option<Arc<BandwidthMonitor>>,
    sessions: Mutex<HashMap<u32, Arc<SessionInfo>>>,
    conn_id: AtomicU32,
    allow_normal: AtomicBool,
    flood: Mutex<HashMap<IpAddr, FloodControlEntry>>,
    cert_expiry: AtomicI64,
    stop: watch::Sender<bool>,
    terminated: AtomicBool,
    local_addr: Mutex<Option<SocketAddr>>,
}

/// Port of `HTTPServer`.
pub struct HttpServer<H: HttpHost> {
    inner: Arc<Inner<H>>,
}

/// Private networks: localhost, 127/8, 10/8, 172.16/12, 192.168/16, 169.254/16, ::1 and
/// fc00::/7, matched on the address text as the Java regex does.
pub fn is_local_network(addr: &str) -> bool {
    if [
        "localhost",
        "127.",
        "10.",
        "192.168.",
        "169.254.",
        "::1",
        "0:0:0:0:0:0:0:1",
        "fc",
        "fd",
    ]
    .iter()
    .any(|p| addr.starts_with(p))
    {
        return true;
    }
    if let Some(rest) = addr.strip_prefix("172.")
        && let Some((second, _)) = rest.split_once('.')
        && let Ok(n) = second.parse::<u8>()
    {
        return (16..=31).contains(&n) && second.len() == 2;
    }
    false
}

struct SessionGuard<H> {
    inner: Arc<Inner<H>>,
    id: u32,
}

impl<H> Drop for SessionGuard<H> {
    fn drop(&mut self) {
        let mut s = self.inner.sessions.lock().unwrap();
        s.remove(&self.id);
        stats::set_open_connections(s.len());
    }
}

impl<H: HttpHost> HttpServer<H> {
    pub fn new(host: Arc<H>) -> Self {
        HttpServer {
            inner: Arc::new(Inner {
                host,
                bwm: (!settings::is_disable_bwm()).then(|| Arc::new(BandwidthMonitor::new())),
                sessions: Mutex::new(HashMap::new()),
                conn_id: AtomicU32::new(0),
                allow_normal: AtomicBool::new(false),
                flood: Mutex::new(HashMap::new()),
                cert_expiry: AtomicI64::new(i64::MAX),
                stop: watch::Sender::new(false),
                terminated: AtomicBool::new(false),
                local_addr: Mutex::new(None),
            }),
        }
    }

    /// Fetches the certificate, sets up TLS and starts accepting connections on `port`.
    pub async fn start_connection_listener(&self, port: u16) -> bool {
        out::info("Requesting certificate from server...");
        let cert_file = settings::data_dir().join("hathcert.p12");
        let mut dl = FileDownloader::to_file(
            &self.inner.host.certificate_url(),
            10_000,
            300_000,
            cert_file.clone(),
            false,
        );
        dl.download_file().await;

        if !cert_file.exists() {
            out::error(&format!(
                "Could not retrieve certificate file {}",
                cert_file.display()
            ));
            return false;
        }

        match tls::load_pkcs12(&cert_file, &settings::client_key()) {
            Ok(cert) => {
                self.inner
                    .cert_expiry
                    .store(cert.not_after * 1000, Ordering::SeqCst);
                out::debug(&format!("Initialized KeyStore with {}", cert.subject));
                if self.is_cert_expired() {
                    out::error(
                        "The retrieved certificate is expired, or the system time is off by more than a day. Correct the system time and try again.",
                    );
                    return false;
                }
                self.start_with_config(port, cert.config).await
            }
            Err(e) => {
                out::warning(&e);
                self.start_failed(port);
                false
            }
        }
    }

    /// Starts accepting connections with a ready TLS configuration.
    pub async fn start_with_config(&self, port: u16, config: Arc<rustls::ServerConfig>) -> bool {
        out::info("Starting up the internal HTTP Server...");
        let listener = match bind(port) {
            Ok(l) => l,
            Err(e) => {
                out::warning(&e.to_string());
                self.start_failed(port);
                return false;
            }
        };
        *self.inner.local_addr.lock().unwrap() = listener.local_addr().ok();
        out::debug(&format!(
            "Initialized TLS with protocols TLSv1.3, TLSv1.2 on {:?}",
            listener.local_addr()
        ));

        let inner = Arc::clone(&self.inner);
        let acceptor = TlsAcceptor::from(config);
        tokio::spawn(accept_loop(inner, listener, acceptor));

        out::info(&format!(
            "Internal HTTP Server was successfully started, and is listening on port {port}"
        ));
        true
    }

    fn start_failed(&self, port: u16) {
        self.allow_normal_connections();
        out::info("");
        out::info(
            "************************************************************************************************************************************",
        );
        out::info("Could not start the internal HTTP server.");
        out::info(&format!(
            "This is most likely caused by something else running on port {port}, which H@H is trying to use."
        ));
        out::info(
            "In order to fix this, either shut down whatever else is using the port, or assign a different port to H@H.",
        );
        if port < 1024 {
            out::info(&format!(
                "It could also be caused by trying to use port {port} on a system that disallows non-root users from binding to low ports."
            ));
            out::info(
                "For information on how to work around this, read this post: https://forums.e-hentai.org/index.php?showtopic=232693",
            );
        }
        out::info(
            "************************************************************************************************************************************",
        );
        out::info("");
    }

    /// Whether the certificate expires within a day.
    pub fn is_cert_expired(&self) -> bool {
        let now = now_millis();
        let expiry = self.inner.cert_expiry.load(Ordering::SeqCst);
        out::debug(&format!("Current system time is {now}"));
        out::debug(&format!("Certificate expires on {expiry}"));
        expiry < now + 86_400_000
    }

    pub fn stop_connection_listener(&self) {
        self.inner.stop.send_replace(true);
    }

    pub fn is_thread_terminated(&self) -> bool {
        self.inner.terminated.load(Ordering::SeqCst)
    }

    pub fn allow_normal_connections(&self) {
        self.inner.allow_normal.store(true, Ordering::SeqCst);
    }

    pub fn prune_flood_control_table(&self) {
        let now = now_millis();
        self.inner
            .flood
            .lock()
            .unwrap()
            .retain(|_, e| !e.is_stale(now));
    }

    /// Kills sessions that are stuck (port of `nukeOldConnections` and
    /// `HTTPSessionKiller`).
    pub fn nuke_old_connections(&self) {
        let stuck: Vec<(u32, Arc<SessionInfo>)> = {
            let s = self.inner.sessions.lock().unwrap();
            s.iter()
                .filter(|(_, i)| i.timed_out())
                .map(|(k, v)| (*k, Arc::clone(v)))
                .collect()
        };
        if stuck.is_empty() {
            return;
        }
        out::debug(&format!(
            "Starting kill thread for {} sessions",
            stuck.len()
        ));
        for (id, info) in &stuck {
            out::debug(&format!("Closing socket for session {id}"));
            if let Some(a) = info.abort.get() {
                a.abort();
            }
        }
        let mut s = self.inner.sessions.lock().unwrap();
        for (id, _) in &stuck {
            s.remove(id);
        }
        stats::set_open_connections(s.len());
        out::debug(&format!(
            "Kill thread finished closing {} sessions",
            stuck.len()
        ));
    }

    pub fn bandwidth_monitor(&self) -> Option<Arc<BandwidthMonitor>> {
        self.inner.bwm.clone()
    }

    /// The address the listener is bound to, once started.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        *self.inner.local_addr.lock().unwrap()
    }

    pub fn session_count(&self) -> usize {
        self.inner.sessions.lock().unwrap().len()
    }
}

fn bind(port: u16) -> std::io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};

    // dual-stack like Java's ServerSocket, falling back to IPv4 only
    let v6 = || -> std::io::Result<Socket> {
        let s = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
        s.set_only_v6(false)?;
        s.set_reuse_address(true)?;
        s.bind(&SocketAddr::from((Ipv6Addr::UNSPECIFIED, port)).into())?;
        Ok(s)
    };
    let s = match v6() {
        Ok(s) => s,
        Err(_) => {
            let s = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
            s.set_reuse_address(true)?;
            s.bind(&SocketAddr::from(([0, 0, 0, 0], port)).into())?;
            s
        }
    };
    s.listen(1024)?;
    s.set_nonblocking(true)?;
    TcpListener::from_std(s.into())
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

async fn accept_loop<H: HttpHost>(
    inner: Arc<Inner<H>>,
    listener: TcpListener,
    acceptor: TlsAcceptor,
) {
    let mut stop = inner.stop.subscribe();

    loop {
        let (tcp, addr) = tokio::select! {
            r = listener.accept() => match r {
                Ok(x) => x,
                Err(e) => {
                    // usually running out of file descriptors; keep going
                    out::warning(&format!("Failed to accept a connection: {e}"));
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                }
            },
            _ = stopped(&mut stop) => break,
        };

        let ip = addr.ip().to_canonical();
        let host_address = ip.to_string().to_lowercase();
        let local = settings::client_host().replace("::ffff:", "") == host_address
            || is_local_network(&host_address);
        let api_server = settings::is_valid_rpc_server(ip);
        let mut force_close = false;

        if !api_server && !inner.allow_normal.load(Ordering::SeqCst) {
            out::warning(&format!(
                "Rejecting connection request from {host_address} during startup."
            ));
            force_close = true;
        } else if !api_server && !local {
            // the API server and the local network are not subject to the connection
            // limit or flood control
            let max = settings::max_connections().max(0) as usize;
            let count = inner.sessions.lock().unwrap().len();

            if count > max {
                out::warning(&format!(
                    "Exceeded the maximum allowed number of incoming connections ({max})."
                ));
                force_close = true;
            } else {
                if count as f64 > max as f64 * 0.8 {
                    // makes the dispatcher back off for 30 seconds and halve the rate
                    inner.host.notify_overload();
                }

                if !settings::is_disable_flood_control() {
                    let now = now_millis();
                    let mut flood = inner.flood.lock().unwrap();
                    let fce = flood.entry(ip).or_insert(FloodControlEntry {
                        connect_count: 0,
                        last_connect: 0,
                        blocktime: 0,
                    });
                    if fce.is_blocked(now) {
                        force_close = true;
                    } else if !fce.hit(now) {
                        out::warning(&format!(
                            "Flood control activated for  {host_address} (blocking for 60 seconds)"
                        ));
                        force_close = true;
                    }
                }
            }
        }

        if force_close {
            drop(tcp);
            continue;
        }

        let id = inner.conn_id.fetch_add(1, Ordering::SeqCst) + 1;
        let info = Arc::new(SessionInfo::new());
        {
            let mut s = inner.sessions.lock().unwrap();
            s.insert(id, Arc::clone(&info));
            stats::set_open_connections(s.len());
        }

        let guard = SessionGuard {
            inner: Arc::clone(&inner),
            id,
        };
        let task_inner = Arc::clone(&inner);
        let task_info = Arc::clone(&info);
        let acceptor = acceptor.clone();
        let handle = tokio::spawn(async move {
            let _guard = guard;
            session::handle(task_inner, acceptor, tcp, id, ip, local, task_info).await;
        });
        let _ = info.abort.set(handle.abort_handle());
    }

    out::info("ServerSocket was closed and will no longer accept new connections.");
    inner.terminated.store(true, Ordering::SeqCst);
}

#[cfg(test)]
mod tests;
