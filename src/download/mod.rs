//! Outgoing downloads: port of `FileDownloader`, `ProxyFileDownloader` and
//! `GalleryDownloader`.

pub mod file;
pub mod gallery;
pub mod proxy;

pub use file::FileDownloader;
pub use gallery::{GalleryDownloader, GalleryHost};
pub use proxy::ProxyFileDownloader;

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use crate::settings::{self, CLIENT_VERSION};

/// A reqwest client set up like the Java `URLConnection`s: 5 s connect timeout, the
/// given read timeout, and the image proxy when `allow_proxy` is set.
///
/// Clients are cached and shared, so connections (and their TLS sessions) are reused
/// across downloads instead of being set up again for every file. A client is keyed by
/// its read timeout and proxy URL, so a changed image proxy setting gets a new one.
pub(crate) fn http_client(
    read_timeout: Duration,
    allow_proxy: bool,
) -> reqwest::Result<reqwest::Client> {
    type ClientKey = (Duration, Option<String>);
    static CLIENTS: LazyLock<Mutex<HashMap<ClientKey, reqwest::Client>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    let proxy = if allow_proxy {
        settings::image_proxy()
    } else {
        None
    };
    let key = (read_timeout, proxy.as_ref().map(|p| p.url()));

    let mut clients = CLIENTS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(c) = clients.get(&key) {
        return Ok(c.clone());
    }

    let mut b = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .read_timeout(read_timeout)
        .user_agent(format!("Hentai@Home {CLIENT_VERSION}"))
        .no_proxy();
    if let Some(p) = &proxy {
        b = b.proxy(p.to_reqwest()?);
    }
    let client = b.build()?;
    clients.insert(key, client.clone());
    Ok(client)
}

/// The host part of a URL, for log lines.
pub(crate) fn url_host(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    rest.split(['/', '?', '#']).next().unwrap_or("")
}

/// A random number, without pulling in a random number crate.
pub(crate) fn random_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
    );
    h.finish()
}
