//! Outgoing downloads: port of `FileDownloader`, `ProxyFileDownloader` and
//! `GalleryDownloader`.

pub mod file;
pub mod gallery;
pub mod proxy;

pub use file::FileDownloader;
pub use gallery::{GalleryDownloader, GalleryHost};
pub use proxy::ProxyFileDownloader;

use std::time::Duration;

use crate::settings::{self, CLIENT_VERSION};

/// A reqwest client set up like the Java `URLConnection`s: 5 s connect timeout, the
/// given read timeout, and the image proxy when `allow_proxy` is set.
pub(crate) fn http_client(
    read_timeout: Duration,
    allow_proxy: bool,
) -> reqwest::Result<reqwest::Client> {
    let mut b = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .read_timeout(read_timeout)
        .user_agent(format!("Hentai@Home {CLIENT_VERSION}"))
        .no_proxy();

    if allow_proxy && let Some(p) = settings::image_proxy() {
        b = b.proxy(p.to_reqwest()?);
    }

    b.build()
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
