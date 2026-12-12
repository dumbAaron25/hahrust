//! 与 Hentai@Home RPC 服务器的通信，对应 Java 版的
//! `ServerHandler`、`ServerResponse` 和 `CakeSphere`。
//!
//! 对全局配置（Java 的 `Settings` / `Stats`）的依赖通过 [`ServerContext`] 注入，
//! HTTP 请求通过 [`Transport`] 注入，便于单元测试和与其他模块拼接。

mod context;
mod handler;
mod response;
mod transport;

pub use context::ServerContext;
pub use handler::{ServerError, ServerHandler};
pub use response::{ResponseStatus, ServerResponse};
pub use transport::{HttpTransport, Transport};

pub use context::GlobalSettings;

use crate::settings::{CLIENT_BUILD, CLIENT_RPC_PROTOCOL};
pub use crate::tools::sha1_hex;

pub const ACT_SERVER_STAT: &str = "server_stat";
pub const ACT_GET_BLACKLIST: &str = "get_blacklist";
pub const ACT_GET_CERTIFICATE: &str = "get_cert";
pub const ACT_CLIENT_LOGIN: &str = "client_login";
pub const ACT_CLIENT_SETTINGS: &str = "client_settings";
pub const ACT_CLIENT_START: &str = "client_start";
pub const ACT_CLIENT_SUSPEND: &str = "client_suspend";
pub const ACT_CLIENT_RESUME: &str = "client_resume";
pub const ACT_CLIENT_STOP: &str = "client_stop";
pub const ACT_STILL_ALIVE: &str = "still_alive";
pub const ACT_STATIC_RANGE_FETCH: &str = "srfetch";
pub const ACT_DOWNLOADER_FETCH: &str = "dlfetch";
pub const ACT_DOWNLOADER_FAILREPORT: &str = "dlfails";
pub const ACT_OVERLOAD: &str = "overload";

/// 计算请求签名 actkey。
pub fn actkey(act: &str, add: &str, client_id: i32, server_time: i64, client_key: &str) -> String {
    sha1_hex(&format!(
        "hentai@home-{act}-{add}-{client_id}-{server_time}-{client_key}"
    ))
}

/// 构造查询串，对应 `ServerHandler.getURLQueryString`。
pub fn url_query_string(
    act: &str,
    add: &str,
    client_id: i32,
    server_time: i64,
    client_key: &str,
) -> String {
    let key = actkey(act, add, client_id, server_time, client_key);
    format!(
        "clientbuild={CLIENT_BUILD}&act={act}&add={add}&cid={client_id}&acttime={server_time}&actkey={key}"
    )
}

/// 构造完整的 RPC URL，对应 `ServerHandler.getServerConnectionURL`。
pub fn server_connection_url<C: ServerContext + ?Sized>(ctx: &C, act: &str, add: &str) -> String {
    format!(
        "{CLIENT_RPC_PROTOCOL}{}/{}{}",
        ctx.rpc_server_host(),
        ctx.rpc_path(),
        url_query_string(
            act,
            add,
            ctx.client_id(),
            ctx.server_time(),
            &ctx.client_key()
        )
    )
}

/// 取出 URL 中的主机名（小写，去掉端口），对应 Java 的 `URL.getHost().toLowerCase()`。
pub(crate) fn url_host(url: &str) -> String {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let authority = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let host = if let Some(inner) = authority.strip_prefix('[') {
        inner.split(']').next().unwrap_or(inner)
    } else {
        match authority.rsplit_once(':') {
            Some((h, port)) if !h.contains(':') && port.bytes().all(|b| b.is_ascii_digit()) => h,
            _ => authority,
        }
    };
    host.to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha1_matches_known_vector() {
        assert_eq!(sha1_hex("abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
    }

    #[test]
    fn query_string_layout() {
        let q = url_query_string("server_stat", "", 12345, 1_700_000_000, "secretkey");
        let expected_key = sha1_hex("hentai@home-server_stat--12345-1700000000-secretkey");
        assert_eq!(
            q,
            format!(
                "clientbuild=181&act=server_stat&add=&cid=12345&acttime=1700000000&actkey={expected_key}"
            )
        );
    }

    #[test]
    fn host_extraction() {
        assert_eq!(
            url_host("http://RPC.Example.net:8080/15/rpc?x=1"),
            "rpc.example.net"
        );
        assert_eq!(url_host("http://10.0.0.1/15/rpc?x"), "10.0.0.1");
        assert_eq!(url_host("http://[::1]:80/a"), "::1");
    }
}
