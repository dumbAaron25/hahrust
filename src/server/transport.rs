use std::future::Future;
use std::time::Duration;

use crate::settings::CLIENT_VERSION;

/// 取回 RPC 响应正文。返回 `None` 表示重试后仍然没有拿到响应。
pub trait Transport: Send + Sync {
    fn get_string(&self, url: &str) -> impl Future<Output = Option<String>> + Send;
}

/// 基于 reqwest 的默认实现，行为对齐 Java
/// `new FileDownloader(url, 3600000, 3600000).getResponseAsString("ASCII")`：
/// 连接超时 5 秒，读超时与总时长 1 小时，最多尝试 3 次。
pub struct HttpTransport {
    client: reqwest::Client,
    attempts: u32,
}

impl HttpTransport {
    pub fn new() -> reqwest::Result<Self> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(3600))
            .timeout(Duration::from_secs(3600))
            .user_agent(format!("Hentai@Home {CLIENT_VERSION}"))
            .no_proxy()
            .build()?;
        Ok(Self {
            client,
            attempts: 3,
        })
    }

    async fn try_once(&self, url: &str) -> reqwest::Result<String> {
        let resp = self
            .client
            .get(url)
            .header(reqwest::header::CONNECTION, "close")
            .send()
            .await?
            .error_for_status()?;
        let bytes = resp.bytes().await?;
        // 服务器响应是 ASCII；非法字节按替换字符处理
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }
}

impl Transport for HttpTransport {
    async fn get_string(&self, url: &str) -> Option<String> {
        for left in (0..self.attempts).rev() {
            tracing::debug!("Connecting to {}...", super::url_host(url));
            match self.try_once(url).await {
                Ok(body) => return Some(body),
                Err(e) => {
                    tracing::warn!("{e}");
                    if left > 0 {
                        tracing::warn!("Retrying.. ({left} tries left)");
                    }
                }
            }
        }
        tracing::warn!("Exhaused retries or aborted getting {url}");
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    #[tokio::test]
    async fn fetches_body_and_sends_user_agent() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = [0u8; 2048];
            let n = s.read(&mut buf).unwrap();
            s.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nOK-1-abc",
            )
            .unwrap();
            String::from_utf8_lossy(&buf[..n]).to_lowercase()
        });
        let t = HttpTransport::new().unwrap();
        let body = t
            .get_string(&format!("http://127.0.0.1:{port}/15/rpc?act=x"))
            .await;
        assert_eq!(body.as_deref(), Some("OK-1-abc"));
        let req = server.join().unwrap();
        assert!(req.contains("user-agent: hentai@home 1.6.6"), "{req}");
    }
}
