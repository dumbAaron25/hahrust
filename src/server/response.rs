use std::fmt;

use super::sha1_hex;

/// 对应 `RESPONSE_STATUS_NULL / OK / FAIL`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseStatus {
    /// 没有拿到响应或服务器暂时不可用，调用方应标记 RPC 服务器失败。
    Null,
    Ok,
    Fail,
}

/// 解析并验证过的服务器响应，对应 Java 的 `ServerResponse`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerResponse {
    status: ResponseStatus,
    text: Option<Vec<String>>,
    fail_code: Option<String>,
    fail_host: Option<String>,
}

impl ServerResponse {
    fn ok(text: Vec<String>) -> Self {
        Self {
            status: ResponseStatus::Ok,
            text: Some(text),
            fail_code: None,
            fail_host: None,
        }
    }

    fn failed(status: ResponseStatus, code: &str, host: &str) -> Self {
        Self {
            status,
            text: None,
            fail_code: Some(code.to_owned()),
            fail_host: Some(host.to_owned()),
        }
    }

    /// 解析原始响应正文。`body` 为 `None` 表示传输层没有拿到响应。
    ///
    /// `KEY_EXPIRED` 在这里解析为失败码为 `KEY_EXPIRED` 的 `Fail`，
    /// 是否刷新时间并重试由 [`super::ServerHandler`] 决定。
    pub fn parse(body: Option<&str>, host: &str, client_key: &str) -> Self {
        let Some(body) = body else {
            return Self::failed(ResponseStatus::Null, "NO_RESPONSE", host);
        };

        tracing::debug!("Received response: {body}");
        let split = java_split(body, '\n');

        let Some(first) = split.first() else {
            return Self::failed(ResponseStatus::Null, "NO_RESPONSE", host);
        };

        if first.starts_with("TEMPORARILY_UNAVAILABLE") {
            return Self::failed(ResponseStatus::Null, "TEMPORARILY_UNAVAILABLE", host);
        }

        if first.starts_with("OK-") {
            if verify_hash(first, &split[1..], client_key) {
                return Self::ok(split[1..].iter().map(|s| (*s).to_owned()).collect());
            }
            tracing::warn!("Received an invalid response hash from the server");
            return Self::failed(ResponseStatus::Fail, "RESPONSE_HASH_FAILED", host);
        }

        Self::failed(ResponseStatus::Fail, first, host)
    }

    pub fn status(&self) -> ResponseStatus {
        self.status
    }

    pub fn is_ok(&self) -> bool {
        self.status == ResponseStatus::Ok
    }

    /// 响应正文（去掉首行校验头之后的各行），仅在 `Ok` 时为 `Some`。
    pub fn text(&self) -> Option<&[String]> {
        self.text.as_deref()
    }

    /// 对应 `getResponseString()`：各行以逗号连接，每行后都带一个逗号。
    pub fn response_string(&self) -> String {
        self.text
            .iter()
            .flatten()
            .map(|s| format!("{s},"))
            .collect()
    }

    /// 失败码；成功时为空串。
    pub fn fail_code(&self) -> &str {
        self.fail_code.as_deref().unwrap_or("")
    }

    pub fn fail_host(&self) -> &str {
        self.fail_host.as_deref().unwrap_or("")
    }
}

impl fmt::Display for ServerResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let code = self.fail_code.as_deref().unwrap_or("null");
        let status = match self.status {
            ResponseStatus::Null => 0,
            ResponseStatus::Ok => 1,
            ResponseStatus::Fail => -1,
        };
        write!(
            f,
            "ServerResponse {{responseStatus={status}, responseText={}, failCode={code}}}",
            self.response_string()
        )
    }
}

/// 首行形如 `OK-<responseTime>-<sha1(responseTime + "-" + clientKey + "\n" + 其余各行)>`。
/// 因为哈希包含客户端密钥，中间人无法伪造。
fn verify_hash(header: &str, rest: &[&str], client_key: &str) -> bool {
    let parts = java_split(header, '-');
    let (Some(time), Some(expected)) = (parts.get(1), parts.get(2)) else {
        return false;
    };
    // Java 用 Integer.parseInt 解析再转回字符串，这里保持同样的规范化
    let Ok(time) = time.parse::<i32>() else {
        return false;
    };

    let mut checked = format!("{time}-{client_key}");
    for line in rest {
        checked.push('\n');
        checked.push_str(line);
    }
    sha1_hex(&checked) == *expected
}

/// 与 Java `String.split` 一致：去掉末尾的空串，但空输入得到 `[""]`。
fn java_split(s: &str, sep: char) -> Vec<&str> {
    if s.is_empty() {
        return vec![""];
    }
    let mut parts: Vec<&str> = s.split(sep).collect();
    while parts.last() == Some(&"") {
        parts.pop();
    }
    parts
}

#[cfg(test)]
pub(crate) fn signed_body(time: i32, client_key: &str, lines: &[&str]) -> String {
    let mut payload = format!("{time}-{client_key}");
    for l in lines {
        payload.push('\n');
        payload.push_str(l);
    }
    let mut body = format!("OK-{time}-{}", sha1_hex(&payload));
    for l in lines {
        body.push('\n');
        body.push_str(l);
    }
    body
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "abcdefghij0123456789";

    #[test]
    fn valid_ok_response() {
        let body = signed_body(
            1_700_000_000,
            KEY,
            &["min_client_build=170", "server_time=1700000000"],
        );
        let r = ServerResponse::parse(Some(&body), "h", KEY);
        assert_eq!(r.status(), ResponseStatus::Ok);
        assert_eq!(
            r.text().unwrap(),
            ["min_client_build=170", "server_time=1700000000"]
        );
        assert_eq!(r.fail_code(), "");
    }

    #[test]
    fn ok_with_trailing_newlines_and_no_body() {
        let body = format!("{}\n\n", signed_body(5, KEY, &[]));
        let r = ServerResponse::parse(Some(&body), "h", KEY);
        assert!(r.is_ok());
        assert!(r.text().unwrap().is_empty());
    }

    #[test]
    fn tampered_body_fails_hash() {
        let body = signed_body(5, KEY, &["a=1"]).replace("a=1", "a=2");
        let r = ServerResponse::parse(Some(&body), "rpc", KEY);
        assert_eq!(r.status(), ResponseStatus::Fail);
        assert_eq!(r.fail_code(), "RESPONSE_HASH_FAILED");
        assert_eq!(r.fail_host(), "rpc");
    }

    #[test]
    fn wrong_key_fails_hash() {
        let body = signed_body(5, KEY, &["a=1"]);
        let r = ServerResponse::parse(Some(&body), "rpc", "otherkey");
        assert_eq!(r.fail_code(), "RESPONSE_HASH_FAILED");
    }

    #[test]
    fn malformed_header_fails() {
        for body in ["OK-", "OK-abc-def", "OK-12"] {
            let r = ServerResponse::parse(Some(body), "rpc", KEY);
            assert_eq!(r.fail_code(), "RESPONSE_HASH_FAILED", "{body}");
        }
    }

    #[test]
    fn null_cases() {
        let r = ServerResponse::parse(None, "rpc", KEY);
        assert_eq!(
            (r.status(), r.fail_code()),
            (ResponseStatus::Null, "NO_RESPONSE")
        );
        let r = ServerResponse::parse(Some("\n\n"), "rpc", KEY);
        assert_eq!(
            (r.status(), r.fail_code()),
            (ResponseStatus::Null, "NO_RESPONSE")
        );
        let r = ServerResponse::parse(Some("TEMPORARILY_UNAVAILABLE\n"), "rpc", KEY);
        assert_eq!(
            (r.status(), r.fail_code()),
            (ResponseStatus::Null, "TEMPORARILY_UNAVAILABLE")
        );
    }

    #[test]
    fn fail_code_is_first_line() {
        let r = ServerResponse::parse(Some("FAIL_CONNECT_TEST\nextra"), "rpc", KEY);
        assert_eq!(
            (r.status(), r.fail_code()),
            (ResponseStatus::Fail, "FAIL_CONNECT_TEST")
        );
        let r = ServerResponse::parse(Some(""), "rpc", KEY);
        assert_eq!((r.status(), r.fail_code()), (ResponseStatus::Fail, ""));
    }

    #[test]
    fn display_matches_java() {
        let body = signed_body(1, KEY, &["x", "y"]);
        let r = ServerResponse::parse(Some(&body), "h", KEY);
        assert_eq!(
            r.to_string(),
            "ServerResponse {responseStatus=1, responseText=x,y,, failCode=null}"
        );
    }
}
