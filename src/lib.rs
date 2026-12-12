//! Rust port of the Hentai@Home client. The graphical client is the `hath-gui` binary
//! (feature `gui`).
//!
//! Ported from the Java client 1.6.6 (build 181). Copyright 2008-2026 E-Hentai.org.
//!
//! This program is free software: you can redistribute it and/or modify it under the terms
//! of the GNU General Public License as published by the Free Software Foundation, either
//! version 3 of the License, or (at your option) any later version. See `LICENSE`.

pub mod cache;
pub mod client;
pub mod download;
pub mod http;
pub mod out;
pub mod server;
pub mod settings;
pub mod startup;
pub mod stats;
pub mod tools;

use std::sync::OnceLock;

type FatalHandler = Box<dyn Fn(&str) + Send + Sync>;

static FATAL_HANDLER: OnceLock<FatalHandler> = OnceLock::new();

/// Sets what [`die_with_error`] does after logging, e.g. a clean client shutdown.
/// Only the first call has an effect.
pub fn set_fatal_handler(handler: impl Fn(&str) + Send + Sync + 'static) {
    let _ = FATAL_HANDLER.set(Box::new(handler));
}

/// Logs a critical error and shuts the client down. Without a handler set, flushes the logs
/// and exits with status -1.
pub fn die_with_error(error: &str) {
    out::error(&format!("Critical Error: {error}"));
    match FATAL_HANDLER.get() {
        Some(h) => h(error),
        None => {
            out::flush_logs();
            std::process::exit(-1);
        }
    }
}

#[cfg(test)]
pub(crate) mod test_util {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread::JoinHandle;

    /// Answers one HTTP request on 127.0.0.1 with `response` and returns the request.
    pub fn serve_once(response: Vec<u8>) -> (String, JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://127.0.0.1:{}/file",
            listener.local_addr().unwrap().port()
        );
        let h = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let n = s.read(&mut buf).unwrap_or(0);
            let _ = s.write_all(&response);
            String::from_utf8_lossy(&buf[..n]).into_owned()
        });
        (url, h)
    }

    /// Answers one request per entry of `responses`, in order, and returns the requests.
    pub fn serve_seq(responses: Vec<Vec<u8>>) -> (String, JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let h = std::thread::spawn(move || {
            let mut reqs = vec![];
            for response in responses {
                let (mut s, _) = listener.accept().unwrap();
                let mut buf = [0u8; 4096];
                let n = s.read(&mut buf).unwrap_or(0);
                let _ = s.write_all(&response);
                reqs.push(String::from_utf8_lossy(&buf[..n]).into_owned());
            }
            reqs
        });
        (base, h)
    }

    pub fn ok_response(body: &[u8]) -> Vec<u8> {
        let mut r =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
        r.extend_from_slice(body);
        r
    }
}
