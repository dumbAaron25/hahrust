//! Rust port of the Hentai@Home client (command-line part).
//!
//! Ported from the Java client 1.6.6 (build 181). Copyright 2008-2026 E-Hentai.org.
//!
//! This program is free software: you can redistribute it and/or modify it under the terms
//! of the GNU General Public License as published by the Free Software Foundation, either
//! version 3 of the License, or (at your option) any later version. See `LICENSE`.

pub mod cache;
pub mod out;
pub mod server;
pub mod settings;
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
