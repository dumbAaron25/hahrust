//! Port of `hath.base.Out`: console output and the `log_out` / `log_err` files.
//!
//! Lines look exactly like the Java client's: `2026-12-12T14:00:00Z [info] message`.
//! Use the functions here directly, or the `tracing` macros once [`init`] has installed
//! [`OutLayer`] (`tracing::warn!` lands in the same place as [`warning`]).

use std::fmt::{self, Write as _};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::panic::Location;
use std::sync::{Arc, Mutex, MutexGuard};

use time::OffsetDateTime;
use time::macros::format_description;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;

use crate::settings;

pub const DEBUG: u32 = 1;
pub const INFO: u32 = 2;
pub const WARNING: u32 = 4;
pub const ERROR: u32 = 8;

pub const LOGOUT: u32 = DEBUG | INFO | WARNING | ERROR;
pub const LOGERR: u32 = WARNING | ERROR;
pub const OUTPUT: u32 = INFO | WARNING | ERROR;
pub const VERBOSE: u32 = ERROR;

const LOGOUT_ROTATE_LINES: u32 = 100_000;
const LOGERR_ROTATE_LINES: u32 = 10_000;

/// Receives every line that is printed to the console (the GUI's log pane used this).
pub trait OutListener: Send + Sync {
    fn output_written(&self, entry: &str);
}

#[derive(Default)]
struct State {
    write_logs: bool,
    suppressed_output: u32,
    logout_count: u32,
    logerr_count: u32,
    logout: Option<BufWriter<File>>,
    logerr: Option<BufWriter<File>>,
    listeners: Vec<Arc<dyn OutListener>>,
}

static STATE: Mutex<Option<State>> = Mutex::new(None);

fn state() -> MutexGuard<'static, Option<State>> {
    let mut g = STATE.lock().unwrap_or_else(|e| e.into_inner());
    if g.is_none() {
        *g = Some(State::default());
    }
    g
}

fn with_state<R>(f: impl FnOnce(&mut State) -> R) -> R {
    let mut g = state();
    f(g.as_mut().expect("initialized by state()"))
}

/// Installs [`OutLayer`] as the global `tracing` subscriber. Safe to call more than once.
pub fn init() {
    let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry().with(OutLayer));
}

/// Opens (and rotates) the log files under the configured log directory.
pub fn start_loggers() {
    let logerr = start_logger(&settings::error_log_path());
    let logout = if settings::is_disable_logs() {
        None
    } else {
        start_logger(&settings::output_log_path())
    };

    with_state(|s| {
        s.logerr = logerr;
        if logout.is_some() {
            s.logout = logout;
            s.write_logs = true;
        }
    });
}

pub fn add_out_listener(listener: Arc<dyn OutListener>) {
    with_state(|s| {
        if !s.listeners.iter().any(|l| Arc::ptr_eq(l, &listener)) {
            s.listeners.push(listener);
        }
    });
}

pub fn remove_out_listener(listener: &Arc<dyn OutListener>) {
    with_state(|s| s.listeners.retain(|l| !Arc::ptr_eq(l, listener)));
}

/// Stops writing `log_out` (`log_err` keeps going), as `--disable_logging` does.
pub fn disable_logging() {
    if !with_state(|s| s.write_logs) {
        return;
    }

    info("Logging ended.");

    with_state(|s| {
        s.write_logs = false;
        if let Some(mut w) = s.logout.take() {
            let _ = w.flush();
        }
    });
}

pub fn flush_logs() {
    with_state(|s| {
        if let Some(w) = s.logout.as_mut() {
            let _ = w.flush();
        }
        if let Some(w) = s.logerr.as_mut() {
            let _ = w.flush();
        }
    });
}

#[track_caller]
pub fn debug(x: &str) {
    println(x, "debug", DEBUG, Some(Location::caller().into()));
}

#[track_caller]
pub fn info(x: &str) {
    println(x, "info", INFO, Some(Location::caller().into()));
}

#[track_caller]
pub fn warning(x: &str) {
    println(x, "WARN", WARNING, Some(Location::caller().into()));
}

#[track_caller]
pub fn error(x: &str) {
    println(x, "ERROR", ERROR, Some(Location::caller().into()));
}

/// Where a line was logged from; shown for errors, as Java's `Out.verbose` did.
pub struct Origin {
    file: String,
    line: Option<u32>,
}

impl From<&Location<'_>> for Origin {
    fn from(l: &Location<'_>) -> Self {
        Origin {
            file: l.file().to_string(),
            line: Some(l.line()),
        }
    }
}

fn verbose(severity: u32, origin: Option<&Origin>) -> String {
    if severity & VERBOSE == 0 {
        return String::new();
    }
    match origin {
        Some(Origin {
            file,
            line: Some(l),
        }) => format!("{{{file}:{l}}} "),
        Some(Origin { file, line: None }) => format!("{{{file}}} "),
        None => "{Unknown Source} ".to_string(),
    }
}

fn timestamp() -> String {
    OffsetDateTime::now_utc()
        .format(format_description!(
            "[year]-[month]-[day]T[hour]:[minute]:[second]Z"
        ))
        .unwrap_or_default()
}

/// Formats one entry the way the Java client does.
pub fn format_line(ts: &str, name: &str, verbose: &str, line: &str) -> String {
    format!("{ts} [{name}] {verbose}{line}")
}

fn println(x: &str, name: &str, severity: u32, origin: Option<Origin>) {
    let flush_always = settings::is_flush_logs();
    let mut notify: Vec<String> = Vec::new();
    let listeners;

    {
        let mut g = state();
        let s = g.as_mut().expect("initialized by state()");

        let output = severity & OUTPUT & !s.suppressed_output != 0;
        let log = severity & (LOGOUT | LOGERR) != 0;
        if !output && !log {
            return;
        }

        let v = verbose(severity, origin.as_ref());
        let ts = timestamp();

        for line in x.split('\n') {
            let data = format_line(&ts, name, &v, line);

            if output {
                let mut stdout = io::stdout().lock();
                let _ = writeln!(stdout, "{data}");
                if !s.listeners.is_empty() {
                    notify.push(data.clone());
                }
            }

            if log {
                write_log(s, &data, severity, flush_always);
            }
        }

        listeners = if notify.is_empty() {
            Vec::new()
        } else {
            s.listeners.clone()
        };
    }

    // called outside the lock, so a listener may log without deadlocking
    for data in &notify {
        for l in &listeners {
            l.output_written(data);
        }
    }
}

fn write_log(s: &mut State, data: &str, severity: u32, flush_always: bool) {
    if severity & LOGOUT != 0 && s.write_logs {
        write_to(s.logout.as_mut(), data, flush_always);
        s.logout_count += 1;
        if s.logout_count > LOGOUT_ROTATE_LINES {
            s.logout_count = 0;
            println!("Rotating output logfile...");
            if let Some(mut w) = s.logout.take() {
                let _ = w.flush();
            }
            s.logout = start_logger(&settings::output_log_path());
            println!("Output logfile rotated.");
        }
    }

    if severity & LOGERR != 0 {
        write_to(s.logerr.as_mut(), data, true);
        s.logerr_count += 1;
        if s.logerr_count > LOGERR_ROTATE_LINES {
            s.logerr_count = 0;
            println!("Rotating error logfile...");
            if let Some(mut w) = s.logerr.take() {
                let _ = w.flush();
            }
            s.logerr = start_logger(&settings::error_log_path());
            println!("Error logfile rotated.");
        }
    }
}

fn write_to(w: Option<&mut BufWriter<File>>, data: &str, flush: bool) {
    if let Some(w) = w {
        // errors go to the real stderr, never back through Out, to prevent loops
        if let Err(e) = writeln!(w, "{data}").and_then(|_| if flush { w.flush() } else { Ok(()) }) {
            eprintln!("{e}");
        }
    }
}

/// Moves `logfile` to `logfile.old` (dropping any older one) and opens a fresh file.
fn start_logger(logfile: &str) -> Option<BufWriter<File>> {
    if logfile.is_empty() {
        return None;
    }

    let old = format!("{logfile}.old");
    let _ = fs::remove_file(&old);
    let _ = fs::rename(logfile, &old);

    match OpenOptions::new().create(true).append(true).open(logfile) {
        Ok(f) => {
            let mut w = BufWriter::new(f);
            write_to(
                Some(&mut w),
                &format!("\n{} Logging started", timestamp()),
                true,
            );
            Some(w)
        }
        Err(e) => {
            eprintln!("{e}");
            eprintln!("Failed to open log file {logfile}");
            None
        }
    }
}

/// A `tracing` layer that sends events through [`Out`](self).
pub struct OutLayer;

#[derive(Default)]
struct MessageVisitor {
    message: String,
    fields: String,
}

impl Visit for MessageVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            let _ = write!(self.fields, " {}={}", field.name(), value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            let _ = write!(self.fields, " {}={:?}", field.name(), value);
        }
    }
}

impl<S: Subscriber> Layer<S> for OutLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let meta = event.metadata();
        let (name, severity) = match *meta.level() {
            Level::ERROR => ("ERROR", ERROR),
            Level::WARN => ("WARN", WARNING),
            Level::INFO => ("info", INFO),
            Level::DEBUG | Level::TRACE => ("debug", DEBUG),
        };

        let mut v = MessageVisitor::default();
        event.record(&mut v);
        v.message.push_str(&v.fields);

        let origin = meta.file().map(|f| Origin {
            file: f.to_string(),
            line: meta.line(),
        });
        println(&v.message, name, severity, origin);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_format_matches_java() {
        assert_eq!(
            format_line("2026-12-12T14:00:00Z", "info", "", "hello"),
            "2026-12-12T14:00:00Z [info] hello"
        );
        let ts = timestamp();
        assert_eq!(ts.len(), 20);
        assert!(ts.ends_with('Z') && ts.as_bytes()[10] == b'T');
    }

    #[test]
    fn errors_carry_their_origin() {
        let o = Origin {
            file: "src/x.rs".into(),
            line: Some(7),
        };
        assert_eq!(verbose(ERROR, Some(&o)), "{src/x.rs:7} ");
        assert_eq!(verbose(WARNING, Some(&o)), "");
        assert_eq!(verbose(ERROR, None), "{Unknown Source} ");
    }
}
