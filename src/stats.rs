//! Port of `Stats`: counters the client keeps while it runs.
//!
//! The Java class also notified GUI listeners on every change. The GUI is not ported,
//! so this keeps only the counters.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::settings;

const HISTORY_LEN: usize = 361;

static CLIENT_RUNNING: AtomicBool = AtomicBool::new(false);
static CLIENT_SUSPENDED: AtomicBool = AtomicBool::new(false);
static PROGRAM_STATUS: Mutex<String> = Mutex::new(String::new());
static CLIENT_START_TIME: AtomicI64 = AtomicI64::new(0);
static LAST_SERVER_CONTACT: AtomicI64 = AtomicI64::new(0);
static FILES_SENT: AtomicI64 = AtomicI64::new(0);
static FILES_RCVD: AtomicI64 = AtomicI64::new(0);
static BYTES_SENT: AtomicI64 = AtomicI64::new(0);
static BYTES_RCVD: AtomicI64 = AtomicI64::new(0);
static CACHE_COUNT: AtomicI64 = AtomicI64::new(0);
static CACHE_SIZE: AtomicI64 = AtomicI64::new(0);
static OPEN_CONNECTIONS: AtomicI32 = AtomicI32::new(0);
static BYTES_SENT_HISTORY: Mutex<Option<Vec<i64>>> = Mutex::new(None);
/// Whether the history above is kept, readable without taking its lock.
static HISTORY_TRACKED: AtomicBool = AtomicBool::new(false);
/// Bytes sent in the current history slot (`history[0]`), counted without a lock on
/// every write and folded into the history when it shifts.
static BYTES_SENT_CURRENT: AtomicI64 = AtomicI64::new(0);

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Starts keeping the per-10-second history of bytes sent (the GUI graph).
pub fn track_bytes_sent_history() {
    *BYTES_SENT_HISTORY.lock().unwrap() = Some(vec![0; HISTORY_LEN]);
    BYTES_SENT_CURRENT.store(0, Ordering::Relaxed);
    HISTORY_TRACKED.store(true, Ordering::SeqCst);
}

pub fn set_program_status(status: &str) {
    *PROGRAM_STATUS.lock().unwrap() = status.to_string();
}

pub fn reset_stats() {
    CLIENT_RUNNING.store(false, Ordering::SeqCst);
    set_program_status("Stopped");
    CLIENT_START_TIME.store(0, Ordering::SeqCst);
    LAST_SERVER_CONTACT.store(0, Ordering::SeqCst);
    for c in [
        &FILES_SENT,
        &FILES_RCVD,
        &BYTES_SENT,
        &BYTES_RCVD,
        &CACHE_COUNT,
        &CACHE_SIZE,
    ] {
        c.store(0, Ordering::SeqCst);
    }
    reset_bytes_sent_history();
}

/// Run every 10 seconds.
pub fn shift_bytes_sent_history() {
    if let Some(h) = BYTES_SENT_HISTORY.lock().unwrap().as_mut() {
        h[0] = BYTES_SENT_CURRENT.swap(0, Ordering::Relaxed);
        h.rotate_right(1);
        h[0] = 0;
    }
}

pub fn reset_bytes_sent_history() {
    if let Some(h) = BYTES_SENT_HISTORY.lock().unwrap().as_mut() {
        h.fill(0);
    }
    BYTES_SENT_CURRENT.store(0, Ordering::Relaxed);
}

pub fn program_started() {
    CLIENT_START_TIME.store(now_millis(), Ordering::SeqCst);
    CLIENT_RUNNING.store(true, Ordering::SeqCst);
    set_program_status("Running");
}

pub fn program_suspended() {
    CLIENT_SUSPENDED.store(true, Ordering::SeqCst);
    set_program_status("Suspended");
}

pub fn program_resumed() {
    CLIENT_SUSPENDED.store(false, Ordering::SeqCst);
    set_program_status("Running");
}

pub fn server_contact() {
    LAST_SERVER_CONTACT.store(now_millis() / 1000, Ordering::SeqCst);
}

pub fn file_sent() {
    FILES_SENT.fetch_add(1, Ordering::Relaxed);
}

pub fn file_rcvd() {
    FILES_RCVD.fetch_add(1, Ordering::Relaxed);
}

pub fn bytes_sent(b: usize) {
    // as in Java, nothing is counted unless the history is tracked
    // called for every write of every connection, so only atomics here
    if !HISTORY_TRACKED.load(Ordering::Relaxed) {
        return;
    }
    if CLIENT_RUNNING.load(Ordering::Relaxed) {
        BYTES_SENT.fetch_add(b as i64, Ordering::Relaxed);
        BYTES_SENT_CURRENT.fetch_add(b as i64, Ordering::Relaxed);
    }
}

pub fn bytes_rcvd(b: usize) {
    if CLIENT_RUNNING.load(Ordering::Relaxed) {
        BYTES_RCVD.fetch_add(b as i64, Ordering::Relaxed);
    }
}

pub fn set_cache_count(count: i64) {
    CACHE_COUNT.store(count, Ordering::Relaxed);
}

pub fn set_cache_size(size: i64) {
    CACHE_SIZE.store(size, Ordering::Relaxed);
}

pub fn set_open_connections(conns: usize) {
    OPEN_CONNECTIONS.store(conns as i32, Ordering::Relaxed);
}

pub fn is_client_running() -> bool {
    CLIENT_RUNNING.load(Ordering::Relaxed)
}

pub fn is_client_suspended() -> bool {
    CLIENT_SUSPENDED.load(Ordering::Relaxed)
}

pub fn program_status() -> String {
    PROGRAM_STATUS.lock().unwrap().clone()
}

pub fn uptime_secs() -> f64 {
    if is_client_running() {
        (now_millis() - CLIENT_START_TIME.load(Ordering::Relaxed)) as f64 / 1000.0
    } else {
        0.0
    }
}

pub fn files_sent() -> i64 {
    FILES_SENT.load(Ordering::Relaxed)
}

pub fn files_rcvd() -> i64 {
    FILES_RCVD.load(Ordering::Relaxed)
}

pub fn bytes_sent_total() -> i64 {
    BYTES_SENT.load(Ordering::Relaxed)
}

pub fn bytes_rcvd_total() -> i64 {
    BYTES_RCVD.load(Ordering::Relaxed)
}

pub fn bytes_sent_history() -> Option<Vec<i64>> {
    let mut h = BYTES_SENT_HISTORY.lock().unwrap().clone()?;
    h[0] = BYTES_SENT_CURRENT.load(Ordering::Relaxed);
    Some(h)
}

pub fn bytes_sent_per_sec() -> i64 {
    let up = uptime_secs();
    if up > 0.0 {
        (bytes_sent_total() as f64 / up) as i64
    } else {
        0
    }
}

pub fn bytes_rcvd_per_sec() -> i64 {
    let up = uptime_secs();
    if up > 0.0 {
        (bytes_rcvd_total() as f64 / up) as i64
    } else {
        0
    }
}

pub fn cache_count() -> i64 {
    CACHE_COUNT.load(Ordering::Relaxed)
}

pub fn cache_size() -> i64 {
    CACHE_SIZE.load(Ordering::Relaxed)
}

pub fn cache_free() -> i64 {
    settings::disk_limit_bytes() - cache_size()
}

pub fn cache_fill() -> f32 {
    let limit = settings::disk_limit_bytes();
    if limit != 0 {
        cache_size() as f32 / limit as f32
    } else {
        0.0
    }
}

pub fn open_connections() -> usize {
    OPEN_CONNECTIONS.load(Ordering::Relaxed).max(0) as usize
}

pub fn last_server_contact() -> i64 {
    LAST_SERVER_CONTACT.load(Ordering::Relaxed)
}
