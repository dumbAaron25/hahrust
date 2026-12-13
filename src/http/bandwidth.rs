//! Port of `HTTPBandwidthMonitor`: keeps outgoing (or downloaded) bytes under the
//! throttle.
//!
//! The Java class splits each second into 50 ticks and makes callers poll, holding its
//! lock while they wait, so every connection queues behind the one that is waiting.
//! This version paces instead: each caller books the next free slot of time on a
//! virtual clock under a short lock, then sleeps until that slot without holding it.
//! Callers are still served in order, and the rate is read from the settings on every
//! call, so a new `throttle_bytes` from the server takes effect at once.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::settings;

/// How far the clock may lag behind now, which allows a short burst after an idle
/// period: at most this much time's worth of bytes go out at once.
const MAX_BURST: Duration = Duration::from_millis(100);

pub struct BandwidthMonitor {
    /// A fixed rate in bytes per second; `None` follows `throttle_bytes`.
    fixed_rate: Option<i64>,
    /// When the bytes booked so far have all been sent, at the current rate.
    next_free: Mutex<Option<Instant>>,
}

impl Default for BandwidthMonitor {
    fn default() -> Self {
        Self::new()
    }
}

impl BandwidthMonitor {
    /// A monitor that follows the `throttle_bytes` setting.
    pub fn new() -> Self {
        BandwidthMonitor {
            fixed_rate: None,
            next_free: Mutex::new(None),
        }
    }

    pub fn with_rate(bytes_per_sec: i64) -> Self {
        BandwidthMonitor {
            fixed_rate: Some(bytes_per_sec),
            next_free: Mutex::new(None),
        }
    }

    fn rate(&self) -> i64 {
        self.fixed_rate
            .unwrap_or_else(|| settings::throttle_bytes_per_sec() as i64)
    }

    /// Books `bytecount` bytes and returns when they may be sent, or `None` to send now.
    fn reserve(&self, bytecount: usize, now: Instant) -> Option<Instant> {
        let rate = self.rate();
        if rate <= 0 {
            // no throttle set (the server always sends one)
            return None;
        }
        let cost = Duration::from_secs_f64(bytecount as f64 / rate as f64);
        let earliest = now.checked_sub(MAX_BURST).unwrap_or(now);

        let mut next_free = self.next_free.lock().unwrap_or_else(|e| e.into_inner());
        let slot = next_free.map_or(earliest, |t| t.max(earliest));
        *next_free = Some(slot + cost);
        (slot > now).then_some(slot)
    }

    /// Waits until `bytecount` more bytes may be sent, then returns. Waiters are served
    /// in the order they call, and none of them holds a lock while waiting.
    pub async fn wait_for_quota(&self, bytecount: usize) {
        if let Some(at) = self.reserve(bytecount, Instant::now()) {
            tokio::time::sleep_until(at.into()).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[tokio::test]
    async fn throttles_to_rate() {
        // 100 KB/s, sending 50 KB in 1460-byte packets should take roughly 0.5 s
        let bwm = BandwidthMonitor::with_rate(100_000);
        let start = Instant::now();
        let mut sent = 0;
        while sent < 50_000 {
            bwm.wait_for_quota(1460).await;
            sent += 1460;
        }
        let el = start.elapsed();
        assert!(el >= Duration::from_millis(300), "{el:?}");
        assert!(el <= Duration::from_millis(1500), "{el:?}");
    }

    #[test]
    fn books_slots_in_order_without_waiting_for_each_other() {
        // 10 KB/s: each 1000-byte booking takes 100 ms of the clock
        let bwm = BandwidthMonitor::with_rate(10_000);
        let now = Instant::now() + Duration::from_secs(1);
        // the burst allowance (100 ms) goes out at once, plus the booking that starts now
        assert_eq!(bwm.reserve(1000, now), None);
        assert_eq!(bwm.reserve(1000, now), None);
        assert_eq!(
            bwm.reserve(1000, now),
            Some(now + Duration::from_millis(100))
        );
        assert_eq!(
            bwm.reserve(1000, now),
            Some(now + Duration::from_millis(200))
        );
        // after a long idle period only the burst allowance carries over
        let later = now + Duration::from_secs(10);
        assert_eq!(bwm.reserve(1000, later), None);
        assert_eq!(bwm.reserve(1000, later), None);
        assert_eq!(
            bwm.reserve(1000, later),
            Some(later + Duration::from_millis(100))
        );
        // no throttle means no waiting
        assert_eq!(BandwidthMonitor::with_rate(0).reserve(1 << 20, now), None);
    }

    #[tokio::test]
    async fn concurrent_senders_share_the_rate() {
        // two senders of 25 KB each at 100 KB/s: about 0.4 s in total, not 0.5 s each
        let bwm = std::sync::Arc::new(BandwidthMonitor::with_rate(100_000));
        let start = Instant::now();
        let tasks: Vec<_> = (0..2)
            .map(|_| {
                let b = std::sync::Arc::clone(&bwm);
                tokio::spawn(async move {
                    for _ in 0..25 {
                        b.wait_for_quota(1000).await;
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
        let el = start.elapsed();
        assert!(el >= Duration::from_millis(300), "{el:?}");
        assert!(el <= Duration::from_millis(1000), "{el:?}");
    }
}
