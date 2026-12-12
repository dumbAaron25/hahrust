//! Port of `HTTPBandwidthMonitor`: keeps outgoing (or downloaded) bytes under the
//! throttle by splitting each second into 50 ticks.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::Mutex;

use crate::settings;

const TIME_RESOLUTION: i64 = 50;
const WINDOW_LENGTH: i64 = 5;

struct Ticks {
    bytes: [i64; TIME_RESOLUTION as usize],
    seconds: [i64; TIME_RESOLUTION as usize],
}

pub struct BandwidthMonitor {
    millis_per_tick: i64,
    bytes_per_tick: i64,
    ticks: Mutex<Ticks>,
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl Default for BandwidthMonitor {
    fn default() -> Self {
        Self::new()
    }
}

impl BandwidthMonitor {
    /// A monitor for the current `throttle_bytes` setting.
    pub fn new() -> Self {
        Self::with_rate(settings::throttle_bytes_per_sec() as i64)
    }

    pub fn with_rate(bytes_per_sec: i64) -> Self {
        BandwidthMonitor {
            // integer division, as in Java
            bytes_per_tick: bytes_per_sec / TIME_RESOLUTION,
            millis_per_tick: 1000 / TIME_RESOLUTION,
            ticks: Mutex::new(Ticks {
                bytes: [0; TIME_RESOLUTION as usize],
                seconds: [0; TIME_RESOLUTION as usize],
            }),
        }
    }

    /// Waits until `bytecount` more bytes may be sent, then books them.
    ///
    /// Like the Java `synchronized` method, the lock is held while waiting, so callers
    /// are served one at a time.
    pub async fn wait_for_quota(&self, bytecount: usize) {
        let mut t = self.ticks.lock().await;
        let bpt = self.bytes_per_tick as f64;

        loop {
            let now = now_millis();
            let current_second = now / 1000;
            let current_tick = (now - current_second * 1000) / self.millis_per_tick;
            let (mut this_tick, mut last_window, mut last_second) = (0i64, 0i64, 0i64);

            for counter in (current_tick - TIME_RESOLUTION + 1)..=current_tick {
                let (index, valid_second) = if counter < 0 {
                    (TIME_RESOLUTION + counter, current_second - 1)
                } else {
                    (counter, current_second)
                };
                let index = index as usize;

                if t.seconds[index] == valid_second {
                    if counter == current_tick {
                        this_tick += t.bytes[index];
                    } else {
                        if counter >= current_tick - WINDOW_LENGTH {
                            last_window += t.bytes[index];
                        }
                        last_second += t.bytes[index];
                    }
                }
            }

            if this_tick as f64 > bpt * 1.1
                || last_window as f64 > bpt * WINDOW_LENGTH as f64 * 1.05
                || last_second > self.bytes_per_tick * TIME_RESOLUTION
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }

            let ct = current_tick as usize;
            if t.seconds[ct] != current_second {
                t.seconds[ct] = current_second;
                t.bytes[ct] = 0;
            }
            t.bytes[ct] += bytecount as i64;
            return;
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
}
