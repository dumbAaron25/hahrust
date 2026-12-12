//! The bytes-sent graph data of `HHControlPane.GraphPane`.

/// Number of points on the graph: the 360 past ten-second slots of the history, less the
/// five that start the first one-minute average.
pub const POINTS: usize = 354;

/// One-minute moving averages of the bytes sent over the last hour, oldest first, as
/// fractions of the graph height, and the speed at the top of the graph in KB/s.
pub struct GraphData {
    pub heights: Vec<f32>,
    pub peak_kbps: i64,
}

/// `history` is `Stats.getBytesSentHistory()`: 361 slots of ten seconds, index 0 being the
/// current, still filling one.
pub fn compute(history: Option<&[i64]>) -> GraphData {
    let mut heights = vec![0.0; POINTS];
    let mut max_per_minute: f64 = 6_000_000.0;

    if let Some(h) = history.filter(|h| h.len() >= 361) {
        let initial: f64 = h[355..=360].iter().map(|&b| b as f64).sum();

        let mut last_minute = initial;
        for i in (7..=360).rev() {
            last_minute += (h[i - 6] - h[i]) as f64;
            max_per_minute = max_per_minute.max(last_minute);
        }

        // round the scale up to a multiple of 20 KB/s
        max_per_minute = 1_200_000.0 * (max_per_minute / 1_200_000.0).ceil();

        let mut last_minute = initial;
        for (n, i) in (7..=360).rev().enumerate() {
            last_minute += (h[i - 6] - h[i]) as f64;
            heights[n] = (last_minute / max_per_minute) as f32;
        }
    }

    GraphData {
        heights,
        peak_kbps: (max_per_minute / 60_000.0) as i64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_history_gives_a_flat_line_at_100_kbps() {
        let g = compute(None);
        assert_eq!(g.heights.len(), POINTS);
        assert!(g.heights.iter().all(|&h| h == 0.0));
        assert_eq!(g.peak_kbps, 100);
    }

    #[test]
    fn scale_rounds_up_to_20_kbps_steps() {
        // 1 MB in every ten-second slot is 6 MB a minute: the 100 KB/s floor
        let mut h = vec![1_000_000i64; 361];
        assert_eq!(compute(Some(&h)).peak_kbps, 100);

        // one burst of 7 MB: the scale goes to 7.2 MB a minute, 120 KB/s
        h.fill(0);
        h[100] = 7_000_000;
        let g = compute(Some(&h));
        assert_eq!(g.peak_kbps, 120);
        let top = g.heights.iter().cloned().fold(0.0, f32::max);
        assert!((top - 7.0 / 7.2).abs() < 1e-6);
        // the burst stays in the moving average for six slots
        assert_eq!(g.heights.iter().filter(|&&x| x > 0.0).count(), 6);
    }
}
