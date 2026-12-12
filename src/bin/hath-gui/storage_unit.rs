//! Port of `StorageUnit`: formats byte counts as "12.34 MB".

const UNITS: [&str; 7] = ["B", "KB", "MB", "GB", "TB", "PB", "EB"];

/// Formats `number` with the largest binary unit it reaches and two decimals.
pub fn format(number: i64) -> String {
    let magnitude = number.unsigned_abs();
    let mut unit = 0;
    while unit + 1 < UNITS.len() && magnitude >= 1u64 << (10 * (unit + 1)) {
        unit += 1;
    }
    let divider = (1u64 << (10 * unit)) as f64;
    format!("{:.2} {}", number as f64 / divider, UNITS[unit])
}

#[cfg(test)]
mod tests {
    use super::format;

    #[test]
    fn picks_the_unit_like_java() {
        assert_eq!(format(0), "0.00 B");
        assert_eq!(format(1023), "1023.00 B");
        assert_eq!(format(1024), "1.00 KB");
        assert_eq!(format(1536), "1.50 KB");
        assert_eq!(format(5 * (1 << 20) + (1 << 19)), "5.50 MB");
        assert_eq!(format(-2048), "-2.00 KB");
        assert_eq!(format(3 << 40), "3.00 TB");
        assert_eq!(format(i64::MAX), "8.00 EB");
        assert_eq!(format(i64::MIN), "-8.00 EB");
    }
}
