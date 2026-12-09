//! Human-readable numbers, sizes and ages.

pub fn bytes(n: f64) -> String {
    const UNITS: [&str; 4] = ["B", "KiB", "MiB", "GiB"];
    let mut v = n.max(0.0);
    let mut unit = 0;
    while v >= 1024.0 && unit < UNITS.len() - 1 {
        v /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{v:.0} {}", UNITS[unit])
    } else {
        format!("{v:.1} {}", UNITS[unit])
    }
}

pub fn duration(secs: f64) -> String {
    let s = secs.max(0.0) as u64;
    let (d, h, m) = (s / 86_400, (s % 86_400) / 3_600, (s % 3_600) / 60);
    if d > 0 {
        format!("{d}d {h}h {m}m")
    } else if h > 0 {
        format!("{h}h {m}m")
    } else {
        format!("{m}m")
    }
}

/// `then` as an age relative to `now`.
pub fn ago(now: i64, then: i64) -> String {
    if then <= 0 {
        return "-".to_string();
    }
    let delta = (now - then).max(0) as f64;
    if delta < 60.0 {
        format!("{:.0}s ago", delta)
    } else {
        format!("{} ago", duration(delta))
    }
}

/// Compact count: `812`, `12.4k`, `1.2M`. Used by phase 2 (`/logs`).
#[allow(dead_code)]
pub fn num(n: f64) -> String {
    let a = n.abs();
    if a >= 1e6 {
        format!("{:.1}M", n / 1e6)
    } else if a >= 1e4 {
        format!("{:.1}k", n / 1e3)
    } else {
        format!("{n:.0}")
    }
}

/// Exact money with thousands separators and two decimals.
pub fn money(n: f64) -> String {
    let sign = if n < 0.0 { "-" } else { "" };
    let n = n.abs();
    let whole = n.trunc() as u64;
    let cents = ((n.fract() * 100.0).round() as u64) % 100;
    let digits = whole.to_string();
    let mut grouped = String::new();
    for (i, ch) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(ch);
    }
    format!("{sign}{grouped}.{cents:02}")
}

/// Seconds to a millisecond string; `-` when unknown.
pub fn ms(secs: Option<f64>) -> String {
    match secs {
        Some(s) if s.is_finite() => format!("{:.0} ms", s * 1000.0),
        _ => "-".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(bytes(512.0), "512 B");
        assert_eq!(bytes(1536.0), "1.5 KiB");
        assert_eq!(bytes(1024.0 * 1024.0 * 812.0), "812.0 MiB");
    }

    #[test]
    fn ages() {
        let now = 1_000_000;
        assert_eq!(ago(now, now - 5), "5s ago");
        assert_eq!(ago(now, now - 3600), "1h 0m ago");
        assert_eq!(ago(now, 0), "-");
    }

    #[test]
    fn durations() {
        assert_eq!(duration(59.0), "0m");
        assert_eq!(duration(3_600.0 * 25.0), "1d 1h 0m");
    }
}

/// First `max_chars` characters, ellipsised, newlines flattened.
pub fn truncate_line(s: &str, max_chars: usize) -> String {
    let flat = s.replace(['\n', '\r'], " ");
    if flat.chars().count() <= max_chars {
        flat
    } else {
        let mut out: String = flat.chars().take(max_chars.saturating_sub(1)).collect();
        out.push('…');
        out
    }
}

/// `HH:MM:SS` in UTC; timestamps are epoch seconds.
pub fn clock(ts: i64) -> String {
    let s = ts.rem_euclid(86_400);
    format!("{:02}:{:02}:{:02}", s / 3600, (s % 3600) / 60, s % 60)
}
