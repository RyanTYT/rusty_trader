//! Unicode sparklines: a one-line time series that reads on a phone.

const LEVELS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];

/// Map values onto eight block heights. Flat series render mid-height; empty
/// input renders an empty string (callers print a dash instead).
pub fn sparkline(values: &[f64]) -> String {
    let vals: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
    if vals.is_empty() {
        return String::new();
    }

    let (mut min, mut max) = (f64::INFINITY, f64::NEG_INFINITY);
    for v in &vals {
        min = min.min(*v);
        max = max.max(*v);
    }

    let span = max - min;
    vals.iter()
        .map(|v| {
            if span <= f64::EPSILON {
                LEVELS[3]
            } else {
                let idx = ((v - min) / span * (LEVELS.len() - 1) as f64).round() as usize;
                LEVELS[idx.min(LEVELS.len() - 1)]
            }
        })
        .collect()
}

/// Trailing mean over up to `window` points. Used by phase 3 charts.
#[allow(dead_code)]
pub fn trailing_mean(values: &[f64], window: usize) -> Option<f64> {
    let vals: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
    if vals.is_empty() || window == 0 {
        return None;
    }
    let tail = &vals[vals.len().saturating_sub(window)..];
    Some(tail.iter().sum::<f64>() / tail.len() as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flat_series_renders_mid_blocks() {
        assert_eq!(sparkline(&[2.0, 2.0, 2.0]), "▄▄▄");
    }

    #[test]
    fn rising_series_rises() {
        let s = sparkline(&[0.0, 1.0]);
        let mut chars = s.chars();
        assert_eq!(chars.next().unwrap(), '▁');
        assert_eq!(chars.next().unwrap(), '█');
    }

    #[test]
    fn nan_is_ignored() {
        assert_eq!(sparkline(&[f64::NAN, 1.0, 1.0]).chars().count(), 2);
    }

    #[test]
    fn empty_is_empty() {
        assert!(sparkline(&[]).is_empty());
        assert_eq!(trailing_mean(&[], 5), None);
    }

    #[test]
    fn trailing_mean_uses_tail() {
        assert_eq!(trailing_mean(&[10.0, 2.0, 4.0], 2), Some(3.0));
    }
}
