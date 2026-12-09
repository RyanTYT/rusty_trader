//! Monospace two-column layout for `<pre>` blocks.

/// Align a label/value list. Used by phase 2 (`/logs`).
#[allow(dead_code)]
/// Align a label/value list; the label column is sized to the longest label.
pub fn kv(rows: &[(&str, String)]) -> String {
    let width = rows.iter().map(|(k, _)| k.chars().count()).max().unwrap_or(0);
    let mut out = String::new();
    for (k, v) in rows {
        out.push_str(&format!("{k:<width$}  {v}\n", width = width));
    }
    out.pop();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pads_to_longest_label() {
        let s = kv(&[("a", "1".into()), ("bbb", "2".into())]);
        assert_eq!(s, "a    1\nbbb  2");
    }
}
