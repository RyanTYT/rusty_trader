//! HTML rendering helpers: escaping and chunking. Telegram caps a message at
//! 4096 characters and rejects unbalanced tags, so long messages are split on
//! line boundaries and any open `<pre>` is closed and reopened.

/// Telegram allows only three HTML entities.
pub fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            other => out.push(other),
        }
    }
    out
}

/// Truncate on a character boundary, appending an ellipsis.
pub fn truncate(s: &str, max_chars: usize) -> String {
    let mut out: String = s.chars().take(max_chars).collect();
    if s.chars().count() > max_chars {
        out.push('…');
    }
    out
}

/// Split already-escaped HTML into chunks Telegram will accept.
pub fn chunk(html: &str, limit: usize) -> Vec<String> {
    if html.chars().count() <= limit {
        return vec![html.to_string()];
    }

    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut pre_open = false;

    for line in html.split('\n') {
        let extra = line.chars().count() + 1;
        if current.chars().count() + extra > limit && !current.is_empty() {
            if pre_open {
                current.push_str("</pre>");
            }
            chunks.push(std::mem::take(&mut current));
            if pre_open {
                current.push_str("<pre>");
            }
        }
        current.push_str(line);
        current.push('\n');
        pre_open ^= line.contains("<pre>");
        pre_open ^= line.contains("</pre>");
    }

    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_only_the_three_entities() {
        assert_eq!(escape("a<b>&c"), "a&lt;b&gt;&amp;c");
        assert_eq!(escape("'\"x"), "'\"x");
    }

    #[test]
    fn short_text_is_one_chunk() {
        assert_eq!(chunk("abc", 100), vec!["abc".to_string()]);
    }

    #[test]
    fn long_text_splits_on_lines_and_keeps_pre_balanced() {
        let body = (0..200).map(|i| format!("line {i}")).collect::<Vec<_>>().join("\n");
        let html = format!("<pre>{body}</pre>");
        let parts = chunk(&html, 120);
        assert!(parts.len() > 1);
        for p in &parts {
            assert_eq!(p.matches("<pre>").count(), p.matches("</pre>").count());
            assert!(p.chars().count() <= 130);
        }
    }

    #[test]
    fn truncate_respects_char_boundaries() {
        assert_eq!(truncate("héllo", 3), "hél…");
        assert_eq!(truncate("abc", 10), "abc");
    }
}
