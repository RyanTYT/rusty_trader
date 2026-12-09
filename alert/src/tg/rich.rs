//! Rich-message HTML (Bot API 10.1): native tables for the command replies,
//! plus a flattening path so a rejected rich message still renders as text.
//!
//! Only the small subset Telegram needs is generated here: tables, headings,
//! bold and paragraphs. Cells carry plain escaped text, never nested markup,
//! which keeps `plain_from_html` a simple scanner rather than a parser.

use crate::tg::render::escape;

#[derive(Clone, Copy)]
pub enum Align {
    Left,
    Center,
    Right,
}

impl Align {
    fn attr(self) -> &'static str {
        match self {
            Align::Left => "left",
            Align::Center => "center",
            Align::Right => "right",
        }
    }
}

/// `<table bordered striped><caption>…</caption>…`, the native rich table.
pub fn table(
    headers: &[&str],
    rows: &[Vec<String>],
    aligns: &[Align],
    caption: Option<&str>,
    compact: bool,
) -> String {
    let mut out = String::from("<table bordered striped");
    if compact {
        out.push_str(" compact");
    }
    out.push('>');
    if let Some(caption) = caption {
        out.push_str(&format!("<caption>{}</caption>", escape(caption)));
    }
    out.push_str("<tr>");
    for (index, header) in headers.iter().enumerate() {
        out.push_str(&format!(
            "<th align=\"{}\">{}</th>",
            align_at(aligns, index).attr(),
            escape(header)
        ));
    }
    out.push_str("</tr>");
    for row in rows {
        out.push_str("<tr>");
        for (index, cell) in row.iter().enumerate() {
            out.push_str(&format!(
                "<td align=\"{}\">{}</td>",
                align_at(aligns, index).attr(),
                escape(cell)
            ));
        }
        out.push_str("</tr>");
    }
    out.push_str("</table>");
    out
}

fn align_at(aligns: &[Align], index: usize) -> Align {
    aligns.get(index).copied().unwrap_or(Align::Left)
}

/// The text-mode fallback for a rich message: the flattened document, escaped
/// and wrapped so Telegram renders the column padding.
pub fn plain_block(html: &str) -> String {
    format!("<pre>{}</pre>", escape(&plain_from_html(html)))
}

/// Flatten a rich document into monospace-friendly plain text: tables become
/// aligned columns, headings become `— title —`, everything else loses its
/// tags. Callers `escape` the result before sending it inside `<pre>`.
pub fn plain_from_html(html: &str) -> String {
    let with_tables = convert_tables(html);
    let mut out = String::new();
    let mut rest = with_tables.as_str();
    while let Some(start) = rest.find(['<', '&']) {
        out.push_str(&rest[..start]);
        let at = &rest[start..];
        if at.starts_with('&') {
            let (decoded, len) = unescape_at(at);
            out.push_str(&decoded);
            rest = &at[len..];
            continue;
        }
        let Some(end) = at.find('>') else {
            out.push_str(at);
            return tidy(&out);
        };
        let tag = &at[1..end];
        let name = tag
            .trim_start_matches('/')
            .split([' ', '/'])
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();
        let heading = heading_level(&name).is_some();
        if heading && !tag.starts_with('/') {
            out.push_str("\n— ");
        } else if heading {
            out.push_str(" —\n");
        } else if tag.starts_with('/') && matches!(name.as_str(), "p" | "div" | "li" | "tr") {
            out.push('\n');
        } else if name == "br" {
            out.push('\n');
        }
        rest = &at[end + 1..];
    }
    out.push_str(rest);
    tidy(&out)
}

fn heading_level(name: &str) -> Option<usize> {
    let digits = name.strip_prefix('h')?;
    let level: usize = digits.parse().ok()?;
    (1..=6).contains(&level).then_some(level)
}

fn tidy(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut blank = 0;
    for line in text.lines() {
        let line = line.trim_end();
        if line.trim().is_empty() {
            blank += 1;
            if blank > 1 {
                continue;
            }
        } else {
            blank = 0;
        }
        out.push_str(line);
        out.push('\n');
    }
    out.trim().to_string()
}

/// Replace every `<table>…</table>` with an aligned monospace rendering.
fn convert_tables(html: &str) -> String {
    let mut out = String::new();
    let mut rest = html;
    while let Some(start) = rest.find("<table") {
        out.push_str(&rest[..start]);
        let tail = &rest[start..];
        let Some(end) = tail.find("</table>") else {
            out.push_str(tail);
            return out;
        };
        out.push_str(&table_to_text(&tail[..end + "</table>".len()]));
        rest = &tail[end + "</table>".len()..];
    }
    out.push_str(rest);
    out
}

fn table_to_text(table: &str) -> String {
    let caption = table
        .find("<caption>")
        .and_then(|start| {
            let body = &table[start + "<caption>".len()..];
            body.find("</caption>")
                .map(|end| plain_inline(&body[..end]))
        })
        .unwrap_or_default();

    let mut rows: Vec<Vec<String>> = Vec::new();
    for row in table.split("<tr>").skip(1) {
        let row = row.split("</tr>").next().unwrap_or(row);
        let mut cells = Vec::new();
        let mut rest = row;
        loop {
            let (open, close) = match (rest.find("<td"), rest.find("<th")) {
                (Some(td), Some(th)) if td < th => (td, "</td>"),
                (_, Some(th)) => (th, "</th>"),
                (Some(td), None) => (td, "</td>"),
                (None, None) => break,
            };
            let Some(head) = rest[open..].find('>') else { break };
            let body = &rest[open + head + 1..];
            let Some(end) = body.find(close) else { break };
            cells.push(plain_inline(&body[..end]));
            rest = &body[end + close.len()..];
        }
        if !cells.is_empty() {
            rows.push(cells);
        }
    }
    if rows.is_empty() {
        return caption;
    }

    let columns = rows.iter().map(Vec::len).max().unwrap_or(0);
    let mut widths = vec![0usize; columns];
    for row in &rows {
        for (index, cell) in row.iter().enumerate() {
            widths[index] = widths[index].max(cell.chars().count());
        }
    }
    let numeric = (0..columns)
        .map(|column| {
            rows.iter()
                .filter_map(|row| row.get(column))
                .all(|cell| cell.trim().parse::<f64>().is_ok())
        })
        .collect::<Vec<_>>();

    let mut out = String::new();
    if !caption.is_empty() {
        out.push_str(&caption);
        out.push('\n');
    }
    for row in &rows {
        let line = (0..columns)
            .map(|column| {
                let cell = row.get(column).cloned().unwrap_or_default();
                let pad = widths[column].saturating_sub(cell.chars().count());
                if numeric[column] {
                    format!("{}{}", " ".repeat(pad), cell)
                } else {
                    format!("{}{}", cell, " ".repeat(pad))
                }
            })
            .collect::<Vec<_>>()
            .join("  ");
        out.push_str(line.trim_end());
        out.push('\n');
    }
    out
}

/// Cells and captions carry only escaped text, so this stays trivial.
fn plain_inline(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find('&') {
        out.push_str(&rest[..start]);
        let (decoded, len) = unescape_at(&rest[start..]);
        out.push_str(&decoded);
        rest = &rest[start + len..];
    }
    out.push_str(rest);
    out.trim().to_string()
}

fn unescape_at(text: &str) -> (String, usize) {
    for (entity, decoded) in [
        ("&lt;", "<"),
        ("&gt;", ">"),
        ("&quot;", "\""),
        ("&apos;", "'"),
        ("&amp;", "&"),
    ] {
        if let Some(rest) = text.strip_prefix(entity) {
            let _ = rest;
            return (decoded.to_string(), entity.len());
        }
    }
    ("&".to_string(), 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_renders_attributes_and_escapes_cells() {
        let html = table(
            &["Symbol", "Qty"],
            &[vec!["A&B".into(), "<10>".into()]],
            &[Align::Left, Align::Right],
            Some("positions"),
            true,
        );
        assert!(html.starts_with("<table bordered striped compact><caption>positions</caption>"));
        assert!(html.contains("<th align=\"left\">Symbol</th>"));
        assert!(html.contains("<th align=\"right\">Qty</th>"));
        assert!(html.contains("<td align=\"left\">A&amp;B</td>"));
        assert!(html.contains("<td align=\"right\">&lt;10&gt;</td>"));
    }

    #[test]
    fn table_flattens_to_aligned_columns() {
        let html = table(
            &["Symbol", "SGD"],
            &[
                vec!["AAPL".into(), "1234.50".into()],
                vec!["MSFT".into(), "9.10".into()],
            ],
            &[Align::Left, Align::Right],
            Some("positions"),
            false,
        );
        let text = plain_from_html(&format!("<b>head</b>\n{html}\n<b>foot</b>"));
        assert!(text.contains("positions"));
        assert!(text.contains("AAPL") && text.contains("1234.50"), "{text}");
        assert!(text.contains("MSFT") && text.contains("9.10"), "{text}");
        assert!(!text.contains('<'));
        assert!(text.contains("head") && text.contains("foot"));
    }

    #[test]
    fn headings_and_entities_survive_flattening() {
        let text = plain_from_html("<h3>Account &amp; Co</h3><p>a &lt; b</p>");
        assert!(text.contains("— Account & Co —"), "{text}");
        assert!(text.contains("a < b"), "{text}");
    }
}
