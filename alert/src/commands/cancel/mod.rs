//! `/cancel <id> [, <id> ...]` — closes still-open journal entries.
//!
//! Ids are accepted comma- or space-separated (`/cancel 12 13`, `/cancel 12,13`,
//! `/cancel 12, 13`), duplicates collapse, and anything that is not a positive
//! integer is reported back instead of silently dropped.

use anyhow::Result;

use crate::db;
use crate::state::Shared;

pub async fn run(state: &Shared, args: &[&str]) -> Result<String> {
    let mut ids: Vec<i64> = Vec::new();
    let mut junk: Vec<String> = Vec::new();
    for token in args
        .iter()
        .flat_map(|arg| arg.split(','))
        .map(str::trim)
        .filter(|token| !token.is_empty())
    {
        match token.parse::<i64>() {
            Ok(id) if id > 0 => {
                if !ids.contains(&id) {
                    ids.push(id);
                }
            }
            _ => junk.push(token.to_string()),
        }
    }

    if ids.is_empty() {
        let mut out = "<b>usage</b> <code>/cancel &lt;id&gt; [, &lt;id&gt; ...]</code>".to_string();
        if !junk.is_empty() {
            out.push_str(&format!(
                "\nignored: <code>{}</code>",
                crate::tg::render::escape(&junk.join(", "))
            ));
        }
        return Ok(out);
    }

    let cancelled = db::commands::cancel(&state.db, &ids, db::now()).await?;
    let mut out = format!("<b>cancelled {cancelled} of {}</b>", ids.len());
    if !junk.is_empty() {
        out.push_str(&format!(
            " · ignored: <code>{}</code>",
            crate::tg::render::escape(&junk.join(", "))
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    fn parse(args: &[&str]) -> (Vec<i64>, Vec<String>) {
        let mut ids = Vec::new();
        let mut junk = Vec::new();
        for token in args
            .iter()
            .flat_map(|arg| arg.split(','))
            .map(str::trim)
            .filter(|token| !token.is_empty())
        {
            match token.parse::<i64>() {
                Ok(id) if id > 0 => {
                    if !ids.contains(&id) {
                        ids.push(id);
                    }
                }
                _ => junk.push(token.to_string()),
            }
        }
        (ids, junk)
    }

    #[test]
    fn accepts_both_separators_and_dedupes() {
        assert_eq!(parse(&["12,13", "14"]).0, vec![12, 13, 14]);
        assert_eq!(parse(&["12", "12,13,", "13"]).0, vec![12, 13]);
        assert_eq!(parse(&["12, 13"]).0, vec![12, 13]);
    }

    #[test]
    fn reports_junk_and_ignores_non_positive() {
        let (ids, junk) = parse(&["abc", "0", "-2", "7"]);
        assert_eq!(ids, vec![7]);
        assert_eq!(junk, vec!["abc", "0", "-2"]);
    }
}
