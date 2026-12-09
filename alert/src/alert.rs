//! Two kinds of alert reach this bot and they must never be confused: the
//! [`streams`](crate::streams) side watches the process itself (threads, logs,
//! bars) and is authoritative; the [`web`](crate::web) side receives whatever
//! Prometheus already classified as an alert through Alertmanager. The source
//! is part of the message registry key, so one can never adopt the other's
//! message.

/// Where an alert came from. Rendered as the message prefix and stored in
/// sqlite so `/status` can separate "broken" from "slow".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// Watched by this bot: thread death, ERROR/panic lines, missed bars.
    System,
    /// Delivered by Alertmanager from a Prometheus rule.
    Metric,
}

impl Source {
    pub fn badge(self) -> &'static str {
        match self {
            Source::System => "⛔ SYSTEM",
            Source::Metric => "📊 METRIC",
        }
    }

    /// Stable string for sqlite; never render this.
    pub fn label(self) -> &'static str {
        match self {
            Source::System => "system",
            Source::Metric => "metric",
        }
    }
}

/// A single alert occurrence, source-agnostic.
#[derive(Debug, Clone)]
pub struct Alert {
    pub source: Source,
    /// Registry key: `sys:<kind>:<key>` or `metric:<alertname>:<fingerprint>`.
    pub key: String,
    pub title: String,
    pub body: String,
    /// `false` means this occurrence resolves the alert.
    pub firing: bool,
    /// Optional link (Alertmanager `generatorURL`, log query, ...).
    pub link: Option<String>,
}

impl Alert {
    pub fn system(key: impl Into<String>, title: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            source: Source::System,
            key: format!("sys:{}", key.into()),
            title: title.into(),
            body: body.into(),
            firing: true,
            link: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_keys_are_namespaced() {
        let a = Alert::system("thread:abc", "t", "b");
        assert_eq!(a.key, "sys:thread:abc");
        assert!(a.firing);
    }
}
