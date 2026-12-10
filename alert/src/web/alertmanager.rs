//! Alertmanager webhook types. This module only translates Alertmanager's
//! schema into [`Alert`]; the editing and state live in
//! [`crate::streams::alerts`].

use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};

use serde::Deserialize;

use crate::alert::{Alert, Source};

#[derive(Debug, Deserialize)]
pub struct Payload {
    #[serde(default)]
    #[allow(dead_code)]
    pub status: String,
    #[serde(default)]
    pub alerts: Vec<AmAlert>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AmAlert {
    pub status: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub annotations: BTreeMap<String, String>,
    #[serde(default)]
    #[allow(dead_code)]
    pub starts_at: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    pub ends_at: Option<String>,
    #[serde(default, rename = "generatorURL")]
    pub generator_url: Option<String>,
    #[serde(default)]
    pub fingerprint: Option<String>,
}

impl Payload {
    pub fn into_alerts(self) -> Vec<Alert> {
        self.alerts.into_iter().map(AmAlert::into_alert).collect()
    }
}

impl AmAlert {
    fn into_alert(self) -> Alert {
        let name = self
            .labels
            .get("alertname")
            .cloned()
            .unwrap_or_else(|| "alert".to_string());

        let fingerprint = self.fingerprint.clone().unwrap_or_else(|| {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            self.labels.hash(&mut h);
            format!("{:016x}", h.finish())
        });

        let mut lines: Vec<String> = Vec::new();
        if let Some(severity) = self.labels.get("severity") {
            lines.push(format!("severity: {severity}"));
        }
        if let Some(summary) = self.annotations.get("summary") {
            lines.push(summary.clone());
        }
        if let Some(description) = self.annotations.get("description") {
            if !lines.iter().any(|l| l == description) {
                lines.push(description.clone());
            }
        }
        if let Some(strategy) = self.labels.get("strategy") {
            lines.push(format!("strategy: {strategy}"));
        }

        Alert {
            source: Source::Metric,
            key: format!("metric:{name}:{fingerprint}"),
            title: name,
            body: lines.join("\n"),
            firing: self.status == "firing",
            link: self.generator_url,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"{
        "version": "4",
        "status": "firing",
        "alerts": [{
            "status": "firing",
            "labels": {"alertname": "StrategyThreadDead", "severity": "critical", "strategy": "example_strategy"},
            "annotations": {"summary": "thread stopped", "description": "no bars for 2m"},
            "startsAt": "2026-12-09T00:00:00Z",
            "generatorURL": "http://prom/graph",
            "fingerprint": "abc123"
        }]
    }"#;

    #[test]
    fn translates_alertmanager_payload() {
        let p: Payload = serde_json::from_str(SAMPLE).unwrap();
        let alerts = p.into_alerts();
        assert_eq!(alerts.len(), 1);
        let a = &alerts[0];
        assert_eq!(a.source, Source::Metric);
        assert_eq!(a.key, "metric:StrategyThreadDead:abc123");
        assert_eq!(a.title, "StrategyThreadDead");
        assert!(a.body.contains("severity: critical"));
        assert!(a.body.contains("no bars for 2m"));
        assert_eq!(a.link.as_deref(), Some("http://prom/graph"));
        assert!(a.firing);
    }

    #[test]
    fn missing_fingerprint_falls_back_to_labels_hash() {
        let json = SAMPLE.replace(r#", "fingerprint": "abc123""#, "");
        let p: Payload = serde_json::from_str(&json).unwrap();
        let a = &p.into_alerts()[0];
        assert!(a.key.starts_with("metric:StrategyThreadDead:"));
        assert!(a.key.len() > "metric:StrategyThreadDead:".len());
    }
}
