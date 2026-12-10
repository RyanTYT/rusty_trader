//! Prometheus HTTP client. The bot never scrapes hotpath itself in phase 1:
//! Prometheus already does, and it owns the history the sparklines need.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use reqwest::Client;
use serde_json::Value;

#[derive(Clone)]
pub struct Prom {
    http: Client,
    base: String,
}

impl Prom {
    pub fn new(base: String) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("reqwest client");
        Self {
            http,
            base: base.trim_end_matches('/').to_string(),
        }
    }

    async fn get(&self, path: &str, params: &[(&str, String)]) -> Result<Value> {
        let resp = self
            .http
            .get(format!("{}{}", self.base, path))
            .query(params)
            .send()
            .await
            .with_context(|| format!("GET {path}"))?;
        if !resp.status().is_success() {
            bail!("prometheus {path} -> {}", resp.status());
        }
        Ok(resp.json::<Value>().await?)
    }

    /// First sample of an instant query, if the series exists.
    pub async fn instant(&self, query: &str) -> Result<Option<f64>> {
        let body = self
            .get("/api/v1/query", &[("query", query.to_string())])
            .await?;
        let Some(result) = body["data"]["result"].as_array() else {
            return Ok(None);
        };
        Ok(result.first().and_then(|s| parse_value(&s["value"])))
    }

    /// All samples of an instant query, labelled for display.
    pub async fn instant_all(&self, query: &str) -> Result<Vec<(String, Option<f64>)>> {
        let body = self
            .get("/api/v1/query", &[("query", query.to_string())])
            .await?;
        let Some(result) = body["data"]["result"].as_array() else {
            return Ok(Vec::new());
        };
        Ok(result
            .iter()
            .map(|s| (label_string(&s["metric"]), parse_value(&s["value"])))
            .collect())
    }

    /// Range query at `step` seconds over the last `minutes`; the first series.
    pub async fn range(&self, query: &str, minutes: i64, step: i64) -> Result<Vec<f64>> {
        let end = now_secs();
        let start = end - minutes * 60;
        let body = self
            .get(
                "/api/v1/query_range",
                &[
                    ("query", query.to_string()),
                    ("start", start.to_string()),
                    ("end", end.to_string()),
                    ("step", step.to_string()),
                ],
            )
            .await?;
        let Some(result) = body["data"]["result"].as_array() else {
            return Ok(Vec::new());
        };
        let Some(values) = result.first().and_then(|s| s["values"].as_array()) else {
            return Ok(Vec::new());
        };
        Ok(values.iter().filter_map(parse_value).collect())
    }

    pub async fn healthy(&self) -> bool {
        match self
            .http
            .get(format!("{}/-/healthy", self.base))
            .send()
            .await
        {
            Ok(resp) => resp.status().is_success(),
            Err(_) => false,
        }
    }
}

fn parse_value(v: &Value) -> Option<f64> {
    match v {
        Value::Array(pair) => pair.get(1)?.as_str()?.parse::<f64>().ok(),
        _ => None,
    }
}

#[allow(dead_code)]
fn label_string(metric: &Value) -> String {
    let Some(map) = metric.as_object() else {
        return String::new();
    };
    map.iter()
        .filter(|(k, _)| k.as_str() != "__name__")
        .filter_map(|(k, v)| v.as_str().map(|v| format!("{k}={v}")))
        .collect::<Vec<_>>()
        .join(" ")
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
