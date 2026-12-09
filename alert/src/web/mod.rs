//! Inbound HTTP: Alertmanager's webhook receiver and a container healthcheck.
//!
//! The webhook acks immediately — Alertmanager redelivers on non-2xx with
//! backoff, so doing Telegram I/O here would turn one alert into a queue of
//! duplicates.

pub mod alertmanager;

use std::collections::HashMap;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};

use crate::state::Shared;

pub fn router(state: Shared) -> Router {
    Router::new()
        .route("/alert", post(webhook))
        .route("/healthz", get(healthz))
        .with_state(state)
}

async fn healthz() -> &'static str {
    "ok"
}

async fn webhook(
    State(state): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    Json(payload): Json<alertmanager::Payload>,
) -> StatusCode {
    if let Some(expected) = &state.cfg.alert_token {
        if query.get("token").map(String::as_str) != Some(expected.as_str()) {
            tracing::warn!("rejecting alertmanager webhook: bad token");
            return StatusCode::UNAUTHORIZED;
        }
    }

    let mut accepted = 0usize;
    for alert in payload.into_alerts() {
        match state.alerts.try_send(alert) {
            Ok(()) => accepted += 1,
            Err(err) => {
                // Still 200: the alert is in Alertmanager, and the alert
                // stream will re-read state from sqlite. Dropping here only
                // loses one repeat, not the alert.
                tracing::warn!("alert queue full, dropping webhook alert: {err}");
            }
        }
    }

    tracing::info!(accepted, "alertmanager webhook");
    StatusCode::OK
}
