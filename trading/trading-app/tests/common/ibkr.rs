//! IBKR wire-text → typed-value helpers shared by every test suite.
//!
//! The 6.x types are newtypes and enums (`Expiry`, `ExpirationDate`,
//! `OrderStatusKind`) while the fixtures are wire text. This module is the one
//! conversion point: a fixture typo fails here instead of silently
//! round-tripping as `Unknown`.

#![allow(dead_code)] // each test binary includes this file whole.

use ibapi::contracts::{ExpirationDate, Expiry};
use ibapi::orders::OrderStatusKind;
use trading_app::strategy::strategy::StrategyDetails;

/// Fixture text → typed expiry: `YYYYMMDD` (last trade date) or `YYYYMM`
/// (contract month). Panics on a malformed fixture, which is what a test
/// wants.
pub fn expiry(raw: &str) -> Expiry {
    raw.parse()
        .unwrap_or_else(|e| panic!("fixture expiry {raw:?} is not an IBKR expiry: {e}"))
}

/// 8-digit date for `Contract::option`, whose signature rejects a bare month.
pub fn expiration_date(raw: &str) -> ExpirationDate {
    raw.parse()
        .unwrap_or_else(|e| panic!("fixture expiration {raw:?} is not a date: {e}"))
}

/// Wire text of an optional expiry, for assertions that compare what IBKR
/// prints rather than enum identity.
pub fn expiry_text(value: &Option<Expiry>) -> Option<String> {
    value.as_ref().map(ToString::to_string)
}

/// The minimum `StrategyDetails` needed to attribute a fill in a test.
pub fn details(name: &str) -> StrategyDetails {
    StrategyDetails::new(0, name.to_string(), false, false)
}

/// Wire status text → typed status; unmodelled text is kept verbatim.
pub fn status_kind(raw: &str) -> OrderStatusKind {
    match raw {
        "ApiPending" => OrderStatusKind::ApiPending,
        "PendingSubmit" => OrderStatusKind::PendingSubmit,
        "PendingCancel" => OrderStatusKind::PendingCancel,
        "PreSubmitted" => OrderStatusKind::PreSubmitted,
        "Submitted" => OrderStatusKind::Submitted,
        "ApiCancelled" => OrderStatusKind::ApiCancelled,
        "Cancelled" => OrderStatusKind::Cancelled,
        "Filled" => OrderStatusKind::Filled,
        "Inactive" => OrderStatusKind::Inactive,
        other => OrderStatusKind::Unknown(other.to_string()),
    }
}
