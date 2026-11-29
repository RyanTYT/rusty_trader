//! Backtest execution surface — the order/fill types and the replay client.
//!
//! - [`fill_model`] — pure fill decisions and IBKR commission maths.
//! - [`client`] — `BacktestClient`, the replay stand-in for the live client;
//!   it owns the simulated book and settles fills against DB state.
//! - [`execution_report`] — IBKR-shaped reports for post-commit consumers.
//!
//! Orders reach [`BacktestClient`] through the same
//! [`OrderRouter`](crate::broker::order_router::OrderRouter) port the live
//! client implements, so the order engine is shared by both lanes.

pub mod client;
pub mod execution_report;
pub mod fill_model;

pub use client::{BacktestClient, BacktestConsolidator};
pub use fill_model::CommissionModel;
