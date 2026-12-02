//! Backtester integration tests.
//!
//! Mirrors the `src/backtester` layout: `execution` covers the pure fill-model
//! and synthetic-execution helpers, and `support` holds the shared fixtures
//! (contracts, fixed bars, float assertions).
//!
//! Nothing here touches IBKR or the network. No database is used.
//!
//! Run with:
//!   cargo test --test backtester --features backtest

#![cfg(feature = "backtest")]
#![allow(dead_code)]

#[path = "../common/mod.rs"]
mod common;
mod execution;
mod support;
