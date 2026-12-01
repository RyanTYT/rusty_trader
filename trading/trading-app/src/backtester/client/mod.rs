//! The replay client: bar dataset, accounts and the order book.
//!
//! [`BacktestClient`] is the bottom layer of the backtest lane; [`dataset`]
//! holds the bars it answers analytics from and [`accounts`] the per-strategy
//! ledgers.

pub mod accounts;
pub mod client;
pub mod dataset;

pub use client::{BacktestClient, BacktestConsolidator, FillRecord};
