//! Backtest-only helpers: fill models, synthetic executions, brackets, results
//! and the optional chart.

pub mod fill_model;
pub mod synthetic_executions;

pub use fill_model::CommissionModel;
pub mod brackets;
#[cfg(feature = "chart")]
pub mod chart;
pub mod results;
pub mod equity;
