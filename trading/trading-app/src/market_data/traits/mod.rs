//! Traits through which market data and strategy values are injected.
//!
//! The rest of the crate depends on these traits rather than on
//! [`ibapi::Client`] or [`Consolidator`](crate::market_data::consolidator::Consolidator)
//! directly. That is what lets tests substitute fakes and the backtester replay
//! data:
//!
//! - [`historical_data_supplier::PriceSupplier`] — current price, plus the
//!   historical-bar population and freshness maintenance driven from it.
//! - [`strategy_value::GetStrategyValue`] — SGD value of a strategy's positions.
//!
//! Contract resolution ([`ContractBroker`](crate::broker::contract_broker::ContractBroker))
//! lives in [`crate::broker`] with the client-facing traits; it is not a
//! market-data read.
//!
//! `available_funds.rs` is **disabled** (its `pub mod` line is commented out):
//! the `AccountTracker`/available-funds listener is not part of the compiled
//! crate today, so do not rely on it.

// pub mod available_funds;
pub mod historical_data_supplier;
pub mod strategy_value;
