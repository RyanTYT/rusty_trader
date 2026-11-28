//! Ports between the execution engine and the broker client.
//!
//! The engine never talks to `ibapi` directly. It asks for two capabilities:
//! placing and cancelling orders ([`OrderRouter`](crate::broker::order_router::OrderRouter)) and streaming
//! executions, open orders, account updates and positions
//! ([`PositionsTracker`](crate::broker::positions::PositionsTracker)). Live code supplies the `Client`;
//! tests and backtests supply fakes, which is why the traits are small and
//! free of database or engine types.
//!
//! Only **client-facing** ports live here. Traits that the core implements over
//! its own types stay next to those types — [`PriceSupplier`](crate::market_data::traits::current_price::PriceSupplier),
//! [`ContractBroker`](crate::market_data::traits::contracts::ContractBroker) and
//! [`GetStrategyValue`](crate::market_data::traits::strategy_value::GetStrategyValue)
//! stay with the consolidator.

pub mod order_router;
pub mod positions;
