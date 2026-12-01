//! Ports between the core and the broker client.
//!
//! The engine and the market-data layer never talk to `ibapi` directly. They
//! declare the capabilities they need as small traits implemented for
//! [`ibapi::Client`] or for its live adapters:
//!
//! - [`ContractBroker`](crate::broker::contract_broker::ContractBroker) —
//!   resolve a raw contract into the broker's canonical one.
//! - [`MarketDataFeed`](crate::broker::market_data_feed::MarketDataFeed) —
//!   stream realtime bars.
//! - [`OrderRouter`](crate::broker::order_router::OrderRouter) — place and
//!   cancel orders.
//! - [`PositionsTracker`](crate::broker::positions::PositionsTracker) — stream
//!   executions, open orders, account updates and positions.
//! - [`OrderFeed`](crate::broker::order_feed::OrderFeed) — the account-wide
//!   order-update stream, as a pollable iterator.
//!
//! Live code supplies the implementations; tests and backtests substitute
//! fakes, which is why the traits stay free of database and engine types.
//!
//! Traits that the core implements over its own types stay next to those types:
//! [`PriceSupplier`](crate::market_data::traits::historical_data_supplier::PriceSupplier)
//! and [`GetStrategyValue`](crate::market_data::traits::strategy_value::GetStrategyValue)
//! live with the consolidator.

pub mod contract_broker;
pub mod data_broker;
pub mod market_data_feed;
pub mod order_feed;
pub mod order_router;
pub mod positions;
pub mod price_source;
