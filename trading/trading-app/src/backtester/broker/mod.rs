//! Broker-side trait implementations and the [`Backtester`] trait.
//!
//! The trait implementations live here; the values they operate on live in
//! [`crate::backtester::client`].

pub mod contract_broker;
pub mod data_broker;
pub mod order_router;
pub mod price_source;
