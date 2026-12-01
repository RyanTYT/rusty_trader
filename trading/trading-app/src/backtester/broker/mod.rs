//! The client's implementations of the broker ports, plus the run-loop trait.
//!
//! [`Backtester`] is what the loop drives; the rest are the [`DataBroker`]
//! surface a strategy's consolidator reads through:
//! [`PriceSource`](crate::broker::price_source::PriceSource),
//! [`ContractBroker`](crate::broker::contract_broker::ContractBroker),
//! [`OrderRouter`](crate::broker::order_router::OrderRouter) and
//! [`DataBroker`](crate::broker::data_broker::DataBroker).
//!
//! [`DataBroker`]: crate::broker::data_broker::DataBroker

pub mod backtester;
pub mod contract_broker;
pub mod data_broker;
pub mod order_router;
pub mod price_source;

pub use backtester::Backtester;
