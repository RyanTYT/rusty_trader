//! Traits between the core and the broker client.
//!
//! The engine, the market-data layer and the syncer never talk to `ibapi`
//! directly. They declare the capabilities they need as small traits, and a
//! *client* implements them. Three clients exist:
//!
//! | Client | Where | What it is |
//! |---|---|---|
//! | `ibapi::Client` (and `Arc<Client>`) | live | the gateway connection |
//! | [`BacktestClient`](crate::backtester::client::BacktestClient) | replay | a dataset, an order book and per-strategy accounts |
//! | `FakeClient` | tests | a scripted state object (`tests/common/fake_client.rs`) |
//!
//! # The traits
//!
//! | Trait | Capability | Needed by |
//! |---|---|---|
//! | [`OrderRouter`](crate::broker::order_router::OrderRouter) | place and cancel orders | [`OrderEngine`](crate::execution::order_engine::OrderEngine), the allocator |
//! | [`PriceSource`](crate::broker::price_source::PriceSource) | one snapshot price | [`DataBroker`](crate::broker::data_broker::DataBroker), the order engine (entry pricing) |
//! | [`ContractBroker`](crate::broker::contract_broker::ContractBroker) | validate and describe a contract | [`Consolidator`](crate::market_data::consolidator::Consolidator), the order engine |
//! | [`DataBroker`](crate::broker::data_broker::DataBroker) | `PriceSource` + `ContractBroker` + `Clone` | [`Consolidator`](crate::market_data::consolidator::Consolidator) |
//! | [`PositionsTracker`](crate::broker::positions::PositionsTracker) | stream executions, open orders, account updates, positions | the syncer |
//! | [`OrderFeed`](crate::broker::order_feed::OrderFeed) | account-wide order-event iterator | the order-update controller |
//! | [`MarketDataFeed`](crate::broker::market_data_feed::MarketDataFeed) | realtime bar stream per contract | the producer group |
//!
//! # Same client or different clients
//!
//! Nothing requires one object to implement more than the trait its consumer
//! asks for. The [`Consolidator`](crate::market_data::consolidator::Consolidator)
//! is generic over `B: DataBroker`, the
//! [`OrderEngine`](crate::execution::order_engine::OrderEngine) takes its order
//! client (`R: OrderRouter`) and its market client
//! ([`PriceSupplier`](crate::market_data::traits::historical_data_supplier::PriceSupplier))
//! as two separate arguments. Live passes the same `Arc<Client>` to both; the
//! replay passes one `Arc<BacktestClient>` to both; a test may pass two fakes,
//! one that records orders and one that only prices.
//!
//! # Implementing a trait
//!
//! Implementations must stay free of database and engine types — that is what
//! keeps them mockable. Value types that cross the trait (an `OrderIBKR`, a
//! `Contract`) are the only vocabulary shared with the core.
//!
//! Traits the core implements over its own types stay next to those types:
//! [`PriceSupplier`](crate::market_data::traits::historical_data_supplier::PriceSupplier)
//! (the three-argument, consolidator-level price read) and
//! [`GetStrategyValue`](crate::market_data::traits::strategy_value::GetStrategyValue)
//! live with the consolidator, because their implementor is the consolidator,
//! not the client.
//!
//! # Liveness markers
//!
//! [`SharedBroker`](crate::broker::data_broker::SharedBroker) and
//! [`LocalOrderBroker`](crate::execution::order_engine::LocalOrderBroker) are
//! marker traits over the traits. Live builds require `Send + Sync + 'static`
//! because work is spawned onto the runtime; the replay client is pinned to its
//! own OS thread and only requires the capability itself. The markers keep that
//! difference in two named places instead of in every bound.

pub mod contract_broker;
pub mod data_broker;
pub mod market_data_feed;
pub mod order_feed;
pub mod order_router;
pub mod positions;
pub mod price_source;
