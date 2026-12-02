//! Live market-data pipeline: IBKR subscriptions in, cached prices and
//! strategy callbacks out.
//!
//! # What the client must provide
//!
//! The read-side facade is [`Consolidator`](crate::market_data::consolidator::Consolidator),
//! generic over the broker it reads through:
//!
//! ```text
//! Consolidator<B: DataBroker, S: ContractScheduler>
//!     B = PriceSource + ContractBroker + Clone   (live: Arc<Client>)
//! ```
//!
//! It is built on three traits and one scheduler:
//!
//! - [`PriceSource`](crate::broker::price_source::PriceSource) — snapshot prices
//!   and raw historical bars; the transport half, no caching.
//! - [`ContractBroker`](crate::broker::contract_broker::ContractBroker) —
//!   validated contracts and contract details.
//! - [`PriceSupplier`](crate::market_data::traits::historical_data_supplier::PriceSupplier)
//!   — the *core-facing* three-argument price read; the consolidator implements
//!   it, strategies consume it.
//! - [`GetStrategyValue`](crate::market_data::traits::strategy_value::GetStrategyValue)
//!   — SGD valuation of positions per strategy, used by the fund ledger.
//!
//! Because `B` is a parameter, the same consolidator works against the live
//! gateway, the replay dataset and a fake; nothing below it knows which.
//!
//! # Layout
//!
//! ```text
//! ibapi Client ──► producer (one thread group) ──► SpmcRingBuffer<Bar>
//!                                                     │        │
//!                                        db consumer ─┘        └─ strategy consumer
//!                                                     │
//!                                        MarketDataHandler.live_prices (60 s TTL)
//! ```
//!
//! - [`producer`](crate::market_data::feed::producer) owns the IBKR realtime-bar
//!   subscriptions and pushes bars into the ring. Producers are *not*
//!   one-per-thread by contract: a producer group handles a batch of
//!   subscriptions.
//! - [`consumer`](crate::market_data::feed::consumer) drains rings.
//!   [`consumer::db_consumer`](crate::market_data::feed::consumer::db_consumer)
//!   batches bars into TimescaleDB and updates the in-memory price cache;
//!   [`consumer::strategy_consumer`](crate::market_data::feed::consumer::strategy_consumer)
//!   hands bars to a running strategy.
//! - [`handler`](crate::market_data::feed) owns the lifetimes of every producer
//!   and consumer created for a set of
//!   [`handler::DataSubscription`](crate::market_data::feed::DataSubscription)s,
//!   and holds the live price cache.
//! - [`consolidator`](crate::market_data::consolidator) is the read-side facade
//!   used by strategies and the server: prices, validated contracts, FX
//!   conversion and strategy values.
//! - [`memoise`](crate::helpers::memoise) is the TTL cache used to avoid
//!   duplicate IBKR round trips.
//! - [`traits`](crate::market_data::traits) holds the core-facing traits
//!   ([`PriceSupplier`](crate::market_data::traits::historical_data_supplier),
//!   [`GetStrategyValue`](crate::market_data::traits::strategy_value), and the
//!   historical-data supplier) that let tests and the backtester replace IBKR.
//!
//! # Invariants
//!
//! - Exactly one [`spmc_ring::ring_buffer::spmc_ring_buffer::SpmcRingBuffer`]
//!   exists per distinct
//!   [`handler::DataSubscription`](crate::market_data::feed::DataSubscription);
//!   repeated `load_all_subscription_producers` calls with an existing
//!   subscription are no-ops.
//! - A subscription's ring has a fixed capacity
//!   ([`handler`](crate::market_data::feed) uses 128 bars) and at most 10
//!   consumers. A full ring applies backpressure to the producer rather than
//!   dropping bars.
//! - [`handler::DataSubscription`](crate::market_data::feed::DataSubscription)
//!   equality is deliberately narrower than
//!   [`ibapi::contracts::Contract`] equality: it ignores fields that do not
//!   change the market-data stream (see its `Hash`/`PartialEq` docs).
//! - Dropping a [`handler::MarketDataHandler`](crate::market_data::feed::MarketDataHandler)
//!   does not stop its threads; call
//!   [`handler::MarketDataHandler::async_drop`](crate::market_data::feed::MarketDataHandler::async_drop)
//!   for a clean shutdown.
//!
//! # Live vs replay
//!
//! This module is the live path. The backtester swaps the *producer* for a
//! dataset and keeps everything above it: the same
//! [`Consolidator`](crate::market_data::consolidator::Consolidator) type,
//! parameterised on [`BacktestClient`](crate::backtester::client::BacktestClient),
//! serves bars and prices to the same strategy code.
//!
//! ```text
//! live:   Consolidator<Arc<Client>, IbkrContractScheduler>
//! replay: Consolidator<Arc<BacktestClient>, IbkrContractScheduler>
//! tests:  Consolidator<Arc<FakeClient>, FakeScheduler>
//! ```

pub mod consolidator;
pub mod feed;
pub mod traits;
