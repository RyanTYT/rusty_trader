//! The bundle of broker-side data capabilities the consolidator reads through.
//!
//! [`DataBroker`] is deliberately a *bundle* rather than a new capability: it
//! adds nothing to [`PriceSource`] or [`ContractBroker`], it only names the
//! combination and gives tests one type parameter to substitute.
//!
//! [`Consolidator`](crate::market_data::consolidator::Consolidator) defaults to
//! [`DefaultDataBroker`], so live code keeps writing `Consolidator` and
//! `Arc<Consolidator>`; tests write `Consolidator<FakeBroker>`.

use std::sync::Arc;

use ibapi::Client;

use crate::broker::{contract_broker::ContractBroker, price_source::PriceSource};

/// Everything the consolidator needs from the broker: prices, historical bars
/// and contract details.
///
/// Implementors must be cheap to clone (`Arc`-like); the consolidator clones
/// the broker into memoised closures and spawned tasks.
///
/// ```text
/// pub trait DataBroker: PriceSource + ContractBroker + Clone {
///     // Required method
///     fn disconnect(&self) {}
/// }
/// ```
#[async_trait::async_trait]
pub trait DataBroker: PriceSource + ContractBroker + Clone {
    /// Releases broker resources when the consolidator is dropped.
    ///
    /// The default is a no-op, which is what fakes and replay brokers want.
    async fn disconnect(&self) {}
}

#[async_trait::async_trait]
impl DataBroker for Arc<Client> {
    async fn disconnect(&self) {
        if self.is_connected() {
            (**self).disconnect().await;
        }
    }
}

/// A [`DataBroker`] a live run may copy onto spawned tasks.
///
/// Memoisers and background reads box the broker into `Send` closures, which a
/// replay broker — pinned to its own thread — cannot satisfy.
#[cfg(not(feature = "backtest"))]
pub trait SharedBroker: DataBroker + Send + Sync + 'static {}
#[cfg(not(feature = "backtest"))]
impl<T: DataBroker + Send + Sync + 'static> SharedBroker for T {}

#[cfg(feature = "backtest")]
pub trait SharedBroker: DataBroker {}
#[cfg(feature = "backtest")]
impl<T: DataBroker> SharedBroker for T {}

/// Broker type a plain `Consolidator` uses: the live client, or the replay
/// broker in a backtest build.
#[cfg(not(feature = "backtest"))]
pub type DefaultDataBroker = Arc<Client>;

/// Broker type a plain `Consolidator` uses in a backtest build: the replay
/// client, which implements the same broker-side traits as `Arc<Client>`.
#[cfg(feature = "backtest")]
pub type DefaultDataBroker = Arc<crate::backtester::client::BacktestClient>;
