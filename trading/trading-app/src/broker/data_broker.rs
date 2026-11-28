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
pub trait DataBroker: PriceSource + ContractBroker + Clone + Send + Sync + 'static {
    /// Releases broker resources when the consolidator is dropped.
    ///
    /// The default is a no-op, which is what fakes and replay brokers want.
    fn disconnect(&self) {}
}

impl DataBroker for Arc<Client> {
    fn disconnect(&self) {
        if self.is_connected() {
            (**self).disconnect();
        }
    }
}

/// Replay broker used by the backtest lane: prices come from the supplied
/// [`PriceSupplier`], validation is a pass-through and historical bars are not
/// available (the replay loader seeds them).
#[cfg(feature = "backtest")]
#[derive(Clone)]
pub struct BacktestDataBroker(
    pub Arc<dyn crate::market_data::traits::historical_data_supplier::PriceSupplier + Send + Sync>,
);

#[cfg(feature = "backtest")]
impl PriceSource for BacktestDataBroker {
    fn get_current_price(
        &self,
        contract: ibapi::prelude::Contract,
        vwap: bool,
    ) -> Result<f64, String> {
        self.0.get_current_price(contract, vwap, &[])
    }

    fn historical_bars(
        &self,
        _request: &crate::broker::price_source::HistoricalBarsRequest,
    ) -> Result<
        Vec<ibapi::market_data::historical::Bar>,
        String,
    > {
        Err("historical bars are not available from the replay broker".to_string())
    }
}

#[cfg(feature = "backtest")]
impl ContractBroker for BacktestDataBroker {
    fn get_validated_contract(
        &self,
        contract: ibapi::prelude::Contract,
    ) -> Option<ibapi::prelude::Contract> {
        Some(contract)
    }

    fn get_contract_details(
        &self,
        _contract: ibapi::prelude::Contract,
    ) -> Option<ibapi::contracts::ContractDetails> {
        None
    }
}

#[cfg(feature = "backtest")]
impl DataBroker for BacktestDataBroker {}

/// Broker type a plain `Consolidator` uses: the live client, or the replay
/// broker in a backtest build.
#[cfg(not(feature = "backtest"))]
pub type DefaultDataBroker = Arc<Client>;

/// Broker type a plain `Consolidator` uses in a backtest build.
#[cfg(feature = "backtest")]
pub type DefaultDataBroker = BacktestDataBroker;
