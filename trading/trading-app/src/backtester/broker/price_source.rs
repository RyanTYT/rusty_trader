//! [`PriceSource`] for the replay client: published closes and the FX map.

use std::sync::Arc;

use ibapi::contracts::Contract;
use ibapi::market_data::historical::Bar;

use crate::backtester::client::BacktestClient;
use crate::broker::price_source::{HistoricalBarsRequest, PriceSource};

#[async_trait::async_trait(?Send)]
impl PriceSource for Arc<BacktestClient> {
    /// Returns the latest published close for `contract`, else a fixed FX
    /// rate, else an error.
    ///
    /// `vwap` is ignored: the client always serves the replayed bar's close.
    async fn get_current_price(&self, contract: &Contract, _vwap: bool) -> Result<f64, String> {
        self.price(&contract)
    }

    /// Replay bars are seeded by the data-loader phase, not fetched per
    /// request, so this port keeps the live shape and reports unavailability.
    async fn historical_bars(&self, _request: &HistoricalBarsRequest) -> Result<Vec<Bar>, String> {
        Err("historical bars are not available from the replay client".to_string())
    }
}
