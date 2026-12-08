//! Minimal broker-side price trait: one snapshot price.
//!
//! This is the transport-level half of price lookup. It knows how to ask the
//! broker for a snapshot, how to retry once with delayed data, and how to
//! invert an FX pair when access is only granted in the other direction. It
//! deliberately knows nothing about caching, Yahoo fallback or strategies;
//! those live in the supplier layer above it.
//!
//! [`PriceSource`] is implemented for the live [`Client`]. Tests and replay can
//! provide their own implementation without an IBKR gateway.

use std::{sync::Arc, time::Duration};

use futures::StreamExt;
use ibapi::{
    Client,
    market_data::{
        MarketDataType,
        historical::{Bar as HistoricalBar, BarSize, Duration as HistoricalDuration, WhatToShow},
        realtime::GenericTick,
    },
    prelude::{Contract, SecurityType, TickTypes},
    subscriptions::Subscription,
};

/// Result of interpreting one market-data tick.
#[derive(Debug, PartialEq)]
pub enum PriceExtraction {
    /// A usable price.
    Price(f64),
    /// IBKR confirmed delayed data is now streaming; keep waiting.
    DelayedDataConfirmed,
    /// Anything else, with a description for the accumulated error.
    Err(String),
}

/// Minimal trait for a current price.
///
/// Implementations perform one snapshot request. They may switch the client to
/// delayed data temporarily, but must restore the previous market-data type
/// before returning.
///
/// ```text
/// pub trait PriceSource {
///     // Required methods
///     fn get_current_price(&self, contract: Contract, vwap: bool) -> Result<f64, String>;
///
///     fn historical_bars( &self, request: &HistoricalBarsRequest, ) -> Result<Vec<HistoricalBar>, String>;
/// }
/// ```
#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
pub trait PriceSource {
    /// Returns a snapshot price for `contract`.
    ///
    /// `vwap = true` requests the VWAP tick (233). The generic-tick list is not
    /// part of this trait; callers that need specific ticks should extend it.
    async fn get_current_price(&self, contract: &Contract, vwap: bool) -> Result<f64, String>;

    /// Fetches historical bars for one request window.
    ///
    /// This is the transport half only: no caching, no batching and no database
    /// writes. The supplier layer decides which legs to request and how to
    /// persist the bars.
    async fn historical_bars(
        &self,
        request: &HistoricalBarsRequest,
    ) -> Result<Vec<HistoricalBar>, String>;
}

/// One historical-bar request.
#[derive(Debug, Clone)]
pub struct HistoricalBarsRequest<'a> {
    /// Contract to fetch.
    pub contract: &'a Contract,
    /// Requested window, counted back from now.
    pub duration: HistoricalDuration,
    /// Bar size.
    pub bar_size: BarSize,
    /// What to sample (trades, bid, ask, ...).
    pub what_to_show: WhatToShow,
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl PriceSource for Client {
    async fn historical_bars(
        &self,
        request: &HistoricalBarsRequest,
    ) -> Result<Vec<HistoricalBar>, String> {
        self.historical_data(&request.contract, request.bar_size)
            .duration(request.duration)
            .what_to_show(request.what_to_show)
            .trading_hours(ibapi::market_data::TradingHours::Regular)
            .fetch()
            .await
            .map(|data| data.bars)
            .map_err(|e| {
                format!(
                    "Expected Historical Data Request to TWS to succeed for {}: {}",
                    request.contract.symbol, e
                )
            })
    }

    async fn get_current_price(&self, contract: &Contract, vwap: bool) -> Result<f64, String> {
        snapshot_price(self, &contract, vwap, false, false).await
    }
}

async fn snapshot_price(
    client: &Client,
    contract: &Contract,
    vwap: bool,
    is_second_try: bool,
    is_delayed_retry: bool,
) -> Result<f64, String> {
    macro_rules! switch_back_if_req {
        () => {
            if is_delayed_retry {
                if let Err(e) = client
                    .switch_market_data_type(MarketDataType::Realtime)
                    .await
                {
                    tracing::error!("Failed to switch market_data type to realtime: {e:?}")
                }
            }
        };
    }

    let generic_ticks: &[GenericTick] = if vwap { &[GenericTick::RT_VOLUME] } else { &[] };

    let mut subscription = match client
        .market_data(contract)
        .generic_ticks(generic_ticks)
        .snapshot()
        .subscribe()
        .await
    {
        Ok(sub) => sub,
        Err(e) => {
            tracing::error!("Failed to request current price from IBKR: {e:?}");
            switch_back_if_req!();
            return Err(format!("Failed to request current price from IBKR: {e:?}"));
        }
    };

    let mut cum_err = Vec::new();
    for attempt in 1..=10 {
        let tick = tokio::select! {
            tick = subscription.next() => tick,
            _ = tokio::time::sleep(Duration::from_secs(5)) => {
                cum_err.push("Timed out!".to_string());
                continue;
            }
        };

        let err = match tick {
            Some(Ok(ibapi::subscriptions::SubscriptionItem::Data(tick_val))) => {
                let err = match _extract_price(tick_val, contract, &subscription).await {
                    PriceExtraction::Price(price) => {
                        switch_back_if_req!();
                        return Ok(price);
                    }
                    PriceExtraction::DelayedDataConfirmed => {
                        tracing::debug!(
                            "Delayed market data confirmed for {}, awaiting tick",
                            contract.symbol
                        );
                        continue;
                    }
                    PriceExtraction::Err(e) => e,
                };
                err
            }
            Some(Ok(ibapi::subscriptions::SubscriptionItem::Notice(notice))) => {
                tracing::warn!("get current market price call returned notice: {notice}");
                if notice.code == 10167 {
                    "Delayed market data is available".to_string()
                } else {
                    notice.to_string()
                }
            }
            Some(Ok(ibapi::subscriptions::SubscriptionItem::Gap(_))) => {
                tracing::error!("Gap when fetching market historical_data from client!");
                continue;
            }
            Some(Err(e)) => {
                format!("Error trying to fetch market data from ibkr: {e:?}")
            }
            None => {
                format!("No tick arrived before None returned from subscription")
            }
        };

        if !is_delayed_retry && err.contains("Delayed market data is available") {
            tracing::warn!(
                "Live market data unavailable for {}, switching to delayed data: {err}",
                contract.symbol
            );
            client
                .switch_market_data_type(MarketDataType::Delayed)
                .await
                .map_err(|e| format!("Failed to switch to delayed market data: {e:?}"))?;
            return Box::pin(snapshot_price(client, contract, vwap, is_second_try, true)).await;
        }

        if is_ibkr_market_data_error(&err)
            && contract.security_type == Some(SecurityType::ForexPair)
            && !is_second_try
        {
            let inverted = Contract {
                symbol: contract.currency.to_string().into(),
                currency: contract.symbol.to_string().into(),
                ..contract.clone()
            };
            return Box::pin(snapshot_price(
                client,
                &inverted,
                vwap,
                true,
                is_delayed_retry,
            ))
            .await
            .map(|v| 1.0 / v);
        }

        cum_err.push(format!(
            "{attempt}th try for price data for {} failed due to {err}",
            contract.symbol
        ));
    }

    cum_err.push(format!(
        "Final try for price data for {} failed. Function has failed and is returning Error!",
        contract.symbol
    ));
    switch_back_if_req!();
    Err(cum_err.join("\n"))
}

/// Interprets one tick from a snapshot subscription.
///
/// Both `Price` and `PriceSize` are accepted. `SnapshotEnd` cancels the
/// subscription first. Notice `10167` means delayed data is now streaming;
/// every other notice is an error.
///
/// Public for tests.
pub async fn _extract_price(
    tick: TickTypes,
    contract: &Contract,
    subscription: &Subscription<TickTypes>,
) -> PriceExtraction {
    match tick {
        TickTypes::PriceSize(tick_price) => PriceExtraction::Price(tick_price.price),
        TickTypes::Price(tick_price) => PriceExtraction::Price(tick_price.price),
        TickTypes::SnapshotEnd => {
            subscription.cancel().await;
            PriceExtraction::Err(format!(
                "Got SnapshotEnd from request for market data: {}",
                contract.symbol
            ))
        }
        TickTypes::RequestParameters(_) => PriceExtraction::Err(format!(
            "Got RequestParameters ticker from request for mkt data: {}:",
            contract.symbol
        )),
        TickTypes::String(msg) => PriceExtraction::Err(format!(
            "Got string from request for market data: {}",
            msg.value
        )),
        other => PriceExtraction::Err(format!(
            "Got unknown ticker from request for market data: {}: {:?}",
            contract.symbol, other
        )),
    }
}

/// Whether an IBKR error means "no access to this market data".
///
/// Matches known message fragments and the numeric codes 200, 354 and 10090.
pub fn is_ibkr_market_data_error(err: &str) -> bool {
    let lower = err.to_lowercase();
    lower.contains("not subscribed")
        || lower.contains("market data farm")
        || lower.contains("no security definition")
        || err
            .split(|c: char| !c.is_ascii_digit())
            .filter(|token| !token.is_empty())
            .filter_map(|token| token.parse::<u32>().ok())
            .any(|code| matches!(code, 200 | 354 | 10090))
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl PriceSource for Arc<Client> {
    async fn get_current_price(&self, contract: &Contract, vwap: bool) -> Result<f64, String> {
        (**self).get_current_price(contract, vwap).await
    }

    async fn historical_bars(
        &self,
        request: &HistoricalBarsRequest,
    ) -> Result<Vec<HistoricalBar>, String> {
        (**self).historical_bars(request).await
    }
}
