//! Trait for streaming realtime bars from the broker.
//!
//! The live producer group multiplexes several subscriptions on one OS thread,
//! so the trait returns a **lazy poll iterator** rather than a blocking stream:
//!
//! - `next()` performs one non-blocking [`Subscription::try_next`] poll;
//! - `Ok(bar)` is one realtime bar;
//! - `None` means *nothing arrived this tick* — it is not the end of the
//!   stream. A group loop keeps polling the same iterator;
//! - `Some(Err(..))` is a subscription failure. It is reported once; the
//!   iterator then creates a fresh subscription on the next call;
//! - dropping the iterator drops the owned subscription, which cancels it.
//!
//! Resubscription is lazy and time-based: the iterator remembers the timestamp
//! of the last bar it produced and, on a later `next()` call, cancels and
//! re-subscribes when that bar is older than `STALE_AFTER` (12 missed 5 s
//! bars). No background timer and no per-subscription thread are involved.
//!
//! The [`ContractScheduler`] decides whether the contract is currently in a
//! session; outside a session a stale subscription is left alone rather than
//! being recreated for every poll.

use std::{sync::Arc, time::Duration};

use ibapi::{
    Client, Error,
    contracts::{Contract, SecurityType},
    market_data::{
        TradingHours,
        realtime::{Bar, WhatToShow},
    },
};

use crate::schedule::contract_scheduler::ContractScheduler;

/// Age after which a silent subscription is considered dead: twelve 5-second
/// bars in a row.
const STALE_AFTER: Duration = Duration::from_secs(60);

/// Whether a silent subscription should be recreated.
///
/// Only an in-session subscription can be stale: outside trading hours silence
/// is expected, so the existing subscription is kept instead of being dropped
/// and recreated on every poll. The comparison is strict, so a bar exactly
/// [`STALE_AFTER`] old is still considered live.
fn should_resubscribe(now: i64, last_seen: i64, trading: bool) -> bool {
    trading && now - last_seen > STALE_AFTER.as_secs() as i64
}

/// Streams realtime bars for one contract.
///
/// The returned iterator is non-blocking and is meant to be polled in a loop by
/// the producer group; see the module docs for the `None`/`Err` contract.
///
/// ```text
/// pub trait MarketDataFeed: Send + Sync {
///     // Required method
///     fn realtime_bars<S: ContractScheduler + Send + Sync + 'static>( &self, contract: Contract, what_to_show: WhatToShow, schedule: Arc<S>, ) -> impl Iterator<Item = Result<Bar, Error>> + Send;
/// }
/// ```
pub trait MarketDataFeed: Send + Sync {
    /// Subscribes to 5-second bars for `contract`.
    ///
    /// `schedule` is consulted before a lazy resubscription so the iterator
    /// does not churn between sessions. Dropping the iterator cancels the
    /// subscription.
    fn realtime_bars<S: ContractScheduler + Send + Sync + 'static>(
        &self,
        contract: Contract,
        what_to_show: WhatToShow,
        schedule: Arc<S>,
    ) -> impl Iterator<Item = Result<Bar, Error>> + Send;
}

impl MarketDataFeed for Arc<Client> {
    fn realtime_bars<S: ContractScheduler + Send + Sync + 'static>(
        &self,
        contract: Contract,
        what_to_show: WhatToShow,
        schedule: Arc<S>,
    ) -> impl Iterator<Item = Result<Bar, Error>> + Send {
        let client = self.clone();
        let trading_hours = if contract.security_type == Some(SecurityType::ForexPair) {
            TradingHours::Regular
        } else {
            TradingHours::Extended
        };
        let api: &Client = &client;
        let mut subscription = match api
            .realtime_bars(&contract)
            .what_to_show(what_to_show)
            .trading_hours(trading_hours)
            .subscribe()
        {
            Ok(subscription) => Some(subscription),
            Err(error) => {
                tracing::warn!(
                    "Failed to create realtime bar subscription for {}: {error:?}",
                    contract.symbol
                );
                None
            }
        };
        let mut pending_error = None;
        let mut last_seen = chrono::Utc::now().timestamp();

        std::iter::from_fn(move || {
            if let Some(error) = pending_error.take() {
                return Some(Err(error));
            }

            let now = chrono::Utc::now().timestamp();
            let trading = schedule.is_trading(&contract).unwrap_or(true);
            if should_resubscribe(now, last_seen, trading) {
                // Drop first: Subscription::drop cancels the IBKR request.
                subscription = None;
                last_seen = now;
            }

            if subscription.is_none() {
                let api: &Client = &client;
                match api
                    .realtime_bars(&contract)
                    .what_to_show(what_to_show)
                    .trading_hours(trading_hours)
                    .subscribe()
                {
                    Ok(fresh) => subscription = Some(fresh),
                    Err(error) => {
                        hotpath::gauge!(format!("bar_sub_errors_{}", contract.symbol)).inc(1.0);
                        tracing::warn!(
                            "Failed to resubscribe realtime bars for {}: {error:?}",
                            contract.symbol
                        );
                        return Some(Err(error));
                    }
                }
            }

            if let Some(bar_res) = subscription.as_ref().and_then(|v| v.try_next()) {
                match bar_res {
                    Ok(sub_item) => match sub_item {
                        ibapi::subscriptions::SubscriptionItem::Data(bar) => {
                            last_seen = bar.date.unix_timestamp();
                            return Some(Ok(bar));
                        }
                        ibapi::subscriptions::SubscriptionItem::Notice(notice) => {
                            tracing::warn!("NOTICE FROM IBKR DURING MKT DATA SUB: {notice}")
                        }
                        ibapi::subscriptions::SubscriptionItem::Gap(_) => {
                            tracing::error!("Gap in subscription for {}", contract.symbol)
                        }
                    },
                    Err(e) => {
                        tracing::warn!(
                            "Realtime bar subscription for {} died: {e:?}; resubscribing",
                            contract.symbol
                        );
                        subscription = None;
                        return Some(Err(e));
                    }
                }
            }

            None
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{STALE_AFTER, should_resubscribe};

    #[test]
    fn a_fresh_subscription_is_left_alone() {
        assert!(!should_resubscribe(1_000, 1_000, true));
        assert!(!should_resubscribe(1_059, 1_000, true));
    }

    #[test]
    fn the_boundary_is_strict() {
        let stale_after = STALE_AFTER.as_secs() as i64;
        assert!(!should_resubscribe(1_000 + stale_after, 1_000, true));
        assert!(should_resubscribe(1_000 + stale_after + 1, 1_000, true));
    }

    #[test]
    fn a_stale_subscription_is_recreated_only_during_a_session() {
        assert!(should_resubscribe(100_000, 1_000, true));
        assert!(!should_resubscribe(100_000, 1_000, false));
    }

    #[test]
    fn a_clock_that_moves_backwards_is_not_stale() {
        assert!(!should_resubscribe(900, 1_000, true));
    }
}
