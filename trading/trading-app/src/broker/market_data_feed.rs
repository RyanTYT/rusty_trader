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

use std::{sync::Arc, task::Poll, time::Duration};

use chrono::Utc;
use futures::{FutureExt, Stream, StreamExt, future::BoxFuture};
use ibapi::{
    Client, Error,
    contracts::{Contract, SecurityType},
    market_data::{
        TradingHours,
        realtime::{Bar, WhatToShow},
    },
    subscriptions::{Subscription, SubscriptionItem},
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
#[async_trait::async_trait]
pub trait MarketDataFeed: Send + Sync {
    /// Subscribes to 5-second bars for `contract`.
    ///
    /// `schedule` is consulted before a lazy resubscription so the iterator
    /// does not churn between sessions. Dropping the iterator cancels the
    /// subscription.
    async fn get_realtime_bars<S: ContractScheduler + Send + Sync + 'static>(
        &self,
        contract: Contract,
        what_to_show: WhatToShow,
        schedule: Arc<S>,
    ) -> impl Stream<Item = Result<Bar, Error>> + Send + Unpin;
}

#[async_trait::async_trait]
impl MarketDataFeed for Arc<Client> {
    async fn get_realtime_bars<S: ContractScheduler + Send + Sync + 'static>(
        &self,
        contract: Contract,
        what_to_show: WhatToShow,
        schedule: Arc<S>,
    ) -> impl Stream<Item = Result<Bar, Error>> + Send + Unpin {
        let trading_hours = if contract.security_type == Some(SecurityType::ForexPair) {
            TradingHours::Regular
        } else {
            TradingHours::Extended
        };
        let client = self.clone();
        let mut subscription: Option<Subscription<Bar>> = None;
        let mut pending: Option<BoxFuture<'static, Result<Subscription<Bar>, Error>>> = None;
        let mut last_seen = Utc::now().timestamp();

        futures::stream::poll_fn(move |cx| {
            loop {
                if subscription.is_some()
                    && should_resubscribe(
                        Utc::now().timestamp(),
                        last_seen,
                        schedule.is_trading(&contract).unwrap_or(true),
                    )
                {
                    tracing::warn!(
                        "Realtime bars for {} are stale; resubscribing",
                        contract.symbol
                    );
                    subscription = None;
                }

                if subscription.is_none() {
                    let polled = {
                        let creation = pending.get_or_insert_with(|| {
                            let client = client.clone();
                            let contract = contract.clone();
                            async move {
                                client
                                    .realtime_bars(&contract)
                                    .what_to_show(what_to_show)
                                    .trading_hours(trading_hours)
                                    .subscribe()
                                    .await
                            }
                            .boxed()
                        });
                        creation.as_mut().poll(cx)
                    };
                    match polled {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(sub)) => {
                            pending = None;
                            subscription = Some(sub);
                        }
                        Poll::Ready(Err(error)) => {
                            pending = None;
                            hotpath::gauge!(format!("bar_sub_errors_{}", contract.symbol)).inc(1.0);
                            tracing::warn!(
                                "Failed to subscribe realtime bars for {}: {error:?}",
                                contract.symbol
                            );
                            return Poll::Ready(Some(Err(error)));
                        }
                    }
                }

                let polled = match subscription.as_mut() {
                    Some(sub) => sub.poll_next_unpin(cx),
                    None => continue,
                };
                match polled {
                    Poll::Pending => {
                        return Poll::Pending;
                    }
                    Poll::Ready(Some(Ok(SubscriptionItem::Data(bar)))) => {
                        last_seen = bar.date.unix_timestamp();
                        return Poll::Ready(Some(Ok(bar)));
                    }
                    Poll::Ready(Some(Ok(SubscriptionItem::Notice(notice)))) => {
                        tracing::warn!("NOTICE FROM IBKR DURING MKT DATA SUB: {notice}");
                    }
                    Poll::Ready(Some(Ok(SubscriptionItem::Gap(gap)))) => {
                        tracing::error!("Gap in subscription for {}: {gap:?}", contract.symbol);
                    }
                    Poll::Ready(Some(Err(error))) => {
                        tracing::warn!(
                            "Realtime bar subscription for {} died: {error:?}",
                            contract.symbol
                        );
                        subscription = None;
                        return Poll::Ready(Some(Err(error)));
                    }
                    Poll::Ready(None) => {
                        tracing::warn!("Realtime bar subscription for {} ended", contract.symbol);
                        subscription = None;
                    }
                }
            }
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
