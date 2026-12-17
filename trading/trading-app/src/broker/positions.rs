//! Owning streams over the ibapi subscription streams used by the syncer.
//!
//! Each method opens the subscription and returns a stream that owns it.
//! Nothing is collected into a `Vec`: items are yielded as they arrive, and the
//! stream ends after `SYNC_IDLE_TIMEOUT` without an item. The final error (if
//! any) is yielded as the last item, then the stream stops; dropping the
//! stream cancels the subscription (`Subscription::drop` calls `cancel`).
//!
//! The subscription type is generic over ibapi's private `StreamDecoder`, so
//! the adapter is built inside each method with `futures::stream::poll_fn`
//! rather than a named struct. A macro keeps the four implementations
//! identical.

use std::{sync::Arc, task::Poll, time::Duration};

use futures::{Stream, StreamExt};
use ibapi::{
    Client, Error,
    accounts::{AccountId, AccountUpdate, ModelCode, PositionUpdateMulti},
    orders::{ExecutionFilter, Executions, Orders},
    subscriptions::SubscriptionItem,
};

/// How long an idle subscription waits before it is treated as finished.
const IDLE_TIMEOUT: Duration = Duration::from_secs(10);

/// Turns a subscription into an owning stream.
///
/// Yields `Ok` items until the subscription idles for
/// [`SYNC_IDLE_TIMEOUT`] or ends; a terminal error is yielded once as `Err`.
macro_rules! timeout_iter {
    ($subscription:expr) => {{
        let mut subscription = $subscription;
        let mut idle = Box::pin(tokio::time::sleep(IDLE_TIMEOUT));
        Box::pin(futures::stream::poll_fn(move |cx| {
            loop {
                match subscription.poll_next_unpin(cx) {
                    Poll::Pending => {
                        if idle.as_mut().poll(cx).is_ready() {
                            tracing::warn!("no item for {IDLE_TIMEOUT:?}; ending the sync stream");
                            return Poll::Ready(None);
                        }
                        return Poll::Pending;
                    }
                    Poll::Ready(Some(Ok(SubscriptionItem::Data(item)))) => {
                        idle.as_mut()
                            .reset(tokio::time::Instant::now() + IDLE_TIMEOUT);
                        return Poll::Ready(Some(Ok(item)));
                    }
                    Poll::Ready(Some(Ok(SubscriptionItem::Notice(notice)))) => {
                        tracing::warn!("one of the syncer calls returned a notice: {notice}");
                    }
                    Poll::Ready(Some(Ok(SubscriptionItem::Gap(gap)))) => {
                        tracing::error!("Gap when fetching from the client: {gap}");
                    }
                    Poll::Ready(Some(Err(err))) => return Poll::Ready(Some(Err(err))),
                    Poll::Ready(None) => return Poll::Ready(None),
                }
            }
        }))
    }};
}

/// Streams the broker state the syncer reconciles against.
///
/// Every method opens a subscription and returns a stream that owns it.
/// Items arrive as they are pushed; the stream ends after ten seconds without
/// an item, and a stream error is yielded as the final `Err`. Dropping the
/// stream cancels the subscription, so callers should not collect unless they
/// need the whole stream.
///
/// # Panics
///
/// The `Client` implementation panics when the subscription cannot be created
/// (for example, an unknown execution filter); stream errors afterwards are
/// reported as `Err` values.
///
/// ```text
/// #[async_trait::async_trait]
/// pub trait PositionsTracker {
///     async fn get_executions(&self, filter: ExecutionFilter)
///         -> impl Stream<Item = Result<Executions, Error>> + Send + Unpin;
///     async fn get_all_open_orders(&self)
///         -> impl Stream<Item = Result<Orders, Error>> + Send + Unpin;
///     async fn get_account_updates(&self, account_id: &AccountId)
///         -> impl Stream<Item = Result<AccountUpdate, Error>> + Send + Unpin;
///     async fn get_positions_multi(
///         &self,
///         account_id: Option<&AccountId>,
///         model_code: Option<&ModelCode>,
///     ) -> impl Stream<Item = Result<PositionUpdateMulti, Error>> + Send + Unpin;
/// }
/// ```
#[async_trait::async_trait]
pub trait PositionsTracker {
    /// Streams executions matching `filter`.
    ///
    /// Yields [`Executions`] values: fills, commission reports and notices,
    /// interleaved in broker order.
    async fn get_executions(
        &self,
        filter: ExecutionFilter,
    ) -> impl Stream<Item = Result<Executions, Error>> + Send + Unpin;

    /// Streams the resting open-order book.
    ///
    /// `OrderData` and `OrderStatus` arrive as separate items keyed by
    /// `perm_id`; the caller is responsible for pairing them.
    async fn get_all_open_orders(&self)
    -> impl Stream<Item = Result<Orders, Error>> + Send + Unpin;

    /// Streams account values for `account_id`.
    ///
    /// Ends with an `End` marker; cash balances arrive as `AccountValue` rows
    /// whose `key` is `"CashBalance"` (10.4x+ prefixes it: `$LEDGER-CashBalance`).
    async fn get_account_updates(
        &self,
        account_id: &AccountId,
    ) -> impl Stream<Item = Result<AccountUpdate, Error>> + Send + Unpin;

    /// Streams positions, optionally filtered by account and model.
    ///
    /// `None` means "no filter". Each position is followed by an eventual
    /// `PositionEnd` marker for its batch.
    async fn get_positions_multi(
        &self,
        account_id: Option<&AccountId>,
        model_code: Option<&ModelCode>,
    ) -> impl Stream<Item = Result<PositionUpdateMulti, Error>> + Send + Unpin;
}

/// Forwards through an `Arc`, so shared fakes and clients behave the same.
#[async_trait::async_trait]
impl<T> PositionsTracker for Arc<T>
where
    T: PositionsTracker + Send + Sync,
{
    async fn get_executions(
        &self,
        filter: ExecutionFilter,
    ) -> impl Stream<Item = Result<Executions, Error>> + Send + Unpin {
        (**self).get_executions(filter).await
    }

    async fn get_all_open_orders(
        &self,
    ) -> impl Stream<Item = Result<Orders, Error>> + Send + Unpin {
        (**self).get_all_open_orders().await
    }

    async fn get_account_updates(
        &self,
        account_id: &AccountId,
    ) -> impl Stream<Item = Result<AccountUpdate, Error>> + Send + Unpin {
        (**self).get_account_updates(account_id).await
    }

    async fn get_positions_multi(
        &self,
        account_id: Option<&AccountId>,
        model_code: Option<&ModelCode>,
    ) -> impl Stream<Item = Result<PositionUpdateMulti, Error>> + Send + Unpin {
        (**self).get_positions_multi(account_id, model_code).await
    }
}

/// Live implementation over the IB subscription API.
#[async_trait::async_trait]
impl PositionsTracker for Client {
    async fn get_executions(
        &self,
        filter: ExecutionFilter,
    ) -> impl Stream<Item = Result<Executions, Error>> + Send + Unpin {
        timeout_iter!(
            self.executions(filter)
                .await
                .expect("Error requesting executions from IBKR")
        )
    }

    async fn get_all_open_orders(
        &self,
    ) -> impl Stream<Item = Result<Orders, Error>> + Send + Unpin {
        timeout_iter!(
            self.all_open_orders()
                .await
                .expect("Error requesting open orders from IBKR")
        )
    }

    async fn get_account_updates(
        &self,
        account_id: &AccountId,
    ) -> impl Stream<Item = Result<AccountUpdate, Error>> + Send + Unpin {
        timeout_iter!(
            self.account_updates(account_id)
                .await
                .expect("Error requesting account updates from IBKR")
        )
    }

    async fn get_positions_multi(
        &self,
        opt_account_id: Option<&AccountId>,
        opt_model_code: Option<&ModelCode>,
    ) -> impl Stream<Item = Result<PositionUpdateMulti, Error>> + Send + Unpin {
        timeout_iter!({
            let mut call = self.positions_multi();
            if let Some(account_id) = opt_account_id {
                call = call.account(account_id);
            }
            if let Some(model_code) = opt_model_code {
                call = call.model_code(model_code);
            }
            call.subscribe()
                .await
                .expect("Error requesting positions multi from IBKR")
        })
    }
}
