//! The account-wide order-event stream.
//!
//! IBKR exposes order state as one push subscription per client id (`0` for
//! the master client). [`OrderFeed`] turns that subscription into a
//! [`Stream`] of [`OrderUpdate`] events so the order-update controller does
//! not depend on `ibapi` subscription types directly.
//!
//! # Stream semantics
//!
//! The stream is awaited on the controller's own `current_thread` runtime:
//!
//! - `Some(Ok(event))` — one order event.
//! - `Some(Err(e))` — the subscription could not be created; the caller
//!   backs off and polls again, which creates a fresh subscription.
//! - the stream stays pending while the market is quiet; it never yields
//!   `None`.
//!
//! A transient subscription error is logged, the dead subscription is dropped
//! (which cancels it), and the next poll creates a fresh one. Dropping the
//! stream cancels the current subscription.

use std::{sync::Arc, task::Poll};

use futures::{FutureExt, Stream, StreamExt, future::BoxFuture};
use ibapi::{
    Client, Error,
    orders::OrderUpdate,
    subscriptions::{Subscription, SubscriptionItem},
};

/// Source of order updates for the order-update controller.
///
/// ```text
/// #[async_trait::async_trait]
/// pub trait OrderFeed: Send + Sync {
///     async fn order_updates(&self) -> impl Stream<Item = Result<OrderUpdate, Error>> + Send;
/// }
/// ```
#[async_trait::async_trait]
pub trait OrderFeed: Send + Sync {
    /// Returns a stream of order events for this client.
    ///
    /// The stream owns its subscription and must not outlive `self`'s
    /// client; the `Arc<Client>` implementation clones the handle.
    async fn order_updates(&self) -> impl Stream<Item = Result<OrderUpdate, Error>> + Send;
}

#[async_trait::async_trait]
impl OrderFeed for Arc<Client> {
    async fn order_updates(&self) -> impl Stream<Item = Result<OrderUpdate, Error>> + Send {
        let client = self.clone();
        let mut pending: Option<BoxFuture<'static, Result<Subscription<OrderUpdate>, Error>>> =
            None;
        let mut subscription: Option<Subscription<OrderUpdate>> = None;

        futures::stream::poll_fn(move |cx| {
            loop {
                if subscription.is_none() {
                    let polled = {
                        let creation = pending.get_or_insert_with(|| {
                            let client = client.clone();
                            async move { client.order_update_stream().await }.boxed()
                        });
                        creation.as_mut().poll(cx)
                    };
                    match polled {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(sub)) => {
                            pending = None;
                            subscription = Some(sub);
                        }
                        Poll::Ready(Err(err)) => {
                            pending = None;
                            tracing::warn!("Failed to subscribe to order_update_stream: {err:?}");
                            return Poll::Ready(Some(Err(err)));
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
                    Poll::Ready(Some(Ok(SubscriptionItem::Data(order_update)))) => {
                        return Poll::Ready(Some(Ok(order_update)));
                    }
                    Poll::Ready(Some(Ok(SubscriptionItem::Notice(notice)))) => {
                        tracing::warn!("NOTICE FROM IBKR order_update_stream: {notice}");
                        continue;
                    }
                    Poll::Ready(Some(Ok(SubscriptionItem::Gap(gap)))) => {
                        tracing::error!("Gap in data for order_update_stream: {gap}");
                        continue;
                    }
                    Poll::Ready(Some(Err(err))) => {
                        tracing::warn!(
                            "Order-update subscription died; resubscribing on the next poll: {err:?}"
                        );
                        subscription = None;
                        return Poll::Ready(Some(Err(err)));
                    }
                    Poll::Ready(None) => {
                        tracing::warn!(
                            "order_update_stream subscription ended. Will be re-subscribing"
                        );
                        subscription = None;
                        continue;
                    }
                }
            }
        })
    }
}
