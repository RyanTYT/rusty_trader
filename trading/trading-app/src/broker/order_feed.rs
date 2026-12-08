//! The account-wide order-event stream, normalised to an [`Iterator`].
//!
//! IBKR exposes order state as one push subscription per client id (`0` for
//! the master client). [`OrderFeed`] turns that subscription into an iterator
//! of [`OrderUpdate`] events so the controller does not depend on `ibapi`
//! subscription types directly.
//!
//! # Iterator semantics
//!
//! The iterator is a *poll handle*: [`Iterator::next`] performs one
//! non-blocking [`Subscription::try_next`], because the stream lives on a
//! single OS thread that polls all subscriptions in turn.
//!
//! - `Some(Ok(event))` — one order event.
//! - `Some(Err(e))` — the subscription could not be created; the caller
//!   should back off and poll again.
//! - `None` — nothing arrived on this tick. It does
//!   **not** mean the stream has ended; keep polling.
//!
//! A transient `Subscription::error` is logged, the dead subscription is
//! dropped (which cancels it), and the next poll creates a fresh one. Dropping
//! the iterator itself also cancels the current subscription.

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
/// pub trait OrderFeed: Send + Sync {
///     // Required method
///     fn order_updates(&self) -> impl Iterator<Item = Result<OrderUpdate, Error>> + Send;
/// }
/// ```
#[async_trait::async_trait]
pub trait OrderFeed: Send + Sync {
    /// Returns a pollable iterator of order events for this client.
    ///
    /// The iterator owns its subscription and must not outlive `self`'s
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
