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

use std::sync::Arc;

use ibapi::{Client, Error, client::Subscription, orders::OrderUpdate};

/// Source of order updates for the order-update controller.
///
/// ```text
/// pub trait OrderFeed: Send + Sync {
///     // Required method
///     fn order_updates(&self) -> impl Iterator<Item = Result<OrderUpdate, Error>> + Send;
/// }
/// ```
pub trait OrderFeed: Send + Sync {
    /// Returns a pollable iterator of order events for this client.
    ///
    /// The iterator owns its subscription and must not outlive `self`'s
    /// client; the `Arc<Client>` implementation clones the handle.
    fn order_updates(&self) -> impl Iterator<Item = Result<OrderUpdate, Error>> + Send;
}

impl OrderFeed for Arc<Client> {
    fn order_updates(&self) -> impl Iterator<Item = Result<OrderUpdate, Error>> + Send {
        // Only the master client receives the account-wide order stream.
        assert_eq!(
            self.client_id(),
            0,
            "order updates can only be subscribed with client id 0"
        );

        let client = self.clone();
        let mut subscription: Option<Subscription<OrderUpdate>> = None;

        std::iter::from_fn(move || {
            if subscription.is_none() {
                match client.order_update_stream() {
                    Ok(fresh) => subscription = Some(fresh),
                    Err(e) => {
                        tracing::warn!("Failed to open the order-update stream: {e:?}");
                        return Some(Err(e));
                    }
                }
            }

            let current = subscription.as_ref().expect("subscription set above");
            match current.try_next() {
                Some(event) => Some(Ok(event)),
                None => {
                    if let Some(e) = current.error() {
                        tracing::warn!(
                            "Order-update subscription died; resubscribing on the next poll: {e:?}"
                        );
                        subscription = None;
                    }
                    None
                }
            }
        })
    }
}
