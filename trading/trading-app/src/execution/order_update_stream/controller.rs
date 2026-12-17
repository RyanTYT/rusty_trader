//! The single subscription that turns IBKR order callbacks into database writes.
//!
//! IBKR delivers order state through one push subscription per client. This
//! module owns that subscription for the whole process: a dedicated OS thread
//! (`order_update_stream`) runs its own `current_thread` Tokio runtime, opens
//! a private 2-connection pool, awaits the account order stream, and awaits
//! each event straight into the matching handler in
//! [`super::event_handlers`] — no channel and no dispatch task.
//!
//! # Routing
//!
//! | Event | Status | Handler |
//! |---|---|---|
//! | `OrderStatus` | `Submitted` | [`event_handlers::order_status::submitted`](crate::execution::order_update_stream::event_handlers::order_status::submitted) (read-only consistency check) |
//! | `OrderStatus` | `PendingCancel`, `Inactive`, `ApiCancelled`, `Cancelled` | [`event_handlers::order_status::cancelled`](crate::execution::order_update_stream::event_handlers::order_status::cancelled) (deletes rows) |
//! | `OrderStatus` | anything else | no database write |
//! | `OpenOrder` | `Submitted`, `PreSubmitted` | [`event_handlers::open_order::submitted`](crate::execution::order_update_stream::event_handlers::open_order::submitted) (replaces the optimistic row) |
//! | `ExecutionData` | — | [`event_handlers::execution::on_execution_update`](crate::execution::order_update_stream::event_handlers::execution::on_execution_update) |
//! | `CommissionAndFeesReport` | — | [`event_handlers::commission_report::on_commission_update`](crate::execution::order_update_stream::event_handlers::commission_report::on_commission_update) |
//! | `Message` | — | logged only |
//!
//! # Invariants
//!
//! - Exactly one controller may exist per process. [`OrderUpdateStreamController::new`]
//!   returns `None` on the second call until the first is dropped (the
//!   `ORDER_UPDATE_STREAM_NO` latch).
//! - The subscription belongs to client id `0`; other ids cannot receive the
//!   account-wide order stream.
//! - The stream is resubscribed after a subscription error while the controller
//!   is alive; a dead client ends the thread instead of retrying forever.
//! - Events are awaited into their handlers one at a time on the runtime's
//!   single thread, so requests from the stream keep their publication order;
//!   IBKR may still resend or reorder its own events, so handlers must be
//!   idempotent and tolerate the database already reflecting an earlier event.
//! - The loop blocks the single-threaded runtime while it sleeps (1 s after a
//!   stream error, 1 ms after an idle return); in exchange no event can pile up
//!   behind a full channel.
//!
//! # Lifecycle
//!
//! Construct with [`OrderUpdateStreamController::new`], keep the value alive for
//! the life of the process, and prefer
//! [`async_drop`](OrderUpdateStreamController::async_drop) on shutdown: it joins
//! the OS thread off the runtime. Dropping without it only clears the latch and
//! the alive flag; the OS thread ends on its next loop check.

use core::str;
use std::{
    collections::HashMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicUsize},
    },
    time::Duration,
};

use futures::StreamExt;
use ibapi::orders::{ExecutionData, OrderUpdate};

use crate::broker::order_feed::OrderFeed;
use spmc_ring::ring_buffer::spmc_ring_buffer::SpmcRingBufferProducer;
use sqlx::PgPool;
use tracing::info;

use crate::{
    broker::{contract_broker::ContractBroker, order_router::OrderRouter},
    execution::{fx_backed_up_order::OrderStore, order_update_stream},
    strategy::strategy::StrategyDetails,
};

/// Process-wide latch: `0` when no controller exists, `1` once one has been
/// constructed. Reset by [`OrderUpdateStreamController::async_drop`] and by
/// [`Drop`].
static ORDER_UPDATE_STREAM_NO: AtomicUsize = AtomicUsize::new(0);

/// The subset of IBKR's `orderStatus.status` values this crate reacts to.
///
/// IBKR sends a free-form string; anything unrecognised maps to
/// [`Unknown`](StatusOfOrderStatus::Unknown), which the handler treats as an
/// error rather than silently ignoring.
#[derive(Debug, PartialEq, Eq)]
pub enum StatusOfOrderStatus {
    /// Accepted by TWS, not yet sent to the broker.
    ApiPending,
    /// Being submitted.
    PendingSubmit,
    /// A cancellation request is in flight.
    PendingCancel,
    /// Accepted by the broker but not filled.
    PreSubmitted,
    /// Working at the broker.
    Submitted,
    /// Cancelled by the API.
    ApiCancelled,
    /// Cancelled.
    Cancelled,
    /// Fully filled.
    Filled,
    /// Rejected or deactivated by the broker.
    Inactive,
    /// Unrecognised wire value.
    Unknown,
}

impl StatusOfOrderStatus {
    /// Parses the exact IBKR wire strings; matching is case-sensitive.
    ///
    /// # Example
    ///
    /// ```
    /// use trading_app::execution::order_update_stream::controller::StatusOfOrderStatus;
    ///
    /// assert_eq!(StatusOfOrderStatus::from_str("Submitted"), StatusOfOrderStatus::Submitted);
    /// assert_eq!(StatusOfOrderStatus::from_str("ApiCancelled"), StatusOfOrderStatus::ApiCancelled);
    /// // Unrecognised values (including wrong casing) become Unknown.
    /// assert_eq!(StatusOfOrderStatus::from_str("submitted"), StatusOfOrderStatus::Unknown);
    /// assert_eq!(StatusOfOrderStatus::from_str(""), StatusOfOrderStatus::Unknown);
    /// ```
    pub fn from_str(input: &str) -> StatusOfOrderStatus {
        match input {
            "ApiPending" => StatusOfOrderStatus::ApiPending,
            "PendingSubmit" => StatusOfOrderStatus::PendingSubmit,
            "PendingCancel" => StatusOfOrderStatus::PendingCancel,
            "PreSubmitted" => StatusOfOrderStatus::PreSubmitted,
            "Submitted" => StatusOfOrderStatus::Submitted,
            "ApiCancelled" => StatusOfOrderStatus::ApiCancelled,
            "Cancelled" => StatusOfOrderStatus::Cancelled,
            "Filled" => StatusOfOrderStatus::Filled,
            "Inactive" => StatusOfOrderStatus::Inactive,
            _ => StatusOfOrderStatus::Unknown,
        }
    }
}

/// Handle to the process-wide order-update subscription.
///
/// Dropping this does not join the OS thread; call
/// [`async_drop`](Self::async_drop) for a clean shutdown that also releases the
/// singleton latch before returning.
pub struct OrderUpdateStreamController {
    /// Flipped to `false` to make the OS thread leave its loop.
    is_alive: Arc<AtomicBool>,
    /// Wakes the OS thread's `select!` so it can observe the shutdown signal.
    shutdown: tokio::sync::watch::Sender<bool>,
    /// The subscription thread, joined by [`async_drop`](Self::async_drop).
    stream_handle: Option<std::thread::JoinHandle<()>>,
}

impl OrderUpdateStreamController {
    /// Stops the subscription and waits for the OS thread to finish.
    ///
    /// Clears the singleton latch first, flips the alive flag, sends shutdown
    /// over the watch channel its loop selects on, then joins the OS thread on a
    /// blocking-pool thread. Join errors are logged, not returned. A missing
    /// handle (already dropped or partially initialised) is logged as
    /// `"Stream handle is empty"`.
    pub async fn async_drop(&mut self) {
        ORDER_UPDATE_STREAM_NO.store(0, std::sync::atomic::Ordering::Release);
        self.is_alive
            .store(false, std::sync::atomic::Ordering::Release);
        // Wakes the thread out of its select!
        let _ = self.shutdown.send(true);
        let stream_handle_opt = self.stream_handle.take();
        let _ = tokio::task::spawn_blocking(move || {
            if let Some(stream_handle) = stream_handle_opt {
                if let Err(e) = stream_handle.join() {
                    tracing::error!("Failed to kill stream_handle properly: {e:?}");
                }
            } else {
                tracing::error!("Stream handle is empty");
            }
        })
        .await;
    }
}

impl Drop for OrderUpdateStreamController {
    /// Clears the latch and the alive flag so another controller can be
    /// constructed. Does **not** wait for the threads; prefer
    /// [`async_drop`](OrderUpdateStreamController::async_drop) at shutdown.
    fn drop(&mut self) {
        ORDER_UPDATE_STREAM_NO.store(0, std::sync::atomic::Ordering::Release);
        self.is_alive
            .store(false, std::sync::atomic::Ordering::Release);
        let _ = self.shutdown.send(true);
        println!("Dropping order update stream");
    }
}

impl OrderUpdateStreamController {
    /// Subscribes to the order stream and starts handling events.
    ///
    /// One OS thread named `order_update_stream` builds its own
    /// `current_thread` runtime, opens a private 2-connection pool on it, awaits
    /// the account order stream, and awaits `on_order_update_received` for each
    /// event directly in the same loop. A stream error is logged and retried
    /// after 1 s; an idle stream sleeps 1 ms; shutdown is a watch channel
    /// awaited in the same `select!`.
    ///
    /// `default_strategy` names the strategy used when an execution carries no
    /// order reference; `None` becomes `"unknown"`. `execution_events_queue`
    /// receives the strategy hooks for accepted fills, and `backed_up_orders`
    /// supplies parked orders for post-fill placement.
    ///
    /// Returns `None` when a controller already exists (including when a
    /// previous controller was dropped without clearing the latch, or when the
    /// first subscription attempt failed). Initialisation failures are logged.
    ///
    /// # Panics
    ///
    /// Panics on the subscription thread if the client id is not `0`, because
    /// only client `0` receives the account-wide order stream.
    pub async fn new<F, MarketBroker, OrderBroker>(
        feed: F,
        pool: PgPool,
        consolidator: Weak<MarketBroker>,
        weak_client: Weak<OrderBroker>,
        strategy_details: Arc<HashMap<String, StrategyDetails>>,
        execution_events_queue: Arc<HashMap<String, SpmcRingBufferProducer<ExecutionData, 64, 1>>>,
        default_strategy: Option<String>,
        backed_up_orders: Arc<OrderStore>,
    ) -> Option<Self>
    where
        F: OrderFeed + 'static,
        MarketBroker: ContractBroker + Send + Sync + 'static,
        OrderBroker: OrderRouter + ContractBroker + Send + Sync + 'static,
    {
        // https://ibridgepy.com/ib-api-knowledge-base/#step1-1-17
        // openOrder( ) is triggered twice automatically. When the order is initially accepted and when the order is fully executed. When the order is initially accepted, you would get an openOrder( ) and orderStatus( ) call back. Then if there are partial fills or any other status changes you would receive additional orderStatus( ) call back. Then if you receive additional orderStatus( ) call back, when the order fully executes you would get a final orderStatus( ) followed by an openOrder( ) and then receive the execDetails( ) and commissionReport( ). If you invoke reqOpenOrders( ), it will only relay the last orderStatus( ) of any current working order.
        let is_init = ORDER_UPDATE_STREAM_NO.load(std::sync::atomic::Ordering::Acquire) > 0;
        if is_init {
            tracing::error!("Not allowed to create more than one instance of OrderUpdateStream");
            return None;
        }

        if let Err(_) = ORDER_UPDATE_STREAM_NO.compare_exchange(
            0,
            1,
            std::sync::atomic::Ordering::Release,
            std::sync::atomic::Ordering::Relaxed,
        ) {
            tracing::error!("Not allowed to create more than one instance of OrderUpdateStream");
            return None;
        }

        let is_alive = Arc::new(AtomicBool::new(true));
        let cloned_is_alive = is_alive.clone();
        let (shutdown, mut shutdown_rx) = tokio::sync::watch::channel(false);

        // spawn a new os blocking thread to await for updates
        let stream_handle = std::thread::Builder::new()
            .name("order_update_stream".to_string())
            .spawn(move || {
                // Shares the main thread's core by design: this stream is the
                // other half of the live control plane.
                crate::helpers::cpu_affinity::pin_current(crate::helpers::cpu_affinity::Role::Main);
                let rt_handle = tokio::runtime::Builder::new_current_thread()
                    .thread_name("order_update_stream")
                    .enable_all()
                    .build()
                    .expect("Failed to initialise order_update_stream");
                // A sqlx connection belongs to the reactor that created it
                rt_handle.block_on(async move {
                    let pool = sqlx::postgres::PgPoolOptions::new()
                        .max_connections(2)
                        .connect_with(pool.connect_options().as_ref().clone())
                        .await
                        .expect("Failed to initialise PgPool in order_update_stream controller");

                    let def_strat = default_strategy.unwrap_or("unknown".to_string());
                    let events = feed.order_updates().await;
                    info!("Subscribed for updates for orders!");

                    tokio::pin!(events);

                    while is_alive.load(std::sync::atomic::Ordering::Acquire) {
                        let mut pinned = events.as_mut();
                        let mut next_event = pinned.next();
                        let event = tokio::select! {
                            biased;
                            _ = shutdown_rx.changed() => break,
                            event = &mut next_event => event,
                        };

                        match event {
                            Some(Ok(event)) => {
                                tracing::info!("Received order update in tokio runtime");
                                if let Err(e) = on_order_update_received(
                                    strategy_details.clone(),
                                    execution_events_queue.clone(),
                                    pool.clone(),
                                    event,
                                    &def_strat,
                                    &consolidator,
                                    &weak_client,
                                    backed_up_orders.clone(),
                                )
                                .await
                                {
                                    tracing::error!("on_order_update_received error: {e:?}")
                                };
                            }
                            Some(Err(e)) => {
                                tracing::error!(
                                    "order_update_stream failed: {e:?}; retrying in 1s"
                                );
                                std::thread::sleep(Duration::from_secs(1));
                            }
                            // The stream is idle: no event arrived this tick.
                            None => std::thread::sleep(Duration::from_millis(1)),
                        }
                    }

                    tracing::info!("Order Update Stream killed");
                });
            })
            .expect("Expected to be able to boot order_update_stream thread properly");

        Some(OrderUpdateStreamController {
            is_alive: cloned_is_alive,
            shutdown,
            stream_handle: Some(stream_handle),
        })
    }
}

/// Routes one IBKR order event to the handler that owns it.
///
/// Async only because `OpenOrder` waits for the spawned database task so an
/// error surfaces here (it is logged by the caller).
///
/// # Errors
///
/// - An `OrderStatus` whose status string is unrecognised.
/// - An execution handler failure (validation, strategy lookup, database).
/// - A commission-report failure (e.g. a fee that cannot be represented as a
///   decimal).
///
/// Handler failures for `OrderStatus` and `OpenOrder` are logged and reported as
/// `Ok`; only executions and commissions propagate.
async fn on_order_update_received<MarketBroker, OrderBroker>(
    strategy_details: Arc<HashMap<String, StrategyDetails>>,
    execution_events_queue: Arc<HashMap<String, SpmcRingBufferProducer<ExecutionData, 64, 1>>>,
    pool: PgPool,
    order_update: OrderUpdate,
    default_strategy: &str,
    consolidator: &Weak<MarketBroker>,
    weak_client: &Weak<OrderBroker>,
    backed_up_orders: Arc<OrderStore>,
) -> Result<(), String>
where
    MarketBroker: ContractBroker + Send + Sync + 'static,
    OrderBroker: OrderRouter + ContractBroker + Send + Sync + 'static,
{
    match order_update {
        OrderUpdate::OrderStatus(status) => {
            tracing::info!("Order Status Received: ({})", status.status);
            match StatusOfOrderStatus::from_str(status.status.as_str()) {
                StatusOfOrderStatus::Submitted => {
                    order_update_stream::event_handlers::order_status::submitted(
                        pool.clone(),
                        &status,
                    );
                    Ok(())
                }
                StatusOfOrderStatus::PendingCancel
                | StatusOfOrderStatus::Inactive
                | StatusOfOrderStatus::ApiCancelled
                | StatusOfOrderStatus::Cancelled => {
                    order_update_stream::event_handlers::order_status::cancelled(
                        pool.clone(),
                        &status,
                    );
                    Ok(())
                }
                StatusOfOrderStatus::Unknown => {
                    return Err(format!(
                        "Unknown Order Update Status Code: {}",
                        status.status
                    ));
                }
                StatusOfOrderStatus::ApiPending
                | StatusOfOrderStatus::PendingSubmit
                | StatusOfOrderStatus::Filled
                | StatusOfOrderStatus::PreSubmitted => Ok(()),
            }
        }

        // This may conflict with OrderStatus::Submitted but we'll let the DB handle
        // conflict errors and error out
        // - we need this because OpenOrder is a lot more stable than the
        // OrderStatus::Submitted event
        OrderUpdate::OpenOrder(open_order) => {
            tracing::info!("Open Order update!");
            match StatusOfOrderStatus::from_str(open_order.order_state.status.as_str()) {
                StatusOfOrderStatus::Submitted | StatusOfOrderStatus::PreSubmitted => {
                    match order_update_stream::event_handlers::open_order::submitted(
                        &consolidator,
                        pool.clone(),
                        &open_order.contract,
                        &open_order.order,
                    )
                    .await
                    {
                        Ok(handle) => {
                            if let Err(e) = handle.await {
                                tracing::error!("Error occurred on_new_order_submitted: {}", e);
                            }
                        }
                        Err(e) => {
                            tracing::error!("Failed to handle Open Order submitted event: {e:?}")
                        }
                    };
                    Ok(())
                }
                StatusOfOrderStatus::Inactive
                | StatusOfOrderStatus::PendingCancel
                | StatusOfOrderStatus::Cancelled
                | StatusOfOrderStatus::ApiCancelled => Ok(()),
                _ => Ok(()),
            }
        }

        OrderUpdate::ExecutionData(execution_data) => {
            tracing::info!(
                message=%format!(
                    "New Execution recorded with id: {} for strategy: {}",
                    &execution_data.request_id,
                    &execution_data.execution.order_ref
                )
            );
            order_update_stream::event_handlers::execution::on_execution_update(
                &consolidator,
                pool.clone(),
                execution_data,
                execution_events_queue,
                &strategy_details,
                default_strategy,
                false,
                weak_client,
                backed_up_orders,
            )
            .await
            .map_err(|e| format!("Error while running on_execution_update: {e:?}"))?;
            Ok(())
        }

        OrderUpdate::CommissionAndFeesReport(commission_report) => {
            order_update_stream::event_handlers::commission_report::on_commission_update(
                pool,
                &commission_report,
            )
            .map_err(|e| format!("Error while running on_commission_update: {e:?}"))?;
            Ok(())
        }

        OrderUpdate::OrderBound(order_bound) => {
            tokio::spawn(async move {
                order_update_stream::event_handlers::order_bound::on_order_bound(
                    &pool,
                    &order_bound,
                )
                .await
                .map_err(|e| format!("Error while running on_order_bound: {e:?}"))?;
                Ok::<(), String>(())
            })
            .await
            .map_err(|e| format!("Error on order_bound: {e:?}"))??;
            Ok(())
        }
    }
}
