//! Live bar producers: one OS thread drives a batch of IBKR realtime-bar
//! subscriptions into their SPMC rings.
//!
//! # Scheduling model
//!
//! The producer group is deliberately bar-clock driven rather than
//! event driven:
//!
//! 1. at startup it drains any backlog and anchors its deadline to the newest
//!    observed bar time ([`align_and_prime_schedule_producers`]);
//! 2. every `BAR_INTERVAL` (5 s) it sleeps until the deadline, then spins for
//!    up to `HOT_WINDOW` (500 ms) polling each trading subscription's stream
//!    and pushing each bar into its ring;
//! 3. silence and subscription errors are handled by the stream itself: a
//!    stale subscription is re-created lazily by [`MarketDataFeed`];
//! 4. when the contract scheduler says a contract is between sessions, the
//!    subscription is re-created at the next available boundary.
//!
//! # Backpressure and failure signals
//!
//! A full ring is *not* silently dropped: the producer retries the push up to
//! 10 times, incrementing `bar_push_retries`; if all retries fail the bar is
//! logged as lost. Subscription failures are counted as
//! `bar_sub_errors_<symbol>` by the stream implementation, and arrival lag is
//! exposed as `bar_arrival_lag_seconds`.
//!
//! # Panics
//!
//! A scheduler lookup error panics the thread. There is no in-thread recovery;
//! the owning [`crate::market_data::feed::MarketDataHandler`] must be rebuilt.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use chrono::{DateTime, TimeDelta, Utc};
use futures::{Stream, StreamExt};
use ibapi::{
    Error,
    contracts::Contract,
    market_data::realtime::{Bar, WhatToShow},
};
use spmc_ring::ring_buffer::spmc_ring_buffer::SpmcRingBufferProducer;

use crate::{
    broker::market_data_feed::MarketDataFeed, market_data::feed::consumer::helper::next_boundary,
    schedule::contract_scheduler::ContractScheduler,
};

/// Cadence of the producer loop; IBKR realtime bars are 5-second bars.
const BAR_INTERVAL: Duration = Duration::from_secs(5);
/// How long each cycle spins waiting for that cycle's bar before declaring a miss.
const HOT_WINDOW: Duration = Duration::from_millis(500);
/// Spin hint between empty polls inside the hot window (zero = pure spin).
const SPIN_BACKOFF: Duration = Duration::ZERO;

/// One IBKR subscription paired with the ring producer it feeds.
pub struct IbkrBarProducer<const BUFFER_CAPACITY: usize, const NUM_CONSUMERS: usize> {
    /// Contract being streamed.
    pub contract: Contract,
    /// Tick type requested.
    pub what_to_show: WhatToShow,
    /// Handle used to push bars into the shared ring.
    producer: SpmcRingBufferProducer<Bar, BUFFER_CAPACITY, NUM_CONSUMERS>,
}

impl<const BUFFER_CAPACITY: usize, const NUM_CONSUMERS: usize>
    IbkrBarProducer<BUFFER_CAPACITY, NUM_CONSUMERS>
{
    /// Wraps an existing ring producer for `contract`.
    pub fn new(
        contract: Contract,
        what_to_show: WhatToShow,
        producer: SpmcRingBufferProducer<Bar, BUFFER_CAPACITY, NUM_CONSUMERS>,
    ) -> Self {
        Self {
            contract,
            what_to_show,
            producer,
        }
    }
}

/// Lifetime handle for one producer thread group.
pub struct MarketDataProducer {
    /// Cleared on drop/shutdown; the thread checks it each cycle.
    is_alive: Arc<AtomicBool>,
    /// Taken by [`MarketDataProducer::async_drop`]; `None` afterwards.
    thread_handle: Option<std::thread::JoinHandle<()>>,
}

impl MarketDataProducer {
    /// Signals the group to stop and joins its thread.
    ///
    /// The join runs on a blocking-pool thread so the async runtime is not
    /// stalled; a panicked producer thread is logged, not propagated.
    pub async fn async_drop(&mut self) {
        self.is_alive.store(false, Ordering::Release);
        if let Some(handle) = self.thread_handle.take() {
            let drop_thread_handle = tokio::task::spawn_blocking(move || {
                if let Err(e) = handle.join() {
                    tracing::error!("Failed to end tear down producer thread properly: {e:?}");
                }
            })
            .await;
            if let Err(e) = drop_thread_handle {
                tracing::error!("Failed to drop producer thread properly: {e:?}");
            }
        }
    }
}

impl Drop for MarketDataProducer {
    /// Signals shutdown only; the thread is detached. Use
    /// [`MarketDataProducer::async_drop`] to join it.
    fn drop(&mut self) {
        self.is_alive.store(false, Ordering::Release);
    }
}

/// Spawns the producer thread for a batch of subscriptions.
///
/// One stream per producer is created by `feed`; the feed owns the trading-hours
/// choice and the silence/error recovery policy. The returned handle owns the
/// thread; dropping it signals shutdown but does not join.
///
/// # Panics
///
/// Panics while spawning the thread. Panics inside the spawned closure abort the
/// producer group (logged by [`MarketDataProducer::async_drop`]).
pub fn begin_producer_thread_grouped<
    const BUFFER_SIZE: usize,
    const MAX_NO_OF_CONSUMERS: usize,
    Feed,
    Sched,
>(
    feed: Feed,
    contract_scheduler: Arc<Sched>,
    producers: Vec<IbkrBarProducer<BUFFER_SIZE, MAX_NO_OF_CONSUMERS>>,
) -> MarketDataProducer
where
    Feed: MarketDataFeed + Send + 'static,
    Sched: ContractScheduler + Send + Sync + 'static,
{
    let is_alive = Arc::new(AtomicBool::new(true));
    let cloned_is_alive = is_alive.clone();
    let thread_handle = std::thread::Builder::new()
        .name("grp_prod".to_string())
        .spawn(move || {
            crate::helpers::cpu_affinity::pin_current(
                crate::helpers::cpu_affinity::Role::Producer,
            );
            let tokio_rt = tokio::runtime::Builder::new_current_thread()
                .thread_name("grp_prod")
                .enable_all()
                .build()
                .unwrap();
            tokio_rt.block_on(async move {

                let subscriptions_fut = producers
                    .into_iter()
                    .map(async |producer| {
                        (
                            hotpath::measure_block!("ibkr_realtime_bars_subscribe", {
                                feed.get_realtime_bars(
                                    producer.contract.clone(),
                                    producer.what_to_show.clone(),
                                    contract_scheduler.clone(),
                                ).await
                            }),
                            producer,
                        )
                    })
                    .collect::<Vec<_>>();
                let mut subscriptions = futures::future::join_all(subscriptions_fut).await;

                // Per-contract gauges — pass format!() directly to hotpath::gauge!
                #[allow(unused_variables)]
                for (_, p) in subscriptions.iter() {
                    hotpath::gauge!(format!("bar_sub_errors_{}", p.contract.symbol)).set(0.0);
                }
                // Aggregate gauge: ring-full events = consumer can't keep up = the
                // leading overload indicator. (Replaces hotpath::channel! queue-size,
                // which can't wrap the custom spmc-ring — only 6 specific crates.)
                hotpath::gauge!("bar_push_retries").set(0.0);

                let mut next_available_times: Vec<DateTime<Utc>> = match subscriptions
                    .iter()
                    .map(
                        |(_ib_producer, spmc_producer)| -> Result<DateTime<Utc>, String> {
                            let next_time = contract_scheduler
                                .get_next_earliest_available_data(std::iter::once(&spmc_producer.contract))?;
                            Ok(next_time - TimeDelta::seconds(30))
                        },
                    )
                    .collect()
                {
                    Ok(v) => v,
                    Err(e) => {
                        panic!("Failed to get next earliest available data for some contract: {e:?}");
                    }
                };
                let mut next_deadline = hotpath::measure_block!("align_and_prime_schedule", {
                    align_and_prime_schedule_producers(&*contract_scheduler, &mut subscriptions).await
                });

                for (_, spmc_producer) in subscriptions.iter() {
                    if let Err(e) = contract_scheduler
                        .update_schedule(&spmc_producer.contract)
                        .await
                    {
                        panic!(
                            "Failed to top up the schedule for {}: {e:?}",
                            spmc_producer.contract.symbol
                        );
                    }
                }

                while cloned_is_alive.load(Ordering::Acquire) {
                    let now = Utc::now();
                    for idx in 0..next_available_times.len() {
                        if now >= next_available_times[idx] {
                            // Assumes no contract schedule has a downtime shorter than 30s
                            next_available_times[idx] = match contract_scheduler
                                .get_next_earliest_available_data(std::iter::once(
                                    &subscriptions[idx].1.contract,
                                )) {
                                Ok(v) => {
                                    let next_time = v - TimeDelta::seconds(30);
                                    if now >= next_time {
                                        subscriptions[idx].0 = feed.get_realtime_bars(
                                            subscriptions[idx].1.contract.clone(),
                                            subscriptions[idx].1.what_to_show.clone(),
                                            contract_scheduler.clone(),
                                        ).await;

                                        match contract_scheduler.get_next_latest_unavailable_data(
                                            std::iter::once(&subscriptions[idx].1.contract)
                                        ) {
                                            Ok(v) => v + TimeDelta::seconds(5),
                                            Err(e) => panic!("Couldn't fetch contract data for get_next_latest_unavailable_data: {e:?}")
                                        }
                                    } else {
                                        next_time
                                    }
                                },
                                Err(e) => panic!(
                                    "Couldn't fetch contract data for get_next_earliest_available_data: {e:?}"
                                ),
                            };
                        }

                    }
                    let active_producers: Vec<usize> = subscriptions
                        .iter()
                        .enumerate()
                        .filter_map(|(idx, (_, spmc_producer))| {
                            if contract_scheduler
                                .is_trading(&spmc_producer.contract)
                                .expect("Expected consumer contract to be in scheduler")
                            {
                                Some(idx)
                            } else {
                                None
                            }
                        })
                        .collect();
                    let mut received = vec![false; active_producers.len()];

                    sleep_until_system_time(next_deadline);
                    let spin_deadline = Instant::now() + HOT_WINDOW; // one window either side of the boundary
                    hotpath::measure_block!("producer_grouped_spin_loop", {
                        loop {
                            let mut all_done = true;

                            for (received_idx, ref_idx) in active_producers.iter().enumerate() {
                                if received[received_idx] {
                                    continue;
                                }

                                let idx = *ref_idx;
                                let (stream, spmc_producer) = subscriptions.get_mut(idx).unwrap();
                                let mut did_pop = false;
                                loop {
                                    let waited = hotpath::measure_block!("ibkr_bar_next_wait", {
                                        tokio::select! {
                                            biased;
                                            // A ready bar wins even at the boundary.
                                            bar = stream.next() => Some(bar),
                                            // Hot window over: stop waiting for this
                                            _ = tokio::time::sleep(
                                                spin_deadline.saturating_duration_since(Instant::now())
                                            ) => None,
                                        }
                                    });
                                    match waited {
                                        // Old `None`: no bar within this window.
                                        None => {
                                            all_done = false;
                                            break;
                                        }
                                        Some(Some(Ok(mut bar))) => {
                                            did_pop = true;
                                            // Staleness signal — how late is this bar relative to the
                                            // expected boundary? Positive = late = about to trade on
                                            // stale data. hotpath_gauge_max{key=...} gives the peak lag
                                            // per scrape window (the alertable staleness signal).
                                            let lag = SystemTime::now()
                                                .duration_since(next_deadline)
                                                .map(|d| d.as_secs_f64())
                                                .unwrap_or_else(|e| -(e.duration().as_secs_f64()));
                                            hotpath::gauge!("bar_arrival_lag_seconds").set(lag);
                                            let mut is_pushed = false;
                                            for _ in 0..10 {
                                                match spmc_producer.producer.try_push(bar) {
                                                    Ok(_) => {
                                                        is_pushed = true;
                                                        break;
                                                    }
                                                    Err(bar_returned) => {
                                                        bar = bar_returned;
                                                        // Ring full — consumer too slow. Each retry
                                                        // is a backlog event (the overload signal
                                                        // hotpath_channel_queue_size would have given).
                                                        hotpath::gauge!("bar_push_retries").inc(1.0);
                                                    }
                                                }
                                            }
                                            if !is_pushed {
                                                tracing::error!(
                                                    "Failed to push bar for {} into Ring Buffer",
                                                    spmc_producer.contract.symbol
                                                )
                                            }
                                        }
                                        Some(Some(Err(e))) => {
                                            tracing::warn!(
                                                "Realtime bar stream for {} errored: {e:?}",
                                                spmc_producer.contract.symbol
                                            );
                                            // Let the feed re-subscribe on the next poll
                                            // instead of leaving the cycle early.
                                            all_done = false;
                                            break;
                                        }
                                        Some(None) => {
                                            if did_pop {
                                                received[received_idx] = true;
                                            } else {
                                                all_done = false
                                            }
                                            break;
                                        }
                                    }
                                }
                            }

                            if all_done || Instant::now() >= spin_deadline {
                                break;
                            }

                            if SPIN_BACKOFF.is_zero() {
                                std::hint::spin_loop();
                            } else {
                                std::thread::sleep(SPIN_BACKOFF);
                            }
                        }

                    });
                    next_deadline += BAR_INTERVAL;
                }
            });
        })
        .expect("Expected to be able to spawn IBKR producer thread");

    MarketDataProducer {
        is_alive,
        thread_handle: Some(thread_handle),
    }
}

/// Runs once at thread startup, before the steady-state loop. For every
/// currently-trading consumer, drains whatever backlog is sitting in its
/// ring buffer (dispatching each bar — nothing gets silently discarded),
/// and records the timestamp of the last bar it saw. The returned deadline
/// is derived from the latest observed `bar.time` rather than guessed from
/// local `SystemTime`, so the steady-state schedule is anchored to what the
/// producers are actually doing, not what we assume they're doing.
///
/// Consumers that aren't trading yet at startup are skipped here; they'll
/// simply be picked up by the active-set snapshot once they start trading,
/// on whatever schedule the group has already settled into.
///
/// Returns the first steady-state deadline: one `BAR_INTERVAL` after the newest
/// observed bar, or the next wall-clock 5-second boundary when nothing was
/// trading at startup. The function gives up after 20 s and returns a deadline
/// based on whatever was observed, so startup cannot hang forever.
pub async fn align_and_prime_schedule_producers<
    const BUFFER_CAPACITY: usize,
    const NUM_CONSUMERS: usize,
    I,
    Sched,
>(
    contract_scheduler: &Sched,
    producers: &mut [(I, IbkrBarProducer<BUFFER_CAPACITY, NUM_CONSUMERS>)],
) -> SystemTime
where
    I: Stream<Item = Result<Bar, Error>> + Unpin,
    Sched: ContractScheduler,
{
    let n = producers.len();
    let mut observed = vec![None; n];
    let mut settled = vec![false; n];
    // Generous ceiling — covers a consumer with a couple of cycles' worth
    // of backlog to drain. If nothing settles by then something's wrong
    // upstream and we fall back rather than blocking startup forever.
    let deadline = Instant::now() + BAR_INTERVAL * 4;

    loop {
        let mut progressed = false;

        for (i, (ib_producer, spmc_producer)) in producers.iter_mut().enumerate() {
            if settled[i] {
                continue;
            }
            if !contract_scheduler
                .is_trading(&spmc_producer.contract)
                .expect("Expected schedule to be populated")
            {
                settled[i] = true;
                continue;
            }
            // Poll once: a single non-blocking poll
            match futures::future::poll_immediate(ib_producer.next()).await {
                // Nothing buffered at this instant: no progress, try again.
                None => {}
                Some(Some(Ok(mut bar))) => {
                    observed[i] = Some(bar.date);
                    let mut is_pushed = false;
                    for _ in 0..10 {
                        match spmc_producer.producer.try_push(bar) {
                            Ok(_) => {
                                is_pushed = true;
                                break;
                            }
                            Err(new_bar) => {
                                bar = new_bar;
                            }
                        };
                    }
                    if !is_pushed {
                        tracing::error!(
                            "Failed to push initial bars into SPMC Buffer for {}",
                            spmc_producer.contract.symbol
                        );
                    }
                    progressed = true;
                }
                Some(Some(Err(e))) => {
                    tracing::warn!(
                        "Realtime bar stream for {} errored while priming: {e:?}",
                        spmc_producer.contract.symbol
                    );
                    settled[i] = true;
                }
                // The stream is finished: the subscription itself died.
                Some(None) => {
                    tracing::warn!(
                        "Contract subscription for {} seems to have died (bar stream ended) while priming",
                        spmc_producer.contract.symbol
                    );
                    settled[i] = true;
                }
            }
        }

        if settled.iter().all(|s| *s) || Instant::now() >= deadline {
            break;
        }
        if !progressed {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    // Get latest observed bar time
    // - then for all consumers slower than that -> wait for pop bar
    //   (for up to 250ms)
    match observed.iter().flatten().max().copied() {
        Some(latest) => {
            for (i, (ib_producer, spmc_producer)) in producers.iter_mut().enumerate() {
                if !contract_scheduler
                    .is_trading(&spmc_producer.contract)
                    .expect("Expected schedule to be populated")
                {
                    continue;
                }

                let mut max_wait = 50;
                while observed[i] != Some(latest) {
                    // Single non-blocking poll (see the priming loop above):
                    // waiting on the next bar here would turn the 250 ms
                    // alignment bound into a whole bar interval per contract.
                    match futures::future::poll_immediate(ib_producer.next()).await {
                        None => {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                            max_wait -= 1;
                        }
                        Some(Some(Ok(mut bar))) => {
                            observed[i] = Some(bar.date);
                            let mut is_pushed = false;
                            for _ in 0..10 {
                                match spmc_producer.producer.try_push(bar) {
                                    Ok(_) => {
                                        is_pushed = true;
                                        break;
                                    }
                                    Err(new_bar) => {
                                        bar = new_bar;
                                    }
                                };
                            }
                            if !is_pushed {
                                tracing::error!(
                                    "Failed to push initial bars into SPMC Buffer for {}",
                                    spmc_producer.contract.symbol
                                );
                            }
                        }
                        Some(Some(Err(e))) => {
                            tracing::warn!(
                                "Realtime bar stream for {} errored while waiting for alignment: {e:?}",
                                spmc_producer.contract.symbol
                            );
                            break;
                        }
                        // Ended mid-alignment: treat as no progress (the
                        // `max_wait` budget bounds the wait).
                        Some(None) => {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                            max_wait -= 1;
                        }
                    }
                    if max_wait == 0 {
                        break;
                    };
                }

                if observed[i] != Some(latest) {
                    tracing::error!(
                        "Bar for {} is not aligned and is very delayed: skipping for now - but will cause misalignment issues",
                        spmc_producer.contract.symbol
                    );
                }
            }
            SystemTime::from(latest) + BAR_INTERVAL
        }
        // Nothing was trading yet at startup — nothing to anchor to
        // fall back to a wall-clock boundary
        None => next_boundary(SystemTime::now(), BAR_INTERVAL),
    }
}

/// Sleeps until `target`, or returns immediately (logging lateness) if
/// `target` has already passed — e.g. because a previous cycle's hot
/// window overran.
fn sleep_until_system_time(target: SystemTime) {
    match target.duration_since(SystemTime::now()) {
        Ok(duration) => std::thread::sleep(duration),
        Err(_) => {
            tracing::warn!(
                "Missed target - producers are running behind time - too slow (not catching up to 5s intervals)"
            );
        }
    }
}
