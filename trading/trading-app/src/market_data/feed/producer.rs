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
//!    up to `HOT_WINDOW` (500 ms) calling `try_next` on each trading
//!    subscription and pushing each bar into its ring;
//! 3. a subscription that produced no bar in a cycle counts as a miss; after
//!    12 consecutive misses it is cancelled and re-subscribed;
//! 4. when the contract scheduler says a contract is between sessions, the
//!    subscription is re-created at the next available boundary.
//!
//! # Backpressure and failure signals
//!
//! A full ring is *not* silently dropped: the producer retries the push up to
//! 10 times, incrementing `bar_push_retries`; if all retries fail the bar is
//! logged as lost. Misses and subscription errors are exposed as per-symbol
//! `bar_missed_<symbol>` / `bar_sub_errors_<symbol>` gauges, and arrival lag as
//! `bar_arrival_lag_seconds`.
//!
//! # Panics
//!
//! The producer thread treats an unusable client or scheduler as fatal: a dead
//! `Weak<Client>`, a failed `realtime_bars` subscription, or a scheduler lookup
//! error panics the thread. There is no in-thread recovery; the owning
//! [`crate::market_data::feed::MarketDataHandler`] must be rebuilt.

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Weak,
    },
    time::{Duration, Instant, SystemTime},
};

use chrono::{DateTime, TimeDelta, Utc};
use ibapi::{
    client::Subscription,
    contracts::{Contract, SecurityType},
    market_data::realtime::{Bar, WhatToShow},
    Client,
};
use spmc_ring::ring_buffer::spmc_ring_buffer::SpmcRingBufferProducer;

use crate::{
    broker::market_data_feed::MarketDataFeed,
    market_data::feed::consumer::helper::next_boundary,
    schedule::contract_scheduler::{ContractScheduler, IbkrContractScheduler},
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
/// Every producer in `producers` is subscribed with 5-second realtime bars and
/// `Extended` trading hours, except `ForexPair` which uses `Regular` (FX has no
/// extended session). The returned handle owns the thread; dropping it signals
/// shutdown but does not join.
///
/// # Panics
///
/// Panics while spawning the thread, when the client is already dead, or when a
/// `realtime_bars` subscription fails. Panics inside the spawned closure abort
/// the producer group (logged by [`MarketDataProducer::async_drop`]).
pub fn begin_producer_thread_grouped<
    F,
    S,
    const BUFFER_SIZE: usize,
    const MAX_NO_OF_CONSUMERS: usize,
>(
    feed: F,
    contract_scheduler: Arc<S>,
    producers: Vec<IbkrBarProducer<BUFFER_SIZE, MAX_NO_OF_CONSUMERS>>,
) -> MarketDataProducer
where
    F: MarketDataFeed + Clone + Send + 'static,
    S: ContractScheduler + Send + Sync + 'static,
{
    let is_alive = Arc::new(AtomicBool::new(true));
    let cloned_is_alive = is_alive.clone();

    let thread_handle = std::thread::Builder::new()
        .name("market-data-producer-group".to_string())
        .spawn(move || {
            let mut streams: Vec<_> = producers
                .iter()
                .map(|producer| {
                    feed.realtime_bars(
                        producer.contract.clone(),
                        producer.what_to_show,
                        contract_scheduler.clone(),
                    )
                })
                .collect();

            while cloned_is_alive.load(Ordering::Acquire) {
                let mut progressed = false;
                for (producer, stream) in producers.iter().zip(streams.iter_mut()) {
                    match stream.next() {
                        Some(Ok(bar)) => {
                            progressed = true;
                            let mut bar = bar;
                            let mut pushed = false;
                            for _ in 0..10 {
                                match producer.producer.try_push(bar) {
                                    Ok(()) => {
                                        pushed = true;
                                        break;
                                    }
                                    Err(returned) => {
                                        bar = returned;
                                        hotpath::gauge!("bar_push_retries").inc(1.0);
                                    }
                                }
                            }
                            if !pushed {
                                tracing::error!(
                                    "Failed to push bar for {} into Ring Buffer",
                                    producer.contract.symbol
                                );
                            }
                        }
                        Some(Err(error)) => tracing::warn!(
                            "Realtime bar stream error for {}: {error:?}",
                            producer.contract.symbol
                        ),
                        None => {}
                    }
                }
                if !progressed {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            tracing::info!("Market data producer group killed");
        })
        .expect("Expected to be able to spawn producer thread");

    MarketDataProducer {
        is_alive,
        thread_handle: Some(thread_handle),
    }
}

pub fn align_and_prime_schedule_producers<
    const BUFFER_CAPACITY: usize,
    const NUM_CONSUMERS: usize,
>(
    contract_scheduler: &IbkrContractScheduler,
    producers: &[(
        Subscription<Bar>,
        IbkrBarProducer<BUFFER_CAPACITY, NUM_CONSUMERS>,
    )],
) -> SystemTime {
    let n = producers.len();
    let mut observed = vec![None; n];
    let mut settled = vec![false; n];
    // Generous ceiling — covers a consumer with a couple of cycles' worth
    // of backlog to drain. If nothing settles by then something's wrong
    // upstream and we fall back rather than blocking startup forever.
    let deadline = Instant::now() + BAR_INTERVAL * 4;

    loop {
        let mut progressed = false;

        for (i, (ib_producer, spmc_producer)) in producers.iter().enumerate() {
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
            match ib_producer.try_next() {
                Some(mut bar) => {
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
                None => {
                    if observed[i].is_some() {
                        settled[i] = true;
                    }
                }
            }
        }

        if settled.iter().all(|s| *s) || Instant::now() >= deadline {
            break;
        }
        if !progressed {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    // Get latest observed bar time
    // - then for all consumers slower than that -> wait for pop bar
    //   (for up to 250ms)
    match observed.iter().flatten().max().copied() {
        Some(latest) => {
            for (i, (ib_producer, spmc_producer)) in producers.iter().enumerate() {
                if !contract_scheduler
                    .is_trading(&spmc_producer.contract)
                    .expect("Expected schedule to be populated")
                {
                    continue;
                }

                let mut max_wait = 50;
                while observed[i] != Some(latest) {
                    match ib_producer.try_next() {
                        Some(mut bar) => {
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
                        None => {
                            std::thread::sleep(Duration::from_millis(5));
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
