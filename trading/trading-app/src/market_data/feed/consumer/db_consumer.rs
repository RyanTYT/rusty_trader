//! DB consumers: drain bars from the SPMC rings into TimescaleDB.
//!
//! Each consumer thread follows the same 5-second clock as the producers. On
//! every cycle it pops the bars that arrived, aggregates them into 60 s (FX) or
//! 300 s (stocks/options) buckets with [`aggregate_bars`], updates the in-memory
//! price cache, and spawns a task per completed bucket to upsert
//! `market_data.historical_*` through the CRUD layer.
//!
//! Two threading shapes exist:
//!
//! - [`begin_db_consumer_thread_singular`] — one thread per subscription.
//! - [`begin_db_consumer_thread_grouped`] — one thread for a batch; a slow
//!   writer or DB stall delays every subscription in the batch.
//!
//! Writes are asynchronous and fire-and-forget: each completed bucket is
//! spawned with `rt_handle.spawn` onto the main runtime (the consumer thread
//! itself is a synchronous OS thread and owns no runtime). A failed upsert is
//! logged, not retried, and the bar is not re-queued. The cache update happens
//! *before* the write, so prices can be fresher than the stored bars.

use crate::database::tables::DbTables;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};
use std::{collections::VecDeque, sync::Arc};

use chrono::{DateTime, Utc};
use ibapi::market_data::realtime::Bar;
use moka::sync::Cache;
use sqlx::PgPool;

use crate::database::crud::CRUDTrait;
use crate::database::models::AssetType;
use crate::database::models_crud::historical_data::historical_data::{
    HistoricalDataPrimaryKeys, HistoricalDataUpdateKeys,
};
use crate::market_data::feed::consumer::helper::{aggregate_bars, align_and_prime_schedule};
use crate::market_data::feed::consumer::strategy_consumer::{IbkrBarConsumer, IbkrBarType};
use crate::schedule::contract_scheduler::{ContractScheduler, IbkrContractScheduler};

/// Cadence of the consumer loop; matches the producer's 5-second bars.
const BAR_INTERVAL: Duration = Duration::from_secs(5);
/// How long to spin-poll around each expected bar arrival before giving up
/// on stragglers for this cycle. IBKR jitter is usually well under 100ms,
/// but leave headroom.
const HOT_WINDOW: Duration = Duration::from_millis(200);
/// Yield the CPU briefly between spin iterations instead of a bare spin_loop
/// hint, if you want to trade a little latency for a lot less CPU burn.
/// Set to Duration::ZERO for a true hot spin.
const SPIN_BACKOFF: Duration = Duration::ZERO;

// struct MarketDataDbConsumer<const BUFFER_CAPACITY: usize> {
//     consumer: SpmcRingBufferConsumer<Bar, BUFFER_CAPACITY>,
// }
/// Lifetime handle for one DB consumer thread.
pub struct MarketDataDbConsumer {
    /// Cleared on drop/shutdown; the thread checks it each cycle.
    is_alive: Arc<AtomicBool>,
    /// Taken by [`MarketDataDbConsumer::async_drop`].
    thread_handle: Option<std::thread::JoinHandle<()>>,
}

impl MarketDataDbConsumer {
    /// Signals the thread to stop and joins it on the blocking pool.
    ///
    /// A panicked thread is logged, not propagated. Safe to call twice.
    pub async fn async_drop(&mut self) {
        self.is_alive.store(false, Ordering::Release);

        if let Some(handle) = self.thread_handle.take() {
            let drop_thread_handle = tokio::task::spawn_blocking(move || {
                if let Err(e) = handle.join() {
                    tracing::error!(
                        "Failed to end tear down MarketDataDbConsumer thread properly: {e:?}"
                    );
                }
            })
            .await;
            if let Err(e) = drop_thread_handle {
                tracing::error!("Failed to drop MarketDataDbConsumer thread properly: {e:?}");
            }
        }
    }
}

impl Drop for MarketDataDbConsumer {
    /// Signals shutdown only; use [`MarketDataDbConsumer::async_drop`] to join.
    fn drop(&mut self) {
        self.is_alive.store(false, Ordering::Release);
    }
}

/// Starts one DB consumer thread for a single subscription.
///
/// The thread primes its deadline with [`align_and_prime_schedule`], then every
/// 5 s drains the ring for up to `HOT_WINDOW`, aggregates completed buckets
/// and spawns an upsert per bucket. The cache is keyed by `contract_id` and
/// stores `(bucket time, bucket close)`.
///
/// # Panics
///
/// Panics when the OS thread cannot be spawned, or when
/// [`align_and_prime_schedule`] finds a contract missing from the scheduler.
#[hotpath::measure]
pub fn begin_db_consumer_thread_singular<
    const BUFFER_CAPACITY: usize,
    const NUM_CONSUMERS: usize,
>(
    pool: PgPool,
    contract_scheduler: Arc<IbkrContractScheduler>,
    consumer: IbkrBarConsumer<BUFFER_CAPACITY, NUM_CONSUMERS>,
    cache: Cache<i32, (DateTime<Utc>, f64)>,
    rt_handle: tokio::runtime::Handle,
) -> MarketDataDbConsumer {
    let is_alive = Arc::new(AtomicBool::new(true));
    let is_alive_cloned = is_alive.clone();
    let contract_scheduler = contract_scheduler.clone();
    let thread_handle = std::thread::Builder::new()
        .name(format!(
            "{}_{}_consumer",
            consumer.contract.symbol,
            consumer
                .contract
                .security_type
                .as_ref()
                .map_or("unkown_sec_type", |v| v.as_str())
        ))
        .spawn(move || {
            let mut small_bars: VecDeque<Bar> = VecDeque::new();
            // can be optimised but is initialisation stage: i.e. not really hot path to optimise
            let mut dummy_consumers = vec![consumer];
            let mut next_deadline = hotpath::measure_block!("align_and_prime_schedule_singular", {
                align_and_prime_schedule(&contract_scheduler, &dummy_consumers)
            });
            let consumer = dummy_consumers.pop().unwrap();
            let contract_id = consumer.contract.contract_id;

            while is_alive.load(Ordering::Acquire) {
                sleep_until_system_time(next_deadline);
                let spin_deadline = Instant::now() + HOT_WINDOW; // one window either side of the boundary
                hotpath::measure_block!("db_consumer_singular_spin_loop", {
                    let mut did_pop = false;
                    loop {
                        match consumer.try_pop() {
                            Some(bar) => {
                                small_bars.push_back(bar);
                                let big_bars = aggregate_bars(
                                    &consumer.contract,
                                    &consumer.what_to_show,
                                    &mut small_bars,
                                    match consumer.get_bar_type() {
                                        IbkrBarType::Normal => 60,
                                        _ => 300,
                                    },
                                );

                                for bar in big_bars {
                                    let asset_type =
                                        AssetType::from_str(&consumer.contract.security_type);
                                    let historical_data_pk =
                                        HistoricalDataPrimaryKeys::from_contract(
                                            &consumer.contract,
                                            bar.get_time(),
                                        );
                                    let historical_data_uk = HistoricalDataUpdateKeys::from_bar(
                                        &consumer.contract,
                                        &consumer.what_to_show,
                                        &bar,
                                    );
                                    let task_pool = pool.clone();
                                    cache.insert(contract_id, (bar.get_time(), bar.get_price()));
                                    rt_handle.spawn(hotpath::future!(
                                        async move {
                                            let mut db =
                                                crate::database::db::DbDirect::connect(&task_pool);
                                            let mut historical_data_crud =
                                                db.historical_data(&asset_type);
                                            if let Err(e) = historical_data_crud
                                                .create_or_update(
                                                    &historical_data_pk,
                                                    &historical_data_uk,
                                                )
                                                .await
                                            {
                                                tracing::error!(
                                                    "Failed to update Historical Data: {e:?}"
                                                );
                                            }
                                        },
                                        label = "historical_data_create_or_update_singular"
                                    ));
                                }
                                did_pop = true;
                            }
                            None => {
                                if did_pop {
                                    break;
                                }
                                if Instant::now() >= spin_deadline {
                                    tracing::warn!(
                                        "Failed to receive bar for {} in db consumer",
                                        consumer.contract.symbol
                                    );
                                    break;
                                }
                                if SPIN_BACKOFF.is_zero() {
                                    std::hint::spin_loop();
                                } else {
                                    std::thread::sleep(SPIN_BACKOFF);
                                }
                            }
                        }
                    }
                });

                next_deadline += BAR_INTERVAL;
            }
        })
        .expect("Expected DB Consumer thread to be able to be spawned");
    MarketDataDbConsumer {
        is_alive: is_alive_cloned,
        thread_handle: Some(thread_handle),
    }
}

/// Starts one DB consumer thread for a batch of subscriptions.
///
/// Equivalent to the singular variant, but keeps one deque per consumer and
/// iterates only the currently-trading set each cycle. A subscription that
/// yields no bar in a cycle is logged, not retried.
///
/// The thread name and the startup log use the **first** consumer's symbol and
/// security type, and that startup line is emitted at `error` level even on the
/// happy path.
///
/// # Panics
///
/// Panics when `consumers` is empty, when the thread cannot be spawned, or when
/// a contract is missing from the scheduler.
#[hotpath::measure]
pub fn begin_db_consumer_thread_grouped<
    const BUFFER_CAPACITY: usize,
    const NUM_CONSUMERS: usize,
>(
    pool: PgPool,
    contract_scheduler: Arc<IbkrContractScheduler>,
    consumers: Vec<IbkrBarConsumer<BUFFER_CAPACITY, NUM_CONSUMERS>>,
    cache: Cache<i32, (DateTime<Utc>, f64)>,
    rt_handle: tokio::runtime::Handle,
) -> MarketDataDbConsumer {
    let is_alive = Arc::new(AtomicBool::new(true));
    let is_alive_cloned = is_alive.clone();
    let contract_scheduler = contract_scheduler.clone();
    let actual_consumers = consumers
        .iter()
        .map(|consumer| {
            format!(
                "    ({}, {})",
                consumer.contract.symbol.clone(),
                consumer
                    .contract
                    .security_type
                    .as_ref()
                    .map_or("unkown_sec_type", |v| v.as_str())
            )
        })
        .collect::<Vec<String>>()
        .join("\n");
    tracing::error!(
        "{}_{}_GROUPED_CONSUMER:\n{}",
        consumers
            .first()
            .expect("Expected consumers argument to not be empty")
            .contract
            .symbol,
        consumers
            .first()
            .expect("Expected consumers argument to not be empty")
            .contract
            .security_type
            .as_ref()
            .map_or("unkown_sec_type", |v| v.as_str()),
        actual_consumers
    );
    let thread_handle = std::thread::Builder::new()
        .name(format!(
            "{}_{}_grouped_consumer",
            consumers
                .first()
                .expect("Expected consumers argument to not be empty")
                .contract
                .symbol,
            consumers
                .first()
                .expect("Expected consumers argument to not be empty")
                .contract
                .security_type
                .as_ref()
                .map_or("unkown_sec_type", |v| v.as_str())
        ))
        .spawn(move || {
            crate::helpers::cpu_affinity::pin_current(
                crate::helpers::cpu_affinity::Role::DbConsumer,
            );
            let mut next_deadline = hotpath::measure_block!("align_and_prime_schedule_grouped", {
                align_and_prime_schedule(&contract_scheduler, &consumers)
            });
            let mut small_bars: Vec<VecDeque<Bar>> = vec![VecDeque::new(); consumers.len()];
            let contract_ids: Vec<i32> = consumers.iter().map(|c| c.contract.contract_id).collect();

            while is_alive.load(Ordering::Acquire) {
                // Do all pre-work for next loop b4 slping

                sleep_until_system_time(next_deadline);

                let active_consumers: Vec<usize> = consumers
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, consumer)| {
                        if contract_scheduler
                            .is_trading(&consumer.contract)
                            .expect("Expected consumer contract to be in scheduler")
                        {
                            Some(idx)
                        } else {
                            None
                        }
                    })
                    .collect();
                let mut received = vec![false; active_consumers.len()];
                let spin_deadline = Instant::now() + HOT_WINDOW; // one window either side of the boundary
                hotpath::measure_block!("db_consumer_grouped_spin_loop", {
                    loop {
                        let mut all_done = true;

                        for (received_idx, ref_idx) in active_consumers.iter().enumerate() {
                            if received[received_idx] {
                                continue;
                            }

                            let idx = *ref_idx;
                            let consumer = consumers.get(idx).unwrap();
                            let mut did_pop = false;
                            loop {
                                match consumer.try_pop() {
                                    Some(bar) => {
                                        did_pop = true;
                                        small_bars[idx].push_back(bar);
                                        let big_bars = aggregate_bars(
                                            &consumer.contract,
                                            &consumer.what_to_show,
                                            &mut small_bars.get_mut(idx).unwrap(),
                                            match consumer.get_bar_type() {
                                                IbkrBarType::Normal => 60,
                                                _ => 300,
                                            },
                                        );

                                        for bar in big_bars {
                                            let asset_type = AssetType::from_str(
                                                &consumer.contract.security_type,
                                            );
                                            let historical_data_pk =
                                                HistoricalDataPrimaryKeys::from_contract(
                                                    &consumer.contract,
                                                    bar.get_time(),
                                                );
                                            let historical_data_uk =
                                                HistoricalDataUpdateKeys::from_bar(
                                                    &consumer.contract,
                                                    &consumer.what_to_show,
                                                    &bar,
                                                );
                                            let task_pool = pool.clone();
                                            let contract_id = contract_ids[idx];
                                            cache.insert(
                                                contract_id,
                                                (bar.get_time(), bar.get_price()),
                                            );
                                            rt_handle.spawn(hotpath::future!(
                                            async move {
                                                let mut db = crate::database::db::DbDirect::connect(&task_pool);
                                                let mut historical_data_crud = db.historical_data(&asset_type);
                                                if let Err(e) = historical_data_crud
                                                    .create_or_update(
                                                        &historical_data_pk,
                                                        &historical_data_uk,
                                                    )
                                                    .await
                                                {
                                                    tracing::error!(
                                                        "Failed to update Historical Data: {e:?}"
                                                    );
                                                }
                                            },
                                            label = "historical_data_create_or_update_grouped"
                                        ));
                                        }
                                    }
                                    None => {
                                        if did_pop {
                                            received[received_idx] = true;
                                        } else {
                                            all_done = false;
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

                // Anything still marked not-received missed its window
                // this cycle — surface that instead of silently dropping it.
                for (idx, received_bool) in received.iter().enumerate() {
                    if !received_bool {
                        tracing::warn!(
                            "Failed to receive bar for {} in db consumer",
                            consumers[active_consumers[idx]].contract.symbol
                        );
                    }
                }

                next_deadline += BAR_INTERVAL;
            }
        })
        .expect("Expected to be able to spawn DB consumer thread");
    MarketDataDbConsumer {
        is_alive: is_alive_cloned,
        thread_handle: Some(thread_handle),
    }
}

/// Sleeps until `target`, or logs and returns immediately when the consumer has
/// fallen behind its 5-second cadence.
#[hotpath::measure]
fn sleep_until_system_time(target: SystemTime) {
    match target.duration_since(SystemTime::now()) {
        Ok(duration) => std::thread::sleep(duration),
        Err(_) => {
            tracing::warn!(
                "Missed target - DB ops are running behind time - too slow (not catching up to 5s intervals)"
            );
        }
    }
}
