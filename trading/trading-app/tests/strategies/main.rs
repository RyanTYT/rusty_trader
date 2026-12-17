//! Strategy-thread lifecycle tests.
//!
//! Two things are covered here:
//!  - funding: four equal-weight strategies plus the slack bucket split the
//!    hub evenly, using the exact call `init_app` makes;
//!  - teardown: producers sharing one ring keep making progress and return
//!    from `push` while their consuming threads are stopped one by one.
//!
//! Both are deterministic and need no gateway. Run with:
//!   cargo test --test strategies

#[path = "../common/mod.rs"]
mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use trading_app::contract::base_currency;
use trading_app::database::crud::CRUDTrait;
use trading_app::database::models::{
    AssetType, CurrentStockPositionsPrimaryKeys, CurrentStockPositionsUpdateKeys, Status,
    StrategyFullKeys,
};
use trading_app::database::models_crud::current_positions::current_positions::{
    CurrentPositionsFullKeys, CurrentPositionsOps, CurrentPositionsPrimaryKeys,
    CurrentPositionsUpdateKeys,
};
use trading_app::database::tables::DbTables;
use trading_app::helpers::allocator::{UNALLOCATED, fund_strategies};
use trading_app::market_data::consolidator::Consolidator;
use trading_app::market_data::feed::MarketDataHandler;
use trading_app::strategy::strategy::StrategyFund;
use trading_app::strategy_wrappers::gates::impls::mpsc::MpscRingBuffer;

use crate::common::TestDb;
use crate::common::fake_client::FakeClient;
use crate::common::fake_scheduler::FakeScheduler;

const STRATEGIES: [&str; 4] = ["dummy_a", "dummy_b", "dummy_c", "dummy_d"];

async fn seed_cash(pool: &sqlx::PgPool, strategy: &str, currency: &str, quantity: f64) {
    let strategy = strategy.to_string();
    let mut db = trading_app::database::db::DbDirect::connect(pool);
    db.current_positions(&AssetType::Stock)
        .update_positions_additive(
            CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
                strategy,
                stock: format!("CASH:{currency}"),
                primary_exchange: String::new(),
                currency: base_currency().to_string(),
            }),
            CurrentPositionsUpdateKeys::Stock(CurrentStockPositionsUpdateKeys {
                quantity: Some(quantity),
                avg_price: Some(1.0),
                last_updated: None,
            }),
        )
        .await
        .expect("seed cash row");
}

async fn cash_of(pool: &sqlx::PgPool, strategy: &str, currency: &str) -> f64 {
    let strategy = strategy.to_string();
    let stock = format!("CASH:{currency}");
    let mut db = trading_app::database::db::DbDirect::connect(pool);
    let rows = db
        .current_positions(&AssetType::Stock)
        .get_pos_by_strat(&strategy)
        .await
        .expect("read cash rows");
    rows.iter()
        .filter_map(|row| match row {
            CurrentPositionsFullKeys::Stock(k) if k.stock == stock => Some(k.quantity),
            _ => None,
        })
        .sum()
}

/// The allocator's slack bucket must be valued from its own account, and four
/// equal-weight strategies must receive `fund_value / 4` each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a live database"]
async fn four_equal_weight_strategies_split_the_hub_evenly() {
    let db = TestDb::setup().await;

    for name in STRATEGIES.iter().chain(std::iter::once(&UNALLOCATED)) {
        let mut db_exec = trading_app::database::db::DbDirect::connect(&db.pool);
        db_exec
            .strategy()
            .create_or_ignore(&StrategyFullKeys {
                strategy: (*name).to_string(),
                status: Status::Active,
            })
            .await
            .expect("seed strategy row");
    }
    let base = base_currency();
    seed_cash(&db.pool, UNALLOCATED, base, 100_000.0).await;

    let handle = tokio::runtime::Handle::current();
    let client = Arc::new(FakeClient::new());
    let consolidator = Arc::new(Consolidator::new(
        db.pool.clone(),
        (*client).clone(),
        MarketDataHandler::new(db.pool.clone()),
        Arc::new(FakeScheduler::new()),
    ));
    let fundings: Vec<(String, StrategyFund)> = STRATEGIES
        .iter()
        .map(|name| {
            (
                (*name).to_string(),
                StrategyFund {
                    priority: 0,
                    to_reallocate: false,
                    weight: 0.25,
                    min_capital: 0.0,
                    cash_prefs: Vec::new(),
                },
            )
        })
        .collect();

    let (client_for_funding, consolidator_for_funding) = (client.clone(), consolidator.clone());
    let (pool_for_funding, handle_for_funding) = (db.pool.clone(), handle.clone());
    let summary = tokio::task::spawn_blocking(move || {
        handle_for_funding.block_on(fund_strategies(
            &client_for_funding,
            &consolidator_for_funding,
            &fundings,
            pool_for_funding,
        ))
    })
    .await
    .expect("funding task must not panic")
    .expect("funding must succeed");

    assert!(
        (summary.fund_value - 100_000.0).abs() < 1.0,
        "fund value should read the hub cash, got {}",
        summary.fund_value
    );
    for name in STRATEGIES {
        let target = summary
            .allocations
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, t)| *t)
            .expect("every strategy is allocated");
        assert!(
            (target - 25_000.0).abs() < 1.0,
            "{name} target was {target}, expected 25,000"
        );
        let cash = cash_of(&db.pool, name, base).await;
        assert!(
            (cash - 25_000.0).abs() < 1.0,
            "{name} holds {cash} {base}, expected 25,000"
        );
    }
    let hub = cash_of(&db.pool, UNALLOCATED, base).await;
    assert!(hub.abs() < 1.0, "hub should be drained, holds {hub}");
}

/// Watchdog that fails the process rather than letting a wedged thread hang
/// the suite. `Drop` disarms it.
struct Watchdog {
    done: Arc<AtomicBool>,
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Release);
    }
}

fn arm_watchdog(label: &'static str, timeout: Duration) -> Watchdog {
    let done = Arc::new(AtomicBool::new(false));
    let observed = done.clone();
    std::thread::spawn(move || {
        let start = Instant::now();
        while start.elapsed() < timeout {
            if observed.load(Ordering::Acquire) {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        eprintln!("DEADLOCK: {label} did not complete within {timeout:?}");
        std::process::exit(101);
    });
    Watchdog { done }
}

/// Four producers share one ring and flip era every cycle. Producers are
/// stopped one at a time, with a pause between teardowns; every `push` must
/// return. The old era-clear CAS loop spins forever here once a sibling has
/// changed the slot.
#[test]
fn producers_exit_when_consumers_are_torn_down_one_by_one() {
    let _watchdog = arm_watchdog("ring producer teardown", Duration::from_secs(20));

    let ring: Arc<MpscRingBuffer<u64, 128, 4>> = Arc::new(MpscRingBuffer::new());
    let mut stops: Vec<Arc<AtomicBool>> = Vec::new();
    let mut handles = Vec::new();

    for producer_idx in 0..4u64 {
        let producer = ring.get_new_producer();
        let stop = Arc::new(AtomicBool::new(false));
        stops.push(stop.clone());
        handles.push(std::thread::spawn(move || {
            let mut n: u32 = 0;
            while !stop.load(Ordering::Relaxed) {
                // A new era every 128 pushes forces the slot-clear path.
                let _ = producer.push(producer_idx, n % 128, n / 128);
                n = n.wrapping_add(1);
            }
        }));
    }

    std::thread::sleep(Duration::from_millis(300));

    // Tear the "strategies" down one at a time, leaving a gap so the
    // remaining producers run against a ring whose consumer just vanished.
    for (idx, (stop, handle)) in stops.iter().zip(handles).enumerate() {
        stop.store(true, Ordering::Release);
        handle.join().expect("producer must terminate");
        eprintln!("strategy {} torn down", idx + 1);
        std::thread::sleep(Duration::from_millis(200));
    }
}
