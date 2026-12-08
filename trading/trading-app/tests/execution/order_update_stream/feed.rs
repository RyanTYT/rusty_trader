//! End-to-end dispatch through the order feed.
//!
//! [`FakeClient`] doubles as the [`OrderFeed`], so this drives a real
//! [`OrderUpdateStreamController`] — feed thread, async dispatch task, event
//! handler, spawned database write — without an IB Gateway. It covers the
//! wiring the handler tests bypass: the feed iterator, the channel and the
//! controller lifecycle.
//!
//! The controller is a process-wide singleton, so every test here takes
//! [`crate::common::CONTROLLER`].

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ibapi::contracts::Contract;
use ibapi::orders::{Action, ExecutionData, Order, OrderData, OrderState, OrderUpdate};
use serde_json::json;
use sqlx::PgPool;
use trading_app::database::crud::CRUDTrait;
use trading_app::database::db::DbDirect;
use trading_app::database::models::{AssetType, Status, StrategyFullKeys};
use trading_app::database::models_crud::current_positions::current_positions::CurrentPositionsPrimaryKeys;
use trading_app::database::models_crud::open_orders::open_orders::OpenOrdersPrimaryKeys;
use trading_app::database::models_crud::transactions::transactions::TransactionsPrimaryKeys;
use trading_app::database::tables::DbTables;
use trading_app::execution::order_update_stream::controller::OrderUpdateStreamController;
use trading_app::strategy::strategy::StrategyDetails;

use crate::common::TestDb;
use crate::common::fake_client::FakeClient;
use crate::common::scenario::FromJson;
use crate::support::open_store;

const STRATEGY: &str = "manual";
const STRATEGY_B: &str = "manual_b";
const ORDER_ID: i32 = 51;
const PERM_ID: i64 = 5101;

#[tokio::test]
async fn feed_dispatch_applies_the_execution() {
    let _guard = crate::common::CONTROLLER.lock().await;
    let db = TestDb::setup().await;
    let (_dir, _env, store) = open_store();

    seed_strategy(&db.pool, STRATEGY).await;

    let execution = execution("E-FEED-1", 7, 9, 10.0, 100.0, STRATEGY);

    let client = Arc::new(FakeClient::new());
    client.push_order_update(Ok(OrderUpdate::ExecutionData(execution.clone())));

    let mut controller = controller(&db, &client, store, STRATEGY).await;

    let transaction_key = TransactionsPrimaryKeys::from(&execution);
    let position_key = match CurrentPositionsPrimaryKeys::from_strat_and_contract(
        &crate::common::details(STRATEGY),
        &contract("AAPL"),
    ) {
        CurrentPositionsPrimaryKeys::Stock(key) => key,
        CurrentPositionsPrimaryKeys::Options(_) => panic!("AAPL is not an option"),
    };

    let mut transaction = None;
    for _ in 0..100 {
        let mut conn = DbDirect::connect(&db.pool);
        transaction = conn
            .transactions(&AssetType::Stock)
            .read(&transaction_key)
            .await
            .expect("read transaction");
        if transaction.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    controller.async_drop().await;

    let transaction = transaction.expect("handler wrote the execution transaction");
    let trading_app::database::models_crud::transactions::transactions::TransactionsFullKeys::Stock(
        transaction,
    ) = transaction
    else {
        panic!("AAPL fill should be a stock transaction");
    };
    assert_eq!(transaction.strategy, STRATEGY);
    assert_eq!(transaction.stock, "AAPL");
    assert_eq!(transaction.quantity, 10.0);
    assert_eq!(transaction.price, 100.0);
    // The account is in SGD, so the fill also moves USD cash; nothing was
    // parked, so the router never placed anything.
    assert!(client.placed().is_empty());

    let mut conn = DbDirect::connect(&db.pool);
    let position = conn
        .current_stock_positions()
        .read(&position_key)
        .await
        .expect("read position")
        .expect("handler wrote the position");
    assert_eq!(position.quantity, 10.0);
}

/// Partial fills settle once each, whether they arrive before or concurrently
/// with the acknowledgement, and the position is their sum.
#[tokio::test]
async fn partial_fills_settle_once_out_of_order_and_concurrently() {
    let _guard = crate::common::CONTROLLER.lock().await;
    let db = TestDb::setup().await;
    let (_dir, _env, store) = open_store();
    seed_strategy(&db.pool, STRATEGY).await;
    seed_strategy(&db.pool, STRATEGY_B).await;

    let client = Arc::new(FakeClient::new().with_default_price(100.0));
    let mut controller = controller_with(&db, &client, store, STRATEGY, &[STRATEGY, STRATEGY_B]).await;

    // Scenario A: fills before the acknowledgement, plus a duplicate report of
    // the first fill (IBKR can repeat execDetails).
    let a = [
        ("E-A1", 4.0, 100.0),
        ("E-A2", 3.0, 101.0),
        ("E-A3", 3.0, 102.0),
    ];
    for (id, shares, price) in a {
        client.push_order_update(Ok(OrderUpdate::ExecutionData(execution(
            id, ORDER_ID, PERM_ID, shares, price, STRATEGY,
        ))));
    }
    client.push_order_update(Ok(OrderUpdate::ExecutionData(execution(
        "E-A1", ORDER_ID, PERM_ID, 4.0, 100.0, STRATEGY,
    ))));
    client.push_order_update(Ok(open_order(ORDER_ID, PERM_ID, 10.0, STRATEGY, "AAPL")));

    let a_position = wait_for_position(&db.pool, STRATEGY, &contract("AAPL"), 10.0).await;
    assert_eq!(a_position, 10.0, "partial fills sum to the order quantity");

    for (id, shares, price) in a {
        let key = TransactionsPrimaryKeys::from(&execution(
            id, ORDER_ID, PERM_ID, shares, price, STRATEGY,
        ));
        let mut conn = DbDirect::connect(&db.pool);
        let row = conn
            .transactions(&AssetType::Stock)
            .read(&key)
            .await
            .expect("read transaction");
        assert!(row.is_some(), "fill {id} recorded exactly once");
    }

    let acknowledged = OpenOrdersPrimaryKeys::new(&AssetType::Stock, PERM_ID, ORDER_ID);
    let mut conn = DbDirect::connect(&db.pool);
    let row = conn
        .open_orders(&AssetType::Stock)
        .read(&acknowledged)
        .await
        .expect("read open order");
    assert!(row.is_some(), "the late acknowledgement still lands");

    let cash = cash_position(&db.pool, STRATEGY, &contract("AAPL")).await;
    assert_eq!(cash, -1009.0, "USD cash is debited per fill");

    // Scenario B: four threads race the same feed; the open order may be
    // processed before, between or after the fills.
    let mut handles = Vec::new();
    for (id, shares) in [("E-B1", 2.0), ("E-B2", 5.0), ("E-B3", 3.0)] {
        let client = client.clone();
        handles.push(std::thread::spawn(move || {
            client.push_order_update(Ok(OrderUpdate::ExecutionData(execution_on(
                id, 52, 5202, shares, 50.0, STRATEGY_B, "MSFT",
            ))));
        }));
    }
    let client_for_order = client.clone();
    handles.push(std::thread::spawn(move || {
        client_for_order.push_order_update(Ok(open_order(52, 5202, 10.0, STRATEGY_B, "MSFT")));
    }));
    for handle in handles {
        handle.join().expect("feed thread");
    }

    let b_position = wait_for_position(&db.pool, STRATEGY_B, &contract("MSFT"), 10.0).await;
    assert_eq!(
        b_position, 10.0,
        "concurrent partial fills settle once each"
    );
    assert_eq!(
        cash_position(&db.pool, STRATEGY_B, &contract("MSFT")).await,
        -500.0
    );
    assert!(client.placed().is_empty(), "nothing is routed by the feed");

    controller.async_drop().await;
}

fn contract(symbol: &str) -> Contract {
    Contract::stock(symbol).build()
}

fn execution(
    id: &str,
    order_id: i32,
    perm_id: i64,
    shares: f64,
    price: f64,
    strategy: &str,
) -> ExecutionData {
    execution_on(id, order_id, perm_id, shares, price, strategy, "AAPL")
}

fn execution_on(
    id: &str,
    order_id: i32,
    perm_id: i64,
    shares: f64,
    price: f64,
    strategy: &str,
    symbol: &str,
) -> ExecutionData {
    ExecutionData::from_json(&json!({
        "id": id,
        "order_id": order_id,
        "perm_id": perm_id,
        "shares": shares,
        "price": price,
        "side": "BOT",
        "reference": strategy,
        "symbol": symbol,
    }))
    .expect("execution fixture")
}

fn open_order(
    order_id: i32,
    perm_id: i64,
    quantity: f64,
    strategy: &str,
    symbol: &str,
) -> OrderUpdate {
    OrderUpdate::OpenOrder(OrderData {
        contract: contract(symbol),
        order: Order {
            order_id,
            perm_id,
            action: Action::Buy,
            total_quantity: quantity,
            order_type: Some(ibapi::orders::OrderType::Market),
            order_ref: strategy.to_string(),
            ..Default::default()
        },
        order_state: OrderState {
            status: ibapi::orders::OrderStatusKind::Submitted,
            ..Default::default()
        },
    })
}

async fn seed_strategy(pool: &PgPool, strategy: &str) {
    DbDirect::connect(pool)
        .strategy()
        .create_or_ignore(&StrategyFullKeys {
            strategy: strategy.to_string(),
            status: Status::Active,
        })
        .await
        .expect("seed strategy");
}

/// An `order_ref` that is not in the strategy map is not an active strategy:
/// the fill is booked under the default, never under a name that has no
/// `trading.strategy` row (which the position FK would reject).
#[tokio::test]
async fn unmapped_order_ref_books_under_the_default() {
    let _guard = crate::common::CONTROLLER.lock().await;
    let db = TestDb::setup().await;
    let (_dir, _env, store) = open_store();
    seed_strategy(&db.pool, STRATEGY).await;

    let client = Arc::new(FakeClient::new());
    client.push_order_update(Ok(OrderUpdate::ExecutionData(execution(
        "E-STALE-1",
        61,
        6101,
        4.0,
        100.0,
        "retired_strategy",
    ))));

    let mut controller = controller(&db, &client, store, STRATEGY).await;
    let position = wait_for_position(&db.pool, STRATEGY, &contract("AAPL"), 4.0).await;
    controller.async_drop().await;

    assert_eq!(position, 4.0, "the default strategy absorbs the fill");
}

async fn controller(
    db: &TestDb,
    client: &Arc<FakeClient>,
    store: trading_app::execution::fx_backed_up_order::OrderStore,
    strategy: &str,
) -> OrderUpdateStreamController {
    controller_with(db, client, store, strategy, &[strategy]).await
}

/// A controller whose strategy map holds every `names` entry and whose
/// fallback is `default_strategy`.
async fn controller_with(
    db: &TestDb,
    client: &Arc<FakeClient>,
    store: trading_app::execution::fx_backed_up_order::OrderStore,
    default_strategy: &str,
    names: &[&str],
) -> OrderUpdateStreamController {
    let mut strategy_details = HashMap::new();
    for name in names {
        strategy_details.insert(
            (*name).to_string(),
            StrategyDetails::new(0, (*name).to_string(), false, false),
        );
    }

    OrderUpdateStreamController::new(
        (**client).clone(),
        db.pool.clone(),
        Arc::downgrade(client),
        Arc::downgrade(client),
        Arc::new(strategy_details),
        Arc::new(HashMap::new()),
        Some(default_strategy.to_string()),
        Arc::new(store),
    )
    .await
    .expect("first controller in the test binary")
}

async fn wait_for_position(
    pool: &PgPool,
    strategy: &str,
    contract: &Contract,
    expected: f64,
) -> f64 {
    let position_key = match CurrentPositionsPrimaryKeys::from_strat_and_contract(
        &crate::common::details(strategy),
        contract,
    ) {
        CurrentPositionsPrimaryKeys::Stock(key) => key,
        CurrentPositionsPrimaryKeys::Options(_) => panic!("stock contract"),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut quantity = 0.0;
    while Instant::now() < deadline {
        let mut conn = DbDirect::connect(pool);
        if let Ok(Some(position)) = conn.current_stock_positions().read(&position_key).await {
            quantity = position.quantity;
            if quantity == expected {
                return quantity;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    quantity
}

async fn cash_position(pool: &PgPool, strategy: &str, contract: &Contract) -> f64 {
    let key = match CurrentPositionsPrimaryKeys::from_strat_and_contract_currency(
        &crate::common::details(strategy),
        contract,
    ) {
        CurrentPositionsPrimaryKeys::Stock(key) => key,
        CurrentPositionsPrimaryKeys::Options(_) => panic!("cash is a stock position"),
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let mut conn = DbDirect::connect(pool);
        if let Ok(Some(position)) = conn.current_stock_positions().read(&key).await {
            if position.quantity != 0.0 {
                return position.quantity;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("cash position never moved");
}

/// The open order's `filled` is the broker's cumulative quantity, which can
/// disagree with the executions seen so far when events arrive out of order.
///
/// The handlers must never move `filled` backwards, must never lose a fill,
/// and must de-duplicate retransmitted `execDetails`.
#[tokio::test]
async fn filled_tracks_the_cumulative_quantity_when_events_arrive_out_of_order() {
    let _guard = crate::common::CONTROLLER.lock().await;
    let db = TestDb::setup().await;
    let (_dir, _env, store) = open_store();
    seed_strategy(&db.pool, STRATEGY).await;

    let client = Arc::new(FakeClient::new().with_default_price(100.0));
    let mut controller = controller(&db, &client, store, STRATEGY).await;
    let open_order_key = OpenOrdersPrimaryKeys::new(&AssetType::Stock, PERM_ID, ORDER_ID);

    // A fill lands before the acknowledgement exists: 4 of 10 shares.
    client.push_order_update(Ok(OrderUpdate::ExecutionData(cumulative_execution(
        "E-C1", ORDER_ID, PERM_ID, 4.0, 4.0, 100.0, STRATEGY, "AAPL",
    ))));
    assert_eq!(
        wait_for_position(&db.pool, STRATEGY, &contract("AAPL"), 4.0).await,
        4.0
    );

    // The late acknowledgement creates the row with no local fills recorded.
    client.push_order_update(Ok(open_order(ORDER_ID, PERM_ID, 10.0, STRATEGY, "AAPL")));
    assert_eq!(
        wait_for_open_order_filled(&db.pool, &open_order_key, 0.0).await,
        0.0,
        "the acknowledgement carries no local fill history"
    );

    // The next execution reports cumulative 6 (two shares this time); the
    // tracked filled jumps to the broker's cumulative.
    client.push_order_update(Ok(OrderUpdate::ExecutionData(cumulative_execution(
        "E-C2", ORDER_ID, PERM_ID, 2.0, 6.0, 101.0, STRATEGY, "AAPL",
    ))));
    assert_eq!(
        wait_for_open_order_filled(&db.pool, &open_order_key, 6.0).await,
        6.0
    );

    // A stale status view (filled = 4) must not move the row backwards.
    client.push_order_update(Ok(OrderUpdate::OrderStatus(ibapi::orders::OrderStatus {
        order_id: ORDER_ID,
        perm_id: PERM_ID,
        status: ibapi::orders::OrderStatusKind::Submitted,
        filled: 4.0,
        remaining: 6.0,
        ..Default::default()
    })));

    // An out-of-order execution with a lower cumulative (4) is still a real
    // fill: it gets its own transaction and leaves filled at its maximum.
    client.push_order_update(Ok(OrderUpdate::ExecutionData(cumulative_execution(
        "E-C3", ORDER_ID, PERM_ID, 2.0, 4.0, 102.0, STRATEGY, "AAPL",
    ))));
    assert_eq!(
        wait_for_position(&db.pool, STRATEGY, &contract("AAPL"), 8.0).await,
        8.0,
        "every execution contributes its own shares"
    );

    // A retransmission of the first fill is a no-op.
    client.push_order_update(Ok(OrderUpdate::ExecutionData(cumulative_execution(
        "E-C1", ORDER_ID, PERM_ID, 4.0, 4.0, 100.0, STRATEGY, "AAPL",
    ))));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        wait_for_position(&db.pool, STRATEGY, &contract("AAPL"), 8.0).await,
        8.0,
        "the duplicate report does not add shares"
    );

    controller.async_drop().await;

    for id in ["E-C1", "E-C2", "E-C3"] {
        let key = TransactionsPrimaryKeys::from(&cumulative_execution(
            id, ORDER_ID, PERM_ID, 0.0, 0.0, 0.0, STRATEGY, "AAPL",
        ));
        let mut conn = DbDirect::connect(&db.pool);
        assert!(
            conn.transactions(&AssetType::Stock)
                .read(&key)
                .await
                .expect("read transaction")
                .is_some(),
            "fill {id} is recorded"
        );
    }

    let row = {
        let mut conn = DbDirect::connect(&db.pool);
        conn.open_orders(&AssetType::Stock)
            .read(&open_order_key)
            .await
            .expect("read open order")
            .expect("open order row")
    };
    let trading_app::database::models_crud::open_orders::open_orders::OpenOrdersFullKeys::Stock(
        row,
    ) = row
    else {
        panic!("AAPL is a stock order");
    };
    assert_eq!(row.filled, 6.0, "filled is the highest cumulative seen");
    assert_eq!(
        row.executions.len(),
        2,
        "each post-ack fill is recorded once"
    );
    assert!(row.executions.contains(&"E-C2".to_string()));
    assert!(row.executions.contains(&"E-C3".to_string()));
}

fn cumulative_execution(
    id: &str,
    order_id: i32,
    perm_id: i64,
    shares: f64,
    cumulative: f64,
    price: f64,
    strategy: &str,
    symbol: &str,
) -> ExecutionData {
    ExecutionData::from_json(&json!({
        "id": id,
        "order_id": order_id,
        "perm_id": perm_id,
        "shares": shares,
        "cumulative": cumulative,
        "price": price,
        "side": "BOT",
        "reference": strategy,
        "symbol": symbol,
    }))
    .expect("execution fixture")
}

async fn wait_for_open_order_filled(
    pool: &PgPool,
    key: &OpenOrdersPrimaryKeys,
    expected: f64,
) -> f64 {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut filled = f64::NAN;
    while Instant::now() < deadline {
        let mut conn = DbDirect::connect(pool);
        if let Ok(Some(
            trading_app::database::models_crud::open_orders::open_orders::OpenOrdersFullKeys::Stock(
                row,
            ),
        )) = conn.open_orders(&AssetType::Stock).read(key).await
        {
            filled = row.filled;
            if filled == expected {
                return filled;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    filled
}
