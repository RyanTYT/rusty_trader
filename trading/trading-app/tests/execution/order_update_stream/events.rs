//! One test per order-update variant, driven through the real controller.
//!
//! Each test owns a [`TestDb`], a [`FakeClient`] feed and a controller, and is
//! serialized by [`crate::common::CONTROLLER`] because the controller is a
//! process-wide singleton. The integration scenario (out-of-order partial
//! fills) lives in `feed.rs`.
//!
//! IBKR's delivery contract, which the fixtures follow: an order is accepted
//! with `OpenOrder` + `OrderStatus`, fills arrive as `ExecutionData` (partial
//! fills share one order id), and the fee arrives later as `CommissionReport`.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use ibapi::contracts::Contract;
use ibapi::orders::{
    Action, CommissionAndFeesReport, ExecutionData, Order, OrderData, OrderState, OrderStatus,
    OrderType, OrderUpdate,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde_json::json;
use tempfile::TempDir;
use trading_app::database::crud::CRUDTrait;
use trading_app::database::db::DbDirect;
use trading_app::database::models::{AssetType, Status, StrategyFullKeys};
use trading_app::database::models_crud::current_positions::current_positions::CurrentPositionsPrimaryKeys;
use trading_app::database::models_crud::open_orders::open_orders::{
    OpenOrdersFullKeys, OpenOrdersPrimaryKeys,
};
use trading_app::database::models_crud::transactions::transactions::TransactionsFullKeys;
use trading_app::database::models_crud::transactions::transactions::TransactionsPrimaryKeys;
use trading_app::database::tables::DbTables;
use trading_app::execution::order_update_stream::controller::OrderUpdateStreamController;
use trading_app::strategy::strategy::StrategyDetails;

use crate::common::TestDb;
use crate::common::fake_client::FakeClient;
use crate::common::scenario::FromJson;
use crate::support::open_store;

/// One test's controller plus the database it writes to.
struct Rig {
    db: TestDb,
    /// Kept alive so the controller's `Weak` consolidator/router upgrade.
    client: std::sync::Arc<FakeClient>,
    controller: Option<OrderUpdateStreamController>,
    _store: (TempDir, std::sync::MutexGuard<'static, ()>),
    strategy: String,
}

impl Rig {
    async fn new(strategy: &str) -> Self {
        let db = TestDb::setup().await;
        DbDirect::connect(&db.pool)
            .strategy()
            .create_or_ignore(&StrategyFullKeys {
                strategy: strategy.to_string(),
                status: Status::Active,
            })
            .await
            .expect("seed strategy");

        let (dir, guard, store) = open_store();
        let client = std::sync::Arc::new(FakeClient::new().with_default_price(100.0));

        let mut details = HashMap::new();
        details.insert(
            strategy.to_string(),
            StrategyDetails::new(0, strategy.to_string(), false, false),
        );

        let controller = OrderUpdateStreamController::new(
            (*client).clone(),
            db.pool.clone(),
            std::sync::Arc::downgrade(&client),
            std::sync::Arc::downgrade(&client),
            std::sync::Arc::new(details),
            std::sync::Arc::new(HashMap::new()),
            Some(strategy.to_string()),
            tokio::runtime::Handle::current(),
            std::sync::Arc::new(store),
        )
        .expect("one controller per test (serialized by common::CONTROLLER)");

        Self {
            db,
            client,
            controller: Some(controller),
            _store: (dir, guard),
            strategy: strategy.to_string(),
        }
    }

    async fn stop(&mut self) {
        if let Some(mut controller) = self.controller.take() {
            controller.async_drop().await;
        }
    }

    fn push(&self, update: OrderUpdate) {
        self.client.push_order_update(Ok(update));
    }

    async fn open_order(&self, pk: &OpenOrdersPrimaryKeys) -> Option<OpenOrdersFullKeys> {
        let mut db = DbDirect::connect(&self.db.pool);
        db.open_orders(&AssetType::Stock)
            .read(pk)
            .await
            .expect("read open order")
    }

    async fn transaction(&self, key: &TransactionsPrimaryKeys) -> Option<TransactionsFullKeys> {
        let mut db = DbDirect::connect(&self.db.pool);
        db.transactions(&AssetType::Stock)
            .read(key)
            .await
            .expect("read transaction")
    }
}

fn contract() -> Contract {
    Contract::stock("AAPL").build()
}

fn broker_order(order_id: i32, perm_id: i64, quantity: f64, strategy: &str) -> Order {
    Order {
        order_id,
        perm_id,
        action: Action::Buy,
        total_quantity: quantity,
        order_type: Some(OrderType::Market),
        order_ref: strategy.to_string(),
        ..Default::default()
    }
}

fn open_order(order_id: i32, perm_id: i64, quantity: f64, strategy: &str) -> OrderUpdate {
    OrderUpdate::OpenOrder(OrderData {
        contract: contract(),
        order: broker_order(order_id, perm_id, quantity, strategy),
        order_state: OrderState {
            status: crate::common::status_kind("Submitted"),
            ..Default::default()
        },
    })
}

fn status(order_id: i32, perm_id: i64, state: &str, filled: f64, remaining: f64) -> OrderUpdate {
    OrderUpdate::OrderStatus(OrderStatus {
        order_id,
        perm_id,
        status: crate::common::status_kind(state),
        filled,
        remaining,
        ..Default::default()
    })
}

fn execution(
    id: &str,
    order_id: i32,
    perm_id: i32,
    shares: f64,
    price: f64,
    strategy: &str,
) -> ExecutionData {
    ExecutionData::from_json(&json!({
        "id": id,
        "order_id": order_id,
        "perm_id": perm_id,
        "shares": shares,
        "price": price,
        "side": "BOT",
        "reference": strategy,
    }))
    .expect("execution fixture")
}

fn commission(execution_id: &str, amount: f64) -> OrderUpdate {
    OrderUpdate::CommissionAndFeesReport(CommissionAndFeesReport {
        execution_id: execution_id.to_string(),
        commission_and_fees: amount,
        ..Default::default()
    })
}

fn optimistic_row(strategy: &str, order_id: i32, quantity: f64) -> OpenOrdersFullKeys {
    OpenOrdersFullKeys::from_contract_and_order(
        &contract(),
        &broker_order(order_id, -1, quantity, strategy),
        0.0,
    )
}

async fn wait_for_open_order(rig: &Rig, pk: &OpenOrdersPrimaryKeys) -> OpenOrdersFullKeys {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Some(row) = rig.open_order(pk).await {
            return row;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("open order row appeared");
}

async fn wait_until_open_order_gone(rig: &Rig, pk: &OpenOrdersPrimaryKeys) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if rig.open_order(pk).await.is_none() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("open order row removed");
}

async fn wait_for_transaction(rig: &Rig, key: &TransactionsPrimaryKeys) -> TransactionsFullKeys {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Some(row) = rig.transaction(key).await {
            return row;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("transaction row appeared");
}

fn fees(row: &TransactionsFullKeys) -> Decimal {
    match row {
        TransactionsFullKeys::Stock(row) => row.fees,
        TransactionsFullKeys::Options(_) => panic!("AAPL fill should be a stock transaction"),
    }
}

#[tokio::test]
async fn open_order_submitted_replaces_the_optimistic_row() {
    let _guard = crate::common::CONTROLLER.lock().await;
    let mut rig = Rig::new("t_open_order").await;

    let mut db = DbDirect::connect(&rig.db.pool);
    db.open_orders(&AssetType::Stock)
        .create_or_ignore(&optimistic_row(&rig.strategy, 41, 10.0))
        .await
        .expect("seed the optimistic row");

    rig.push(open_order(41, 410, 10.0, &rig.strategy));

    let acknowledged = OpenOrdersPrimaryKeys::new(&AssetType::Stock, 410, 41);
    let row = wait_for_open_order(&rig, &acknowledged).await;
    let optimistic = OpenOrdersPrimaryKeys::new(&AssetType::Stock, -1, 41);
    assert!(
        rig.open_order(&optimistic).await.is_none(),
        "optimistic row replaced"
    );

    let OpenOrdersFullKeys::Stock(row) = row else {
        panic!("AAPL is a stock order");
    };
    assert_eq!(row.quantity, 10.0);
    assert_eq!(row.strategy, rig.strategy);
    assert_eq!(row.order_perm_id, 410);

    rig.stop().await;
}

#[tokio::test]
async fn cancelled_order_status_removes_the_acknowledged_row() {
    let _guard = crate::common::CONTROLLER.lock().await;
    let mut rig = Rig::new("t_cancelled").await;

    rig.push(open_order(42, 420, 10.0, &rig.strategy));
    let acknowledged = OpenOrdersPrimaryKeys::new(&AssetType::Stock, 420, 42);
    wait_for_open_order(&rig, &acknowledged).await;

    rig.push(status(42, 420, "Cancelled", 0.0, 10.0));

    wait_until_open_order_gone(&rig, &acknowledged).await;
    rig.stop().await;
}

#[tokio::test]
async fn order_status_submitted_leaves_the_row_untouched() {
    let _guard = crate::common::CONTROLLER.lock().await;
    let mut rig = Rig::new("t_status_submitted").await;

    rig.push(open_order(43, 430, 10.0, &rig.strategy));
    let acknowledged = OpenOrdersPrimaryKeys::new(&AssetType::Stock, 430, 43);
    wait_for_open_order(&rig, &acknowledged).await;

    // A Submitted status only reconciles filled/quantity and logs a mismatch;
    // it must not rewrite the row.
    rig.push(status(43, 430, "Submitted", 3.0, 7.0));
    tokio::time::sleep(Duration::from_millis(200)).await;

    let row = rig
        .open_order(&acknowledged)
        .await
        .expect("row still present");
    let OpenOrdersFullKeys::Stock(row) = row else {
        panic!("AAPL is a stock order");
    };
    assert_eq!(row.quantity, 10.0);
    assert_eq!(row.filled, 0.0, "status reconciliation never writes filled");

    rig.stop().await;
}

#[tokio::test]
async fn commission_report_is_applied_to_the_settled_fill() {
    let _guard = crate::common::CONTROLLER.lock().await;
    let mut rig = Rig::new("t_commission").await;

    let fill = execution("E-COMM", 44, 440, 10.0, 100.0, &rig.strategy);
    rig.push(OrderUpdate::ExecutionData(fill.clone()));

    let key = TransactionsPrimaryKeys::from(&fill);
    let row = wait_for_transaction(&rig, &key).await;
    assert_eq!(fees(&row), Decimal::ZERO, "no fee before the report");

    rig.push(commission("E-COMM", 1.25));

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut fee = Decimal::ZERO;
    while Instant::now() < deadline {
        let row = wait_for_transaction(&rig, &key).await;
        fee = fees(&row);
        if fee == Decimal::from_f64(1.25).unwrap() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(fee, Decimal::from_f64(1.25).unwrap());

    rig.stop().await;
}

/// A failed poll is a transport event, not an order event: the controller
/// retries and writes nothing. (Notices no longer travel through the
/// controller at all — `OrderFeed` logs them and yields `None`.)
#[tokio::test]
async fn stream_errors_write_nothing() {
    let _guard = crate::common::CONTROLLER.lock().await;
    let mut rig = Rig::new("t_message").await;

    rig.client
        .push_order_update(Err(ibapi::Error::InvalidArgument(
            "Market data farm connection is OK".to_string(),
        )));
    tokio::time::sleep(Duration::from_millis(100)).await;

    let position_key = match CurrentPositionsPrimaryKeys::from_strat_and_contract(
        &crate::common::details(&rig.strategy),
        &contract(),
    ) {
        CurrentPositionsPrimaryKeys::Stock(key) => key,
        CurrentPositionsPrimaryKeys::Options(_) => panic!("AAPL is not an option"),
    };
    let mut db = DbDirect::connect(&rig.db.pool);
    let positions = db
        .current_stock_positions()
        .read(&position_key)
        .await
        .expect("read position");
    assert!(positions.is_none(), "a message is not a trade");

    rig.stop().await;
}
