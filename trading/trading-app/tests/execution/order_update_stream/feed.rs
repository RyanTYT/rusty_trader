//! End-to-end dispatch through the order feed.
//!
//! [`FakeClient`] doubles as the [`OrderFeed`], so this drives a real
//! [`OrderUpdateStreamController`] — feed thread, async dispatch task, event
//! handler, spawned database write — without an IB Gateway. It covers the
//! wiring the handler tests bypass: the feed iterator, the channel and the
//! controller lifecycle.
//!
//! The controller is a process-wide singleton, so this file holds exactly one
//! test.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use ibapi::contracts::Contract;
use ibapi::orders::{ExecutionData, OrderUpdate};
use serde_json::json;
use trading_app::database::crud::CRUDTrait;
use trading_app::database::db::DbDirect;
use trading_app::database::models::{
    AssetType, Status, StrategyFullKeys,
};
use trading_app::database::models_crud::transactions::transactions::TransactionsFullKeys;
use trading_app::database::models_crud::current_positions::current_positions::CurrentPositionsPrimaryKeys;
use trading_app::database::models_crud::transactions::transactions::TransactionsPrimaryKeys;
use trading_app::database::tables::DbTables;
use trading_app::execution::order_update_stream::controller::OrderUpdateStreamController;
use trading_app::strategy::strategy::StrategyDetails;

use crate::common::fake_client::FakeClient;
use crate::common::scenario::FromJson;
use crate::common::TestDb;
use crate::support::open_store;

const STRATEGY: &str = "manual";

#[tokio::test]
async fn feed_dispatch_applies_the_execution() {
    let db = TestDb::setup().await;
    let (_dir, _env, store) = open_store();

    DbDirect::connect(&db.pool)
        .strategy()
        .create_or_ignore(&StrategyFullKeys {
            strategy: STRATEGY.to_string(),
            status: Status::Active,
        })
        .await
        .expect("seed strategy");

    let execution = ExecutionData::from_json(&json!({
        "id": "E-FEED-1",
        "order_id": 7,
        "perm_id": 9,
        "shares": 10.0,
        "price": 100.0,
        "side": "BOT",
        "reference": STRATEGY,
    }))
    .expect("execution fixture");

    let client = Arc::new(FakeClient::new());
    client.push_order_update(Ok(OrderUpdate::ExecutionData(execution.clone())));

    let mut strategy_details = HashMap::new();
    strategy_details.insert(
        STRATEGY.to_string(),
        StrategyDetails::new(0, STRATEGY.to_string(), false, false),
    );

    let mut controller = OrderUpdateStreamController::new(
        (*client).clone(),
        db.pool.clone(),
        Arc::downgrade(&client),
        Arc::downgrade(&client),
        Arc::new(strategy_details),
        Arc::new(HashMap::new()),
        Some(STRATEGY.to_string()),
        tokio::runtime::Handle::current(),
        Arc::new(store),
    )
    .expect("first controller in the test binary");

    let transaction_key = TransactionsPrimaryKeys::from(&execution);
    let position_key = match CurrentPositionsPrimaryKeys::from_strat_and_contract(STRATEGY, &contract()) {
        CurrentPositionsPrimaryKeys::Stock(key) => key,
        CurrentPositionsPrimaryKeys::Options(_) => panic!("AAPL is not an option"),
    };

    let mut transaction = None;
    for _ in 0..100 {
        let mut db = DbDirect::connect(&db.pool);
        transaction = db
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
    let TransactionsFullKeys::Stock(transaction) = transaction else {
        panic!("AAPL fill should be a stock transaction");
    };
    assert_eq!(transaction.strategy, STRATEGY);
    assert_eq!(transaction.stock, "AAPL");
    assert_eq!(transaction.quantity, 10.0);
    assert_eq!(transaction.price, 100.0);
    // The account is in SGD, so the fill also moves USD cash; nothing was
    // parked, so the router never placed anything.
    assert!(client.placed().is_empty());

    let mut db = DbDirect::connect(&db.pool);
    let position = db
        .current_stock_positions()
        .read(&position_key)
        .await
        .expect("read position")
        .expect("handler wrote the position");
    assert_eq!(position.quantity, 10.0);
}

fn contract() -> Contract {
    Contract::stock("AAPL").build()
}
