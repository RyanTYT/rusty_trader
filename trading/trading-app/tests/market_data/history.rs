//! DB-backed tests for the consolidator's history path.
//!
//! Kept apart from `consolidator.rs`, which is pure: these need Postgres to
//! read the stored bars back and to count them.

use std::sync::Arc;

use ibapi::contracts::SecurityType;
use ibapi::market_data::historical::Bar;
use time::{Duration, OffsetDateTime};
use trading_app::contract::build_contract_from_stock;
use trading_app::market_data::consolidator::Consolidator;
use trading_app::market_data::feed::MarketDataHandler;

use crate::common::TestDb;
use crate::common::fake_client::FakeClient;
use crate::common::fake_scheduler::FakeScheduler;

const SYMBOL: &str = "AAPL";

fn contract() -> ibapi::contracts::Contract {
    build_contract_from_stock(
        &SYMBOL.to_string(),
        &"NASDAQ".to_string(),
        &"USD".to_string(),
    )
}

/// 78 five-minute bars for each of the last two business days, the most recent
/// one included: the freshness check measures back from `Utc::now()` by two
/// business days, so a fixture that starts one day earlier can only ever
/// satisfy half the window and the consolidator re-fetches.
fn two_trading_days_of_bars() -> Vec<Bar> {
    let mut day: OffsetDateTime = OffsetDateTime::now_utc().replace_time(time::Time::MIDNIGHT);
    while day.weekday().number_days_from_monday() > 4 {
        day -= Duration::days(1);
    }

    let mut bars = Vec::new();
    for _ in 0..2 {
        // 09:30 New York in November is 14:30 UTC.
        let mut timestamp = day + Duration::hours(14) + Duration::minutes(30);
        for _ in 0..78 {
            bars.push(Bar {
                date: ibapi::market_data::historical::BarTimestamp::DateTime(timestamp),
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.5,
                volume: Some(1_000.0),
                wap: Some(100.5),
                count: Some(10),
            });
            timestamp += Duration::minutes(5);
        }
        day -= Duration::days(1);
        while day.weekday().number_days_from_monday() > 4 {
            day -= Duration::days(1);
        }
    }
    bars
}

async fn stored_bars(pool: &sqlx::PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM market_data.historical_data
         WHERE stock = $1 AND primary_exchange = 'NASDAQ' AND currency = 'USD'",
    )
    .bind(SYMBOL)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Two days of history is 156 five-minute bars; a fresh contract is filled in
/// one fetch, and a fresh table is not refreshed again while the session is
/// closed.
#[tokio::test]
#[ignore = "requires a live database"]
async fn update_at_least_n_days_data_fetches_missing_bars_once() {
    let db = TestDb::setup().await;
    let contract = contract();
    let bars = two_trading_days_of_bars();
    assert_eq!(bars.len(), 156);
    assert_eq!(contract.security_type, Some(SecurityType::Stock));

    let client = FakeClient::new().with_historical_bars(bars);
    let consolidator = Consolidator::<FakeClient, FakeScheduler>::new(
        db.pool.clone(),
        client.clone(),
        MarketDataHandler::new(db.pool.clone()),
        Arc::new(FakeScheduler::new().closed()),
    );

    consolidator
        .update_at_least_n_days_data(&contract, 2, false)
        .await
        .unwrap();

    assert_eq!(client.historical_requests().len(), 1);
    assert_eq!(stored_bars(&db.pool).await, 156);

    consolidator
        .update_at_least_n_days_data(&contract, 2, false)
        .await
        .unwrap();

    assert_eq!(client.historical_requests().len(), 1);
    assert_eq!(stored_bars(&db.pool).await, 156);
}
