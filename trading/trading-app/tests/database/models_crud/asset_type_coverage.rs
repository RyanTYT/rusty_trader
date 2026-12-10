//! Option and forex coverage for the asset-type-dispatching CRUD handles.
//!
//! Every test here talks to a live database and exercises the `Options` /
//! `Forex` arms that the stock-only suites never reach.

use chrono::{Duration, Timelike, Utc};

use crate::common::{SessionKind, TestDb, TestSession, tag};
use trading_app::database::crud::CRUDTrait;
use trading_app::database::tables::DbTables;
use trading_app::database::models::{AssetType, HistoricalOptionsDataPrimaryKeysWoTime};
use trading_app::database::models_crud::historical_data::historical_data::{
    HistoricalDataFullKeys, HistoricalDataOps, HistoricalDataPrimaryKeysWoTime, VwapBarValue,
};

use super::{historical_options_data, historical_forex_data};

fn option_pk(
    row: &trading_app::database::models::HistoricalOptionsDataFullKeys,
) -> HistoricalDataPrimaryKeysWoTime {
    HistoricalDataPrimaryKeysWoTime::Options(HistoricalOptionsDataPrimaryKeysWoTime {
        stock: row.stock.clone(),
        primary_exchange: row.primary_exchange.clone(),
        currency: row.currency.clone(),
        expiry: row.expiry.clone(),
        strike: row.strike,
        multiplier: row.multiplier,
        option_type: row.option_type.clone(),
    })
}

fn forex_pk(
    row: &trading_app::database::models::HistoricalForexDataFullKeys,
) -> HistoricalDataPrimaryKeysWoTime {
    HistoricalDataPrimaryKeysWoTime::Forex(
        trading_app::database::models::HistoricalForexDataPrimaryKeysWoTime {
            pair: row.pair.clone(),
        },
    )
}

fn option_close(bar: &HistoricalDataFullKeys) -> f64 {
    match bar {
        HistoricalDataFullKeys::Options(row) => row.close,
        other => panic!("expected an option bar, got {other:?}"),
    }
}

#[tokio::test]
#[ignore = "requires a live database"]
async fn option_bars_read_back_through_the_enum_dispatch() {
    let db = TestDb::setup().await;
    let mut s = TestSession::new(&db.pool, SessionKind::Direct)
        .await
        .unwrap();

    let mut row = historical_options_data::fk(&tag("cov_opt"));
    row.stock = tag("cov_opt_und");
    let t0 = Utc::now() - Duration::minutes(10);
    row.time = t0;

    let mut pks = Vec::new();
    for (i, t) in [t0, t0 + Duration::minutes(1), t0 + Duration::minutes(2)]
        .iter()
        .enumerate()
    {
        let mut r = row.clone();
        r.time = *t;
        r.close = 100.0 + 10.0 * i as f64;
        r.volume = rust_decimal::Decimal::new(100, 0);
        s.historical_options_data().create(&r).await.unwrap();
        pks.push(option_pk(&r));
    }

    let agg = s
        .historical_data(&AssetType::Option)
        .read_last_n(
            pks[0].clone(),
            1,
            2,
            #[cfg(feature = "backtest")]
            None,
        )
        .await
        .unwrap();
    assert_eq!(agg.full.len(), 2);
    let closes: Vec<f64> = agg.full.iter().map(option_close).collect();
    assert_eq!(closes, vec![110.0, 120.0]);

    let last = s
        .historical_data(&AssetType::Option)
        .read_last_bar(
            pks[0].clone(),
            1,
            #[cfg(feature = "backtest")]
            Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!(option_close(&last), 120.0);

    let vwap = s
        .historical_data(&AssetType::Option)
        .read_last_vwap(
            pks[0].clone(),
            None,
            VwapBarValue::Close,
            #[cfg(feature = "backtest")]
            Utc::now(),
        )
        .await
        .unwrap()
        .expect("three bars today mean a VWAP");
    assert!((vwap - 110.0).abs() < 1e-9, "equal volumes average to 110");
}

#[tokio::test]
#[ignore = "requires a live database"]
async fn forex_bars_dispatch_and_vwap_read_both_series() {
    let db = TestDb::setup().await;
    let mut s = TestSession::new(&db.pool, SessionKind::Direct)
        .await
        .unwrap();

    let mut row = historical_forex_data::fk(&tag("cov_fx"));
    row.pair = tag("covfx");
    let t0 = Utc::now() - Duration::minutes(10);
    let mut pk = None;
    for (i, t) in [t0, t0 + Duration::minutes(1)].iter().enumerate() {
        let mut r = row.clone();
        r.time = *t;
        r.bid_close = Some(1.10 + i as f64 * 0.01);
        r.ask_close = Some(1.12 + i as f64 * 0.01);
        s.historical_forex_data().create(&r).await.unwrap();
        pk.get_or_insert_with(|| forex_pk(&r));
    }

    let agg = s
        .historical_data(&AssetType::ForexPair)
        .read_last_n(
            pk.clone().unwrap(),
            1,
            2,
            #[cfg(feature = "backtest")]
            None,
        )
        .await
        .unwrap();
    assert_eq!(agg.full.len(), 2);
    match &agg.full[0] {
        HistoricalDataFullKeys::Forex(f) => {
            assert!(f.bid_close.is_some() && f.ask_close.is_some());
        }
        other => panic!("expected a forex bar, got {other:?}"),
    }

    let bid = s
        .historical_data(&AssetType::ForexPair)
        .read_last_vwap(
            pk.clone().unwrap(),
            None,
            VwapBarValue::BidClose,
            #[cfg(feature = "backtest")]
            Utc::now(),
        )
        .await
        .unwrap()
        .expect("two bid bars today");
    assert!((bid - 1.105).abs() < 1e-9);

    let ask = s
        .historical_data(&AssetType::ForexPair)
        .read_last_vwap(
            pk.unwrap(),
            None,
            VwapBarValue::AskClose,
            #[cfg(feature = "backtest")]
            Utc::now(),
        )
        .await
        .unwrap()
        .expect("two ask bars today");
    assert!((ask - 1.125).abs() < 1e-9);
}

#[tokio::test]
#[ignore = "requires a live database"]
async fn option_transactions_read_back_through_the_enum_dispatch() {
    use super::option_transactions;
    use trading_app::database::models_crud::transactions::transactions::TransactionsOps;

    let db = TestDb::setup().await;
    let mut s = TestSession::new(&db.pool, SessionKind::Direct)
        .await
        .unwrap();

    let strategy = tag("cov_tx_strat");
    let mut row = option_transactions::fk(&tag("cov_tx"));
    row.strategy = strategy.clone();
    s.strategy()
        .create_or_ignore(&trading_app::database::models::StrategyFullKeys {
            strategy: strategy.clone(),
            status: trading_app::database::models::Status::Active,
        })
        .await
        .unwrap();
    s.option_transactions().create(&row).await.unwrap();

    let rows = s
        .transactions(&AssetType::Option)
        .read_all_transactions_of_strat(&strategy, None)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    match &rows[0] {
        trading_app::database::models_crud::transactions::transactions::TransactionsFullKeys::Options(
            r,
        ) => {
            assert_eq!(r.expiry, row.expiry);
            assert_eq!(r.strike, row.strike);
            assert_eq!(r.multiplier, row.multiplier);
        }
        other => panic!("expected an option transaction, got {other:?}"),
    }
}

#[tokio::test]
#[ignore = "requires a live database"]
async fn option_positions_dispatch_and_grouping_keep_strikes_separate() {
    use super::current_option_positions;
    use trading_app::database::models_crud::current_positions::current_positions::{
        CurrentPositionsOps, CurrentPositionsPrimaryKeys,
    };

    let db = TestDb::setup().await;
    let mut s = TestSession::new(&db.pool, SessionKind::Direct)
        .await
        .unwrap();

    let strategy = tag("cov_cp_strat");
    s.strategy()
        .create_or_ignore(&trading_app::database::models::StrategyFullKeys {
            strategy: strategy.clone(),
            status: trading_app::database::models::Status::Active,
        })
        .await
        .unwrap();

    let mut a = current_option_positions::fk(&tag("cov_cp_a"));
    a.strategy = strategy.clone();
    a.strike = 150.0;
    a.quantity = 100.0;
    let mut b = a.clone();
    b.strike = 160.0;
    b.quantity = 300.0;
    s.current_option_positions().create(&a).await.unwrap();
    s.current_option_positions().create(&b).await.unwrap();

    let pk = CurrentPositionsPrimaryKeys::Options(current_option_positions::pk(&a));
    let one = s
        .current_positions(&AssetType::Option)
        .get_pos_by_pk(pk)
        .await
        .unwrap()
        .expect("the option row exists");
    match one {
        trading_app::database::models_crud::current_positions::current_positions::CurrentPositionsFullKeys::Options(r) => {
            assert_eq!(r.strike, 150.0);
            assert_eq!(r.quantity, 100.0);
        }
        _ => panic!("expected an option position"),
    }

    let grouped = s
        .current_positions(&AssetType::Option)
        .get_all_pos_grouped()
        .await
        .unwrap();
    let ours: Vec<_> = grouped
        .iter()
        .filter(|row| match row {
            trading_app::database::models_crud::current_positions::current_positions::CurrentPositionsFullKeys::Options(r) => {
                r.strategy == strategy
            }
            _ => false,
        })
        .collect();
    assert_eq!(ours.len(), 2, "different strikes must not be merged");

    let by_strat = s
        .current_positions(&AssetType::Option)
        .get_all_pos_grouped_by_strat()
        .await
        .unwrap();
    let mine = by_strat
        .iter()
        .filter(|row| match row {
            trading_app::database::models_crud::current_positions::current_positions::CurrentPositionsFullKeys::Options(r) => {
                r.strategy == strategy
            }
            _ => false,
        })
        .count();
    assert_eq!(mine, 2, "the by-strategy grouping splits strikes the same way");
}

#[tokio::test]
#[ignore = "requires a live database"]
async fn option_update_positions_additive_sums_the_option_table() {
    use super::current_option_positions;
    use trading_app::database::models_crud::current_positions::current_positions::{
        CurrentPositionsOps, CurrentPositionsPrimaryKeys,
    };

    let db = TestDb::setup().await;
    let mut s = TestSession::new(&db.pool, SessionKind::Direct)
        .await
        .unwrap();

    let mut row = current_option_positions::fk(&tag("cov_add"));
    row.quantity = 100.0;
    s.strategy()
        .create_or_ignore(&trading_app::database::models::StrategyFullKeys {
            strategy: row.strategy.clone(),
            status: trading_app::database::models::Status::Active,
        })
        .await
        .unwrap();
    s.current_option_positions().create(&row).await.unwrap();

    let pk = CurrentPositionsPrimaryKeys::Options(current_option_positions::pk(&row));
    let mut uk = current_option_positions::uk("x");
    uk.quantity = Some(250.0);
    uk.avg_price = None;
    s.current_positions(&AssetType::Option)
        .update_positions_additive(
            pk.clone(),
            trading_app::database::models_crud::current_positions::current_positions::CurrentPositionsUpdateKeys::Options(uk),
        )
        .await
        .unwrap();

    match s
        .current_positions(&AssetType::Option)
        .get_pos_by_pk(pk)
        .await
        .unwrap()
        .unwrap()
    {
        trading_app::database::models_crud::current_positions::current_positions::CurrentPositionsFullKeys::Options(r) => {
            assert_eq!(r.quantity, 350.0, "additive, not replacement");
        }
        _ => panic!("expected an option position"),
    }
}

#[tokio::test]
#[ignore = "requires a live database"]
async fn avg_move_since_open_averages_the_last_sessions() {
    use super::historical_stock_data;
    use trading_app::database::models_crud::historical_data::historical_data::NoiseOps;

    let db = TestDb::setup().await;
    let mut s = TestSession::new(&db.pool, SessionKind::Direct)
        .await
        .unwrap();

    let mut row = historical_stock_data::fk(&tag("cov_avg"));
    row.stock = tag("cov_avg_und");
    let now = Utc::now();
    let pk = trading_app::database::models::HistoricalStockDataPrimaryKeysWoTime {
        stock: row.stock.clone(),
        primary_exchange: row.primary_exchange.clone(),
        currency: row.currency.clone(),
    };

    // Three prior sessions, same time of day: |close/open - 1| = 2%, 4%, 6%.
    // Day -1 is the reference bar the query keys on; it is excluded from
    // the average, so three graded sessions sit behind it.
    for (days, move_pct) in [(4_i64, 0.02_f64), (3, 0.04), (2, 0.06), (1, 0.08)] {
        let mut r = row.clone();
        r.time = (now - Duration::days(days))
            .with_second(0)
            .unwrap()
            .with_nanosecond(0)
            .unwrap();
        r.open = 100.0;
        r.close = 100.0 * (1.0 + move_pct);
        r.high = r.close.max(r.open);
        r.low = r.close.min(r.open);
        s.historical_stock_data().create(&r).await.unwrap();
    }

    // The latest stored bar (day -1) is the reference, so the lookback must
    // reach past it; a value larger than the rows present simply returns them all.
    let avg = s
        .historical_data(&AssetType::Stock)
        .get_avg_move_since_open(pk, 4)
        .await
        .unwrap();
    assert!((avg - 0.04).abs() < 1e-6, "mean of 2/4/6% is 4%, got {avg}");
}
