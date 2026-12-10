//! Hermetic tests for the asset-type conversion constructors.
//!
//! These do not touch a database: they pin the mapping from an IBKR
//! `Contract`/`Order`/`Execution` onto the stock and option row shapes, which
//! is where the two asset classes actually diverge.

use chrono::Utc;
use time::OffsetDateTime;
use ibapi::contracts::{Contract, OptionRight, SecurityType};
use ibapi::market_data::historical::{Bar, BarTimestamp, WhatToShow};
use ibapi::orders::{Execution, ExecutionData, ExecutionSide};
use ibapi::orders::{Action, Order};

use trading_app::database::models::{
    CurrentOptionPositionsPrimaryKeys, HistoricalForexDataFullKeys,
    HistoricalOptionsDataFullKeys, OptionType,
};
use trading_app::database::models_crud::current_positions::current_positions::CurrentPositionsPrimaryKeys;
use trading_app::database::models_crud::historical_data::historical_data::HistoricalDataFullKeys;
use trading_app::database::models_crud::open_orders::open_orders::OpenOrdersFullKeys;
use trading_app::database::models_crud::transactions::transactions::TransactionsFullKeys;

fn option_contract() -> Contract {
    Contract {
        contract_id: 9001,
        symbol: "AAPL".into(),
        security_type: Some(SecurityType::Option),
        exchange: "SMART".into(),
        primary_exchange: "NASDAQ".into(),
        currency: "USD".into(),
        right: Some(OptionRight::Call),
        strike: Some(150.0),
        last_trade_date_or_contract_month: Some(crate::common::expiry("20261218")),
        multiplier: Some(100.0),
        ..Default::default()
    }
}

fn option_order() -> Order {
    Order {
        order_id: 8,
        perm_id: 7,
        action: Action::Sell,
        total_quantity: 2.0,
        order_ref: "strat".into(),
        ..Default::default()
    }
}

#[test]
fn open_orders_from_contract_and_order_maps_option_fields() {
    match OpenOrdersFullKeys::from_contract_and_order(&option_contract(), &option_order(), 0.0) {
        OpenOrdersFullKeys::Options(row) => {
            assert_eq!(row.stock, "AAPL");
            assert_eq!(row.primary_exchange, "NASDAQ");
            assert_eq!(row.currency, "USD");
            assert_eq!(row.expiry, "20261218");
            assert_eq!(row.strike, 150.0);
            assert_eq!(row.multiplier, 100.0);
            assert_eq!(row.option_type, OptionType::Call);
            assert_eq!(row.quantity, -2.0, "a sell is negative");
            assert_eq!(row.order_perm_id, 7);
            assert_eq!(row.order_id, 8);
            assert_eq!(row.strategy, "strat");
        }
        OpenOrdersFullKeys::Stock(_) => panic!("an OPT contract must not map onto the stock table"),
    }
}

#[test]
fn transactions_from_execution_at_maps_option_fields() {
    let execution = ExecutionData {
        request_id: 0,
        contract: option_contract(),
        execution: Execution {
            execution_id: "E-OPT-1".into(),
            perm_id: 77,
            side: ExecutionSide::Sold,
            shares: 2.0,
            average_price: 151.5,
            ..Default::default()
        },
    };

    match TransactionsFullKeys::from_execution_at("strat", &execution, Utc::now()) {
        TransactionsFullKeys::Options(row) => {
            assert_eq!(row.execution_id, "E-OPT-1");
            assert_eq!(row.strategy, "strat");
            assert_eq!(row.stock, "AAPL");
            assert_eq!(row.expiry, "20261218");
            assert_eq!(row.strike, 150.0);
            assert_eq!(row.multiplier, 100.0);
            assert_eq!(row.option_type, OptionType::Call);
            assert_eq!(row.quantity, -2.0, "a sold execution is negative");
            assert_eq!(row.price, 151.5);
        }
        TransactionsFullKeys::Stock(_) => {
            panic!("an OPT execution must not map onto the stock table")
        }
    }
}

#[test]
fn current_positions_from_open_order_maps_option_identity() {
    let open = OpenOrdersFullKeys::from_contract_and_order(&option_contract(), &option_order(), 0.0);

    match CurrentPositionsPrimaryKeys::from_open_order(&open) {
        CurrentPositionsPrimaryKeys::Options(CurrentOptionPositionsPrimaryKeys {
            stock,
            expiry,
            strike,
            multiplier,
            option_type,
            strategy,
            ..
        }) => {
            assert_eq!(stock, "AAPL");
            assert_eq!(expiry, "20261218");
            assert_eq!(strike, 150.0);
            assert_eq!(multiplier, 100.0);
            assert_eq!(option_type, OptionType::Call);
            assert_eq!(strategy, "strat");
        }
        CurrentPositionsPrimaryKeys::Stock(_) => {
            panic!("an option order must key an option position")
        }
    }
}

#[test]
fn historical_data_from_contract_and_bar_marks_forex_series() {
    let contract = Contract {
        contract_id: 14433401,
        symbol: "EUR".into(),
        security_type: Some(SecurityType::ForexPair),
        exchange: "IDEALPRO".into(),
        primary_exchange: "IDEALPRO".into(),
        currency: "USD".into(),
        ..Default::default()
    };
    let bar = |close: f64| Bar {
        date: BarTimestamp::DateTime(OffsetDateTime::from_unix_timestamp(1_797_000_000).unwrap()),
        open: close - 0.01,
        high: close + 0.01,
        low: close - 0.02,
        close,
        volume: Some(0.0),
        wap: Some(close),
        count: Some(1),
    };

    match HistoricalDataFullKeys::from_contract_and_bar(&contract, &WhatToShow::Bid, bar(1.10)) {
        HistoricalDataFullKeys::Forex(HistoricalForexDataFullKeys {
            bid_close,
            ask_close,
            ..
        }) => {
            assert_eq!(bid_close, Some(1.10));
            assert_eq!(ask_close, None, "a bid bar leaves the ask columns empty");
        }
        _ => panic!("a forex bar must land in the forex table"),
    }

    match HistoricalDataFullKeys::from_contract_and_bar(&contract, &WhatToShow::Ask, bar(1.12)) {
        HistoricalDataFullKeys::Forex(HistoricalForexDataFullKeys {
            bid_close,
            ask_close,
            ..
        }) => {
            assert_eq!(ask_close, Some(1.12));
            assert_eq!(bid_close, None, "an ask bar leaves the bid columns empty");
        }
        _ => panic!("a forex bar must land in the forex table"),
    }
}

#[test]
fn historical_data_from_contract_and_bar_maps_option_fields() {
    let bar = Bar {
        date: BarTimestamp::DateTime(OffsetDateTime::from_unix_timestamp(1_797_000_000).unwrap()),
        open: 3.50,
        high: 4.00,
        low: 3.25,
        close: 3.75,
        volume: Some(500.0),
        wap: Some(3.7),
        count: Some(12),
    };

    match HistoricalDataFullKeys::from_contract_and_bar(
        &option_contract(),
        &WhatToShow::Trades,
        bar,
    ) {
        HistoricalDataFullKeys::Options(HistoricalOptionsDataFullKeys {
            stock,
            expiry,
            strike,
            multiplier,
            option_type,
            close,
            ..
        }) => {
            assert_eq!(stock, "AAPL");
            assert_eq!(expiry, "20261218");
            assert_eq!(strike, 150.0);
            assert_eq!(multiplier, 100.0);
            assert_eq!(option_type, OptionType::Call);
            assert_eq!(close, 3.75);
        }
        _ => panic!("an OPT bar must land in the options table"),
    }
}
