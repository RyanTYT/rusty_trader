//! HTTP surface for external tools over the running app.
//!
//! Everything here is read-only. The state is a `Weak<ApplicationState>`
//! pushed in by `init_app` through `init_server`'s channel; until a state
//! arrives (and after the app is dropped) every endpoint answers
//! `500 "Trading App is currently not running!"`.
//!
//! Routes:
//!
//! - `GET /contract/price?stock=&primary_exchange=&currency=` → `{"price": f64}`
//! - `GET /contracts/stock?...` → `[{stock, primary_exchange, currency, current_price}, ..]`
//! - `GET /exchange_rate?currency=&quote=` → `{"price": f64}` (IDEALPRO pair)
//! - `GET /strategy/capital?strategy=` → `{"sgd_value": f64}`
//! - `GET /check-health` → `200 {"status":"ok"}` or a 500 failure shape
//!   (process/container liveness, not trading-engine health)
//!
//! Lifecycle: the listener binds synchronously on the caller's thread (bind
//! errors surface immediately), a dedicated OS thread (`Trading Bot Server`)
//! runs its own `current_thread` Tokio runtime for axum, and dropping
//! [`ServerHandle`] shuts the server down and joins the thread so the port is
//! released.

use crate::broker::contract_broker::ContractBroker;
use crate::broker::positions::PositionsTracker;
use crate::contract::{LocalContractTypes, get_contract_from};
use crate::database::db::DbDirect;
use crate::database::models::AssetType;
use crate::database::models_crud::current_positions::current_positions::CurrentPositionsOps;
use crate::database::tables::DbTables;
use crate::market_data::consolidator::Consolidator;
use crate::{
    database::{
        models::CurrentStockPositionsFullKeys,
        models_crud::current_positions::current_positions::CurrentPositionsFullKeys,
    },
    init_app::ApplicationState,
    market_data::traits::{
        historical_data_supplier::PriceSupplier, strategy_value::GetStrategyValue,
    },
};
use axum::{
    Json, Router,
    extract::{Query, State},
    response::IntoResponse,
};
use chrono::Utc;
use futures::StreamExt;
use ibapi::accounts::{AccountId, PositionUpdateMulti};
use ibapi::prelude::{AccountUpdate, Contract, SecurityType, Symbol};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::{Mutex, mpsc::Receiver};

/// Handle to a running axum server. Owns the worker thread + a shutdown signal.
///
/// Drop shuts the server down gracefully (best-effort) and joins the worker
/// thread so the OS releases the bound port before `Drop` returns. Callers
/// that want explicit teardown can call `.shutdown()` instead.
pub struct ServerHandle {
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    thread_handle: Option<std::thread::JoinHandle<()>>,
    /// The actual bound address (captures the OS-assigned port when binding to :0).
    local_addr: std::net::SocketAddr,
}

impl ServerHandle {
    /// The actual address the server is listening on. Useful when binding to
    /// `"0.0.0.0:0"` for tests — the OS assigns an ephemeral port reported here.
    pub fn local_addr(&self) -> std::net::SocketAddr {
        self.local_addr
    }

    /// Explicitly shut the server down and block until the worker thread exits.
    /// Idempotent; safe to call multiple times.
    pub fn shutdown(mut self) {
        self.shutdown_internal();
        if let Some(handle) = self.thread_handle.take() {
            let _ = handle.join();
        }
    }

    fn shutdown_internal(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            // Receiver drop = graceful_shutdown future completes; axum::serve returns Ok.
            let _ = tx.send(());
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.shutdown_internal();
        if let Some(handle) = self.thread_handle.take() {
            // Block so the port is actually released before we return.
            let _ = handle.join();
        }
    }
}

/// Shared axum state: a slot holding the weak handle to the running app.
///
/// `init_server`'s channel task replaces the slot on start and clears it on
/// shutdown, so the handlers always see either a live weak reference or `None`.
#[derive(Clone, Debug)]
struct AppState {
    trading_app_state: Arc<Mutex<Option<Weak<ApplicationState>>>>,
}

/// Upgrade the shared weak handle, or answer the standard "not running" 500.
///
/// Two failure modes produce the same response: the slot is empty (server
/// started but the app never arrived / was cleared), or the weak reference no
/// longer upgrades (the app was dropped).
async fn extract_application_state(
    state: AppState,
) -> Result<Arc<ApplicationState>, (StatusCode, String)> {
    let trading_app_state = state.trading_app_state.lock().await;
    if trading_app_state.is_none() {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "Trading App is currently not running!".to_string(),
        ));
    }

    let application_state_ref = trading_app_state.as_ref().unwrap();
    let application_state_opt = application_state_ref.upgrade();
    if application_state_opt.is_none() {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "Trading App is currently not running!".to_string(),
        ));
    }

    let general_application_state = application_state_opt.unwrap();
    Ok(general_application_state)
    // match general_application_state.as_ref() {
    //     ApplicationState::IbkrState(application_state) => Ok(application_state.clone()),
    // }
}

/// Query parameters identifying a stock contract.
#[derive(Serialize, Deserialize, Debug, Clone)]
struct ContractDetails {
    stock: String,
    primary_exchange: String,
    currency: String,
}

/// `GET /contract/price` — last price for one stock.
///
/// # Errors
///
/// - state missing/dead → 500 `"Trading App is currently not running!"`;
/// - price lookup failure → 500 with the consolidator's error text.
async fn get_current_price(
    State(state): State<AppState>,
    Query(payload): Query<ContractDetails>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let consolidator = {
        let general_application_state = extract_application_state(state).await?;
        match general_application_state.as_ref() {
            ApplicationState::IbkrState(application_state) => {
                application_state.consolidator.clone()
            }
        }
    };

    consolidator
        .get_current_price(
            get_contract_from(&LocalContractTypes::CurrentPosFk(
                CurrentPositionsFullKeys::Stock(CurrentStockPositionsFullKeys {
                    stock: payload.stock,
                    primary_exchange: payload.primary_exchange,
                    currency: payload.currency,
                    strategy: "".to_string(),
                    quantity: -1.0,
                    avg_price: -1.0,
                    last_updated: Utc::now(),
                }),
            )),
            false,
            &[],
        )
        .await
        .map_or_else(
            |e| Err((StatusCode::INTERNAL_SERVER_ERROR, e)),
            |v| Ok(Json(serde_json::json!({"price": v}))),
        )
}

/// One resolved stock contract with its latest price.
#[derive(Serialize, Deserialize, Debug, Clone)]
struct ContractWithDetails {
    stock: String,
    primary_exchange: String,
    currency: String,
    current_price: f64,
}

/// `GET /contracts/stock` — resolve a stock symbol to its listed contracts.
///
/// Builds a stock contract from the query (exchange/currency optional), asks
/// IBKR for details under a 1-second timeout, then prices every returned
/// contract. An empty details list is a valid `200 []`.
///
/// # Errors
///
/// - state missing/dead → standard 500;
/// - IBKR details timeout/failure → 500 `"Failed to fetch contract details from IBKR: .."`;
/// - any resolved contract cannot be priced → 500
///   `"Could not get current price for one or more contracts"`.
async fn get_possible_stock_contracts(
    State(state): State<AppState>,
    Query(payload): Query<ContractDetails>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let contract = {
        let contract_builder = Contract::stock(payload.stock);
        let contract_w_prim = if payload.primary_exchange != "" {
            contract_builder.primary(payload.primary_exchange)
        } else {
            contract_builder
        };
        let full_contract = if payload.currency != "" {
            contract_w_prim.in_currency(payload.currency)
        } else {
            contract_w_prim
        };
        full_contract.build()
    };
    let cloned_contract = contract.clone();

    let (client, consolidator) = {
        let general_application_state = extract_application_state(state).await?;
        match general_application_state.as_ref() {
            ApplicationState::IbkrState(application_state) => (
                application_state.consolidator.broker.clone(),
                application_state.consolidator.clone(),
            ),
        }
    };
    let contracts = match client.contract_details(&cloned_contract).fetch().await {
        Ok(validated_contracts) => {
            if validated_contracts.len() == 0 {
                Vec::new()
            } else {
                validated_contracts
            }
        }
        Err(e) => {
            tracing::error!(
                message=%format!(
                    "Error occurred requesting contract details for {}: {}",
                    &contract.symbol,
                    e
                )
            );
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to fetch contract details from IBKR: {e:?}"),
            ));
        }
    };

    let mut possible_contracts = Vec::with_capacity(contracts.len());
    for contract in contracts.iter() {
        let current_price = consolidator
            .get_current_price(contract.contract.clone(), false, &[])
            .await;
        match current_price {
            Err(e) => {
                tracing::error!("Error trying to fetch current price in server.rs: {e:?}");
                possible_contracts.push(None);
            }
            Ok(price) => possible_contracts.push(Some(ContractWithDetails {
                stock: contract.contract.symbol.to_string(),
                primary_exchange: contract.contract.primary_exchange.to_string(),
                currency: contract.contract.currency.to_string(),
                current_price: price,
            })),
        }
    }
    if possible_contracts.iter().all(|v| v.is_some()) {
        Ok((
            StatusCode::OK,
            Json(serde_json::json!(
                possible_contracts
                    .iter()
                    .map(|v| v.clone().unwrap())
                    .collect::<Vec<ContractWithDetails>>()
            )),
        ))
    } else {
        Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not get current price for one or more contracts".to_string(),
        ))
    }
}

/// Response body for `/exchange_rate`: rate of `quote` in `currency`.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct CurrencyVal {
    price: f64,
}

/// Query parameters for `/exchange_rate`.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Currencies {
    currency: String,
    quote: String,
}

/// `GET /exchange_rate` — IDEALPRO rate for `quote/currency`.
///
/// # Errors
///
/// - state missing/dead → standard 500;
/// - price failure → 500 `"Failed to fetch exchange rate: .."`.
async fn get_exchange_rate(
    State(state): State<AppState>,
    Query(payload): Query<Currencies>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let consolidator = {
        let general_application_state = extract_application_state(state).await?;
        match general_application_state.as_ref() {
            ApplicationState::IbkrState(application_state) => {
                application_state.consolidator.clone()
            }
        }
    };
    let quote = payload.quote;
    let currency = payload.currency;
    match consolidator.get_current_price(
        Contract {
            symbol: Symbol::new(quote),
            security_type: Some(ibapi::prelude::SecurityType::ForexPair),
            exchange: "IDEALPRO".into(),
            currency: ibapi::prelude::Currency(currency),
            ..Default::default()
        },
        false,
        &[],
    )
    .await
    {
        Ok(price) => Ok(Json(serde_json::json!(CurrencyVal { price }))),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to fetch exchange rate: {e:?}"),
        )),
    }
    // consolidator
}

/// Response body for `/strategy/capital`: the strategy's SGD value.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct StrategyValue {
    sgd_value: f64,
}

/// Query parameter for `/strategy/capital`.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct StrategyQuery {
    strategy: String,
}

/// `GET /strategy/capital` — total SGD value of one strategy's positions.
///
/// # Errors
///
/// - state missing/dead → standard 500;
/// - valuation failure → 500 with the consolidator's error text.
async fn get_strategy_value(
    State(state): State<AppState>,
    Query(payload): Query<StrategyQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let consolidator = {
        let general_application_state = extract_application_state(state).await?;
        match general_application_state.as_ref() {
            ApplicationState::IbkrState(application_state) => {
                application_state.consolidator.clone()
            }
        }
    };
    consolidator
        .get_strategy_sgd_value(&payload.strategy)
        .await
        .map_or_else(
            |e| Err((StatusCode::INTERNAL_SERVER_ERROR, e)),
            |v| Ok(Json(serde_json::json!(StrategyValue { sgd_value: v }))),
        )
}

/// One `/account` snapshot for the Telegram bot.
///
/// Two views that are computed independently and compared, never derived from
/// each other:
///
/// - `broker` — what IBKR reports right now, read through the same
///   [`PositionsTracker`](crate::broker::positions::PositionsTracker) the syncer
///   uses (`get_account_updates`, `get_positions_multi`). A failure here nulls
///   the block and fills `broker_error`; the strategy view still answers.
/// - `strategies` — our books: hub cash rows and memoised per-strategy SGD
///   equity (`GetStrategyValue`), the numbers the allocator trades against.
///
/// `reconcile` compares the two position books row by row (symbol + currency,
/// quantity within [`QTY_EPS`]) and flags each row `ok`, `mismatch`,
/// `broker_only` or `book_only`, with Σ|Δ| in SGD as the summary number.
#[derive(Serialize)]
struct AccountSnapshot {
    broker: Option<BrokerSnapshot>,
    broker_error: Option<String>,
    strategies: Vec<StrategyEquity>,
    hub_sgd: f64,
    total_sgd: f64,
    reconcile: Reconciliation,
    open_orders: i64,
    /// Newest `last_updated` among the rows the book half of the snapshot was
    /// read from. The sync only runs at boot, so the age is part of the answer.
    book_updated_at: Option<String>,
    updated_at: String,
}

#[derive(Serialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
enum RowStatus {
    Ok,
    Mismatch,
    BrokerOnly,
    BookOnly,
}

#[derive(Serialize)]
struct PositionRow {
    symbol: String,
    asset: String,
    currency: String,
    broker_qty: f64,
    book_qty: f64,
    delta: f64,
    /// IBKR's own average cost, raw (never our valuation).
    avg_cost: Option<f64>,
    /// Our valuation of the broker quantity (same rules as `BrokerPosition.sgd`).
    price: Option<f64>,
    sgd: Option<f64>,
    status: RowStatus,
}

#[derive(Serialize)]
struct Reconciliation {
    rows: Vec<PositionRow>,
    mismatches: usize,
    broker_only: usize,
    book_only: usize,
    /// Σ|Δ| in SGD where a valuation exists — the one number that says how far
    /// apart the two books are.
    abs_delta_sgd: f64,
    /// Cash as our books see it (`CASH:<CCY>` rows of the hub), for comparison
    /// with the broker's `cash` list.
    book_cash: Vec<CashRow>,
}

/// Quantities are floats from two different parsers; anything below this is
/// the same position.
const QTY_EPS: f64 = 1e-6;

struct BookRow {
    symbol: String,
    currency: String,
    quantity: f64,
}

fn reconcile(
    broker: Option<&BrokerSnapshot>,
    book: &[BookRow],
    book_cash: Vec<CashRow>,
) -> Reconciliation {
    use std::collections::BTreeMap;

    let mut rows: BTreeMap<(String, String), PositionRow> = BTreeMap::new();
    for position in broker.map(|b| b.positions.as_slice()).unwrap_or_default() {
        rows.insert(
            (position.symbol.to_uppercase(), position.currency.to_uppercase()),
            PositionRow {
                symbol: position.symbol.clone(),
                asset: position.asset.clone(),
                currency: position.currency.clone(),
                broker_qty: position.quantity,
                book_qty: 0.0,
                delta: -position.quantity,
                avg_cost: Some(position.avg_cost),
                price: position
                    .sgd
                    .filter(|_| position.quantity.abs() > QTY_EPS)
                    .map(|sgd| (sgd / position.quantity).abs()),
                sgd: position.sgd,
                status: RowStatus::BrokerOnly,
            },
        );
    }
    for row in book {
        if row.symbol.starts_with("CASH:") {
            continue;
        }
        let key = (row.symbol.to_uppercase(), row.currency.to_uppercase());
        let entry = rows.entry(key).or_insert_with(|| PositionRow {
            symbol: row.symbol.clone(),
            asset: "?".to_string(),
            currency: row.currency.clone(),
            broker_qty: 0.0,
            book_qty: 0.0,
            delta: 0.0,
            avg_cost: None,
            price: None,
            sgd: None,
            status: RowStatus::BookOnly,
        });
        entry.book_qty += row.quantity;
    }

    let mut rows: Vec<PositionRow> = rows
        .into_values()
        .map(|mut row| {
            row.delta = row.broker_qty - row.book_qty;
            row.status = match (row.broker_qty.abs() > QTY_EPS, row.book_qty.abs() > QTY_EPS) {
                (true, true) if row.delta.abs() <= QTY_EPS => RowStatus::Ok,
                (true, true) => RowStatus::Mismatch,
                (true, false) => RowStatus::BrokerOnly,
                (false, true) => RowStatus::BookOnly,
                (false, false) => RowStatus::Ok,
            };
            row
        })
        .collect();

    let mut mismatches = 0;
    let mut broker_only = 0;
    let mut book_only = 0;
    let mut abs_delta_sgd = 0.0;
    for row in &rows {
        match row.status {
            RowStatus::Mismatch => {
                mismatches += 1;
                if let Some(price) = row.price {
                    abs_delta_sgd += (row.delta * price).abs();
                }
            }
            RowStatus::BrokerOnly => broker_only += 1,
            RowStatus::BookOnly => book_only += 1,
            RowStatus::Ok => {}
        }
    }

    rows.sort_by(|a, b| {
        b.sgd
            .unwrap_or(f64::MIN)
            .total_cmp(&a.sgd.unwrap_or(f64::MIN))
            .then_with(|| a.symbol.cmp(&b.symbol))
    });

    let mut book_cash = book_cash;
    book_cash.sort_by(|a, b| a.currency.cmp(&b.currency));

    Reconciliation {
        rows,
        mismatches,
        broker_only,
        book_only,
        abs_delta_sgd,
        book_cash,
    }
}

#[derive(Serialize)]
struct BrokerSnapshot {
    account: String,
    net_liquidation: Option<f64>,
    total_cash: Option<f64>,
    /// The account's base currency (SGD for this deployment).
    base_currency: String,
    /// Cash held *in* the base currency. The broker reports summaries (and
    /// occasionally the base balance itself) under the `BASE` pseudo-currency,
    /// which is a converted total, not a balance; this is the real one.
    base_cash: Option<f64>,
    /// True when no per-currency row for `base_currency` arrived and
    /// `base_cash` was backed out of `total_cash` instead.
    base_cash_derived: bool,
    cash: Vec<CashRow>,
    positions: Vec<BrokerPosition>,
    fetched_at: String,
}

#[derive(Serialize)]
struct BrokerPosition {
    symbol: String,
    asset: String,
    currency: String,
    quantity: f64,
    avg_cost: f64,
    /// Our valuation (quantity × memoised price × FX); `None` when the price is
    /// unavailable. Never presented as IBKR's own market value.
    sgd: Option<f64>,
}

#[derive(Serialize)]
struct CashRow {
    currency: String,
    quantity: f64,
    /// `quantity × rate(CCY→SGD)` at the same contract the FX syncer prices
    /// `CASH:*` rows with. `None` when IBKR has no direct pair.
    sgd: Option<f64>,
}

/// The account's base currency. Summaries arrive under `BASE`; balances arrive
/// per currency.
const BASE_CURRENCY: &str = "SGD";

#[derive(Serialize)]
struct StrategyEquity {
    name: String,
    sgd: Option<f64>,
    /// The strategy's book rows, stocks and options, unvalued. Cash legs
    /// (`CASH:<CCY>`) arrive through the stock table.
    positions: Vec<Holding>,
}

/// One book row of one strategy. Options carry their identity so the reader can
/// tell `AAPL 250C` from the underlying; stock and cash rows leave those unset.
#[derive(Debug, Clone, Serialize)]
struct Holding {
    stock: String,
    currency: String,
    quantity: f64,
    avg_price: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    expiry: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    strike: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    option_type: Option<String>,
}

/// Collapses per-strategy stock rows into the merged book the reconciliation
/// compares (one row per symbol + currency).
fn merge_book(rows: &[CurrentPositionsFullKeys]) -> Vec<BookRow> {
    let mut merged: std::collections::BTreeMap<(String, String), f64> =
        std::collections::BTreeMap::new();
    for row in rows {
        if let CurrentPositionsFullKeys::Stock(v) = row {
            *merged
                .entry((v.stock.clone(), v.currency.clone()))
                .or_default() += v.quantity;
        }
    }
    merged
        .into_iter()
        .map(|((symbol, currency), quantity)| BookRow {
            symbol,
            currency,
            quantity,
        })
        .collect()
}

/// Groups the two tables' rows by strategy.
fn holdings_by_strategy(
    stock: &[CurrentPositionsFullKeys],
    options: &[CurrentPositionsFullKeys],
) -> std::collections::HashMap<String, Vec<Holding>> {
    let mut out: std::collections::HashMap<String, Vec<Holding>> =
        std::collections::HashMap::new();
    for row in stock {
        if let CurrentPositionsFullKeys::Stock(v) = row {
            out.entry(v.strategy.clone()).or_default().push(Holding {
                stock: v.stock.clone(),
                currency: v.currency.clone(),
                quantity: v.quantity,
                avg_price: v.avg_price,
                expiry: None,
                strike: None,
                option_type: None,
            });
        }
    }
    for row in options {
        if let CurrentPositionsFullKeys::Options(v) = row {
            out.entry(v.strategy.clone()).or_default().push(Holding {
                stock: v.stock.clone(),
                currency: v.currency.clone(),
                quantity: v.quantity,
                avg_price: v.avg_price,
                expiry: Some(v.expiry.clone()),
                strike: Some(v.strike),
                option_type: Some(
                    match v.option_type {
                        crate::database::models::OptionType::Call => "C",
                        crate::database::models::OptionType::Put => "P",
                    }
                    .to_string(),
                ),
            });
        }
    }
    out
}

/// Prices one unit of `currency` in SGD.
///
/// This is deliberately the same contract the FX syncer uses to value
/// `CASH:*` rows, so the broker's cash list and the book cannot disagree about
/// what a currency is worth.
async fn rate_to_sgd(consolidator: &Arc<Consolidator>, currency: &str) -> Option<f64> {
    if currency.eq_ignore_ascii_case(BASE_CURRENCY) {
        return Some(1.0);
    }
    consolidator
        .get_current_price(
            Contract {
                symbol: currency.into(),
                security_type: Some(SecurityType::ForexPair),
                exchange: "IDEALPRO".into(),
                currency: BASE_CURRENCY.into(),
                ..Default::default()
            },
            false,
            &[],
        )
        .await
        .ok()
}

/// The book's cash rows, before valuation.
fn cash_rows_from_book(book: &[BookRow]) -> Vec<CashRow> {
    book.iter()
        .filter_map(|row| {
            row.symbol
                .strip_prefix("CASH:")
                .map(|currency| CashRow {
                    currency: currency.to_string(),
                    quantity: row.quantity,
                    sgd: None,
                })
        })
        .collect()
}

/// Fills `sgd` on cash rows using the same FX contract as the broker snapshot.
async fn value_cash(consolidator: &Arc<Consolidator>, rows: &mut [CashRow]) {
    for row in rows {
        row.sgd = rate_to_sgd(consolidator, &row.currency)
            .await
            .map(|rate| row.quantity * rate);
    }
}

/// Reads the broker's own view: ledger values plus the working-position book.
///
/// Both subscriptions are bounded — a hard timeout and an item cap — because a
/// gateway can accept the request and then stall.
async fn broker_snapshot(
    consolidator: &Arc<Consolidator>,
    client: &Arc<ibapi::Client>,
    account: &str,
) -> Result<BrokerSnapshot, String> {
    const MAX_ITEMS: usize = 400;
    let account_id = AccountId(account.to_string());

    let mut net_liquidation = None;
    let mut total_cash = None;
    let mut cash = Vec::new();
    let values = async {
        let mut stream = client.get_account_updates(&account_id).await;
        let mut seen = 0usize;
        while let Some(update) = stream.next().await {
            seen += 1;
            if seen > MAX_ITEMS {
                break;
            }
            match update {
                Ok(AccountUpdate::AccountValue(value)) => {
                    // 10.4x+ tags ledger values as `$LEDGER-…`; older gateways do not.
                    let key = value.key.strip_prefix("$LEDGER-").unwrap_or(&value.key);
                    // `BASE` is the account's summary pseudo-currency: its
                    // `CashBalance` is the total converted into the base
                    // currency, not a balance in it. Mapping it to SGD would
                    // invent a balance the account does not hold.
                    if value.currency == "BASE" {
                        continue;
                    }
                    match key {
                        "NetLiquidation" => net_liquidation = value.value.parse().ok(),
                        "TotalCashValue" => total_cash = value.value.parse().ok(),
                        "CashBalance" => {
                            if let Ok(quantity) = value.value.parse::<f64>() {
                                cash.push(CashRow {
                                    currency: value.currency.clone(),
                                    quantity,
                                    sgd: None,
                                });
                            }
                        }
                        _ => {}
                    }
                }
                Ok(AccountUpdate::End) => break,
                Ok(_) => {}
                Err(error) => return Err(format!("account updates: {error}")),
            }
        }
        Ok::<(), String>(())
    };
    tokio::time::timeout(Duration::from_secs(5), values)
        .await
        .map_err(|_| "account updates: timed out".to_string())??;

    for row in &mut cash {
        row.sgd = rate_to_sgd(consolidator, &row.currency)
            .await
            .map(|rate| row.quantity * rate);
    }

    // The broker does not always send a `CashBalance` row for the base
    // currency; when it does not, back it out of the totals (`total` is in
    // base currency, so only the other balances need converting). If a rate is
    // missing the number stays unknown rather than wrong.
    let base_cash = match cash
        .iter()
        .find(|row| row.currency.eq_ignore_ascii_case(BASE_CURRENCY))
    {
        Some(row) => Some(row.quantity),
        None => total_cash.and_then(|total| {
            let others: Option<f64> = cash
                .iter()
                .filter(|row| !row.currency.eq_ignore_ascii_case(BASE_CURRENCY))
                .map(|row| row.sgd)
                .sum();
            others.map(|others| total - others)
        }),
    };
    let base_cash_derived = !cash
        .iter()
        .any(|row| row.currency.eq_ignore_ascii_case(BASE_CURRENCY));

    let mut positions = Vec::new();
    let book = async {
        let mut stream = client
            .get_positions_multi(Some(&account_id), None)
            .await;
        let mut seen = 0usize;
        while let Some(item) = stream.next().await {
            seen += 1;
            if seen > MAX_ITEMS {
                break;
            }
            match item {
                Ok(PositionUpdateMulti::Position(position)) => {
                    let contract = consolidator
                        .get_validated_contract(&position.contract)
                        .await
                        .unwrap_or(position.contract);
                    let sgd = consolidator
                        .sgd_value_of(&contract, position.position)
                        .await
                        .ok();
                    positions.push(BrokerPosition {
                        symbol: contract.symbol.to_string(),
                        asset: format!("{:?}", AssetType::from_str(&contract.security_type))
                            .to_lowercase(),
                        currency: contract.currency.to_string(),
                        quantity: position.position,
                        avg_cost: position.average_cost,
                        sgd,
                    });
                }
                Ok(PositionUpdateMulti::End) => break,
                Err(error) => return Err(format!("positions: {error}")),
            }
        }
        Ok::<(), String>(())
    };
    tokio::time::timeout(Duration::from_secs(5), book)
        .await
        .map_err(|_| "positions: timed out".to_string())??;

    positions.sort_by(|a, b| {
        b.sgd
            .unwrap_or(f64::MIN)
            .total_cmp(&a.sgd.unwrap_or(f64::MIN))
    });
    cash.sort_by(|a, b| a.currency.cmp(&b.currency));

    Ok(BrokerSnapshot {
        account: account.to_string(),
        net_liquidation,
        total_cash,
        base_currency: BASE_CURRENCY.to_string(),
        base_cash,
        base_cash_derived,
        cash,
        positions,
        fetched_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    })
}

async fn get_account(
    State(state): State<AppState>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let (consolidator, pool, client, account) = {
        let general_application_state = extract_application_state(state).await?;
        match general_application_state.as_ref() {
            ApplicationState::IbkrState(application_state) => (
                application_state.consolidator.clone(),
                application_state.pool.clone(),
                application_state.client.clone(),
                application_state.account.clone(),
            ),
        }
    };
    let internal = |e: sqlx::Error| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string());

    let roster: Vec<String> = sqlx::query_scalar(
        "SELECT strategy FROM trading.strategy
          WHERE strategy <> '__unallocated__' ORDER BY strategy",
    )
    .fetch_all(&pool)
    .await
    .map_err(internal)?;

    // One CRUD read per table: the rows already carry the strategy they belong
    // to, so the merged book and the per-strategy breakdown come from the same
    // data. Options never enter `book` (merged on symbol + currency, an option
    // would collide with its underlying); they only feed the breakdown.
    let mut db = DbDirect::connect(&pool);
    let stock = db
        .current_positions(&AssetType::Stock)
        .get_all_pos_grouped_by_strat()
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let options = db
        .current_positions(&AssetType::Option)
        .get_all_pos_grouped_by_strat()
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let book = merge_book(&stock);
    let mut holdings = holdings_by_strategy(&stock, &options);

    let hub_sgd = consolidator
        .get_strategy_sgd_value("__unallocated__")
        .await
        .unwrap_or(0.0);
    let mut total_sgd = hub_sgd;
    let mut strategies = Vec::with_capacity(roster.len());
    for name in roster {
        match consolidator.get_strategy_sgd_value(&name).await {
            Ok(sgd) => {
                total_sgd += sgd;
                let positions = holdings.remove(&name).unwrap_or_default();
                strategies.push(StrategyEquity {
                    name,
                    sgd: Some(sgd),
                    positions,
                });
            }
            Err(error) => {
                tracing::warn!(%name, %error, "account: strategy valuation failed");
                let positions = holdings.remove(&name).unwrap_or_default();
                strategies.push(StrategyEquity {
                    name,
                    sgd: None,
                    positions,
                });
            }
        }
    }

    let (broker, broker_error) = match broker_snapshot(&consolidator, &client, &account).await {
        Ok(snapshot) => (Some(snapshot), None),
        Err(error) => {
            tracing::warn!(%error, "account: broker snapshot failed");
            (None, Some(error))
        }
    };

    // Our side of the reconciliation: the hub's rows carry the cash (`CASH:<CCY>`)
    // and every strategy's open quantities, so one grouped read is the whole book.
    let mut book_cash = cash_rows_from_book(&book);
    value_cash(&consolidator, &mut book_cash).await;
    let reconcile = reconcile(broker.as_ref(), &book, book_cash);

    let book_updated_at: Option<chrono::DateTime<Utc>> = sqlx::query_scalar(
        "SELECT max(last_updated) FROM trading.current_stock_positions",
    )
    .fetch_one(&pool)
    .await
    .ok()
    .flatten();

    let open_orders: i64 = sqlx::query_scalar("SELECT count(*) FROM trading.open_stock_orders")
        .fetch_one(&pool)
        .await
        .unwrap_or(0);

    Ok(Json(AccountSnapshot {
        broker,
        broker_error,
        strategies,
        hub_sgd,
        total_sgd,
        reconcile,
        open_orders,
        book_updated_at: book_updated_at
            .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
        updated_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    }))
}

/// `GET /check-health` — process/container liveness, not trading-engine health.
///
/// This endpoint exists so an external supervisor (systemd, Docker, a load
/// balancer) can tell whether the app thread is still alive and the container
/// has not crashed. It is intentionally *not* a liveness check of the trading
/// engine: strategies, the DB, order routing and the market-data pipeline are
/// not exercised, so a hung or wedged engine can still answer `ok`.
///
/// It is consistent with the app-state slot, and uses the IBKR connection only
/// as a secondary signal:
///
/// - app state never set (server up, app not started yet) → `200 {"status":"ok"}`;
/// - slot set but the weak reference no longer upgrades → `500` with
///   `"Trading app is currently not running BUT app_state still has Strong Reference to it"`;
/// - app alive but the IBKR client is disconnected → `500 {"status":"not connected to IBKR"}` (JSON body, unlike the other 500s).
async fn check_health(
    State(state): State<AppState>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let trading_app_state = state.trading_app_state.lock().await;
    if trading_app_state.is_none() {
        return Ok((
            StatusCode::OK,
            axum::Json(serde_json::json!({ "status": "ok" })),
        ));
    }

    let application_state_ref = trading_app_state.as_ref().unwrap();
    let application_state_opt = application_state_ref.upgrade();
    if application_state_opt.is_none() {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "Trading app is currently not running BUT app_state still has Strong Reference to it"
                .to_string(),
        ));
    }

    let trading_app_state = application_state_opt.unwrap();
    match trading_app_state.as_ref() {
        ApplicationState::IbkrState(application_state) => {
            if application_state.consolidator.broker.is_connected() {
                Ok((
                    StatusCode::OK,
                    axum::Json(serde_json::json!({ "status": "ok" })),
                ))
            } else {
                Ok((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    axum::Json(serde_json::json!({ "status": "not connected to IBKR" })),
                ))
            }
        }
    }
}

// ============================ 1. init_server — boots on port 8000 ============================
/// Boot the axum HTTP server.
///
/// `addr` is the bind address, e.g. `"0.0.0.0:8000"` for production or
/// `"0.0.0.0:0"` for tests (OS-assigned ephemeral port — read the actual port
/// back via `handle.local_addr()`).
///
/// The bind happens synchronously on the caller's thread BEFORE the worker
/// thread is spawned, so a bind failure surfaces as an `io::Error` here
/// (rather than panicking inside a detached thread, which was the old behavior
/// that cascaded into `Address already in use` across parallel tests).
///
/// Returns a `ServerHandle` that gracefully shuts the server down on drop,
/// guaranteeing the port is released before the handle is destroyed.
pub fn init_server(
    addr: &str,
    mut app_state_rcx: Receiver<Option<Weak<ApplicationState>>>,
) -> Result<ServerHandle, std::io::Error> {
    // Bind synchronously on the caller's thread so bind errors surface here.
    let std_listener = std::net::TcpListener::bind(addr)?;
    // Capture the actual bound address (incl. OS-assigned port when addr=:0)
    // before the listener is moved into the worker thread.
    let local_addr = std_listener.local_addr()?;
    // Set non-blocking so tokio can poll it inside the worker runtime.
    std_listener.set_nonblocking(true)?;

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    let thread_handle = std::thread::Builder::new()
        .name("Trading Bot Server".to_string())
        .spawn(move || {
            // The farthest core from main: the HTTP surface must not compete
            // with the order-update stream.
            crate::helpers::cpu_affinity::pin_current(crate::helpers::cpu_affinity::Role::Http);
            let axum_runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build() // propagates as a panic in the worker thread if it fails
                .unwrap();

            axum_runtime.block_on(async move {
                // Convert the already-bound std listener into a tokio listener
                // inside this runtime.
                let listener = tokio::net::TcpListener::from_std(std_listener)
                    .expect("from_std on a bound non-blocking listener cannot fail");
                tracing::info!("[Axum Thread] Server listening on http://{}", local_addr);

                let app_state = AppState {
                    trading_app_state: Arc::new(Mutex::new(None)),
                };
                let cloned_app_state = app_state.clone();
                tokio::spawn(async move {
                    while let Some(application_state_opt) = app_state_rcx.recv().await {
                        let mut trading_app_state = cloned_app_state.trading_app_state.lock().await;
                        match application_state_opt {
                            Some(application_state) => trading_app_state.replace(application_state),
                            None => trading_app_state.take(),
                        };
                    }
                });

                let app = Router::new()
                    .route(
                        "/contracts/stock",
                        axum::routing::get(get_possible_stock_contracts),
                    )
                    .route("/strategy/capital", axum::routing::get(get_strategy_value))
                    .route("/exchange_rate", axum::routing::get(get_exchange_rate))
                    .route("/contract/price", axum::routing::get(get_current_price))
                    .route("/account", axum::routing::get(get_account))
                    .route("/check-health", axum::routing::get(check_health))
                    .with_state(app_state);

                // Graceful shutdown: when `shutdown_tx` is dropped (or sent),
                // `shutdown_rx` resolves and axum::serve returns Ok(()).
                axum::serve(listener, app)
                    .with_graceful_shutdown(async move {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .ok(); // don't panic on graceful shutdown / runtime errors
            });
        })?;

    Ok(ServerHandle {
        shutdown_tx: Some(shutdown_tx),
        thread_handle: Some(thread_handle),
        local_addr,
    })
}

#[cfg(test)]
mod reconcile_tests {
    use super::*;

    fn broker(positions: Vec<BrokerPosition>) -> BrokerSnapshot {
        BrokerSnapshot {
            account: "TEST".into(),
            net_liquidation: Some(1000.0),
            total_cash: Some(500.0),
            base_currency: BASE_CURRENCY.to_string(),
            base_cash: Some(500.0),
            base_cash_derived: false,
            cash: Vec::new(),
            positions,
            fetched_at: "now".into(),
        }
    }

    fn position(symbol: &str, currency: &str, quantity: f64, sgd: Option<f64>) -> BrokerPosition {
        BrokerPosition {
            symbol: symbol.into(),
            asset: "stock".into(),
            currency: currency.into(),
            quantity,
            avg_cost: 100.0,
            sgd,
        }
    }

    fn book_row(symbol: &str, currency: &str, quantity: f64) -> BookRow {
        BookRow {
            symbol: symbol.into(),
            currency: currency.into(),
            quantity,
        }
    }

    #[test]
    fn matching_rows_are_ok() {
        let b = broker(vec![position("AAPL", "USD", 10.0, Some(1300.0))]);
        let book = vec![book_row("AAPL", "USD", 10.0)];
        let r = reconcile(Some(&b), &book, Vec::new());
        assert_eq!(r.rows.len(), 1);
        assert_eq!(r.rows[0].status, RowStatus::Ok);
        assert_eq!(r.mismatches, 0);
        assert_eq!(r.abs_delta_sgd, 0.0);
    }

    #[test]
    fn quantity_difference_is_a_mismatch_with_sgd_delta() {
        let b = broker(vec![position("AAPL", "USD", 10.0, Some(1300.0))]);
        let book = vec![book_row("AAPL", "USD", 7.0)];
        let r = reconcile(Some(&b), &book, Vec::new());
        assert_eq!(r.rows[0].status, RowStatus::Mismatch);
        assert_eq!(r.rows[0].delta, 3.0);
        assert_eq!(r.mismatches, 1);
        // price = 1300 / 10 = 130 per share; 3 shares × 130 = 390
        assert!((r.abs_delta_sgd - 390.0).abs() < 1e-6);
    }

    #[test]
    fn one_sided_rows_are_flagged() {
        let b = broker(vec![position("MSFT", "USD", 5.0, Some(200.0))]);
        let book = vec![book_row("TSLA", "USD", 2.0)];
        let r = reconcile(Some(&b), &book, Vec::new());
        assert_eq!(r.broker_only, 1);
        assert_eq!(r.book_only, 1);
        assert_eq!(r.mismatches, 0);
    }

    #[test]
    fn currency_is_part_of_the_key() {
        let b = broker(vec![position("AAPL", "USD", 1.0, Some(1.0))]);
        let book = vec![book_row("AAPL", "SGD", 1.0)];
        let r = reconcile(Some(&b), &book, Vec::new());
        assert_eq!(r.broker_only, 1);
        assert_eq!(r.book_only, 1);
    }

    #[test]
    fn cash_rows_are_split_from_positions() {
        let b = broker(vec![position("AAPL", "USD", 1.0, Some(1.0))]);
        let book = vec![book_row("CASH:SGD", "SGD", 250.0), book_row("AAPL", "USD", 1.0)];
        let r = reconcile(Some(&b), &book, cash_rows_from_book(&book));
        assert_eq!(r.rows.len(), 1);
        assert_eq!(r.book_cash.len(), 1);
        assert_eq!(r.book_cash[0].currency, "SGD");
        assert_eq!(r.book_cash[0].quantity, 250.0);
    }
}
