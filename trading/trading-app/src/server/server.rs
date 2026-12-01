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
//! errors surface immediately), the worker thread owns its own multi-thread
//! runtime, and dropping [`ServerHandle`] shuts the server down and joins the
//! thread so the port is released.

use crate::contract::{LocalContractTypes, get_contract_from};
use crate::{
    database::{
        models::CurrentStockPositionsFullKeys,
        models_crud::current_positions::current_positions::CurrentPositionsFullKeys,
    },
    helpers::sync_timeout::timeout,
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
use ibapi::prelude::{Contract, Symbol};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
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
    let contracts = match timeout(Duration::from_secs(1), move || {
        client.contract_details(&cloned_contract)
    }) {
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

    let possible_contracts = contracts
        .iter()
        .map(|contract| {
            let current_price =
                consolidator.get_current_price(contract.contract.clone(), false, &[]);
            if let Err(e) = current_price {
                tracing::error!("Error trying to fetch current price in server.rs: {e:?}");
                return None;
            }
            Some(ContractWithDetails {
                stock: contract.contract.symbol.to_string(),
                primary_exchange: contract.contract.primary_exchange.to_string(),
                currency: contract.contract.currency.to_string(),
                current_price: current_price.unwrap(),
            })
        })
        .collect::<Vec<Option<ContractWithDetails>>>();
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
            security_type: ibapi::prelude::SecurityType::ForexPair,
            exchange: "IDEALPRO".into(),
            currency: ibapi::prelude::Currency(currency),
            ..Default::default()
        },
        false,
        &[],
    ) {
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
        .map_or_else(
            |e| Err((StatusCode::INTERNAL_SERVER_ERROR, e)),
            |v| Ok(Json(serde_json::json!(StrategyValue { sgd_value: v }))),
        )
    // .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))
    // let current_stock_positions_crud =
    //     get_specific_current_stock_positions_crud(state.pool.clone());
    // let positions = current_stock_positions_crud
    //     .get_pos_by_strat(&payload.strategy)
    //     .await
    //     .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    // let consolidator = extract_application_state(state).await?.consolidator;
    //
    // let sgd_value = 0.0;
    // exchange_rates = HashMap::new();
    // for position in positions {
    //     let contract = get_contract_from_local_symbol(
    //         &position.stock,
    //         &position.primary_exchange,
    //         &position.currency,
    //     );
    //     if contract.security_type == SecurityType::ForexPair {
    //         let hash_contract = HashContract { contract };
    //         if !exchange_rates.contains_key(&hash_contract) {
    //             exchange_rates.insert(
    //                 hash_contract.clone(),
    //                 consolidator.get_current_price(&contract, &false, &[]),
    //             );
    //         }
    //         sgd_value += exchange_rates.get(&hash_contract).unwrap() * position.quantity;
    //         continue;
    //     }
    //
    //     if position.currency != "SGD" {
    //         let fx_contract =
    //             get_contract_from_local_symbol(&format!("FX:{}/SGD", position.currency), "", "SGD");
    //         let hash_contract = HashContract { contract };
    //         if !exchange_rates.contains_key(&hash_contract) {
    //             exchange_rates.insert(
    //                 hash_contract.clone(),
    //                 consolidator.get_current_price(&contract, &false, &[]),
    //             );
    //         }
    //
    //         // Market Value
    //         let mkt_value =
    //             consolidator.get_current_price(&contract, &false, &[]) * position.quantity;
    //
    //         sgd_value += exchange_rates.get(&hash_contract).unwrap() * mkt_value;
    //     }
    // }
    //
    // Ok(ValueAndData {
    //     sgd_value,
    //     exchange_rates: exchange_rates
    //         .iter()
    //         .map(|(k, v)| ExchangeRate { quote: k, price: v })
    //         .collect::<Vec<ExchangeRate>>(),
    // });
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
/// Returns a [`ServerHandle`](crate::server::server) that gracefully shuts the server down on drop,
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
            let axum_runtime = tokio::runtime::Builder::new_multi_thread()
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
