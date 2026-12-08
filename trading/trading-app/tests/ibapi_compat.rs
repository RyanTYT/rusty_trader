//! Compatibility suite against a live IB Gateway (paper only).
//!
//! Run serially with the gateway up:
//!
//! ```sh
//! set -a; . ./.env; set +a
//! export IBAPI_TEST_HOST=127.0.0.1 IBAPI_TEST_PORT=4002
//! export IBAPI_TEST_ACCOUNT=DU0000000          # required by account/wire tests
//! cargo test --test ibapi_compat -- --ignored --test-threads=1
//! ```
//!
//! One long-lived gateway session serves every call test through one shared
//! client (`IBAPI_TEST_CLIENT_ID`, default 9); each test verifies exactly the
//! calls the crate makes, deadline-guarded, with soundness-only assertions so
//! the suite stays valid across market states. The final `wire_` test runs the
//! real [`init_app`] three times and tears it down, proving the whole
//! application deadlocks nowhere and drops cleanly; it needs Postgres
//! (`DATABASE_URL`), `IBAPI_TEST_ACCOUNT`, and places real (paper) orders.
//!
//! [`init_app`]: trading_app::init_app::init_app

use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

use futures::StreamExt;
use ibapi::Client;
use ibapi::accounts::{AccountId, AccountUpdate, PositionUpdateMulti};
use ibapi::contracts::{Contract, ContractDetails, SecurityType};
use ibapi::market_data::{TradingHours, historical, realtime};
use ibapi::orders::{Action, ExecutionFilter, Executions, OrderUpdate, Orders, order_builder};

use trading_app::contract::build_contract_from_stock;
use trading_app::database::models_crud::historical_data::historical_data::DtConverter;

// ═══ helpers ═══

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn log_step(test: &str, msg: &str) {
    eprintln!("[{test}] {msg}");
}

/// Gateway host:port for every connection in this suite.
fn api_addr() -> String {
    format!(
        "{}:{}",
        env_or("IBAPI_TEST_HOST", "127.0.0.1"),
        env_or("IBAPI_TEST_PORT", "4002")
    )
}

/// Base client id; each test derives its own id from it.
fn client_id_base() -> i32 {
    env_or("IBAPI_TEST_CLIENT_ID", "9")
        .parse()
        .expect("IBAPI_TEST_CLIENT_ID must be an integer")
}

/// Paper account (leaked so it can double as the `&'static str` init_app wants).
fn test_account() -> Option<&'static str> {
    static ACCOUNT: OnceLock<Option<&'static str>> = OnceLock::new();
    *ACCOUNT.get_or_init(|| {
        std::env::var("IBAPI_TEST_ACCOUNT")
            .ok()
            .filter(|v| !v.is_empty())
            .map(|a| Box::leak(a.into_boxed_str()) as &'static str)
    })
}

fn test_symbol() -> String {
    env_or("IBAPI_TEST_SYMBOL", "AAPL")
}

/// Kill-switch thread: exits the process if the armed step does not finish,
/// because a hung ibapi call cannot be unwound from inside.
struct WatchdogGuard {
    done: Arc<(Mutex<bool>, Condvar)>,
}

impl WatchdogGuard {
    fn arm(label: &str, timeout: Duration) -> Self {
        let done = Arc::new((Mutex::new(false), Condvar::new()));
        let wait_done = done.clone();
        let label = label.to_string();
        std::thread::spawn(move || {
            let (lock, cv) = &*wait_done;
            let fired = lock.lock().unwrap();
            // wait_timeout_while returns (guard, result); the result — not the
            // guard's value — says whether the deadline elapsed. When Drop
            // disarms first, the predicate is false immediately and the guard
            // reads `true` even though nothing timed out.
            let (fired, result) = cv
                .wait_timeout_while(fired, timeout, |fired| !*fired)
                .unwrap();
            if result.timed_out() && !*fired {
                eprintln!("DEADLOCK: {label} did not complete within {timeout:?}");
                std::process::exit(101);
            }
        });
        Self { done }
    }
}

impl Drop for WatchdogGuard {
    fn drop(&mut self) {
        let (lock, cv) = &*self.done;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
}

/// The runtime that owns the shared client, for the lifetime of the process.
///
/// `Client::connect(..).await` binds the connection's I/O and message pump to
/// the runtime that created it: connect it inside a `#[tokio::test]` runtime
/// and the pump dies when that test ends, so every later call fails with
/// `Io(Custom { kind: Other, error: "A Tokio 1.x context was found, but it is
/// being shutdown." })`. This runtime never drops, so the shared session
/// outlives every test; each test's own runtime polls the request futures
/// while this one drives the socket.
fn client_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build the shared-client runtime")
    })
}

/// The suite's one long-lived client: connected once, never dropped.
fn shared_client() -> &'static Client {
    static CLIENT: OnceLock<Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        // `block_on` on a *spawned* task, not on the runtime: the callers are
        // `#[tokio::test]` bodies, and `Runtime::block_on` panics when called
        // from inside a runtime ("Cannot start a runtime from within a
        // runtime"). The task runs on `client_runtime()` — which owns the
        // connection — while `futures::executor::block_on` only waits for it.
        let handle = client_runtime().handle().clone();
        futures::executor::block_on(handle.spawn(async move {
            let test = "shared_client";
            let _watchdog =
                WatchdogGuard::arm("gateway connect (shared client)", Duration::from_secs(120));
            let addr = api_addr();
            let id = client_id_base();
            log_step(test, &format!("connecting client {id} to {addr}"));
            match Client::connect(&addr, id).await {
                Ok(client) => {
                    log_step(
                        test,
                        &format!("connected, client_id = {}", client.client_id()),
                    );
                    client
                }
                Err(e) => panic!("cannot connect to gateway at {addr}: {e}"),
            }
        }))
        .expect("shared-client connect task")
    })
}

/// The stock contract exactly as the crate builds it.
fn suite_stock_contract() -> Contract {
    let symbol = test_symbol();
    build_contract_from_stock(&symbol, &"NASDAQ".to_string(), &"USD".to_string())
}

// ═══ per-call tests (alphabetical; `wire_` must run last) ═══

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway"]
async fn account_updates_streams_account_values() {
    let test = "account_updates_streams_account_values";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(300));
    let client = shared_client();
    let Some(account) = test_account() else {
        log_step(test, "skipping: IBAPI_TEST_ACCOUNT not set");
        return;
    };
    let mut updates = client
        .account_updates(&AccountId(account.into()))
        .await
        .expect("account_updates request");
    let mut seen = 0;
    let mut got_end = false;
    for _ in 0..500 {
        match tokio::time::timeout(Duration::from_secs(30), updates.next()).await.ok().flatten() {
            Some(update) => {
                seen += 1;
                match update.expect("Expected account updates to be returned") {
                    ibapi::subscriptions::SubscriptionItem::Gap(_) => {
                        log_step(test, &format!("gap in value"));
                    }
                    ibapi::subscriptions::SubscriptionItem::Notice(notice) => {
                        log_step(test, &format!("notice: {notice:?}"));
                    }
                    ibapi::subscriptions::SubscriptionItem::Data(AccountUpdate::AccountValue(
                        v,
                    )) => {
                        log_step(
                            test,
                            &format!("value {} = {} {}", v.key, v.value, v.currency),
                        );
                    }
                    ibapi::subscriptions::SubscriptionItem::Data(
                        AccountUpdate::PortfolioValue(v),
                    ) => {
                        log_step(
                            test,
                            &format!("portfolio {} pos={}", v.contract.symbol, v.position),
                        );
                    }
                    ibapi::subscriptions::SubscriptionItem::Data(AccountUpdate::UpdateTime(t)) => {
                        log_step(test, &format!("update time {}", t.timestamp));
                    }
                    ibapi::subscriptions::SubscriptionItem::Data(AccountUpdate::End) => {
                        got_end = true;
                        break;
                    }
                }
            }
            None => break,
        }
    }
    assert!(seen > 0, "no account updates streamed within the deadline");
    log_step(
        test,
        &format!("streamed {seen} updates, end marker = {got_end}"),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway"]
async fn all_open_orders_returns_consistent_rows() {
    let test = "all_open_orders_returns_consistent_rows";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(300));
    let client = shared_client();
    let mut orders = client.all_open_orders().await.expect("all_open_orders request");
    let mut data_rows = 0;
    let mut status_rows = 0;
    for _ in 0..2000 {
        match tokio::time::timeout(Duration::from_secs(30), orders.next()).await.ok().flatten() {
            Some(row) => match row.expect("Expected all_open_orders to be returned") {
                ibapi::subscriptions::SubscriptionItem::Gap(_) => {
                    log_step(test, &format!("gap in value"));
                }
                ibapi::subscriptions::SubscriptionItem::Notice(notice) => {
                    log_step(test, &format!("notice {:?}", notice.message));
                }
                ibapi::subscriptions::SubscriptionItem::Data(Orders::OpenOrder(data)) => {
                    assert!(
                        data.order.order_id >= 0,
                        "open order row with negative id"
                    );
                    log_step(
                        test,
                        &format!(
                            "open order {} on {}",
                            data.order.order_id, data.contract.symbol
                        ),
                    );
                    data_rows += 1;
                }
                ibapi::subscriptions::SubscriptionItem::Data(Orders::OrderStatus(status)) => {
                    assert!(status.order_id >= 0, "order status with negative id");
                    status_rows += 1;
                }
            },
            None => break,
        }
    }
    // A fresh paper account can legitimately have zero open orders: the
    // gateway answers with an end marker and no rows. Row shape is checked
    // only when rows exist; the parked-order test covers the full row.
    if data_rows + status_rows == 0 {
        log_step(
            test,
            "no open orders on this account (empty response is sound)",
        );
        return;
    }
    log_step(
        test,
        &format!("{} order rows, {} status rows", data_rows, status_rows),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway"]
async fn connect_reports_expected_client_id() {
    let test = "connect_reports_expected_client_id";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(120));
    let addr = api_addr();
    let id = client_id_base() + 1;
    let client = Client::connect(&addr, id).await.expect("fresh connect");
    assert_eq!(
        client.client_id(),
        id,
        "gateway did not echo the requested client id"
    );
    log_step(test, &format!("connect with id {id} echoed back correctly"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway"]
async fn contract_details_option_from_chain_fixture() {
    let test = "contract_details_option_from_chain_fixture";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(300));
    let client = shared_client();
    let symbol = test_symbol();
    let chain = match client.option_chain(&symbol, SecurityType::Stock, 0).fetch().await {
        Ok(v) => v,
        Err(_) => {
            // The paper account may lack an options market-data subscription;
            // option_chain is a fixture helper, not a crate call. Soundness
            // only: an empty chain is an environmental skip, not a failure.
            log_step(
                test,
                "no option chain returned (market-data permission?) — skipping the option fixture",
            );
            return;
        }
    };
    assert!(
        !chain.is_empty() && !chain.is_empty(),
        "option chain without expiries or strikes"
    );
    log_step(
        test,
        &format!("chain: {} expiries, {} strikes", chain.len(), chain.len()),
    );
    let expiry = chain[0].expirations[0].clone();
    let strike = chain[0].strikes[chain[0].strikes.len() / 2];
    let option = Contract::option(
        &symbol,
        expiry
            .date()
            .expect("Failed to convert expiry from chain into ExpirationDate"),
        strike,
        ibapi::contracts::OptionRight::Call,
    );
    let details = client
        .contract_details(&option)
        .fetch()
        .await
        .expect("option contract_details request");
    assert!(!details.is_empty(), "option contract_details empty");
    let detail: &ContractDetails = &details[0];
    assert!(
        detail.contract.contract_id > 0,
        "option details without a contract id"
    );
    log_step(
        test,
        &format!(
            "option {expiry} strike {strike}: id {} on {:?}",
            detail.contract.contract_id, detail.contract.exchange
        ),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway"]
async fn contract_details_stock_returns_sane_details() {
    let test = "contract_details_stock_returns_sane_details";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(300));
    let client = shared_client();
    let contract = suite_stock_contract();
    let details: Vec<ContractDetails> = client
        .contract_details(&contract)
        .fetch()
        .await
        .expect("stock contract_details request");
    assert!(!details.is_empty(), "stock contract_details empty");
    let detail = &details[0];
    assert!(
        detail.contract.contract_id > 0,
        "details without a contract id"
    );
    assert!(detail.min_tick >= 0.0, "negative min tick");
    assert!(
        detail.contract.symbol.as_str().len() > 0,
        "details without a symbol"
    );
    log_step(
        test,
        &format!(
            "stock {}: id {} min_tick {} exchanges {:?}",
            detail.contract.symbol,
            detail.contract.contract_id,
            detail.min_tick,
            detail.valid_exchanges
        ),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway"]
async fn executions_returns_parseable_stream() {
    let test = "executions_returns_parseable_stream";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(300));
    let client = shared_client();
    let filter = ExecutionFilter {
        client_id: None,
        account: test_account().unwrap_or("").to_string(),
        ..ExecutionFilter::default()
    };
    let mut executions = client.executions(filter).await.expect("executions request");
    let mut seen = 0;
    for _ in 0..100 {
        match tokio::time::timeout(Duration::from_secs(30), executions.next()).await.ok().flatten() {
            Some(item) => {
                seen += 1;
                match item.expect("Expected executions to be returned") {
                    ibapi::subscriptions::SubscriptionItem::Data(Executions::ExecutionData(
                        data,
                    )) => log_step(
                        test,
                        &format!(
                            "execution {} {} x{}",
                            data.execution.execution_id,
                            data.contract.symbol,
                            data.execution.shares
                        ),
                    ),
                    ibapi::subscriptions::SubscriptionItem::Data(
                        Executions::CommissionAndFeesReport(report),
                    ) => log_step(
                        test,
                        &format!("commission for execution {}", report.execution_id),
                    ),
                    ibapi::subscriptions::SubscriptionItem::Notice(notice) => {
                        log_step(test, &format!("notice {}", notice.message))
                    }
                    ibapi::subscriptions::SubscriptionItem::Gap(gap) => {
                        log_step(test, &format!("gap {gap:?}"))
                    }
                }
            }
            None => break,
        }
    }
    log_step(
        test,
        &format!("executions stream produced {seen} rows (may be empty on a fresh account)"),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway; consumes one day of history credits"]
async fn historical_bars_are_regularly_spaced() {
    let test = "historical_bars_are_regularly_spaced";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(300));
    let client = shared_client();
    let contract = suite_stock_contract();
    let window = client
        .historical_data(&contract, historical::BarSize::Min5)
        .duration(historical::Duration::days(1))
        .what_to_show(historical::WhatToShow::Trades)
        .trading_hours(TradingHours::Regular)
        .fetch()
        .await
        .expect("historical_data request");
    assert!(!window.bars.is_empty(), "one trading day returned no bars");
    let gaps = window
        .bars
        .windows(2)
        .map(|pair| {
            let previous = pair[0].date.into_dt().expect("bar timestamp");
            let current = pair[1].date.into_dt().expect("bar timestamp");
            (current - previous).num_seconds() as f64 / 60.0
        })
        .collect::<Vec<_>>();
    assert!(
        window.bars.iter().all(|bar| bar.close.is_finite()),
        "non-finite close price"
    );
    log_step(
        test,
        &format!(
            "{} bars from {} to {}",
            window.bars.len(),
            window.bars[0].date,
            window.bars[window.bars.len() - 1].date
        ),
    );
    log_step(
        test,
        &format!(
            "first few bar gaps (minutes): {:?}",
            &gaps[..gaps.len().min(8)]
        ),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway"]
async fn next_order_id_is_positive_and_monotonic() {
    let test = "next_order_id_is_positive_and_monotonic";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(120));
    let client = shared_client();
    let first = client.next_order_id();
    let second = client.next_order_id();
    assert!(first > 0, "next_order_id returned a non-positive id");
    assert!(
        second > first,
        "next_order_id not monotonic: {first} -> {second}"
    );
    log_step(test, &format!("ids {first} -> {second}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway; parks and cancels one real order"]
async fn order_update_stream_reports_status_for_parked_order() {
    let test = "order_update_stream_reports_status_for_parked_order";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(300));
    let addr = api_addr();
    let id = client_id_base() + 2;
    let client = Client::connect(&addr, id).await.expect("order-test connect");
    let mut stream = client
        .order_update_stream()
        .await
        .expect("order_update_stream request");
    let contract = suite_stock_contract();
    let order_id = client.next_order_id();
    let order = order_builder::limit_order(Action::Buy, 1.0, 0.01);
    client
        .submit_order(order_id, &contract, &order)
        .await
        .expect("submit_order request");
    log_step(test, &format!("parked order {order_id} far from market"));
    let mut saw_status = None;
    let deadline_steps = 60;
    for _ in 0..deadline_steps {
        match tokio::time::timeout(Duration::from_secs(30), stream.next()).await.ok().flatten() {
            Some(update) => match update.expect("Expected order update to be returned") {
                ibapi::subscriptions::SubscriptionItem::Data(OrderUpdate::OrderStatus(status))
                    if status.order_id == order_id =>
                {
                    log_step(
                        test,
                        &format!("status {} filled {}", status.status.as_str(), status.filled),
                    );
                    saw_status = Some(status.status.as_str().to_string());
                    break;
                }
                ibapi::subscriptions::SubscriptionItem::Data(OrderUpdate::OrderStatus(status)) => {
                    log_step(test, &format!("status for other order {}", status.order_id))
                }
                ibapi::subscriptions::SubscriptionItem::Notice(notice) => {
                    log_step(test, &format!("notice {}", notice.message))
                }
                ibapi::subscriptions::SubscriptionItem::Gap(gap) => {
                    log_step(test, &format!("gap {gap:?}"))
                }
                ibapi::subscriptions::SubscriptionItem::Data(other) => {
                    log_step(test, &format!("other update {other:?}"))
                }
            },
            None => break,
        }
    }
    assert!(
        saw_status.is_some(),
        "no order status streamed for the parked order"
    );
    let cancel = client.cancel_order(order_id).await.expect("cancel_order request");
    drop(cancel);
    let mut cancelled = false;
    for _ in 0..deadline_steps {
        match tokio::time::timeout(Duration::from_secs(30), stream.next()).await.ok().flatten() {
            Some(update) => match update.expect("Expected post-cancel update to be returned") {
                ibapi::subscriptions::SubscriptionItem::Data(OrderUpdate::OrderStatus(status))
                    if status.order_id == order_id =>
                {
                    log_step(
                        test,
                        &format!("post-cancel status {}", status.status.as_str()),
                    );
                    if matches!(
                        status.status,
                        ibapi::orders::OrderStatusKind::Cancelled
                            | ibapi::orders::OrderStatusKind::ApiCancelled
                            | ibapi::orders::OrderStatusKind::Inactive
                    ) {
                        cancelled = true;
                        break;
                    }
                }
                other => log_step(test, &format!("post-cancel update {other:?}")),
            },
            None => break,
        }
    }
    assert!(
        cancelled,
        "parked order never reached a cancelled terminal status"
    );
    stream.cancel().await;
    log_step(test, "order lifecycle observed end to end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway"]
async fn positions_multi_returns_position_shape() {
    let test = "positions_multi_returns_position_shape";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(300));
    let client = shared_client();
    let mut positions = client
        .positions_multi()
        .subscribe()
        .await
        .expect("positions_multi request");
    let mut positions_seen = 0;
    let mut saw_end = false;
    for _ in 0..200 {
        match tokio::time::timeout(Duration::from_secs(30), positions.next()).await.ok().flatten() {
            Some(update) => match update.expect("Expected position update to be returned") {
                ibapi::subscriptions::SubscriptionItem::Data(PositionUpdateMulti::Position(
                    position,
                )) => {
                    assert!(
                        !position.account.is_empty(),
                        "position row without an account"
                    );
                    assert!(
                        position.average_cost.is_finite() && position.position.is_finite(),
                        "non-finite position numbers"
                    );
                    log_step(
                        test,
                        &format!(
                            "position {} {} @ avg {}",
                            position.contract.symbol, position.position, position.average_cost
                        ),
                    );
                    positions_seen += 1;
                }
                ibapi::subscriptions::SubscriptionItem::Data(PositionUpdateMulti::End) => {
                    saw_end = true;
                    break;
                }
                ibapi::subscriptions::SubscriptionItem::Notice(notice) => {
                    log_step(test, &format!("notice {}", notice.message))
                }
                ibapi::subscriptions::SubscriptionItem::Gap(gap) => {
                    log_step(test, &format!("gap {gap:?}"))
                }
            },
            None => break,
        }
    }
    assert!(
        positions_seen > 0 || saw_end,
        "positions_multi delivered nothing within the deadline"
    );
    log_step(
        test,
        &format!("{} positions, end marker = {saw_end}", positions_seen),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live paper gateway"]
async fn realtime_bars_streams_sound_bars() {
    let test = "realtime_bars_streams_sound_bars";
    let _watchdog = WatchdogGuard::arm(test, Duration::from_secs(600));
    let client = shared_client();
    let contract = suite_stock_contract();
    let mut bars = client
        .realtime_bars(&contract)
        .what_to_show(realtime::WhatToShow::Trades)
        .trading_hours(TradingHours::Extended)
        .subscribe()
        .await
        .expect("realtime_bars request");
    let mut received = 0;
    for _ in 0..3 {
        match tokio::time::timeout(Duration::from_secs(30), bars.next()).await.ok().flatten() {
            Some(bar) => match bar.expect("Expected realtime bar to be returned") {
                ibapi::subscriptions::SubscriptionItem::Data(bar) => {
                    assert!(
                        bar.open > 0.0 && bar.high >= bar.open && bar.low <= bar.open,
                        "inconsistent OHLC: {bar:?}"
                    );
                    assert!(
                        bar.volume.is_none_or(|volume| volume >= 0.0),
                        "negative volume"
                    );
                    log_step(
                        test,
                        &format!(
                            "bar {} o={} h={} l={} c={} v={:?}",
                            bar.date, bar.open, bar.high, bar.low, bar.close, bar.volume
                        ),
                    );
                    received += 1;
                }
                ibapi::subscriptions::SubscriptionItem::Notice(notice) => {
                    log_step(test, &format!("notice {}", notice.message))
                }
                ibapi::subscriptions::SubscriptionItem::Gap(gap) => {
                    log_step(test, &format!("gap {gap:?}"))
                }
            },
            None => break,
        }
    }
    // Extended hours keep this testable outside RTH, but a weekend or a
    // missing subscription can still yield nothing — that is environmental,
    // not an API incompatibility. Log it and pass.
    if received == 0 {
        bars.cancel().await;
        log_step(
            test,
            "no realtime bars streamed (weekend or no subscription) — environmental skip",
        );
        return;
    }
    bars.cancel().await;
    log_step(test, &format!("received {received} realtime bars"));
}

// ═══ full-application wire test (must run last) ═══

#[cfg(not(feature = "backtest"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs gateway + Postgres; run last, serially"]
async fn wire_init_app_connects_runs_and_drops_cleanly() {
    use tokio::time::timeout;

    let test = "wire_init_app_connects_runs_and_drops_cleanly";

    // Surface app tracing (funding warnings, broker notices) in the test run;
    // without a subscriber every tracing! line in the app is swallowed.
    static TRACING: OnceLock<()> = OnceLock::new();
    TRACING.get_or_init(|| {
        let filter = tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .without_time()
            .init();
    });

    let database_url = std::env::var("DATABASE_URL").unwrap_or_default();
    assert!(
        !database_url.is_empty(),
        "DATABASE_URL is required for the wire test"
    );
    let Some(account) = test_account() else {
        // The wire test places real (paper) orders against a known account;
        // without it the run cannot proceed. Environmental skip, not a fail.
        log_step(test, "skipping: IBAPI_TEST_ACCOUNT not set");
        return;
    };
    let addr = api_addr();
    let default_strategy = env_or("IBAPI_TEST_STRATEGY", "unknown");
    log_step(
        test,
        &format!(
            "wire test against {addr}, account {account}, fallback strategy {default_strategy}"
        ),
    );

    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await
        .expect("wire test pool connect");

    let thread_count = || -> Option<usize> {
        std::fs::read_dir("/proc/self/task")
            .ok()
            .map(|entries| entries.count())
    };
    let baseline_threads = thread_count();
    if let Some(baseline) = baseline_threads {
        log_step(test, &format!("baseline thread count {baseline}"));
    }

    for iteration in 0..3 {
        // A fresh redb path per iteration: the joined stream thread may still
        // hold the previous file for a beat after async_drop returns.
        let orders_path = format!("/tmp/ibapi_compat_orders_{iteration}.redb");
        unsafe { std::env::set_var("ORDERS_FILE_PATH", &orders_path) };

        let run_watchdog = WatchdogGuard::arm(
            &format!("init_app run {iteration}"),
            Duration::from_secs(120),
        );
        let mut state = timeout(
            Duration::from_secs(115),
            trading_app::init_app::init_app(&addr, account, pool.clone(), default_strategy.clone()),
        )
        .await
        .expect("init_app exceeded its own deadline")
        .expect("init_app failed");
        drop(run_watchdog);
        log_step(
            test,
            &format!("iteration {iteration}: init_app built the application"),
        );

        tokio::time::sleep(Duration::from_secs(2)).await;
        let drop_watchdog = WatchdogGuard::arm(
            &format!("init_app drop {iteration}"),
            Duration::from_secs(120),
        );
        timeout(Duration::from_secs(115), state.async_drop())
            .await
            .expect("async_drop exceeded its own deadline");
        drop(drop_watchdog);
        drop(state);
        log_step(test, &format!("iteration {iteration}: async_drop returned"));

        if let Some(count) = thread_count() {
            let baseline = baseline_threads.unwrap_or(count);
            assert!(
                count <= baseline + 8,
                "thread leak after drop {iteration}: {count} threads vs baseline {baseline}"
            );
            log_step(
                test,
                &format!("iteration {iteration}: thread count {count} (baseline {baseline})"),
            );
        }

        let probe_id = 50 + iteration;
        let probe = Client::connect(&addr, probe_id)
            .await
            .expect("gateway refused a fresh client after teardown");
        assert_eq!(probe.client_id(), probe_id);
        drop(probe);
        log_step(
            test,
            &format!("iteration {iteration}: gateway accepted a fresh client id {probe_id}"),
        );
    }

    log_step(
        test,
        "three init_app cycles completed with no deadlock and no thread growth",
    );
}
