//! One in-process stand-in for the live broker client.
//!
//! [`FakeClient`] implements every broker-side port the engine reads through —
//! [`PriceSource`], [`ContractBroker`], [`OrderRouter`], [`PositionsTracker`]
//! and, through its [`Clone`] handle, [`DataBroker`] — plus the two event
//! streams [`OrderFeed`] and [`MarketDataFeed`]. Tests therefore build one
//! value, seed it, and hand out clones; there is no second fake to keep in
//! sync.
//!
//! ```ignore
//! let client = FakeClient::new().with_default_price(101.5);
//! let weak = Arc::downgrade(&Arc::new(client.clone()));
//! // pass `client` wherever a `PriceSource`/`OrderRouter` is expected, and
//! // `weak` wherever the engine expects a `Weak<_>`.
//! ```
//!
//! Everything is behind one `Arc<State>`; observers (`placed`, `cancelled`)
//! see writes made through any clone.

use std::collections::{HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::Stream;

use ibapi::Error;
use ibapi::accounts::{
    AccountId, AccountUpdate, AccountValue, ModelCode, PositionMulti, PositionUpdateMulti,
};
use ibapi::contracts::{Contract, ContractDetails, SecurityType};
use ibapi::market_data::{historical::Bar as HistoricalBar, realtime::Bar};
use ibapi::orders::{
    Action, ExecutionData, ExecutionFilter, Executions, OrderData, OrderStatus, OrderUpdate,
    Orders, order_builder::market_order,
};
use serde_json::Value;
use trading_app::broker::contract_broker::ContractBroker;
use trading_app::broker::data_broker::DataBroker;
use trading_app::broker::market_data_feed::MarketDataFeed;
use trading_app::broker::order_feed::OrderFeed;
use trading_app::broker::order_router::OrderRouter;
use trading_app::broker::positions::PositionsTracker;
use trading_app::broker::price_source::{HistoricalBarsRequest, PriceSource};
use trading_app::contract::get_local_symbol;
use trading_app::execution::order_engine::OrderIBKR;
#[cfg(not(feature = "backtest"))]
use trading_app::market_data::traits::historical_data_supplier::HistoricalDataConfig;
use trading_app::market_data::traits::historical_data_supplier::PriceSupplier;
use trading_app::schedule::contract_scheduler::ContractScheduler;

use super::scenario::{FromJson, JsonError, arr, f, i, opt_s, s};

/// A broker client that answers from memory and records what it was asked.
#[derive(Clone)]
pub struct FakeClient {
    state: Arc<State>,
}

#[derive(Default)]
struct State {
    prices: Mutex<HashMap<String, f64>>,
    fx: Mutex<HashMap<(String, String), f64>>,
    default_price: Mutex<Option<f64>>,
    contracts: Mutex<HashMap<String, Contract>>,
    validated: Mutex<Vec<Contract>>,
    /// When false, `get_validated_contract` rejects everything.
    validating: AtomicBool,
    next_id: AtomicI32,
    /// Indices into `placed` that return `-1`, IBKR's submit failure.
    failures: Mutex<HashSet<usize>>,
    placed: Mutex<Vec<OrderIBKR>>,
    cancelled: Mutex<Vec<i32>>,
    order_updates: Mutex<VecDeque<Result<OrderUpdate, Error>>>,
    /// Waker of the stream currently polling `order_updates`.
    order_update_waker: Mutex<Option<std::task::Waker>>,
    bars: Mutex<HashMap<String, VecDeque<Result<Bar, Error>>>>,
    historical_bars: Mutex<Vec<HistoricalBar>>,
    historical_requests: Mutex<Vec<HistoricalBarsRequest<'static>>>,
    /// Canned contract details, keyed by `contract_id`.
    contract_details: Mutex<HashMap<i32, ContractDetails>>,
    /// Contracts passed to [`ContractBroker::get_contract_details`].
    details_calls: Mutex<Vec<Contract>>,
    executions: Mutex<Vec<Result<Executions, Error>>>,
    open_orders: Mutex<Vec<Result<Orders, Error>>>,
    account_updates: Mutex<Vec<Result<AccountUpdate, Error>>>,
    positions: Mutex<Vec<Result<PositionUpdateMulti, Error>>>,
}

impl Default for FakeClient {
    fn default() -> Self {
        Self::new()
    }
}

impl FakeClient {
    /// An idle client: validates every contract, prices nothing, places orders
    /// with sequential ids starting at 1000.
    pub fn new() -> Self {
        Self {
            state: Arc::new(State {
                validating: AtomicBool::new(true),
                next_id: AtomicI32::new(1000),
                ..State::default()
            }),
        }
    }

    /// Sets the snapshot price returned for `symbol`.
    pub fn with_price(self, symbol: &str, price: f64) -> Self {
        self.state
            .prices
            .lock()
            .unwrap()
            .insert(symbol.to_string(), price);
        self
    }

    /// Sets the price returned for any symbol without its own entry.
    pub fn with_default_price(self, price: f64) -> Self {
        *self.state.default_price.lock().unwrap() = Some(price);
        self
    }

    /// Sets the conversion rate from `base` into `quote`; the reverse pair is
    /// resolved by inversion.
    pub fn with_fx(self, base: &str, quote: &str, rate: f64) -> Self {
        self.state
            .fx
            .lock()
            .unwrap()
            .insert((base.to_string(), quote.to_string()), rate);
        self
    }

    /// Sets the bars returned for every `historical_bars` request.
    pub fn with_historical_bars(self, bars: Vec<HistoricalBar>) -> Self {
        *self.state.historical_bars.lock().unwrap() = bars;
        self
    }

    /// The historical-bar requests this client received, in order.
    pub fn historical_requests(&self) -> Vec<HistoricalBarsRequest> {
        self.state.historical_requests.lock().unwrap().clone()
    }

    /// Serves these details for a contract id, bypassing validation.
    pub fn with_contract_details(self, contract_id: i32, details: ContractDetails) -> Self {
        self.state
            .contract_details
            .lock()
            .unwrap()
            .insert(contract_id, details);
        self
    }

    /// The contracts this client was asked for details about, in order.
    pub fn contract_details_calls(&self) -> Vec<Contract> {
        self.state.details_calls.lock().unwrap().clone()
    }

    /// Sets the prices returned for many symbols at once.
    pub fn with_prices<N, I>(self, prices: I) -> Self
    where
        N: Into<String>,
        I: IntoIterator<Item = (N, f64)>,
    {
        let mut map = self.state.prices.lock().unwrap();
        for (symbol, price) in prices {
            map.insert(symbol.into(), price);
        }
        drop(map);
        self
    }

    /// Replaces the queued execution stream (`PositionsTracker`).
    pub fn with_executions(self, executions: Vec<Result<Executions, Error>>) -> Self {
        *self.state.executions.lock().unwrap() = executions;
        self
    }

    /// Replaces the queued open-order stream (`PositionsTracker`).
    pub fn with_open_orders(self, open_orders: Vec<Result<Orders, Error>>) -> Self {
        *self.state.open_orders.lock().unwrap() = open_orders;
        self
    }

    /// Replaces the queued account-update stream (`PositionsTracker`).
    pub fn with_account_updates(self, updates: Vec<Result<AccountUpdate, Error>>) -> Self {
        *self.state.account_updates.lock().unwrap() = updates;
        self
    }

    /// Replaces the queued position stream (`PositionsTracker`).
    pub fn with_positions(self, positions: Vec<Result<PositionUpdateMulti, Error>>) -> Self {
        *self.state.positions.lock().unwrap() = positions;
        self
    }

    /// Registers a canonical contract, as a live `contract_details` lookup
    /// would. Unregistered contracts pass through unchanged while validation is
    /// on.
    pub fn with_contract(self, contract: Contract) -> Self {
        self.state
            .contracts
            .lock()
            .unwrap()
            .insert(get_local_symbol(&contract), contract);
        self
    }

    /// Rejects every contract, like a symbol the broker does not recognise.
    pub fn without_validation(self) -> Self {
        self.state.validating.store(false, Ordering::Release);
        self
    }

    /// Makes the `n`-th placement (0-based) fail with `-1`, as IBKR does when
    /// it refuses a submission.
    pub fn failing_at(self, indices: &[usize]) -> Self {
        self.state.failures.lock().unwrap().extend(indices);
        self
    }

    /// Queues one execution for [`PositionsTracker::get_executions`].
    pub fn with_execution(self, execution: ExecutionData) -> Self {
        self.state
            .executions
            .lock()
            .unwrap()
            .push(Ok(Executions::ExecutionData(execution)));
        self
    }

    /// Queues one account value for [`PositionsTracker::get_account_updates`].
    pub fn with_cash(self, currency: &str, cash: f64) -> Self {
        self.state
            .account_updates
            .lock()
            .unwrap()
            .push(Ok(AccountUpdate::AccountValue(AccountValue {
                key: "CashBalance".to_string(),
                value: cash.to_string(),
                currency: currency.to_string(),
                account: None,
            })));
        self
    }

    /// Queues one position for [`PositionsTracker::get_positions_multi`].
    pub fn with_position(self, contract: Contract, qty: f64, price: f64) -> Self {
        self.state
            .positions
            .lock()
            .unwrap()
            .push(Ok(PositionUpdateMulti::Position(PositionMulti {
                account: "DU123".to_string(),
                contract,
                position: qty,
                average_cost: price,
                model_code: String::new(),
            })));
        self
    }

    /// Queues one order-update event for [`OrderFeed`].
    pub fn push_order_update(&self, update: Result<OrderUpdate, Error>) {
        self.state.order_updates.lock().unwrap().push_back(update);
        if let Some(waker) = self.state.order_update_waker.lock().unwrap().take() {
            waker.wake();
        }
    }

    /// Queues one realtime bar for `contract` for [`MarketDataFeed`].
    pub fn push_bar(&self, contract: &Contract, bar: Bar) {
        self.state
            .bars
            .lock()
            .unwrap()
            .entry(get_local_symbol(contract))
            .or_default()
            .push_back(Ok(bar));
    }

    /// Orders submitted through [`OrderRouter::place_local_order`].
    pub fn placed(&self) -> Vec<OrderIBKR> {
        self.state.placed.lock().unwrap().clone()
    }

    /// Contracts passed to [`ContractBroker::get_validated_contract`].
    pub fn validated(&self) -> Vec<Contract> {
        self.state.validated.lock().unwrap().clone()
    }

    /// Ids passed to [`OrderRouter::cancel_local_order`].
    pub fn cancelled(&self) -> Vec<i32> {
        self.state.cancelled.lock().unwrap().clone()
    }
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl PriceSource for FakeClient {
    async fn get_current_price(&self, contract: &Contract, _vwap: bool) -> Result<f64, String> {
        if contract.security_type == Some(SecurityType::ForexPair) {
            let base = contract.symbol.to_string();
            let quote = contract.currency.to_string();
            let fx = self.state.fx.lock().unwrap();
            if let Some(rate) = fx.get(&(base.clone(), quote.clone())) {
                return Ok(*rate);
            }
            if let Some(rate) = fx.get(&(quote.clone(), base.clone())) {
                if *rate != 0.0 {
                    return Ok(1.0 / *rate);
                }
            }
        }
        let symbol = get_local_symbol(&contract);
        if let Some(price) = self.state.prices.lock().unwrap().get(&symbol) {
            return Ok(*price);
        }
        self.state
            .default_price
            .lock()
            .unwrap()
            .ok_or_else(|| format!("FakeClient: no price for {symbol}"))
    }

    async fn historical_bars(
        &self,
        request: &HistoricalBarsRequest,
    ) -> Result<Vec<HistoricalBar>, String> {
        let contract: &'static Contract = Box::leak(Box::new(request.contract.clone()));
        let req = HistoricalBarsRequest {
            contract: contract,
            duration: request.duration,
            bar_size: request.bar_size,
            what_to_show: request.what_to_show,
        };
        self.state.historical_requests.lock().unwrap().push(req);
        // .push(req);
        let bars = self.state.historical_bars.lock().unwrap();
        if bars.is_empty() {
            return Err(format!(
                "FakeClient: historical bars are not seeded for {}",
                request.contract.symbol
            ));
        }
        Ok(bars.clone())
    }
}

impl FakeClient {
    fn validate(&self, contract: Contract) -> Option<Contract> {
        let symbol = get_local_symbol(&contract);
        if let Some(known) = self.state.contracts.lock().unwrap().get(&symbol) {
            return Some(known.clone());
        }
        self.state
            .validating
            .load(Ordering::Acquire)
            .then_some(contract)
    }
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl ContractBroker for FakeClient {
    async fn get_validated_contract(&self, contract: &Contract) -> Option<Contract> {
        self.state.validated.lock().unwrap().push(contract.clone());
        self.validate(contract.clone())
    }

    async fn get_contract_details(&self, contract: &Contract) -> Option<ContractDetails> {
        self.state
            .details_calls
            .lock()
            .unwrap()
            .push(contract.clone());
        if let Some(details) = self
            .state
            .contract_details
            .lock()
            .unwrap()
            .get(&contract.contract_id)
        {
            return Some(details.clone());
        }
        self.validate(contract.clone())
            .map(|contract| ContractDetails {
                contract,
                ..Default::default()
            })
    }
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl OrderRouter for FakeClient {
    async fn place_local_order(&self, order_ibkr: &OrderIBKR) -> i32 {
        let mut placed = self.state.placed.lock().unwrap();
        let index = placed.len();
        placed.push(order_ibkr.clone());
        // The wire id is allocated before the broker answers, so a rejection
        // still burns one — the next accepted order gets the following id.
        let id = self.state.next_id.fetch_add(1, Ordering::AcqRel);
        if self.state.failures.lock().unwrap().contains(&index) {
            return -1;
        }
        id
    }

    async fn cancel_local_order(&self, order_id: i32) {
        self.state.cancelled.lock().unwrap().push(order_id);
    }
}

#[async_trait::async_trait]
impl PositionsTracker for FakeClient {
    async fn get_executions(
        &self,
        _filter: ExecutionFilter,
    ) -> impl Stream<Item = Result<Executions, Error>> + Send + Unpin {
        futures::stream::iter(std::mem::take(&mut *self.state.executions.lock().unwrap()))
    }

    async fn get_all_open_orders(
        &self,
    ) -> impl Stream<Item = Result<Orders, Error>> + Send + Unpin {
        futures::stream::iter(std::mem::take(&mut *self.state.open_orders.lock().unwrap()))
    }

    async fn get_account_updates(
        &self,
        _account_id: &AccountId,
    ) -> impl Stream<Item = Result<AccountUpdate, Error>> + Send + Unpin {
        futures::stream::iter(std::mem::take(
            &mut *self.state.account_updates.lock().unwrap(),
        ))
    }

    async fn get_positions_multi(
        &self,
        _account_id: Option<&AccountId>,
        _model_code: Option<&ModelCode>,
    ) -> impl Stream<Item = Result<PositionUpdateMulti, Error>> + Send + Unpin {
        futures::stream::iter(std::mem::take(&mut *self.state.positions.lock().unwrap()))
    }
}

impl DataBroker for FakeClient {}

#[async_trait::async_trait]
impl OrderFeed for FakeClient {
    /// A live stream: it yields queued events and parks afterwards, so updates
    /// pushed after the controller subscribed still arrive.
    async fn order_updates(&self) -> impl Stream<Item = Result<OrderUpdate, Error>> + Send {
        OrderUpdateStream {
            state: self.state.clone(),
        }
    }
}

struct OrderUpdateStream {
    state: Arc<State>,
}

impl Unpin for OrderUpdateStream {}

impl Stream for OrderUpdateStream {
    type Item = Result<OrderUpdate, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut queue = self.state.order_updates.lock().unwrap();
        if let Some(item) = queue.pop_front() {
            return Poll::Ready(Some(item));
        }
        *self.state.order_update_waker.lock().unwrap() = Some(cx.waker().clone());
        // A push between the two locks would otherwise be lost.
        match queue.pop_front() {
            Some(item) => Poll::Ready(Some(item)),
            None => Poll::Pending,
        }
    }
}

#[async_trait::async_trait]
impl MarketDataFeed for FakeClient {
    #[allow(refining_impl_trait)]
    async fn get_realtime_bars<S: ContractScheduler + Send + Sync + 'static>(
        &self,
        contract: Contract,
        _what_to_show: ibapi::market_data::realtime::WhatToShow,
        _schedule: Arc<S>,
    ) -> impl Stream<Item = Result<Bar, Error>> + Send + Unpin + 'static {
        futures::stream::iter(
            self.state
                .bars
                .lock()
                .unwrap()
                .remove(&get_local_symbol(&contract))
                .unwrap_or_default(),
        )
    }
}

fn stream_error(value: &Value) -> Option<Error> {
    value
        .get("error")
        .and_then(Value::as_str)
        .map(|message| Error::InvalidArgument(message.to_string()))
}

/// Seeds a client from the scenario JSON shape the execution tests already use:
/// `account`, `positions`, `open_orders`, `executions` and a `prices` map.
impl FromJson for FakeClient {
    fn from_json(streams: &Value) -> Result<Self, JsonError> {
        let mut client = Self::new();

        if let Some(prices) = streams.get("prices").and_then(Value::as_object) {
            for (symbol, price) in prices {
                let price = price
                    .as_f64()
                    .ok_or_else(|| JsonError::expected(format!("prices.{symbol}"), "number"))?;
                client = client.with_price(symbol, price);
            }
        }

        if streams.get("account").is_some() {
            for cash in arr(streams, "account") {
                if let Some(error) = stream_error(cash) {
                    client
                        .state
                        .account_updates
                        .lock()
                        .unwrap()
                        .push(Err(error));
                    continue;
                }
                client = client.with_cash(&s(cash, "currency"), f(cash, "cash"));
            }
            client
                .state
                .account_updates
                .lock()
                .unwrap()
                .push(Ok(AccountUpdate::End));
        }

        if streams.get("positions").is_some() {
            for (index, p) in arr(streams, "positions").iter().enumerate() {
                if let Some(error) = stream_error(p) {
                    client.state.positions.lock().unwrap().push(Err(error));
                    continue;
                }
                let contract =
                    Contract::from_json(p).map_err(|e| e.prefix(format!("positions[{index}]")))?;
                client = client.with_position(contract, f(p, "qty"), f(p, "price"));
            }
            client
                .state
                .positions
                .lock()
                .unwrap()
                .push(Ok(PositionUpdateMulti::End));
        }

        if streams.get("open_orders").is_some() {
            let mut events = Vec::new();
            for (index, o) in arr(streams, "open_orders").iter().enumerate() {
                if let Some(error) = stream_error(o) {
                    events.push(Err(error));
                    continue;
                }
                let contract = Contract::from_json(o)
                    .map_err(|e| e.prefix(format!("open_orders[{index}]")))?;
                let mut order = market_order(Action::Buy, f(o, "qty"));
                order.perm_id = i(o, "perm_id") as i64;
                order.order_id = i(o, "order_id") as i32;
                order.order_ref = opt_s(o, "reference").unwrap_or_default();

                // `emit` sends only one half of the OrderData / OrderStatus pair:
                // "order", "status", or the default "both".
                let emit = opt_s(o, "emit").unwrap_or_else(|| "both".to_string());
                if emit != "status" {
                    events.push(Ok(Orders::OpenOrder(OrderData {
                        contract: contract.clone(),
                        order: order.clone(),
                        order_state: Default::default(),
                    })));
                }
                if emit != "order" {
                    let filled = o.get("filled").and_then(Value::as_f64).unwrap_or(0.0);
                    events.push(Ok(Orders::OrderStatus(OrderStatus {
                        order_id: order.order_id,
                        status: crate::common::status_kind(
                            &opt_s(o, "status").unwrap_or_else(|| "Submitted".to_string()),
                        ),
                        filled,
                        remaining: f(o, "qty") - filled,
                        perm_id: order.perm_id,
                        ..Default::default()
                    })));
                }
            }
            *client.state.open_orders.lock().unwrap() = events;
        }

        if streams.get("executions").is_some() {
            for (index, e) in arr(streams, "executions").iter().enumerate() {
                if let Some(error) = stream_error(e) {
                    client.state.executions.lock().unwrap().push(Err(error));
                    continue;
                }
                let execution = ExecutionData::from_json(e)
                    .map_err(|err| err.prefix(format!("executions[{index}]")))?;
                client = client.with_execution(execution);
            }
        }

        Ok(client)
    }
}

/// The consolidator stand-in for APIs that still take a `PriceSupplier`.
///
/// `FakeClient` mirrors the broker client and therefore only implements
/// [`PriceSource`] (the faked port). Some execution seams still accept the
/// consolidator, which is a [`PriceSupplier`](trading_app::market_data::traits::historical_data_supplier::PriceSupplier);
/// this adapter forwards those calls to the client's [`PriceSource`] so tests
/// never need a second fake.
pub struct FakeConsolidator {
    client: FakeClient,
}

impl FakeConsolidator {
    pub fn new(client: FakeClient) -> Self {
        Self { client }
    }

    /// Returns the wrapped client.
    pub fn client(&self) -> &FakeClient {
        &self.client
    }
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl PriceSupplier for FakeConsolidator {
    async fn get_current_price(
        &self,
        contract: Contract,
        vwap: bool,
        _generic_ticks: &[&str],
    ) -> Result<f64, String> {
        PriceSource::get_current_price(&self.client, &contract, vwap).await
    }

    #[cfg(not(feature = "backtest"))]
    async fn populate_historical_data(
        &self,
        _contract: &Contract,
        _config: &HistoricalDataConfig,
    ) -> Result<(), String> {
        Ok(())
    }
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl ContractBroker for FakeConsolidator {
    async fn get_validated_contract(&self, contract: &Contract) -> Option<Contract> {
        ContractBroker::get_validated_contract(&self.client, contract).await
    }

    async fn get_contract_details(&self, contract: &Contract) -> Option<ContractDetails> {
        ContractBroker::get_contract_details(&self.client, contract).await
    }
}
