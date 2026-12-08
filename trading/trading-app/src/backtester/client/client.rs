#![doc = r"The replay client: one run's market state, order book and settlement.

[`BacktestClient`] is the backtest lane's stand-in for the live
[`Client`](ibapi::Client). It carries the bar cursor, the slot's published
bars, the FX table and the per-strategy [`Accounts`], and implements every
port the core reads through: [`PriceSource`], [`ContractBroker`],
[`OrderRouter`] and, through [`Arc`], [`DataBroker`].

The client is single-threaded by design: a run owns it on its replay
thread, so its interior state uses [`RefCell`]/[`Cell`] rather than locks.
It must never be moved into a spawned task.

[`PriceSource`]: crate::broker::price_source::PriceSource
[`ContractBroker`]: crate::broker::contract_broker::ContractBroker
[`OrderRouter`]: crate::broker::order_router::OrderRouter
[`DataBroker`]: crate::broker::data_broker::DataBroker"]

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use chrono_tz::America::New_York;
use ibapi::contracts::{Contract, ExpirationDate};
use ibapi::orders::{Action, ExecutionData, Order};
use ibapi::prelude::{Currency, Exchange, SecurityType, Symbol};
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use sqlx::PgPool;

use crate::backtester::client::accounts::Accounts;
use crate::backtester::client::dataset::HistoricalData;
use crate::backtester::config::BacktestConfig;
use crate::backtester::helpers::fill_model::{
    FillEval, FillModel, ForexFillModel, evaluate, fill_model_for_order, forex_commission,
};
use crate::backtester::helpers::synthetic_executions::synthetic_execution;
use crate::contract::{HashContract, build_contract_from_stock, get_local_symbol};
use crate::database::crud::CRUDTrait;
use crate::database::db::DbDirect;
use crate::database::models::{
    AssetType, CurrentStockPositionsPrimaryKeys, CurrentStockPositionsUpdateKeys,
    StockTransactionsFullKeys,
};
use crate::database::models_crud::current_positions::current_positions::{
    CurrentPositionsOps, CurrentPositionsPrimaryKeys, CurrentPositionsUpdateKeys,
};
use crate::database::models_crud::historical_data::historical_data::HistoricalDataFullKeys;
use crate::database::models_crud::open_orders::open_orders::{
    OpenOrdersPrimaryKeys, OpenOrdersUpdateKeys,
};
use crate::database::models_crud::transactions::transactions::TransactionsFullKeys;
use crate::database::tables::DbTables;
use crate::execution::fx_backed_up_order::OrderStore;
use crate::execution::order_engine::OrderIBKR;
use crate::execution::settlement::apply_execution;
use crate::strategy::strategy::StrategyDetails;

/// The replay lane's [`Consolidator`]: the core facade bound to the replay
/// client instead of the live `ibapi::Client`.
///
/// [`Consolidator`]: crate::market_data::consolidator::Consolidator
pub type BacktestConsolidator = crate::market_data::consolidator::Consolidator<
    Arc<BacktestClient>,
    crate::schedule::contract_scheduler::IbkrContractScheduler,
>;

/// A fill intent parked for `fill_lag_bars` of the order's own bars.
///
/// While parked the order is visible as an optimistic `(-1, order_id)`
/// open-order row, so strategies can see their working orders.
struct PendingFill {
    /// Client-assigned order id.
    order_id: i32,
    /// Contract being traded; also the bar lookup key.
    contract: Contract,
    /// The submitted order.
    order: Order,
    /// Own printed bars still to wait before the first fill decision.
    bars_remaining: u64,
    /// The slot the order was booked in; the booking bar never decides a fill.
    booked_at: DateTime<Utc>,
    /// The order's fill policy; kept so stateful models survive re-evaluation.
    model: Box<dyn FillModel>,
}

/// One settled fill, handed to the caller for `on_fill` dispatch.
pub struct FillRecord {
    /// Strategy named by the order ref.
    pub strategy: String,
    /// The synthesized broker report.
    pub execution: ExecutionData,
}

/// The OCA book: numeric group ids plus their members.
#[derive(Default)]
struct OcaBook {
    /// Next numeric group id handed to `Order::oca_group`.
    next_group: i32,
    /// `(strategy, named oca_group)` to the numeric id.
    by_name: HashMap<(String, String), i32>,
    /// Settled/parked order id to its numeric group id.
    group_of: HashMap<i32, i32>,
}

/// The replay client.
pub struct BacktestClient {
    /// Postgres pool; only reached through a `DbDirect` write.
    pub(crate) pool: PgPool,
    /// Runtime handle used by the replay loop's synchronous entry points.
    pub(crate) handle: tokio::runtime::Handle,
    /// The run's knobs (slippage, commissions, fill lag).
    config: BacktestConfig,
    /// The run's bars and clock.
    dataset: HistoricalData,
    /// The current slot's bars by instrument.
    latest: RefCell<HashMap<HashContract<'static>, Arc<HistoricalDataFullKeys>>>,
    closes: RefCell<HashMap<HashContract<'static>, f64>>,
    /// FX rates to SGD, fixed defaults overridden by replayed forex bars.
    fx: RefCell<HashMap<(String, String), f64>>,
    /// Monotonic order id, starting at 1.
    next_order_id: Cell<i32>,
    /// Orders waiting on bars, lag or activation.
    pending: RefCell<Vec<PendingFill>>,
    /// Every live order by id (the client's book, not the row store).
    open_orders: RefCell<HashMap<i32, OrderIBKR>>,
    /// OCA group ids and membership.
    oca: RefCell<OcaBook>,
    /// Order ids that have filled, for parent/child eligibility.
    filled: RefCell<HashSet<i32>>,
    /// Fills settled since the last drain, in settlement order.
    settled: RefCell<Vec<FillRecord>>,
    /// Registered strategy details by name.
    details: RefCell<HashMap<String, StrategyDetails>>,
    /// The run's per-strategy accounts.
    accounts: Accounts,
    /// Parked FX-backed orders, when the run has a store.
    order_store: Option<Arc<OrderStore>>,
}

impl BacktestClient {
    /// Builds a client around `dataset`; `order_store` enables FX order release.
    pub fn new(
        pool: PgPool,
        handle: tokio::runtime::Handle,
        config: BacktestConfig,
        dataset: HistoricalData,
        order_store: Option<Arc<OrderStore>>,
    ) -> Self {
        Self {
            pool,
            handle,
            config,
            dataset,
            latest: RefCell::new(HashMap::new()),
            closes: RefCell::new(HashMap::new()),
            fx: RefCell::new(default_fx_map()),
            next_order_id: Cell::new(1),
            pending: RefCell::new(Vec::new()),
            open_orders: RefCell::new(HashMap::new()),
            oca: RefCell::new(OcaBook {
                next_group: 1,
                ..Default::default()
            }),
            filled: RefCell::new(HashSet::new()),
            settled: RefCell::new(Vec::new()),
            details: RefCell::new(HashMap::new()),
            accounts: Accounts::new(),
            order_store,
        }
    }

    /// The replay clock, falling back to the first bar before the loop starts.
    pub fn now(&self) -> Option<DateTime<Utc>> {
        self.dataset.now().or_else(|| self.dataset.first_time())
    }

    /// The run's accounts.
    pub fn accounts(&self) -> &Accounts {
        &self.accounts
    }

    /// The run's bars and clock.

    pub fn dataset(&self) -> &HistoricalData {
        &self.dataset
    }

    /// Registers a strategy's details for FX and fill routing.
    pub fn register(&self, details: StrategyDetails) {
        self.details
            .borrow_mut()
            .insert(details.name.clone(), details);
    }

    /// Whether `warm_up_data` is still running.
    pub fn warm_up(&self) -> bool {
        self.dataset.warm_up()
    }

    /// The next slot, advancing the clock and the per-instrument bar map.
    pub fn get_next_bars(&self) -> Option<Vec<Option<HistoricalDataFullKeys>>> {
        let slot = self.dataset.next_bars()?.to_vec();
        if let Some(time) = slot
            .iter()
            .flatten()
            .map(HistoricalDataFullKeys::get_time)
            .max()
        {
            self.dataset.publish(time);
        }
        {
            let mut latest = self.latest.borrow_mut();
            latest.clear();
            let mut closes = self.closes.borrow_mut();
            for bar in slot.iter().flatten() {
                let key = HashContract::new(contract_for(bar));
                latest.insert(key.clone(), Arc::new(bar.clone()));
                let close = bar.get_price();
                if close != 0.0 && close != -1.0 {
                    closes.insert(key, close);
                }
            }
        }
        self.refresh_fx(&slot);
        Some(slot)
    }

    /// Settles every parked order the slot's bars decide, returning every fill
    /// settled since the last drain (parked and immediate, in settlement order).
    ///
    /// Fills are decided against the slot's own bars only: a contract without
    /// a bar at the current clock neither advances its lag nor fills. OCA
    /// siblings are dropped according to the parent/child rules after each
    /// settle.
    pub async fn drain_fills(&self) -> Vec<FillRecord> {
        let Some(now) = self.now() else {
            return Vec::new();
        };
        let mut decided: Vec<(i32, Contract, Order, f64, f64, DateTime<Utc>)> = Vec::new();
        let mut expired: Vec<i32> = Vec::new();
        {
            let mut pending = self.pending.borrow_mut();
            let latest = self.latest.borrow();
            pending.retain_mut(|pf| {
                let Some(bar) = latest.get(&HashContract::borrowed(&pf.contract)).cloned() else {
                    return true; // no own bar this slot — doesn't count
                };
                if bar.get_time() != now || bar.get_time() <= pf.booked_at {
                    return true;
                }
                if let Some(start) = active_time(&pf.order.active_start_time) {
                    if now < start {
                        return true; // not yet active — keep the lag untouched
                    }
                }
                if let Some(stop) = active_time(&pf.order.active_stop_time) {
                    if now > stop {
                        expired.push(pf.order_id);
                        return false;
                    }
                }
                if !self.parent_allows(&pf.order) {
                    return true;
                }
                if pf.bars_remaining > 0 {
                    pf.bars_remaining -= 1;
                    if pf.bars_remaining > 0 {
                        return true; // still inside the lag
                    }
                }
                match evaluate(&mut *pf.model, &bar) {
                    FillEval::Fill { price } => {
                        decided.push((
                            pf.order_id,
                            pf.contract.clone(),
                            pf.order.clone(),
                            signed_qty(&pf.order),
                            price,
                            bar.get_time(),
                        ));
                        false
                    }
                    FillEval::Rest => true,
                }
            });
        }
        for order_id in expired {
            self.cancel_order(order_id).await;
        }

        for (order_id, contract, order, qty, price, time) in decided {
            self.settle_fill(order_id, &contract, &order, qty, price, time).await;
            self.drop_oca_siblings(order_id).await;
        }
        std::mem::take(&mut *self.settled.borrow_mut())
    }

    /// Books an order, filling it now when the slot allows, else parking it.
    pub async fn book_order(&self, order_ibkr: &OrderIBKR) -> i32 {
        let order_id = self.next_order_id.get();
        self.next_order_id.set(order_id + 1);

        let contract = order_ibkr.contract().clone();
        let mut order = order_ibkr.order().clone();
        let strat = strategy_name(&order.order_ref).to_string();
        self.register_oca(&strat, order_id, &mut order);
        self.open_orders.borrow_mut().insert(
            order_id,
            OrderIBKR::new(
                contract.clone(),
                order.clone(),
                order_ibkr.references_parent_order(),
            ),
        );

        let now = self.now().unwrap_or_else(Utc::now);
        if let Some(stop) = active_time(&order.active_stop_time) {
            if now > stop {
                self.cancel_order(order_id).await;
                return order_id;
            }
        }
        let active = active_time(&order.active_start_time).is_none_or(|start| now >= start);
        let model = fill_model_for_order(&order, self.config.slippage_bps);
        let bar = self
            .latest
            .borrow()
            .get(&HashContract::borrowed(&contract))
            .cloned();

        // FX conversions have no venue bars: settle at the resolved rate.
        if active
            && bar.is_none()
            && contract.security_type == Some(SecurityType::ForexPair)
            && !self.is_fx_strategy(&strat)
            && self.parent_allows(&order)
        {
            match self.price(&contract) {
                Ok(rate) => {
                    let price = ForexFillModel::new(rate).fill();
                    let qty = signed_qty(&order);
                    self.settle_fill(order_id, &contract, &order, qty, price, now).await;
                    self.drop_oca_siblings(order_id).await;
                    return order_id;
                }
                Err(e) => tracing::warn!(
                    "BacktestClient: FX rate unavailable for {}: {e}",
                    get_local_symbol(&contract)
                ),
            }
        }

        if !active || self.config.fill_lag_bars > 0 || bar.is_none() || !self.parent_allows(&order)
        {
            self.park(order_id, &contract, &order, model).await;
            return order_id;
        }

        let bar = bar.expect("checked above");
        let mut model = model;
        match evaluate(&mut *model, &bar) {
            FillEval::Fill { price } if self.config.fill_lag_bars == 0 => {
                let qty = signed_qty(&order);
                self.settle_fill(order_id, &contract, &order, qty, price, bar.get_time()).await;
                self.drop_oca_siblings(order_id).await;
            }
            _ => self.park(order_id, &contract, &order, model).await,
        }
        order_id
    }

    /// Cancels a parked order; cancelling an unknown or filled id is a no-op.
    pub async fn cancel_order(&self, order_id: i32) {
        let removed = {
            let mut pending = self.pending.borrow_mut();
            let before = pending.len();
            pending.retain(|pf| pf.order_id != order_id);
            pending.len() != before
        };
        self.open_orders.borrow_mut().remove(&order_id);
        self.oca.borrow_mut().group_of.remove(&order_id);
        if !removed {
            return;
        }
        self.delete_pending_row(order_id).await;
    }

    /// The resolved price for `contract`: the slot close, else the FX table.
    pub fn price(&self, contract: &Contract) -> Result<f64, String> {
        if let Some(&close) = self.closes.borrow().get(&HashContract::borrowed(contract)) {
            return Ok(close);
        }
        if let Some(rate) = self.fx_rate(contract) {
            return Ok(rate);
        }
        Err(format!(
            "BacktestClient: no published close for {} (slow path not yet implemented)",
            contract.symbol
        ))
    }

    /// Records the optimistic `(-1, order_id)` row and parks `model`.
    async fn park(&self, order_id: i32, contract: &Contract, order: &Order, model: Box<dyn FillModel>) {
        let asset_type = AssetType::from_str(&contract.security_type);
        let pk = OpenOrdersPrimaryKeys::new(&asset_type, -1, order_id);
        let uk = OpenOrdersUpdateKeys::new(&asset_type, contract, order);
        let mut db = DbDirect::connect(&self.pool);
        (async {
            if let Err(e) = db.open_orders(&asset_type).create_or_update(&pk, &uk).await {
                tracing::error!("BacktestClient: create pending open-order row failed: {e:?}");
            }
        }).await;
        self.pending.borrow_mut().push(PendingFill {
            order_id,
            contract: contract.clone(),
            order: order.clone(),
            bars_remaining: self.config.fill_lag_bars,
            booked_at: self.now().unwrap_or_else(Utc::now),
            model,
        });
    }

    /// Settles a decided fill and returns its synthetic report.
    async fn settle_fill(
        &self,
        order_id: i32,
        contract: &Contract,
        order: &Order,
        fill_qty: f64,
        fill_price: f64,
        time: DateTime<Utc>,
    ) -> ExecutionData {
        if contract.security_type == Some(SecurityType::ForexPair) {
            return self.settle_fx_fill(order_id, contract, order, fill_qty, fill_price, time).await;
        }
        let strat = strategy_name(&order.order_ref).to_string();
        let fees = self
            .config
            .commission_model
            .get_commission(fill_qty, fill_price);
        let fees_decimal = Decimal::from_f64(fees).unwrap_or(Decimal::ZERO);
        let pool = self.pool.clone();
        let contract_owned = contract.clone();
        let action = order.action.clone();
        let strat_owned = strat.clone();

        let execution = (async move {
            let mut execution = synthetic_execution(
                order_id,
                &contract_owned,
                &action,
                fill_qty,
                fill_price,
                time,
                &strat_owned,
            );
            execution.execution.perm_id = order_id as i64;
            let mut db = DbDirect::connect(&pool);
            if let Err(e) = apply_execution(
                &mut db,
                &StrategyDetails::new(1, strat_owned.clone(), false, false),
                &execution,
                time,
                fees_decimal,
            )
            .await
            {
                tracing::error!("BacktestClient: apply execution failed: {e:?}");
            }
            // The replay charges commission in cash, as the in-memory lane does.
            if fees_decimal != Decimal::ZERO {
                let currency = contract_owned.currency.to_string();
                let pk = CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
                    strategy: strat_owned.clone(),
                    stock: format!("CASH:{currency}"),
                    primary_exchange: String::new(),
                    currency: currency.clone(),
                });
                let uk = CurrentPositionsUpdateKeys::Stock(CurrentStockPositionsUpdateKeys {
                    quantity: Some(-fees),
                    avg_price: Some(0.0),
                    last_updated: None,
                });
                let mut db = DbDirect::connect(&pool);
                if let Err(e) = db
                    .current_positions(&AssetType::Stock)
                    .update_positions_additive(pk, uk)
                    .await
                {
                    tracing::error!("BacktestClient: commission cash leg failed: {e:?}");
                }
            }
            execution
        }).await;

        self.filled.borrow_mut().insert(order_id);
        self.open_orders.borrow_mut().remove(&order_id);
        self.delete_pending_row(order_id).await;
        tracing::info!(
            "BacktestClient FILL bt-{order_id}: {} {} {} @ {} (fees {}), strat {}",
            contract.symbol,
            order.action,
            fill_qty,
            fill_price,
            fees_decimal,
            strat,
        );
        self.settled.borrow_mut().push(FillRecord {
            strategy: strat,
            execution: execution.clone(),
        });
        execution
    }

    /// Settles a `ForexPair` fill as a currency conversion.
    async fn settle_fx_fill(
        &self,
        order_id: i32,
        contract: &Contract,
        order: &Order,
        fill_qty: f64,
        fill_price: f64,
        time: DateTime<Utc>,
    ) -> ExecutionData {
        let strat = strategy_name(&order.order_ref).to_string();
        let base = contract.symbol.to_string();
        let quote = contract.currency.to_string();
        let fees = forex_commission((fill_qty * fill_price).abs());
        let fees_decimal = Decimal::from_f64(fees).unwrap_or(Decimal::ZERO);
        // IBKR bills the conversion in the account's base currency (SGD).
        let fees_sgd = if quote == "SGD" {
            fees
        } else {
            fees / fill_price
        };
        let counter_qty = -(fill_qty * fill_price);
        let base_delta = fill_qty - fees_sgd;
        let pool = self.pool.clone();
        let contract_owned = contract.clone();
        let action = order.action.clone();
        let strat_owned = strat.clone();
        let base_owned = base.clone();
        let quote_owned = quote.clone();

        let execution = (async move {
            let mut db = DbDirect::connect(&pool);
            let tx = TransactionsFullKeys::Stock(StockTransactionsFullKeys {
                strategy: strat_owned.clone(),
                execution_id: format!("bt-{order_id}"),
                order_perm_id: order_id as i64,
                stock: get_local_symbol(&contract_owned),
                primary_exchange: contract_owned.primary_exchange.to_string(),
                currency: contract_owned.currency.to_string(),
                time,
                price: fill_price,
                quantity: fill_qty,
                fees: fees_decimal,
            });
            if let Err(e) = db.transactions(&AssetType::ForexPair).create(&tx).await {
                tracing::error!("BacktestClient: write FX transaction failed: {e:?}");
            }
            for (cash, delta) in [(&base_owned, base_delta), (&quote_owned, counter_qty)] {
                let mut db = DbDirect::connect(&pool);
                let pk = CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
                    strategy: strat_owned.clone(),
                    stock: format!("CASH:{cash}"),
                    primary_exchange: String::new(),
                    currency: cash.clone(),
                });
                let uk = CurrentPositionsUpdateKeys::Stock(CurrentStockPositionsUpdateKeys {
                    quantity: Some(delta),
                    avg_price: Some(1.0),
                    last_updated: None,
                });
                if let Err(e) = db
                    .current_positions(&AssetType::Stock)
                    .update_positions_additive(pk, uk)
                    .await
                {
                    tracing::error!("BacktestClient: CASH:{cash} FX leg failed: {e:?}");
                }
            }
            synthetic_execution(
                order_id,
                &contract_owned,
                &action,
                fill_qty,
                fill_price,
                time,
                &strat_owned,
            )
        }).await;

        self.filled.borrow_mut().insert(order_id);
        self.open_orders.borrow_mut().remove(&order_id);
        self.delete_pending_row(order_id).await;
        tracing::info!(
            "BacktestClient FX FILL bt-{order_id}: {} {} {} @ {} (fees {}), strat {}",
            get_local_symbol(contract),
            order.action,
            fill_qty,
            fill_price,
            fees_decimal,
            strat,
        );
        self.release_backed_up_orders(&strat, &quote).await;
        self.settled.borrow_mut().push(FillRecord {
            strategy: strat,
            execution: execution.clone(),
        });
        execution
    }

    /// Re-submits the parked stock orders the credited `currency` can afford.
    async fn release_backed_up_orders(&self, strategy: &str, currency: &str) {
        let Some(store) = self.order_store.as_ref() else {
            return;
        };
        let pk = CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
            strategy: strategy.to_string(),
            stock: format!("CASH:{currency}"),
            primary_exchange: String::new(),
            currency: currency.to_string(),
        });
        let mut db = DbDirect::connect(&self.pool);
        let budget = match db.current_positions(&AssetType::Stock).read(&pk).await {
            Ok(Some(row)) => row.get_qty(),
            Ok(None) => return,
            Err(e) => {
                tracing::error!("BacktestClient: read CASH:{currency} budget failed: {e:?}");
                return;
            }
        };
        if budget <= 0.0 {
            return;
        }
        let ready = match store.remove_all_valid_orders(strategy, currency, budget) {
            Ok(ready) => ready,
            Err(e) => {
                tracing::error!("BacktestClient: release parked orders failed: {e:?}");
                return;
            }
        };
        for mut order in ready {
            order.update_strategy(strategy.to_string());
            Box::pin(self.book_order(&order)).await;
        }
    }

    /// Whether the parent of `order` has already filled.
    fn parent_allows(&self, order: &Order) -> bool {
        order.parent_id == 0 || self.filled.borrow().contains(&order.parent_id)
    }

    /// Whether `strategy` allocates `CASH:` rows itself.
    fn is_fx_strategy(&self, strategy: &str) -> bool {
        self.details
            .borrow()
            .get(strategy)
            .is_some_and(|d| d.is_fx_strategy)
    }

    /// Resolves `order`'s OCA group, rewriting the stored `oca_group` to its id.
    fn register_oca(&self, strategy: &str, order_id: i32, order: &mut Order) -> i32 {
        let key = if !order.oca_group.is_empty() {
            Some((strategy.to_string(), order.oca_group.clone()))
        } else if order.parent_id != 0 {
            Some((strategy.to_string(), format!("parent:{}", order.parent_id)))
        } else {
            None
        };

        let mut book = self.oca.borrow_mut();
        let group = match key {
            Some(key) => {
                let id = match book.by_name.get(&key) {
                    Some(&id) => id,
                    None => {
                        let id = book.next_group;
                        book.next_group += 1;
                        book.by_name.insert(key, id);
                        id
                    }
                };
                order.oca_group = id.to_string();
                id
            }
            None => 0,
        };
        if group != 0 {
            book.group_of.insert(order_id, group);
        }
        group
    }

    /// Drops the OCA siblings a fill cancels, keeping the group's parent.
    async fn drop_oca_siblings(&self, filled: i32) {
        let group = self.oca.borrow_mut().group_of.remove(&filled).unwrap_or(0);
        if group == 0 {
            return;
        }
        let members: Vec<i32> = self
            .oca
            .borrow()
            .group_of
            .iter()
            .filter(|(_, g)| **g == group)
            .map(|(id, _)| *id)
            .collect();
        let parent_of_filled = self
            .open_orders
            .borrow()
            .get(&filled)
            .map(|o| o.order().parent_id)
            .unwrap_or(0);
        let is_parent = members.iter().any(|m| {
            self.open_orders
                .borrow()
                .get(m)
                .is_some_and(|o| o.order().parent_id == filled)
        });
        if is_parent {
            return;
        }
        for member in members {
            if member != filled && !(parent_of_filled != 0 && member == parent_of_filled) {
                self.cancel_order(member).await;
            }
        }
    }

    /// Deletes the optimistic `(-1, order_id)` rows in both asset tables.
    async fn delete_pending_row(&self, order_id: i32) {
        for asset_type in [AssetType::Stock, AssetType::Option] {
            let pk = OpenOrdersPrimaryKeys::new(&asset_type, -1, order_id);
            let mut db = DbDirect::connect(&self.pool);
            (async {
                if let Err(e) = db.open_orders(&asset_type).delete(&pk).await {
                    tracing::error!("BacktestClient: delete pending open-order row failed: {e:?}");
                }
            }).await;
        }
    }

    /// The fixed FX table rate for `contract`, in the contract's direction.
    fn fx_rate(&self, contract: &Contract) -> Option<f64> {
        if contract.security_type != Some(SecurityType::ForexPair) {
            return None;
        }
        let base = contract.symbol.to_string();
        let quote = contract.currency.to_string();
        let fx = self.fx.borrow();
        if let Some(&rate) = fx.get(&(base.clone(), quote.clone())) {
            return Some(rate);
        }
        match fx.get(&(quote, base)) {
            Some(&rate) if rate != 0.0 => Some(1.0 / rate),
            _ => None,
        }
    }

    /// Overwrites the FX table with the slot's replayed forex bars.
    fn refresh_fx(&self, slot: &[Option<HistoricalDataFullKeys>]) {
        let mut fx = self.fx.borrow_mut();
        for bar in slot.iter().flatten() {
            if let HistoricalDataFullKeys::Forex(forex) = bar {
                let close = bar.get_price();
                if close > 0.0 {
                    if let Some((base, quote)) = forex.pair.split_once('/') {
                        fx.insert((base.to_string(), quote.to_string()), close);
                    }
                }
            }
        }
    }
}

/// Signed fill quantity (`+` buy, `-` sell).
fn signed_qty(order: &Order) -> f64 {
    if matches!(order.action, Action::Buy) {
        order.total_quantity
    } else {
        -order.total_quantity
    }
}

/// Strategy name for an order ref; the part before the first `:`.
fn strategy_name(order_ref: &str) -> &str {
    order_ref.split(':').next().unwrap_or(order_ref)
}

/// Parses an IBKR `active_*_time` string in New York time.
fn active_time(value: &str) -> Option<DateTime<Utc>> {
    if value.is_empty() {
        return None;
    }
    let naive = NaiveDateTime::parse_from_str(value, "%Y%m%d-%H:%M:%S")
        .or_else(|_| NaiveDateTime::parse_from_str(value, "%Y%m%d %H:%M:%S"))
        .ok()?;
    New_York
        .from_local_datetime(&naive)
        .earliest()
        .map(|t| t.with_timezone(&Utc))
}

/// Rebuilds the contract a bar belongs to, for the slot map key.
fn contract_for(bar: &HistoricalDataFullKeys) -> Contract {
    match bar {
        HistoricalDataFullKeys::Stock(v) => {
            build_contract_from_stock(&v.stock, &v.primary_exchange, &v.currency)
        }
        HistoricalDataFullKeys::Options(v) => {
            let mut contract = Contract::option(
                &v.stock,
                ExpirationDate::from_str(&v.expiry)
                    .expect("Expected to be able to represent expiry as ExpirationDate"),
                v.strike,
                match v.option_type {
                    crate::database::models::OptionType::Put => ibapi::contracts::OptionRight::Put,
                    crate::database::models::OptionType::Call => {
                        ibapi::contracts::OptionRight::Call
                    }
                },
            );
            contract.primary_exchange = Exchange::from(v.primary_exchange.as_str());
            contract.currency = Currency::from(v.currency.as_str());
            contract.multiplier = Some(v.multiplier.clone());
            contract
        }
        HistoricalDataFullKeys::Forex(v) => {
            let (base, quote) = v.pair.split_once('/').unwrap_or((&v.pair, "SGD"));
            Contract {
                symbol: Symbol::new(base),
                security_type: Some(SecurityType::ForexPair),
                exchange: "IDEALPRO".into(),
                currency: Currency::from(quote),
                ..Default::default()
            }
        }
    }
}

/// Fixed FX rates to SGD, ~2026-08-26; reversed pairs are inverted.
fn default_fx_map() -> HashMap<(String, String), f64> {
    let rates: &[(&str, f64)] = &[
        ("USD", 1.2713),
        ("EUR", 1.4819),
        ("GBP", 1.7287),
        ("JPY", 0.007983),
        ("CNY", 0.1891),
        ("HKD", 0.1622),
        ("AUD", 0.9132),
        ("NZD", 0.7564),
        ("CAD", 0.9163),
        ("CHF", 1.5794),
        ("SEK", 0.1335),
        ("NOK", 0.1360),
        ("DKK", 0.1982),
        ("PLN", 0.3437),
        ("CZK", 0.06142),
        ("HUF", 0.004092),
        ("RON", 0.2819),
        ("BGN", 0.7577),
        ("RUB", 0.01506),
        ("TRY", 0.02641),
        ("ILS", 0.4267),
        ("AED", 0.3462),
        ("SAR", 0.3383),
        ("QAR", 0.3488),
        ("KWD", 4.1182),
        ("BHD", 3.3724),
        ("OMR", 3.3066),
        ("JOD", 1.7932),
        ("EGP", 0.02532),
        ("ZAR", 0.07975),
        ("NGN", 0.0009374),
        ("KES", 0.009823),
        ("GHS", 0.1136),
        ("MAD", 0.1375),
        ("DZD", 0.009554),
        ("TND", 0.4386),
        ("INR", 0.01332),
        ("IDR", 0.00007154),
        ("MYR", 0.3158),
        ("THB", 0.03877),
        ("PHP", 0.02063),
        ("VND", 0.00004870),
        ("KRW", 0.0009185),
        ("TWD", 0.03995),
        ("PKR", 0.004579),
        ("BDT", 0.01035),
        ("LKR", 0.003870),
        ("NPR", 0.008333),
        ("KHR", 0.0003143),
        ("MMK", 0.0006055),
        ("BND", 1.0011),
        ("MOP", 0.1575),
        ("SGD", 1.0),
        ("MXN", 0.07502),
        ("BRL", 0.2469),
        ("ARS", 0.0008396),
        ("CLP", 0.001382),
        ("COP", 0.0004109),
        ("PEN", 0.3793),
        ("UYU", 0.03163),
    ];
    rates
        .iter()
        .map(|(base, rate)| ((base.to_string(), "SGD".to_string()), *rate))
        .collect()
}
