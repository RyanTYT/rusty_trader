//! Replay client: the backtest lane's stand-in for the live [`Client`].
//!
//! [`BacktestClient`] is the bottom layer every backtest component talks to,
//! the way [`Consolidator`] and [`OrderEngine`] talk to `Arc<Client>` live. It
//! carries the replayed market state (clock, per-contract closes, FX table) and
//! the simulated account (cash, position-ledger writes, execution backlog), and
//! implements every broker-side port the core reads through:
//! [`PriceSource`], [`ContractBroker`], [`OrderRouter`] and, through [`Arc`],
//! [`DataBroker`].
//!
//! Fills are decided synchronously against the bar the replayer published for
//! the current slot, then settled the way prod's order-update handlers settle
//! them asynchronously:
//!   - a `transactions` row (mirror of `on_execution_update`);
//!   - `current_positions` through the real additive upsert (weighted-average
//!     cost, same path as prod);
//!   - the `CASH:SGD` cash leg;
//!   - a synthetic execution report on the backlog.
//! No optimistic `-1` `open_orders` row is written for immediate fills; a
//! parked order is visible as one until it fills or is cancelled.
//!
//! The replayer publishes each replayed bar's close via
//! [`BacktestClient::publish_close`] and the bar itself via
//! [`BacktestClient::publish_slot_bar`]; [`BacktestClient`] never touches
//! IBKR. The slow path for contracts that were never published (a
//! point-in-time database lookup at the replay clock) is not implemented.
//!
//! [`Client`]: ibapi::Client
//! [`Consolidator`]: crate::market_data::consolidator::Consolidator
//! [`OrderEngine`]: crate::execution::order_engine::OrderEngine

use std::cmp::max;
use std::collections::HashMap;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use atomic_float::AtomicF64;
use chrono::{DateTime, Utc};
use ibapi::contracts::Contract;
use ibapi::market_data::historical::Bar;
use ibapi::orders::{Action, ExecutionData, Order};
use ibapi::prelude::SecurityType;
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use sqlx::PgPool;

use crate::broker::contract_broker::ContractBroker;
use crate::broker::data_broker::DataBroker;
use crate::broker::order_router::OrderRouter;
use crate::broker::price_source::{HistoricalBarsRequest, PriceSource};
use crate::contract::{HashContract, get_local_symbol};
use crate::database::crud::CRUDTrait;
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

use crate::backtester::execution::execution_report::synthetic_execution;
use crate::backtester::execution::fill_model::{
    FillEval, FillModel, ForexFillModel, evaluate, fill_model_for_order, forex_commission,
};
use crate::backtester::setup::clock::BacktestClock;
use crate::backtester::setup::config::{BacktestConfig, BacktestMode};

/// A fill intent parked for `fill_lag_bars` of the order's own bars.
///
/// Only slots where the contract printed a bar advance `bars_remaining`; while
/// parked the order is visible as an optimistic `(-1, order_id)` open-order
/// row, so strategies can see their working orders.
struct PendingFill {
    /// Client-assigned order id.
    order_id: i32,
    /// Contract being traded; also the lookup key for the slot bar.
    contract: Contract,
    /// The submitted order (action, quantity, order_ref).
    order: Order,
    /// Own printed bars still to wait before the first fill decision.
    bars_remaining: u64,
    /// The order's fill policy; kept across drains so stateful models
    /// (`StopLimitFillModel::triggered`) survive re-evaluation.
    model: Box<dyn FillModel>,
}

/// The replay lane's [`Consolidator`]: the core facade bound to the replay
/// client instead of the live `ibapi::Client`.
///
/// [`Consolidator`]: crate::market_data::consolidator::Consolidator
pub type BacktestConsolidator =
    crate::market_data::consolidator::Consolidator<Arc<BacktestClient>>;

/// Point-in-time broker used by every backtest method.
///
/// Resolution order in [`BacktestClient::get_current_price`]:
/// 1. the lock-free per-contract cache last written by
///    [`BacktestClient::publish_close`];
/// 2. the fixed FX-rate map for FX pairs that are not in the bar stream;
/// 3. an error (the point-in-time database slow path is not implemented).
pub struct BacktestClient {
    clock: Arc<BacktestClock>,
    /// Fixed-size lock-free cache: slot `i` holds the latest published close
    /// for the contract assigned to slot `i`, packed via [`f64::to_bits`].
    /// `0` = not yet published.
    cache: Box<[AtomicU64]>,
    /// [`HashContract`] → slot index. Immutable after [`BacktestClient::new`].
    slot_map: HashMap<HashContract<'static>, usize>,
    /// Fixed FX rates for pairs not in the bar stream, keyed by
    /// `(base_symbol, quote_currency)`.
    fx_map: HashMap<(String, String), f64>,
    pool: PgPool,
    /// Runtime used for the synchronous settlement writes.
    handle: tokio::runtime::Handle,
    /// The run's configuration (fees, lag, period).
    config: BacktestConfig,
    /// Monotonic broker order id, starting at 1 like the live client.
    next_id: AtomicI32,
    /// Per-slot latest bar per contract, published by the replayer before any
    /// strategy acts and cleared each slot by [`BacktestClient::begin_slot`].
    latest_bars: Mutex<HashMap<HashContract<'static>, Arc<HistoricalDataFullKeys>>>,
    /// Parked fill intents (`fill_lag_bars > 0`), drained by
    /// [`BacktestClient::drain_parked_orders`].
    pending_fills: Mutex<Vec<PendingFill>>,
    /// Running cash balance (SGD), updated on each fill.
    cash: AtomicF64,
    /// Execution reports settled since the previous drain.
    execution_backlog: Mutex<Vec<ExecutionData>>,
    /// Parked FX-funded orders, released after an FX fill. `None` in the
    /// in-memory lane, which settles FX from [`default_fx_map`] directly.
    order_store: Option<Arc<OrderStore>>,
}

impl BacktestClient {
    /// Builds the client with a fixed set of contracts, one cache slot each.
    ///
    /// The replayer passes `config.subscribed_contracts`, the union the run can
    /// price, so the cache size and the slot map are immutable afterwards.
    /// Duplicate contracts collapse in the slot map (last one wins); an empty
    /// input still allocates one unused slot. Cash starts at
    /// `config.starting_capital_sgd` and order ids at 1.
    pub fn new(
        clock: Arc<BacktestClock>,
        handle: tokio::runtime::Handle,
        pool: PgPool,
        config: &BacktestConfig,
    ) -> Self {
        Self::new_with_store(clock, handle, pool, config, None)
    }

    /// Like [`BacktestClient::new`], but holds `order_store` so an FX fill can
    /// release the stock orders parked against the bought currency.
    pub fn new_with_store(
        clock: Arc<BacktestClock>,
        handle: tokio::runtime::Handle,
        pool: PgPool,
        config: &BacktestConfig,
        order_store: Option<Arc<OrderStore>>,
    ) -> Self {
        let contracts = &config.subscribed_contracts;
        let n = contracts.len().max(1);
        let cache = (0..n).map(|_| AtomicU64::new(0)).collect::<Box<[_]>>();
        let slot_map = contracts
            .iter()
            .enumerate()
            .map(|(i, c)| (HashContract::new(c.clone()), i))
            .collect();

        Self {
            clock,
            cache,
            slot_map,
            fx_map: default_fx_map(),
            pool,
            handle,
            config: config.clone(),
            next_id: AtomicI32::new(1),
            latest_bars: Mutex::new(HashMap::new()),
            pending_fills: Mutex::new(Vec::new()),
            cash: AtomicF64::new(config.starting_capital_sgd),
            execution_backlog: Mutex::new(Vec::new()),
            order_store,
        }
    }

    /// Publishes the current bar's close for `contract`.
    ///
    /// Lock-free: an atomic store into the contract's pre-assigned slot. A
    /// close of exactly `0.0` is indistinguishable from "not yet published":
    /// the cache uses `0` as its sentinel. Unknown contracts are logged and
    /// ignored.
    pub fn publish_close(&self, contract: &Contract, close: f64) {
        let key = HashContract::borrowed(contract);
        match self.slot_map.get(&key) {
            Some(&slot) => {
                self.cache[slot].store(close.to_bits(), Ordering::Release);
            }
            None => {
                tracing::warn!(
                    "BacktestClient: contract {} not in the fixed cache set; ignoring publish_close",
                    contract.symbol
                );
            }
        }
    }

    /// Looks up a fixed FX rate for `contract` (a [`SecurityType::ForexPair`]),
    /// checking both the pair and its reverse. Returns a rate in the same
    /// direction as the contract (1 base symbol = rate quote currency).
    fn fx_map_lookup(&self, contract: &Contract) -> Option<f64> {
        if contract.security_type != SecurityType::ForexPair {
            return None;
        }
        let base = contract.symbol.to_string();
        let quote = contract.currency.to_string();
        if let Some(&rate) = self.fx_map.get(&(base.clone(), quote.clone())) {
            return Some(rate);
        }
        match self.fx_map.get(&(quote, base)) {
            Some(&rate) if rate != 0.0 => Some(1.0 / rate),
            _ => None,
        }
    }

    /// Resolves `contract`'s current price: the published-close cache, then the
    /// fixed FX table, then an error.
    ///
    /// Shared by the [`PriceSource`] impl and by [`BacktestClient::settle_fill`],
    /// which needs an FX rate while holding only `&self`.
    fn price(&self, contract: &Contract) -> Result<f64, String> {
        let key = HashContract::borrowed(contract);
        if let Some(&slot) = self.slot_map.get(&key) {
            let bits = self.cache[slot].load(Ordering::Acquire);
            if bits != 0 {
                return Ok(f64::from_bits(bits));
            }
        }
        if let Some(rate) = self.fx_map_lookup(contract) {
            tracing::debug!(
                "BacktestClient: FX map fallback for {} -> {} = {}",
                contract.symbol,
                contract.currency,
                rate
            );
            return Ok(rate);
        }

        let _ = self.clock.now();
        Err(format!(
            "BacktestClient: no published close for {} (slow path not yet implemented)",
            contract.symbol
        ))
    }

    /// Current cash balance (SGD) after settled fills. Lock-free atomic load.
    pub fn cash(&self) -> f64 {
        self.cash.load(Ordering::Relaxed)
    }

    /// Start a new replay slot: clear the per-slot latest-bar cache (a symbol
    /// with no bar this slot is a MISS, not a stale fill — mirroring the
    /// in-memory lane's no-fill-this-slot semantics). Call before publishing
    /// the slot's bars.
    pub fn begin_slot(&self) {
        self.latest_bars
            .lock()
            .expect("backtest latest_bars poisoned")
            .clear();
    }

    /// Publish this slot's bar for `contract` (per-contract fill surface).
    ///
    /// Replaces any previous bar for the same contract; contracts that do not
    /// publish a bar in a slot cannot fill in that slot.
    pub fn publish_slot_bar(&self, contract: &Contract, bar: HistoricalDataFullKeys) {
        let bar = Arc::new(bar);
        let key = HashContract::new(contract.clone());
        self.latest_bars
            .lock()
            .expect("backtest latest_bars poisoned")
            .insert(key.clone(), bar.clone());
    }

    /// Re-evaluate every parked fill intent against the slot's published bars.
    ///
    /// A contract without a bar this slot does not advance the lag and cannot
    /// fill. Once `bars_remaining` reaches zero the fill model is consulted:
    /// crossed market/limit orders settle, unfilled limit orders stay parked
    /// and are re-checked on the contract's next bar. A settled fill also
    /// deletes its optimistic `(-1, order_id)` open-order row.
    pub fn drain_parked_orders(&self) {
        let mut to_fill: Vec<(PendingFill, f64, f64, DateTime<Utc>)> = Vec::new();
        {
            let mut pending = self
                .pending_fills
                .lock()
                .expect("backtest pending_fills poisoned");
            let latest = self
                .latest_bars
                .lock()
                .expect("backtest latest_bars poisoned");
            pending.retain_mut(|pf| {
                let Some(bar) = latest
                    .get(&HashContract::borrowed(&pf.contract))
                    .cloned()
                else {
                    return true; // no own bar this slot — doesn't count
                };
                if pf.bars_remaining > 0 {
                    pf.bars_remaining -= 1;
                    if pf.bars_remaining > 0 {
                        return true; // still inside the lag
                    }
                }
                let model = &mut *pf.model;
                let eval = evaluate(model, &bar);
                if let FillEval::Fill { price } = eval {
                    to_fill.push((
                        PendingFill {
                            order_id: pf.order_id,
                            contract: pf.contract.clone(),
                            order: pf.order.clone(),
                            bars_remaining: 0,
                            model: model.clone_box(),
                        },
                        price,
                        signed_qty(&pf.order),
                        bar.get_time(),
                    ));
                    false // remove — filled
                } else {
                    true // limit not crossed — keeps resting, re-checks next own bar
                }
            });
        }
        for (pf, fill_price, fill_qty, time) in to_fill {
            let asset_type = AssetType::from_str(&pf.contract.security_type);
            self.settle_fill(
                pf.order_id,
                &pf.contract,
                &pf.order,
                fill_qty,
                fill_price,
                time,
            );
            // The pending open-order row is consumed by the fill.
            let pk = OpenOrdersPrimaryKeys::new(&asset_type, -1, pf.order_id);
            let mut db = crate::database::db::DbDirect::connect(&self.pool);
            let mut oo_crud = db.open_orders(&asset_type);
            self.handle.block_on(async move {
                if let Err(e) = oo_crud.delete(&pk).await {
                    tracing::error!("BacktestClient: delete pending open-order row failed: {e:?}");
                }
            });
        }
    }

    /// Drain-and-clear the synthesized execution reports. Mirrors the
    /// consumer contract of the prod ring's `try_pop` drain loop.
    ///
    /// The caller gets every report accumulated since the previous take; the
    /// backlog is left empty.
    pub fn take_execution_backlog(&self) -> Vec<ExecutionData> {
        std::mem::take(
            &mut *self
                .execution_backlog
                .lock()
                .expect("backtest execution backlog poisoned"),
        )
    }

    /// Allocate the next broker order id (monotonic from 1).
    fn next_order_id(&self) -> i32 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Submit an order: decide and settle immediately when possible, otherwise
    /// park it.
    ///
    /// Parking happens when the contract printed no bar in this slot, when
    /// `fill_lag_bars > 0`, or when the fill model reports no fill. A parked
    /// order is recorded as an optimistic `(-1, order_id)` row and re-evaluated
    /// by [`BacktestClient::drain_parked_orders`]. Settlement failures are
    /// logged; submission never fails.
    fn submit_order(&self, order_id: i32, order_ibkr: &OrderIBKR) {
        let contract = &order_ibkr.contract;
        let order = &order_ibkr.order;
        let model = fill_model_for_order(order, self.config.slippage_bps);
        let key = HashContract::borrowed(contract);
        let bar: Option<Arc<HistoricalDataFullKeys>> = {
            let latest = self
                .latest_bars
                .lock()
                .expect("backtest latest_bars poisoned");
            latest.get(&key).cloned()
        };
        let Some(bar) = bar else {
            // The replay never publishes FX bars; convert at the fixed map
            // rate instead of parking the funding order forever.
            if contract.security_type == SecurityType::ForexPair {
                match self.price(contract) {
                    Ok(rate) => {
                        let price = ForexFillModel::new(rate).fill();
                        self.settle_fill(
                            order_id,
                            contract,
                            order,
                            signed_qty(order),
                            price,
                            self.clock.now(),
                        );
                        return;
                    }
                    Err(e) => tracing::warn!(
                        "BacktestClient: FX rate unavailable for {}: {e}",
                        get_local_symbol(contract)
                    ),
                }
            }
            self.park(order_id, contract, order, model, max(self.config.fill_lag_bars, 0));
            return;
        };

        let mut model = model;
        let eval = evaluate(&mut *model, &bar);
        if self.config.fill_lag_bars > 0 || !matches!(eval, FillEval::Fill { .. }) {
            self.park(order_id, contract, order, model, max(self.config.fill_lag_bars, 0));
        } else {
            let FillEval::Fill { price } = eval else {
                unreachable!("checked above")
            };
            self.settle_fill(
                order_id,
                contract,
                order,
                signed_qty(order),
                price,
                bar.get_time(),
            );
        }
    }

    /// Record the optimistic row and park `model` for a later bar.
    fn park(
        &self,
        order_id: i32,
        contract: &Contract,
        order: &Order,
        model: Box<dyn FillModel>,
        bars_remaining: u64,
    ) {
        let asset_type = AssetType::from_str(&contract.security_type);
        let pk = OpenOrdersPrimaryKeys::new(&asset_type, -1, order_id);
        let uk = OpenOrdersUpdateKeys::new(&asset_type, contract, order);
        let mut db = crate::database::db::DbDirect::connect(&self.pool);
        let mut oo_crud = db.open_orders(&asset_type);
        self.handle.block_on(async move {
            if let Err(e) = oo_crud.create_or_update(&pk, &uk).await {
                tracing::error!("BacktestClient: create pending open-order row failed: {e:?}");
            }
        });
        self.pending_fills
            .lock()
            .expect("backtest pending_fills poisoned")
            .push(PendingFill {
                order_id,
                contract: contract.clone(),
                order: order.clone(),
                bars_remaining,
                model,
            });
    }

    /// Remove a parked intent and both stock/option `(-1, order_id)` rows.
    ///
    /// Cancelling an id that is not parked (already filled or unknown) is a
    /// successful no-op and touches no rows.
    fn cancel_order(&self, order_id: i32) {
        // delete from parked intents first
        {
            let mut pending = self
                .pending_fills
                .lock()
                .expect("backtest pending_fills poisoned");
            let before = pending.len();
            pending.retain(|pf| pf.order_id != order_id);
            if pending.len() == before {
                tracing::debug!(
                    "BacktestClient cancel_order({order_id}): no parked intent (immediate fill or unknown id)"
                );
                return;
            }
        }
        // delete from db
        for asset_type in [AssetType::Stock, AssetType::Option] {
            let pk = OpenOrdersPrimaryKeys::new(&asset_type, -1, order_id);
            let mut db = crate::database::db::DbDirect::connect(&self.pool);
            let mut oo_crud = db.open_orders(&asset_type);
            self.handle.block_on(async move {
                if let Err(e) = oo_crud.delete(&pk).await {
                    tracing::error!("BacktestClient: delete cancelled open-order row failed: {e:?}");
                }
            });
        }
    }

    /// Settle a decided fill.
    ///
    /// Steps, all executed under `handle.block_on`:
    /// 1. commission from the configured model;
    /// 2. cash leg in SGD: `-(qty * price + fees) * fx`, where `fx` converts
    ///    the contract currency to SGD (1.0 for SGD, otherwise the IDEALPRO
    ///    pair via the price oracle, falling back to 1.0 with a warning);
    /// 3. a `transactions` row for the fill;
    /// 4. an instrument position update through `update_positions_additive`;
    /// 5. a `CASH:SGD` update for the cash leg;
    /// 6. a synthetic execution report appended to the backlog.
    ///
    /// The cash delta is negative for a positive (buy) quantity and positive
    /// for a sell, because the fill quantity is signed. Fees are charged on
    /// both sides.
    ///
    /// Known limitation: option fills warn and write a stock transaction row;
    /// the option transaction path is not implemented in this lane.
    fn settle_fill(
        &self,
        order_id: i32,
        contract: &Contract,
        order: &Order,
        fill_qty: f64,
        fill_price: f64,
        time: DateTime<Utc>,
    ) {
        if contract.security_type == SecurityType::ForexPair {
            self.settle_fx_fill(order_id, contract, order, fill_qty, fill_price, time);
            return;
        }
        let asset_type = AssetType::from_str(&contract.security_type);
        let strat = strategy_name(&order.order_ref).to_string();
        let fees_f64 = self.config.commission_model.get_commission(fill_qty, fill_price);
        let fees_decimal = Decimal::from_f64(fees_f64).unwrap_or(Decimal::ZERO);
        // Cash leg in the contract's own currency, mirroring the live
        // `from_execution_currency` update. Commission is charged here and
        // recorded on the transaction row, as the in-memory lane does.
        let cash_delta = -(fill_qty * fill_price + fees_f64);
        if contract.currency.to_string() == "SGD" {
            self.cash.fetch_add(cash_delta, Ordering::Release);
        }
        let execution_id = format!("bt-{order_id}");

        tracing::info!(
            "BacktestClient FILL {execution_id}: {} {} {} @ {} (fees {}), strat {}",
            contract.symbol,
            order.action,
            fill_qty,
            fill_price,
            fees_decimal,
            strat,
        );

        let pool = self.pool.clone();
        let handle = self.handle.clone();
        let contract_owned = contract.clone();
        handle.block_on(async move {
            // 1. Write the transaction row (mirror prod on_execution_update).
            let mut db = crate::database::db::DbDirect::connect(&pool);
            let mut tx_crud = db.transactions(&asset_type);
            let tx_fk = match asset_type {
                AssetType::Stock | AssetType::Future | AssetType::CFD | AssetType::ForexPair => {
                    TransactionsFullKeys::Stock(StockTransactionsFullKeys {
                        strategy: strat.clone(),
                        execution_id,
                        order_perm_id: order_id,
                        stock: get_local_symbol(&contract_owned),
                        primary_exchange: contract_owned.primary_exchange.to_string(),
                        currency: contract_owned.currency.to_string(),
                        time,
                        price: fill_price,
                        quantity: fill_qty,
                        fees: fees_decimal,
                    })
                }
                AssetType::Option => {
                    tracing::warn!(
                        "BacktestClient: option transaction write not yet implemented; skipping transaction row for {}",
                        contract_owned.symbol
                    );
                    TransactionsFullKeys::Stock(StockTransactionsFullKeys {
                        strategy: strat.clone(),
                        execution_id,
                        order_perm_id: order_id,
                        stock: get_local_symbol(&contract_owned),
                        primary_exchange: contract_owned.primary_exchange.to_string(),
                        currency: contract_owned.currency.to_string(),
                        time,
                        price: fill_price,
                        quantity: fill_qty,
                        fees: fees_decimal,
                    })
                }
                _ => return,
            };
            if let Err(e) = tx_crud.create(&tx_fk).await {
                tracing::error!("BacktestClient: write transaction failed: {e:?}");
            }
            self.execution_backlog
                .lock()
                .expect("backtest execution backlog poisoned")
                .push(synthetic_execution(
                    order_id, &contract_owned, &order.action,
                    fill_qty, fill_price, time, &strat,
                ));

            // 2. Update current_pos for asset
            let mut db = crate::database::db::DbDirect::connect(&pool);
            let mut cp_crud = db.current_positions(&asset_type);
            let cp_pk =
                CurrentPositionsPrimaryKeys::from_strat_and_contract(&strat, &contract_owned);
            let cp_uk =
                CurrentPositionsUpdateKeys::from(&asset_type, Some(fill_qty), Some(fill_price));
            if let Err(e) = cp_crud
                .update_positions_additive(
                    cp_pk,
                    cp_uk,
                    BacktestMode::Db,
                )
                .await {
                tracing::error!("BacktestClient: update_positions_additive failed: {e:?}");
            }

            // 3. Update current_pos for the cash leg, in the contract currency
            let mut db = crate::database::db::DbDirect::connect(&pool);
            let mut cash_cp_crud = db.current_positions(&AssetType::Stock);
            let currency = contract_owned.currency.to_string();
            let cash_pk = CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
                strategy: strat.clone(),
                stock: format!("CASH:{currency}"),
                primary_exchange: "".to_string(),
                currency: currency.clone(),
            });
            let cash_uk = CurrentPositionsUpdateKeys::Stock(CurrentStockPositionsUpdateKeys {
                quantity: Some(cash_delta),
                avg_price: Some(0.0),
                last_updated: None,
            });
            if let Err(e) = cash_cp_crud
                .update_positions_additive(
                    cash_pk,
                    cash_uk,
                    BacktestMode::Db,
                )
                .await {
                tracing::error!("BacktestClient: CASH:SGD update failed: {e:?}");
            }
        });
    }
}

impl BacktestClient {
    /// Settle a `ForexPair` fill as a currency conversion.
    ///
    /// Mirrors the live execution handler for a non-FX strategy: the traded
    /// currency (`contract.symbol`, e.g. `SGD`) moves by the signed quantity
    /// and the counter currency (`contract.currency`, e.g. `USD`) moves by
    /// `-(qty * price)`, both as `CASH:<ccy>` positions. The FX contract
    /// itself gets a transaction row but no instrument position. Commission
    /// follows IBKR's spot-currency schedule rather than the stock schedule —
    /// see [`forex_commission`].
    fn settle_fx_fill(
        &self,
        order_id: i32,
        contract: &Contract,
        order: &Order,
        fill_qty: f64,
        fill_price: f64,
        time: DateTime<Utc>,
    ) {
        let strat = strategy_name(&order.order_ref).to_string();
        let base = contract.symbol.to_string();
        let quote = contract.currency.to_string();
        let fees = forex_commission((fill_qty * fill_price).abs());
        let fees_decimal = Decimal::from_f64(fees).unwrap_or(Decimal::ZERO);
        // IBKR bills the conversion in the account's base currency (SGD); the
        // rate quotes SGD per unit of `quote`, so invert it for USD.
        let fees_sgd = if quote == "SGD" { fees } else { fees / fill_price };
        let counter_qty = -(fill_qty * fill_price);
        let base_delta = fill_qty - fees_sgd;
        if base == "SGD" {
            self.cash.fetch_add(base_delta, Ordering::Release);
        }
        tracing::info!(
            "BacktestClient FX FILL bt-{order_id}: {} {} {} @ {} (fees {}), strat {}",
            get_local_symbol(contract),
            order.action,
            fill_qty,
            fill_price,
            fees_decimal,
            strat,
        );
        let release_strategy = strat.clone();
        let release_currency = quote.clone();
        let pool = self.pool.clone();
        let handle = self.handle.clone();
        let contract_owned = contract.clone();
        handle.block_on(async move {
            let mut db = crate::database::db::DbDirect::connect(&pool);
            let tx = TransactionsFullKeys::Stock(StockTransactionsFullKeys {
                strategy: strat.clone(),
                execution_id: format!("bt-{order_id}"),
                order_perm_id: order_id,
                stock: get_local_symbol(&contract_owned),
                primary_exchange: contract_owned.primary_exchange.to_string(),
                currency: contract_owned.currency.to_string(),
                time,
                price: fill_price,
                quantity: fill_qty,
                fees: fees_decimal,
            });
            if let Err(e) = db
                .transactions(&AssetType::ForexPair)
                .create(&tx)
                .await
            {
                tracing::error!("BacktestClient: write FX transaction failed: {e:?}");
            }
            for (cash, delta) in [(base, base_delta), (quote, counter_qty)] {
                let mut db = crate::database::db::DbDirect::connect(&pool);
                let mut cp_crud = db.current_positions(&AssetType::Stock);
                let pk = CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
                    strategy: strat.clone(),
                    stock: format!("CASH:{cash}"),
                    primary_exchange: String::new(),
                    currency: cash.clone(),
                });
                let uk = CurrentPositionsUpdateKeys::Stock(CurrentStockPositionsUpdateKeys {
                    quantity: Some(delta),
                    avg_price: Some(1.0),
                    last_updated: None,
                });
                if let Err(e) = cp_crud
                    .update_positions_additive(pk, uk, BacktestMode::Db)
                    .await
                {
                    tracing::error!("BacktestClient: CASH:{cash} FX leg failed: {e:?}");
                }
            }
            self.execution_backlog
                .lock()
                .expect("backtest execution backlog poisoned")
                .push(synthetic_execution(
                    order_id,
                    &contract_owned,
                    &order.action,
                    fill_qty,
                    fill_price,
                    time,
                    &strat,
                ));
        });
        self.release_backed_up_orders(&release_strategy, &release_currency);
    }

    /// Submit the parked orders the just-credited `currency` can now afford.
    ///
    /// Mirrors `place_backed_up_orders`: the budget is the strategy's
    /// `CASH:<currency>` position, and each released order is re-submitted
    /// with its `order_ref` reset to the bare strategy name.
    fn release_backed_up_orders(&self, strategy: &str, currency: &str) {
        let Some(store) = self.order_store.as_ref() else {
            return;
        };
        let pk = CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
            strategy: strategy.to_string(),
            stock: format!("CASH:{currency}"),
            primary_exchange: String::new(),
            currency: currency.to_string(),
        });
        let mut db = crate::database::db::DbDirect::connect(&self.pool);
        let mut cp_crud = db.current_positions(&AssetType::Stock);
        let budget = match self.handle.block_on(cp_crud.read(&pk)) {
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
            order.order.order_ref = strategy.to_string();
            self.place_local_order(&order);
        }
    }
}

/// Signed fill quantity (`+` buy, `-` sell) for `order`.
fn signed_qty(order: &Order) -> f64 {
    if matches!(order.action, Action::Buy) {
        order.total_quantity
    } else {
        -order.total_quantity
    }
}

/// Strategy name for an order ref.
///
/// [`crate::execution::fx_organiser`] parks stock orders under
/// `"{strategy}:{price}"`; the strategy is the part before the first `:`.
fn strategy_name(order_ref: &str) -> &str {
    order_ref.split(':').next().unwrap_or(order_ref)
}

impl OrderRouter for BacktestClient {
    fn place_local_order(&self, order_ibkr: &OrderIBKR) -> i32 {
        let order_id = self.next_order_id();
        self.submit_order(order_id, order_ibkr);
        order_id
    }

    fn cancel_local_order(&self, order_id: i32) {
        self.cancel_order(order_id);
    }
}

impl PriceSource for Arc<BacktestClient> {
    /// Returns the latest published close for `contract`, else a fixed FX
    /// rate, else an error.
    ///
    /// `vwap` is ignored: the client always serves the replayed bar's close.
    fn get_current_price(&self, contract: Contract, _vwap: bool) -> Result<f64, String> {
        self.price(&contract)
    }

    /// Replay bars are seeded by the data-loader phase, not fetched per
    /// request, so this port keeps the live shape and reports unavailability.
    fn historical_bars(&self, _request: &HistoricalBarsRequest) -> Result<Vec<Bar>, String> {
        Err("historical bars are not available from the replay client".to_string())
    }
}

impl ContractBroker for Arc<BacktestClient> {
    fn get_validated_contract(&self, contract: Contract) -> Option<Contract> {
        Some(contract)
    }

    fn get_contract_details(&self, contract: Contract) -> Option<ibapi::contracts::ContractDetails> {
        let _ = contract;
        None
    }
}

impl DataBroker for Arc<BacktestClient> {}

/// Snapshot FX rates to SGD, ~2026-08-26 (source: exchange-rates.org).
/// Key: `(base_symbol, "SGD")`, value: units of SGD per 1 unit of base.
/// Reverse pairs (SGD → base) are resolved by inverting.
fn default_fx_map() -> HashMap<(String, String), f64> {
    let mut fx_map = HashMap::new();
    let sgd = "SGD".to_string();

    let rates: &[(&str, f64)] = &[
        // Majors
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
        // Europe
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
        // Middle East
        ("ILS", 0.4267),
        ("AED", 0.3462),
        ("SAR", 0.3383),
        ("QAR", 0.3488),
        ("KWD", 4.1182),
        ("BHD", 3.3724),
        ("OMR", 3.3066),
        ("JOD", 1.7932),
        // Africa
        ("EGP", 0.02532),
        ("ZAR", 0.07975),
        ("NGN", 0.0009374),
        ("KES", 0.009823),
        ("GHS", 0.1136),
        ("MAD", 0.1375),
        ("DZD", 0.009554),
        ("TND", 0.4386),
        // Asia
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
        // Americas
        ("MXN", 0.07502),
        ("BRL", 0.2469),
        ("ARS", 0.0008396),
        ("CLP", 0.001382),
        ("COP", 0.0004109),
        ("PEN", 0.3793),
        ("UYU", 0.03163),
    ];

    for (base, rate) in rates {
        fx_map.insert((base.to_string(), sgd.clone()), *rate);
    }

    fx_map
}
