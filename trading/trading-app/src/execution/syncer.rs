//! Boot-time reconciliation with IBKR.
//!
//! The syncer runs once per process start (the supervisor rebuilds `init_app`
//! on every restart, so a reconnect begins with another replay) to make the
//! database match
//! what the broker reports. Its passes are deliberately ordered:
//! `sync_executions` first (fills that happened while the process was down),
//! then `sync_open_orders` (the resting book), then `sync_positions` (the
//! resulting positions). Execution events go through the same handlers as the
//! live order-update stream, so there is one code path for applying a fill.
//!
//! # Attribution
//!
//! A fill's strategy is its `order_ref`; an open order's is its
//! `order_ref`, then the contract's configured strategy, then the default
//! strategy, then `"unknown"`. When several strategies subscribe to the same
//! contract, the smallest [`StrategyDetails`](crate::strategy::strategy::StrategyDetails) (priority, then name) owns it.
//!
//! # State model
//!
//! Every write is a delta against the broker's view, not a snapshot: a
//! position is corrected by `broker - local`, so running a pass twice against
//! an unchanged broker writes zero. Position corrections and open-order
//! upserts are spawned, so a pass returns before every row is durable.
//!
//! # Errors
//!
//! Subscription errors are accumulated and logged, never propagated from the
//! position pass; an execution or open-order stream error stops that pass. The
//! streams end after ten seconds of idling.

use crate::{
    broker::contract_broker::ContractBroker,
    broker::{order_router::OrderRouter, positions::PositionsTracker},
    database::tables::DbTables,
};
use std::{
    collections::HashMap,
    str::FromStr,
    sync::{Arc, Weak},
};

use async_trait::async_trait;
use futures::StreamExt;
use ibapi::{
    accounts::{AccountId, PositionUpdateMulti},
    contracts::{Currency, ExpirationDate, SecurityType},
    orders::{ExecutionData, ExecutionFilter, Executions, Order, OrderStatus},
    prelude::Contract,
};
use spmc_ring::ring_buffer::spmc_ring_buffer::SpmcRingBufferProducer;
use sqlx::PgPool;

use crate::{
    contract::{HashContract, LocalContractTypes, base_currency, get_contract_from},
    database::{
        crud::CRUDTrait,
        models::{
            AssetType, CurrentOptionPositionsFullKeys, CurrentStockPositionsFullKeys,
            CurrentStockPositionsPrimaryKeys, CurrentStockPositionsUpdateKeys,
        },
        models_crud::{
            current_positions::current_positions::{
                CurrentPositionsFullKeys, CurrentPositionsOps, CurrentPositionsPrimaryKeys,
                CurrentPositionsUpdateKeys,
            },
            open_orders::open_orders::{OpenOrdersPrimaryKeys, OpenOrdersUpdateKeys},
        },
    },
    execution::{fx_backed_up_order::OrderStore, order_update_stream},
    init_app::StrategyParameters,
    market_data::traits::historical_data_supplier::PriceSupplier,
    strategy::strategy::{StrategyDetails, StrategyExecutor},
};

/// Reconciles the database with the broker.
///
/// Build one per account from the active strategy roster; the roster supplies
/// both the transaction-handler configuration and the contract attribution.
#[derive(Clone)]
pub struct SyncerEngine {
    /// Pool handed to the spawned writes.
    pool: PgPool,
    /// IBKR account number, used for the FX cash balances.
    account: String,
    /// Strategy name -> configuration, shared with the event handlers.
    strategy_details: Arc<HashMap<String, StrategyDetails>>,
    /// Contract -> owning strategy. A contract subscribed by more than one
    /// strategy is owned by the smallest [`StrategyDetails`] (priority, then
    /// name), so attribution is deterministic.
    contract_to_strategy: Arc<HashMap<HashContract<'static>, StrategyDetails>>,
}

impl SyncerEngine {
    /// Builds the engine from the active strategy roster.
    ///
    /// `active_strategies` supplies the per-strategy configuration
    /// (`strategy_details`) and the subscribed contracts used for
    /// attribution. Duplicate subscriptions collapse to one owner: the
    /// smallest [`StrategyDetails`] wins, priority first and name second.
    pub fn new(
        pool: PgPool,
        account: String,
        active_strategies: &Vec<StrategyParameters>,
    ) -> SyncerEngine {
        let mut strategy_details = HashMap::new();
        let mut contract_to_full_strategy: HashMap<HashContract, StrategyDetails> = HashMap::new();
        for strategy in active_strategies {
            let strategy_detail = strategy.strategy.get_strategy_details();
            strategy_details.insert(strategy_detail.name.clone(), strategy_detail.clone());

            for contract_sub in &strategy.subscribed_contracts {
                let hashed_contract = HashContract::new(contract_sub.contract.clone());
                contract_to_full_strategy
                    .entry(hashed_contract)
                    .and_modify(|current_strategy| {
                        if strategy_detail < *current_strategy {
                            *current_strategy = strategy_detail.clone();
                        }
                    })
                    .or_insert(strategy_detail.clone());
            }
        }
        // The hub must resolve its own fills: funding conversions are tagged
        // `order_ref = UNALLOCATED`. This entry only serves that exact
        // ref — empty or unmatched refs still fall back to the default
        // strategy, so unknown order refs stay under `unknown`.
        strategy_details.insert(
            crate::helpers::allocator::UNALLOCATED.to_string(),
            StrategyDetails::new(
                0,
                crate::helpers::allocator::UNALLOCATED.to_string(),
                false,
                false,
            ),
        );

        Self {
            pool,
            account,
            strategy_details: Arc::new(strategy_details),
            contract_to_strategy: Arc::new(contract_to_full_strategy),
        }
    }
}

/// The three reconciliation passes.
///
/// The passes are independent and may be called in any order, but a full
/// startup runs `sync_executions`, then `sync_open_orders`, then
/// `sync_positions`: fills create transactions and positions, open orders hold
/// the resting state, and positions are the final authority.
#[async_trait]
pub trait SyncOps {
    /// Replays fills the broker reports for the session.
    ///
    /// Each fill is handed to `on_execution_update`, commission reports are
    /// staged, and notices are logged. A stream error stops the pass, so later
    /// items are not applied. A fill with no `order_ref` uses
    /// `default_strategy`, or `"unknown"` when that is `None`. The stream ends
    /// after ten seconds of idling.
    async fn sync_executions<Broker, MarketBroker>(
        &self,
        client: &Arc<Broker>,
        execution_event_producers: Arc<
            HashMap<String, SpmcRingBufferProducer<ExecutionData, 64, 1>>,
        >,
        consolidator: &Weak<MarketBroker>,
        default_strategy: Option<String>,
        backed_up_orders: Arc<OrderStore>,
    ) -> Result<(), String>
    where
        Broker: PositionsTracker + OrderRouter + ContractBroker + Send + Sync + 'static,
        MarketBroker: PriceSupplier + ContractBroker + Send + Sync;
    /// Rebuilds the resting open-order book.
    ///
    /// The stream interleaves `OrderData` and `OrderStatus` by `perm_id`. Only
    /// complete pairs are written; incomplete ones are logged and skipped. A
    /// stream error returns without writing anything. Each order is upserted
    /// with the broker's filled quantity, so re-running the pass is
    /// idempotent.
    async fn sync_open_orders<Broker, MarketBroker>(
        &self,
        client: &Broker,
        consolidator: &Arc<MarketBroker>,
        default_strategy: Option<String>,
    ) where
        Broker: PositionsTracker + Send + Sync + 'static,
        MarketBroker: ContractBroker + Send + Sync + 'static;
    /// Corrects local positions to match the broker.
    ///
    /// FX cash balances are reconciled first, then stock and option positions.
    /// Each instrument is corrected by the discrepancy `broker - local` at the
    /// broker's average cost; a local row the broker no longer reports is
    /// zeroed. Reads are grouped per instrument, so a variant mismatch aborts
    /// the pass before any write. Errors are accumulated and logged.
    async fn sync_positions<Broker, MarketBroker>(
        &self,
        client: &Broker,
        consolidator: &Arc<MarketBroker>,
        default_strategy: Option<String>,
    ) where
        Broker: PositionsTracker + Send + Sync + 'static,
        MarketBroker: PriceSupplier + ContractBroker + Send + Sync + 'static;
}

#[async_trait]
impl SyncOps for SyncerEngine {
    // Call before sync_positions - tries its best to sync all missed orders since last session
    // - but may miss some position updates -> Have to reconcile manually and via sync_positions
    // - luckily for this, we can simply reuse live order event handles
    async fn sync_executions<Broker, MarketBroker>(
        &self,
        client: &Arc<Broker>,
        execution_event_producers: Arc<
            HashMap<String, SpmcRingBufferProducer<ExecutionData, 64, 1>>,
        >,
        consolidator: &Weak<MarketBroker>,
        default_strategy: Option<String>,
        backed_up_orders: Arc<OrderStore>,
    ) -> Result<(), String>
    where
        Broker: PositionsTracker + OrderRouter + ContractBroker + Send + Sync + 'static,
        MarketBroker: PriceSupplier + ContractBroker + Send + Sync,
    {
        let mut subscription = client
            .get_executions(ibapi::orders::ExecutionFilter {
                ..ExecutionFilter::default()
            })
            .await;
        // Assumption: Will always receive execution 1st b4 associated commission
        let def_strat = default_strategy.unwrap_or("unknown".to_string());
        while let Some(execution) = subscription.next().await {
            match execution {
                Ok(Executions::ExecutionData(execution_data)) => {
                    // let strategy = {
                    //     let order_map = order_map
                    //         .read()
                    //         .expect("Expected read lock for order_map not to be poisoned");
                    //     order_map
                    //         .get(&execution_data.execution.order_id)
                    //         .map_or(&def_strat, |v| &v.0)
                    //         .clone()
                    // };
                    tracing::info!(
                        message=%format!(
                            "Syncing Executions: New Execution recorded with id: {} for strategy: {}",
                            &execution_data.request_id,
                            &execution_data.execution.order_ref
                        )
                    );

                    if let Err(e) =
                        order_update_stream::event_handlers::execution::on_execution_update(
                            consolidator,
                            self.pool.clone(),
                            execution_data,
                            execution_event_producers.clone(),
                            &self.strategy_details,
                            &def_strat,
                            true,
                            &Arc::downgrade(&client),
                            backed_up_orders.clone(),
                        )
                        .await
                    {
                        tracing::error!(
                            "Failed to run on_execution_update while syncing executions: {e:?}"
                        );
                    };
                }

                Ok(Executions::CommissionAndFeesReport(commission_report)) => {
                    if let Err(e) =
                        order_update_stream::event_handlers::commission_report::on_commission_update(
                            self.pool.clone(),
                            &commission_report,
                        )
                    {
                        tracing::error!("Error while running OrderEngine.sync_executions: {e:?}");
                    };
                }

                Err(e) => {
                    tracing::error!("Error while syncing executions: {e:?}");
                    break;
                }
            }
        }

        Ok(())
    }

    async fn sync_open_orders<Broker, MarketBroker>(
        &self,
        client: &Broker,
        consolidator: &Arc<MarketBroker>,
        default_strategy: Option<String>,
    ) where
        Broker: PositionsTracker + Send + Sync + 'static,
        MarketBroker: ContractBroker + Send + Sync + 'static,
    {
        // open_orders: for syncing between OrderData && OrderStatus
        let mut open_orders: HashMap<i64, (Option<Contract>, Option<Order>, Option<OrderStatus>)> =
            HashMap::new();
        let mut open_orders_stream = client.get_all_open_orders().await;
        while let Some(open_order) = open_orders_stream.next().await {
            match open_order {
                Ok(ibapi::orders::Orders::OpenOrder(order_data)) => {
                    let perm_id = order_data.order.perm_id;
                    open_orders.insert(
                        perm_id,
                        (
                            Some(order_data.contract),
                            Some(order_data.order),
                            open_orders.get(&perm_id).and_then(|v| v.2.clone()),
                        ),
                    );
                }
                Ok(ibapi::orders::Orders::OrderStatus(order_status)) => {
                    open_orders.insert(
                        order_status.perm_id,
                        (
                            open_orders
                                .get(&order_status.perm_id)
                                .and_then(|v| v.0.clone()),
                            open_orders
                                .get(&order_status.perm_id)
                                .and_then(|v| v.1.clone()),
                            Some(order_status),
                        ),
                    );
                }
                Err(e) => {
                    tracing::warn!("Encountered Error while syncing open orders: {e:?}");
                    return;
                }
            }
        }

        for data in open_orders.values() {
            if data.0.is_none() || data.1.is_none() || data.2.is_none() {
                tracing::error!("While syncing OpenOrders, HashMap have NULL values");
                continue;
            }
            on_full_open_order_received(
                &self.contract_to_strategy,
                self.pool.clone(),
                &**consolidator,
                &data.0.as_ref().unwrap(),
                &data.1.as_ref().unwrap(),
                &data.2.as_ref().unwrap(),
                &default_strategy,
            )
            .await;
        }

        if !open_orders.is_empty() {
            tracing::info!(
                message=%format!(
                    "Ran full_open_order_received for the following:\n{}",
                    open_orders
                        .iter_mut()
                        .map(|(key, value)| format!(
                            "{}: {}",
                            key,
                            format!(
                                "({}, {}, {})",
                                value
                                    .0
                                    .clone()
                                    .map_or("None".to_string(), |contract| format!(
                                        "{}:{}",
                                        contract.primary_exchange, contract.symbol
                                    )),
                                value.1.clone().map_or("None".to_string(), |order| format!(
                                    "action:{}:qty:{}",
                                    order.action, order.total_quantity
                                )),
                                value
                                    .2
                                    .clone()
                                    .map_or("None".to_string(), |order_status| format!(
                                        "order_status:{}:filled:{}",
                                        order_status.status, order_status.filled
                                    ))
                            )
                        ))
                        .collect::<Vec<String>>()
                        .join("\n")
                )
            );
        }
    }

    /// Syncs positions with IBKR positions - Options portion currently unimplemented as it is
    async fn sync_positions<Broker, MarketBroker>(
        &self,
        client: &Broker,
        consolidator: &Arc<MarketBroker>,
        default_strategy: Option<String>,
    ) where
        Broker: PositionsTracker + Send + Sync + 'static,
        MarketBroker: PriceSupplier + ContractBroker + Send + Sync + 'static,
    {
        let mut db = crate::database::db::DbDirect::connect(&self.pool);
        let mut stock_map: HashMap<HashContract, (f64, f64)> = HashMap::new();
        let mut option_map: HashMap<HashContract, (f64, f64)> = HashMap::new();
        let mut fx_map: HashMap<String, f64> = HashMap::new();
        let mut errors = Vec::new();

        // =====================================
        // Consolidate locally tracked positions
        // =====================================
        match &db
            .current_positions(&AssetType::Stock)
            .get_all_pos_grouped()
            .await
        {
            Ok(current_stock_positions) => {
                tracing::info!("Received local stock positions, inserting into stock_map now");
                for position in current_stock_positions {
                    let (quantity, avg_price) = match position {
                        CurrentPositionsFullKeys::Stock(CurrentStockPositionsFullKeys {
                            quantity,
                            avg_price,
                            ..
                        }) => (quantity, avg_price),
                        _ => {
                            return;
                        }
                    };
                    let built_contract =
                        get_contract_from(&LocalContractTypes::CurrentPosFk(position.clone()));
                    if built_contract.security_type == Some(SecurityType::ForexPair) {
                        fx_map.insert(built_contract.symbol.to_string(), *quantity);
                    } else {
                        stock_map
                            .insert(HashContract::new(built_contract), (*quantity, *avg_price));
                    }
                }
            }
            Err(e) => {
                tracing::error!("Error trying to read all stock positions in DB: {e:?}");
                errors.push(format!(
                    "Error trying to read_all_pos_grouped(stock) in DB: {e:?}"
                ));
            }
        };
        match db
            .current_positions(&AssetType::Option)
            .get_all_pos_grouped()
            .await
        {
            Ok(current_option_positions) => {
                tracing::info!("Received local option positions, inserting into stock_map now");
                for position in current_option_positions {
                    let (
                        stock,
                        expiry,
                        strike,
                        option_type,
                        quantity,
                        primary_exchange,
                        currency,
                        multiplier,
                        avg_price,
                    ) = match position {
                        CurrentPositionsFullKeys::Options(CurrentOptionPositionsFullKeys {
                            stock,
                            expiry,
                            strike,
                            option_type,
                            quantity,
                            primary_exchange,
                            currency,
                            multiplier,
                            avg_price,
                            ..
                        }) => (
                            stock,
                            expiry,
                            strike,
                            option_type,
                            quantity,
                            primary_exchange,
                            currency,
                            multiplier,
                            avg_price,
                        ),
                        _ => {
                            return;
                        }
                    };
                    let mut built_contract = Contract::option(
                        &stock,
                        ExpirationDate::from_str(expiry.as_str()).expect(
                            "Expected to be able to parse expiry string into ExpirationDate",
                        ),
                        strike,
                        option_type.into_option_right(),
                    );
                    // Contract::option(&stock, &expiry, strike, &option_type.to_string());
                    built_contract.primary_exchange = ibapi::contracts::Exchange(primary_exchange);
                    built_contract.currency = Currency::from(currency);
                    built_contract.multiplier = Some(multiplier);
                    let hashed_contract = HashContract::new(built_contract);
                    option_map.insert(hashed_contract, (quantity, avg_price));
                }
            }
            Err(e) => {
                tracing::error!("Error trying to read all option positions in DB: {e:?}");
                errors.push(format!(
                    "Error trying to read_all_pos_grouped(option) in DB: {e:?}"
                ));
            }
        }

        // =====================================
        // Fetch Broker Positions + Reconcile
        // =====================================
        tracing::info!("Trying to get broker positions now");

        sync_fx_positions(
            consolidator,
            client,
            self.account.to_string(),
            &fx_map,
            &mut errors,
            &self.pool,
        )
        .await;

        sync_stock_and_option_positions(
            self.account.to_string(),
            client,
            &**consolidator,
            &stock_map,
            &option_map,
            &self.contract_to_strategy,
            &default_strategy.unwrap_or("unknown".to_string()),
            self.pool.clone(),
            &mut errors,
        )
        .await;

        if !errors.is_empty() {
            tracing::error!("{}", errors.join("\n"));
        }
    }
}

// ===================================== SYNC POSITIONS HELPERS ============================================
/// fx_map: Local FX positions
/// broker_currency: Broker "fx_map"
/// Reconciles `CASH:<currency>` rows against the account's cash balances.
///
/// Only real currency rows are compared: IBKR also reports a `BASE`
/// pseudo-currency whose `CashBalance` is the *total* converted into the base
/// currency, and treating that as a balance would overwrite the base
/// currency's cash with the sum of everything else. A discrepancy above one
/// cent is corrected by setting the row to the broker's value (zeroed first,
/// then written, so the additive upsert stores the conversion rate verbatim).
async fn sync_fx_positions<MarketBroker, PositionsBroker>(
    consolidator: &MarketBroker,
    client: &PositionsBroker,
    account: String,
    fx_map: &HashMap<String, f64>,
    errors: &mut Vec<String>,
    pool: &PgPool,
) where
    MarketBroker: PriceSupplier,
    PositionsBroker: PositionsTracker,
{
    let mut db = crate::database::db::DbDirect::connect(&pool);
    let mut current_stock_positions_crud = db.current_positions(&AssetType::Stock);
    // =====================================
    // Compare FX broker positions
    // =====================================
    let mut broker_currency = HashMap::<String, f64>::new();
    let account_id = AccountId(account.clone());
    let mut account_updates = client.get_account_updates(&account_id).await;
    while let Some(account_update) = account_updates.next().await {
        match account_update {
            Ok(ibapi::prelude::AccountUpdate::AccountValue(account_value)) => {
                // 10.4x+ tags ledger values as `$LEDGER-CashBalance`; older gateways send the bare tag.
                let key = account_value
                    .key
                    .strip_prefix("$LEDGER-")
                    .unwrap_or(&account_value.key);
                if key != "CashBalance" {
                    continue;
                }
                if account_value.currency == "BASE" {
                    continue;
                }
                match account_value.value.parse::<f64>() {
                    Ok(value) => {
                        broker_currency.insert(account_value.currency, value);
                    }
                    Err(_) => {
                        tracing::warn!(
                            currency = %account_value.currency,
                            value = %account_value.value,
                            "FX sync: unparsable CashBalance, skipped"
                        );
                    }
                }
            }
            Ok(ibapi::prelude::AccountUpdate::End) => break,
            Err(e) => {
                tracing::warn!("Encountered Error while syncing FX positions: {e:?}");
                errors.push(format!(
                    "Encountered Error while syncing FX positions: {e:?}"
                ));
                break;
            }
            Ok(_) => {}
        }
    }

    // Reconcile FX broker positions
    for currency in fx_map.keys() {
        broker_currency.entry(currency.clone()).or_insert(0.0);
    }

    for (currency, value) in broker_currency {
        let local_value = *fx_map.get(&currency).unwrap_or(&0.0);
        // A cent is the smallest amount worth writing; anything larger is drift
        // we force back to the broker's number.
        if (local_value - value).abs() <= 0.01 {
            continue;
        }
        let base = base_currency();
        let rate = if currency == base {
            Some(1.0)
        } else {
            consolidator
                .get_current_price(
                    Contract {
                        symbol: currency.clone().into(),
                        security_type: Some(ibapi::prelude::SecurityType::ForexPair),
                        exchange: "IDEALPRO".into(),
                        currency: base.into(),
                        ..Default::default()
                    },
                    false,
                    &[],
                )
                .await
                .ok()
        };
        let Some(rate) = rate else {
            tracing::warn!(
                %currency,
                local_value,
                broker_value = value,
                "FX sync: no {currency}/{base} rate, row left unchanged"
            );
            continue;
        };
        tracing::warn!(
            %currency,
            local = local_value,
            broker = value,
            "FX sync: forcing CASH row to the broker balance"
        );
        let pk = CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
            strategy: crate::helpers::allocator::UNALLOCATED.to_string(),
            stock: format!("CASH:{currency}"),
            primary_exchange: "".to_string(),
            currency: base.to_string(),
        });
        // Zero the row first: the additive upsert blends average prices, but a
        // zeroing delta leaves quantity 0 and avg 0, so the following write
        // lands at the broker quantity and the live conversion rate exactly.
        let mut failure = None;
        if local_value != 0.0 {
            let uk = CurrentPositionsUpdateKeys::Stock(CurrentStockPositionsUpdateKeys {
                quantity: Some(-local_value),
                avg_price: Some(rate),
                last_updated: None,
            });
            if let Err(e) = current_stock_positions_crud
                .update_positions_additive(pk.clone(), uk)
                .await
            {
                failure = Some(e);
            }
        }
        if failure.is_none() && value != 0.0 {
            let uk = CurrentPositionsUpdateKeys::Stock(CurrentStockPositionsUpdateKeys {
                quantity: Some(value),
                avg_price: Some(rate),
                last_updated: None,
            });
            if let Err(e) = current_stock_positions_crud
                .update_positions_additive(pk, uk)
                .await
            {
                failure = Some(e);
            }
        }
        if let Some(e) = failure {
            tracing::error!(
                "Error trying to update current stock positions for reconciliation of FX positions: {e:?}"
            );
            errors.push(format!("Error trying to update current stock positions for reconciliation of FX positions: {e:?}"));
        }
    }
}

/// stock_map: Contract -> (current quantity, average price)
/// option_map: Contract -> (current quantity, average price)
/// Reconciles stock and option positions.
///
/// Broker rows are validated through `MarketBroker`, attributed to a strategy
/// and corrected by their discrepancy; local rows missing at the broker are
/// zeroed. Each correction is spawned, so the writes land after this returns.
async fn sync_stock_and_option_positions<PositionsBroker, MarketBroker>(
    account: String,
    client: &PositionsBroker,
    consolidator: &MarketBroker,
    stock_map: &HashMap<HashContract<'static>, (f64, f64)>,
    option_map: &HashMap<HashContract<'static>, (f64, f64)>,
    contract_to_strategy: &Arc<HashMap<HashContract<'static>, StrategyDetails>>,
    default_strategy: &str,
    pool: PgPool,
    errors: &mut Vec<String>,
) where
    PositionsBroker: PositionsTracker,
    MarketBroker: ContractBroker,
{
    let mut broker_stock_positions_received = HashMap::<HashContract, (f64, f64)>::new();
    let mut broker_option_positions_received = HashMap::<HashContract, (f64, f64)>::new();
    let account_id = AccountId(account.clone());
    let mut positions = client.get_positions_multi(Some(&account_id), None).await;
    while let Some(position_response) = positions.next().await {
        match position_response {
            Ok(PositionUpdateMulti::Position(position)) => {
                let contract = {
                    let validated_contract = consolidator
                        .get_validated_contract(&position.contract)
                        .await;
                    validated_contract.unwrap_or(position.contract)
                };
                let asset_type = AssetType::from_str(&contract.security_type);
                let hashed_contract = HashContract::new(contract);
                match asset_type {
                    AssetType::Stock
                    | AssetType::CFD
                    | AssetType::ForexPair
                    | AssetType::Future => {
                        broker_stock_positions_received
                            .insert(hashed_contract, (position.position, position.average_cost));
                    }
                    AssetType::Option => {
                        broker_option_positions_received
                            .insert(hashed_contract, (position.position, position.average_cost));
                    }
                    _ => {
                        tracing::error!(
                            message=%format!(
                                "New Security Type encountered when reconciling current positions",
                            )
                        );
                        errors.push(format!(
                            "New Security Type encountered when reconciling current positions",
                        ));
                    }
                }
            }
            Ok(PositionUpdateMulti::End) => {
                println!("initial set of positions received - cancelling request");
                break;
            }
            Err(e) => {
                tracing::warn!("Encountered Error while syncing positions: {e:?}");
                errors.push(format!("Encountered Error while syncing positions: {e:?}"));
                break;
            }
        }
    }

    /// Writes the additive correction for one instrument.
    ///
    /// A zero discrepancy is a no-op. The write is spawned; failures are logged.
    fn reconcile_position(
        pool: PgPool,
        contract: &Contract,
        local_position: (f64, f64),
        broker_position: (f64, f64),
        strategy_details: &StrategyDetails,
        // _consolidator: &Consolidator,
    ) {
        let discrepancy = broker_position.0 - local_position.0;
        if discrepancy == 0.0 {
            tracing::info!("No discrepancy for {:?}", contract.symbol);
            return;
        }
        let current_price = broker_position.1;
        // let current_price = {
        //     let val = consolidator.get_current_price(contract.clone(), false, &[]);
        //     if let Err(e) = val {
        //         tracing::error!(
        //             "Could not get current price for synced position: {e:?}! Falling back to 0.0!"
        //         );
        //         0.0
        //     } else {
        //         val.unwrap()
        //     }
        // };
        let asset_type = AssetType::from_str(&contract.security_type);
        let stock = contract.symbol.to_string();
        let current_positions_pk =
            CurrentPositionsPrimaryKeys::from_strat_and_contract(&strategy_details, contract);
        let current_positions_uk =
            CurrentPositionsUpdateKeys::from(&asset_type, Some(discrepancy), Some(current_price));
        let default_strategy = strategy_details.name.clone();
        tokio::spawn(async move {
            let mut db = crate::database::db::DbDirect::connect(&pool);
            let mut current_positions_crud = db.current_positions(&asset_type);
            #[cfg(feature = "backtest")]
            let res = current_positions_crud
                .update_positions_additive(current_positions_pk, current_positions_uk)
                .await;
            #[cfg(not(feature = "backtest"))]
            let res = current_positions_crud
                .update_positions_additive(current_positions_pk, current_positions_uk)
                .await;
            match res {
                Ok(_) => {
                    tracing::warn!(
                        message=%format!(
                            "Discrepancy in stock positions, allocated to strategy {}: ({:?}), Discrepancy of {}",
                            default_strategy,
                            stock,
                            discrepancy
                        )
                    )
                }
                Err(e) => {
                    tracing::error!(
                        message=%format!(
                            "Error trying to reconcile Discrepancy in stock positions for strategy {}: {}",
                            default_strategy,
                            e
                        )
                    );
                    // errors.push(format!(
                    //         "Error trying to reconcile Discrepancy in stock positions for strategy {}: {}",
                    //         default_strategy,
                    //         e
                    //     ));
                }
            };
        });
    }

    // ====================
    // Sync Stock Positions
    // ====================
    for local_contract in stock_map.keys() {
        if !broker_stock_positions_received.contains_key(&local_contract) {
            broker_stock_positions_received.insert(local_contract.clone(), (0.0, 0.0));
        }
    }
    for (hash_contract, broker_position) in broker_stock_positions_received.into_iter() {
        let local_position = stock_map.get(&hash_contract).unwrap_or(&(0.0, 0.0));
        let strategy_details = contract_to_strategy.get(&hash_contract).map_or(
            StrategyDetails::new(1, default_strategy.to_string(), false, false),
            |v| v.clone(),
        );
        reconcile_position(
            pool.clone(),
            &hash_contract.contract,
            *local_position,
            broker_position,
            &strategy_details,
        )
    }
    // ====================
    // Sync Option Positions
    // ====================
    for local_contract in option_map.keys() {
        if !broker_option_positions_received.contains_key(&local_contract) {
            broker_option_positions_received.insert(local_contract.clone(), (0.0, 0.0));
        }
    }
    for (hash_contract, broker_position) in broker_option_positions_received.into_iter() {
        let local_position = option_map.get(&hash_contract).unwrap_or(&(0.0, 0.0));
        let strategy_details = contract_to_strategy.get(&hash_contract).map_or(
            StrategyDetails::new(1, default_strategy.to_string(), false, false),
            |v| v.clone(),
        );
        reconcile_position(
            pool.clone(),
            &hash_contract.contract,
            *local_position,
            broker_position,
            &strategy_details,
        )
    }
}
// ===================================== SYNC POSITIONS HELPERS ============================================

// ONLY called in conjunction with sync_open_orders
/// Upserts one complete open order.
///
/// The strategy is the order's `order_ref` (verbatim, suffix included), then
/// the contract's configured owner, then `default_strategy`, then `"unknown"`.
/// The contract is validated when possible, with the raw contract as a
/// fallback. The upsert is spawned and records the broker's filled quantity.
async fn on_full_open_order_received<MarketBroker>(
    contract_to_strategy: &HashMap<HashContract<'static>, StrategyDetails>,
    pool: PgPool,
    consolidator: &MarketBroker,
    unvalidated_contract: &Contract,
    borrowed_order: &Order,
    order_status: &OrderStatus,
    default_strategy: &Option<String>,
) where
    MarketBroker: ContractBroker,
{
    // 1. Get Associated Strategy if possible, else default strategy
    let strategy = {
        if borrowed_order.order_ref == "" {
            contract_to_strategy
                .get(&HashContract::borrowed(unvalidated_contract))
                .map_or(
                    &default_strategy.clone().unwrap_or("unknown".to_string()),
                    |v| &v.name,
                )
                .to_string()
        } else {
            borrowed_order.order_ref.clone()
        }
    };

    // 2. Validate and fill all fields of contract - need to check again if this is a necessary
    //    call - but low on priority list since this is performed before mkt open - non-critical
    //    path
    let contract = consolidator
        .get_validated_contract(&unvalidated_contract)
        .await
        .unwrap_or(unvalidated_contract.clone());

    // 3. Begin a detached thread to update the DB accordingly
    let mut order = borrowed_order.clone();
    order.order_ref = strategy.clone();
    let order_status_filled = order_status.filled;
    tokio::spawn(async move {
        let asset_type = AssetType::from_str(&contract.security_type);
        let mut db = crate::database::db::DbDirect::connect(&pool);
        let mut open_orders_crud = db.open_orders(&asset_type);
        let open_order_pk = OpenOrdersPrimaryKeys::new(&asset_type, order.perm_id, order.order_id);
        let open_order_uk = OpenOrdersUpdateKeys::new_with_fill(
            &asset_type,
            &contract,
            &order,
            order_status_filled,
        );

        if let Err(e) = open_orders_crud
            .create_or_update(&open_order_pk, &open_order_uk)
            .await
        {
            tracing::error!("Failed to create_or_update on on_full_open_order_received: {e:?}");
        };
    });
}
