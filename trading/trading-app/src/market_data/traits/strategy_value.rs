//! SGD valuation of a strategy's book.
//!
//! [`GetStrategyValue`] is the read port used by fund gates and the HTTP
//! strategy-value endpoint. A value is computed as:
//!
//! 1. read the strategy's current stock positions (the stock table already
//!    contains `CASH:<ccy>` rows, so cash is included);
//! 2. price each non-zero position in its own currency;
//! 3. convert to SGD — `CASH:SGD` is 1.0, any other cash row uses its FX pair,
//!    and a non-SGD instrument is converted through `<currency>/SGD` on
//!    IDEALPRO.
//!
//! Prices come from the memoised `GetPrice` function in the live path (15-minute
//! TTL) and the strategy value itself is memoised for 60 seconds. Under
//! `feature = "backtest"` the memoised path is bypassed and prices come from the
//! [`PriceSupplier`], with an in-memory positions snapshot when one is active.
//!
//! FX rates are cached per contract for the duration of one valuation, so a book
//! with many USD names performs one rate lookup.
//!
//! [`PriceSupplier`]: crate::market_data::traits::historical_data_supplier::PriceSupplier

use crate::database::tables::DbTables;
use std::{collections::HashMap, sync::Arc};

#[cfg(feature = "backtest")]
use crate::backtester::setup::config::BacktestMode;
use ibapi::{Client, contracts::Contract, prelude::SecurityType};
use sqlx::PgPool;

use crate::{
    database::{
        models::AssetType,
        models_crud::current_positions::current_positions::{
            CurrentPositionsFullKeys, CurrentPositionsOps,
        },
    },
    contract::{HashContract, LocalContractTypes, get_contract_from},
    market_data::{
        consolidator::{Consolidator, MemoisedConsolidatorFns},
    },
    helpers::memoise::AnyMemoized,
};
use crate::schedule::contract_scheduler::ContractScheduler;

/// Reads a strategy's signed market value in SGD.
pub trait GetStrategyValue {
    /// Returns `sum(quantity * SGD price)` over the strategy's positions.
    ///
    /// Zero-quantity rows are skipped. Short positions contribute negatively.
    ///
    /// # Errors
    ///
    /// - the position read fails;
    /// - a price or FX rate cannot be fetched (including an unknown currency);
    /// - the memoised entry returns an unexpected type.
    fn get_strategy_sgd_value(&self, strategy: &str) -> Result<f64, String>;
}

impl<B: crate::broker::data_broker::DataBroker, S: ContractScheduler + Send + Sync> GetStrategyValue for Consolidator<B, S> {
    fn get_strategy_sgd_value(&self, strategy: &str) -> Result<f64, String> {
        #[cfg(not(feature = "backtest"))]
        {
            let entry = self
                .memoisers
                .get(&MemoisedConsolidatorFns::GetStrategyValue)
                .expect("all MemoisedConsolidatorFns variants must be registered");

            let result = entry.call_any(Box::new(strategy.to_string()))?;

            Ok(*result
                .downcast::<f64>()
                .unwrap_or_else(|_| panic!("AnyMemoized: return type mismatch for GetPrice")))
        }
        #[cfg(feature = "backtest")]
        {
            // Backtest: bypass the (empty) memoiser + call the supplier directly.
            Self::_get_strategy_sgd_value_backtest::<B>(&self.broker, &self.pool, strategy)
        }
    }
}

impl<B: crate::broker::data_broker::DataBroker, S: ContractScheduler + Send + Sync> Consolidator<B, S> {
    // Ignore Options contracts for this for the time being
    /// Live valuation body: reads the strategy's positions, then prices them.
    ///
    /// The database read runs on a spawned task and is awaited with
    /// `futures::executor::block_on`, because this function is called from
    /// synchronous strategy/gate code.
    pub(crate) fn _get_strategy_sgd_value(
        broker: &B,
        get_current_price_fn: &Box<dyn AnyMemoized>,
        handle: &tokio::runtime::Handle,
        pool: &PgPool,
        strategy: &str,
    ) -> Result<f64, String> {
        let pool = pool.clone();

        let strategy = strategy.to_string();
        let join_handle = handle.spawn(async move {
            let mut db = crate::database::db::DbDirect::connect(&pool);
            let mut current_stock_positions_crud = db.current_positions(&AssetType::Stock);
            let res = current_stock_positions_crud
                .get_pos_by_strat(
                    &strategy,
                    #[cfg(feature = "backtest")]
                    BacktestMode::Db,
                )
                .await;
            res
        });
        let positions = futures::executor::block_on(join_handle).map_err(|e| e.to_string())??;

        Self::_get_positions_value(broker, get_current_price_fn, positions)
    }

    /// Prices a list of positions and returns their signed SGD value.
    ///
    /// Skips zero quantities. A `ForexPair` position is itself the cash leg, so
    /// its own price is the rate (`CASH:SGD` is hard-coded to 1.0). Any other
    /// non-SGD currency is converted via `<currency>/SGD`; the instrument price
    /// and the FX rate each come from the `GetPrice` memoiser, and rates are
    /// cached per contract for this call.
    ///
    /// # Errors
    ///
    /// Propagates price lookup failures. A missing `CASH:<ccy>` conversion pair
    /// surfaces as an error from the price request.
    fn _get_positions_value(
        broker: &B,
        get_current_price_fn: &Box<dyn AnyMemoized>,
        positions: Vec<CurrentPositionsFullKeys>,
    ) -> Result<f64, String> {
        let mut sgd_value = 0.0;
        let mut exchange_rates: HashMap<HashContract, f64> = HashMap::new();

        // Typed wrapper around call_any so the Box::new + downcast boilerplate
        // and the client clone only happen in one place. Captures
        // `get_current_price_fn`/`client` by reference — fine since it's
        // only ever called synchronously within this loop, never stored.
        let call_price = |contract: Contract,
                          vwap: bool,
                          generic_ticks: Vec<String>,
                          is_second_try: bool|
         -> Result<f64, String> {
            let boxed = get_current_price_fn.call_any(Box::new((
                broker.clone(),
                contract,
                vwap,
                generic_ticks,
                is_second_try,
            )))?;
            boxed
                .downcast::<f64>()
                .map(|v| *v)
                .map_err(|_| "GetPrice memoiser: unexpected return type".to_string())
        };

        for position in positions {
            let (stock, currency, quantity) = match &position {
                CurrentPositionsFullKeys::Stock(v) => {
                    (v.stock.clone(), v.currency.clone(), v.quantity)
                }
                CurrentPositionsFullKeys::Options(v) => {
                    (v.stock.clone(), v.currency.clone(), v.quantity)
                }
            };

            if quantity == 0.0 {
                continue;
            }

            let contract = get_contract_from(&LocalContractTypes::CurrentPosFk(position));

            if contract.security_type == SecurityType::ForexPair {
                let hash_contract = HashContract::new(contract.clone());
                if !exchange_rates.contains_key(&hash_contract) {
                    let rate = if stock == "CASH:SGD" {
                        1.0
                    } else {
                        call_price(contract.clone(), false, vec![], false)?
                    };
                    exchange_rates.insert(hash_contract.clone(), rate);
                }
                sgd_value += exchange_rates.get(&hash_contract).unwrap() * quantity;
                continue;
            }

            if currency != "SGD" {
                let fx_contract = Contract {
                    symbol: currency.into(),
                    security_type: ibapi::prelude::SecurityType::ForexPair,
                    exchange: "IDEALPRO".into(),
                    currency: "SGD".into(),
                    ..Default::default()
                };
                let hash_contract = HashContract::new(fx_contract.clone());
                if !exchange_rates.contains_key(&hash_contract) {
                    let rate = call_price(fx_contract, false, vec![], false)?;
                    exchange_rates.insert(hash_contract.clone(), rate);
                }

                let mkt_value = call_price(contract, false, vec![], false)? * quantity;
                sgd_value += exchange_rates.get(&hash_contract).unwrap() * mkt_value;
            } else {
                let mkt_value = call_price(contract, false, vec![], false)? * quantity;
                sgd_value += mkt_value;
            }
        }

        Ok(sgd_value)
    }

    /// Backtest-only variant of `_get_strategy_sgd_value` — mirrors the prod
    /// position-valuation logic but calls `price_supplier.get_current_price`
    /// instead of the IBKR `GetPrice` memoiser. Under backtest the prod
    /// `_get_strategy_sgd_value` (which takes `&Arc<Client>` + the memoiser) is
    /// cfg-gated out.
    #[cfg(feature = "backtest")]
    pub(crate) fn _get_strategy_sgd_value_backtest<
        P: crate::broker::price_source::PriceSource,
    >(
        broker: &B,
        pool: &PgPool,
        strategy: &str,
    ) -> Result<f64, String> {
        // In-memory mode: read positions from the thread-local InMemoryState
        // (set by InMemoryReplay) instead of the DB. Avoids the DB round-trip.
        if let Some(state) = crate::backtester::methods::in_memory::state::current() {
            return Self::_get_strategy_sgd_value_from_positions::<P>(
                broker,
                state.current_positions_snapshot(),
            );
        }
        let pool = pool.clone();

        let strategy = strategy.to_string();
        let join_handle = tokio::spawn(async move {
            let mut db = crate::database::db::DbDirect::connect(&pool);
            let mut current_stock_positions_crud = db.current_positions(&AssetType::Stock);
            #[cfg(feature = "backtest")]
            let res = current_stock_positions_crud
                .get_pos_by_strat(&strategy, BacktestMode::Db)
                .await;
            #[cfg(not(feature = "backtest"))]
            let res = current_stock_positions_crud
                .get_pos_by_strat(&strategy)
                .await;
            res
        });
        let positions = futures::executor::block_on(join_handle).map_err(|e| e.to_string())??;

        let mut sgd_value = 0.0;
        let mut exchange_rates: HashMap<HashContract<'static>, f64> = HashMap::new();

        // The broker port takes (Contract, bool); the legacy tick list is gone.
        let call_price = |contract: Contract,
                          _vwap: bool,
                          _generic_ticks: Vec<String>,
                          _is_second_try: bool|
         -> Result<f64, String> {
            crate::broker::price_source::PriceSource::get_current_price(broker, contract, false)
        };

        for position in positions {
            let (stock, currency, quantity) = match &position {
                CurrentPositionsFullKeys::Stock(v) => {
                    (v.stock.clone(), v.currency.clone(), v.quantity)
                }
                CurrentPositionsFullKeys::Options(v) => {
                    (v.stock.clone(), v.currency.clone(), v.quantity)
                }
            };

            if quantity == 0.0 {
                continue;
            }

            let contract = get_contract_from(&LocalContractTypes::CurrentPosFk(position));

            if contract.security_type == SecurityType::ForexPair {
                let hash_contract = HashContract::borrowed(&contract);
                if !exchange_rates.contains_key(&hash_contract) {
                    let rate = if stock == "CASH:SGD" {
                        1.0
                    } else {
                        call_price(contract.clone(), false, vec![], false)?
                    };
                    exchange_rates.insert(hash_contract.static_clone(), rate);
                }
                sgd_value += exchange_rates.get(&hash_contract).unwrap() * quantity;
                continue;
            }

            if currency != "SGD" {
                let fx_contract = Contract {
                    symbol: currency.into(),
                    security_type: ibapi::prelude::SecurityType::ForexPair,
                    exchange: "IDEALPRO".into(),
                    currency: "SGD".into(),
                    ..Default::default()
                };
                let hash_contract = HashContract::borrowed(&fx_contract);
                if !exchange_rates.contains_key(&hash_contract) {
                    let rate = call_price(fx_contract.clone(), false, vec![], false)?;
                    exchange_rates.insert(hash_contract.static_clone(), rate);
                }

                let mkt_value = call_price(contract, false, vec![], false)? * quantity;
                sgd_value += exchange_rates.get(&hash_contract).unwrap() * mkt_value;
            } else {
                let mkt_value = call_price(contract, false, vec![], false)? * quantity;
                sgd_value += mkt_value;
            }
        }

        Ok(sgd_value)
    }

    /// In-memory helper: value a list of in-memory positions (from
    /// `InMemoryState`) into SGD. Mirrors the DB path's valuation (CASH:SGD =
    /// rate 1.0; non-SGD positions are FX-converted via the price supplier).
    /// Only handles Stock + CASH:* (the Noise strategy's scope).
    /// In-memory valuation of snapshot positions into SGD (backtest only).
    ///
    /// Supports stock rows and `CASH:*` rows; options are not handled here because
    /// the in-memory replay state does not model them. `CASH:SGD` contributes at
    /// 1.0, other cash rows via their FX pair, and non-SGD stocks via
    /// `<currency>/SGD`, with rates cached per call.
    ///
    /// # Errors
    ///
    /// Propagates any price-supplier failure.
    #[cfg(feature = "backtest")]
    pub(crate) fn _get_strategy_sgd_value_from_positions<
        P: crate::broker::price_source::PriceSource,
    >(
        broker: &B,
        positions: Vec<(
            crate::backtester::methods::in_memory::state::PositionKey,
            crate::backtester::methods::in_memory::state::InMemoryPosition,
        )>,
    ) -> Result<f64, String> {
        use crate::backtester::methods::in_memory::state::PositionKey;
        use crate::contract::HashContract;
        use ibapi::contracts::Contract;
        use ibapi::prelude::SecurityType;
        use std::collections::HashMap;

        let call_price = |contract: Contract| -> Result<f64, String> {
            crate::broker::price_source::PriceSource::get_current_price(broker, contract, false)
        };
        let mut sgd_value = 0.0;
        let mut exchange_rates: HashMap<HashContract<'static>, f64> = HashMap::new();

        for (key, pos) in positions {
            use crate::contract::build_contract_from_stock;

            if pos.quantity.abs() < 1e-9 {
                continue;
            }
            if key.stock == "CASH:SGD" {
                sgd_value += pos.quantity * 1.0;
                continue;
            }
            if key.stock.starts_with("CASH:") {
                // Non-SGD cash: value via the FX pair (base=stock, quote=SGD).
                let fx_contract = Contract {
                    symbol: key.stock.trim_start_matches("CASH:").to_string().into(),
                    security_type: SecurityType::ForexPair,
                    exchange: "IDEALPRO".into(),
                    currency: "SGD".into(),
                    ..Default::default()
                };
                let rate = call_price(fx_contract.clone())?;
                sgd_value += pos.quantity * rate;
                continue;
            }
            // Stock position.
            let contract =
                build_contract_from_stock(&key.stock, &key.primary_exchange, &key.currency);
            let price = call_price(contract.clone())?;
            let mkt_value = price * pos.quantity;

            // println!("Market value: {mkt_value}, price: {price}, qty: {}", pos.quantity);
            if key.currency == "SGD" {
                sgd_value += mkt_value;
            } else {
                let fx_contract = Contract {
                    symbol: key.currency.clone().into(),
                    security_type: SecurityType::ForexPair,
                    exchange: "IDEALPRO".into(),
                    currency: "SGD".into(),
                    ..Default::default()
                };
                let hash_contract = HashContract::borrowed(&fx_contract);
                let rate = if let Some(&r) = exchange_rates.get(&hash_contract) {
                    r
                } else {
                    let r = call_price(fx_contract.clone())?;
                    exchange_rates.insert(hash_contract.into_owned(), r);
                    r
                };
                // println!("Currency Rate: {rate}");
                sgd_value += rate * mkt_value;
            }
        }
        Ok(sgd_value)
    }
}

impl<B: crate::broker::data_broker::DataBroker, S: ContractScheduler + Send + Sync> Consolidator<B, S> {
    /// Valuates the **whole fund** (all strategies' grouped positions) in SGD.
    ///
    /// Uses `get_all_pos_grouped` and the live `GetPrice` memoiser. Intended for
    /// capital reporting, not per-strategy gating.
    ///
    /// # Errors
    ///
    /// Fails when the grouped position read fails or a price lookup fails.
    /// # Panics
    ///
    /// Panics if the `GetPrice` memoiser was never installed (live consolidators
    /// always install it; a backtest consolidator should use
    /// [`GetStrategyValue`] instead).
    pub(crate) fn get_fund_value(
        &self,
        handle: &tokio::runtime::Handle,
        pool: &PgPool,
    ) -> Result<f64, String> {
        let pool = pool.clone();

        let positions = handle
            .block_on(async move {
                let mut db = crate::database::db::DbDirect::connect(&pool);
                db.current_positions(&AssetType::Stock)
                    .get_all_pos_grouped()
                    .await
            })
            .map_err(|e| format!("failed to fetch all pos: {e:?}"))?;

        Self::_get_positions_value(
            &self.broker,
            &self
                .memoisers
                .get(&MemoisedConsolidatorFns::GetPrice)
                .unwrap(),
            positions,
        )
    }
}
