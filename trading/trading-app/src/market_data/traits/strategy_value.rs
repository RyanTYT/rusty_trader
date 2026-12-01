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
//! `feature = "backtest"` the memoised path is bypassed and positions come from
//! the replay client's account, priced through its [`PriceSource`].
//!
//! FX rates are cached per contract for the duration of one valuation, so a book
//! with many USD names performs one rate lookup.
//!
//! [`PriceSupplier`]: crate::market_data::traits::historical_data_supplier::PriceSupplier
//! [`PriceSource`]: crate::broker::price_source::PriceSource

use crate::database::tables::DbTables;
use std::collections::HashMap;

#[cfg(feature = "backtest")]
use crate::backtester::client::accounts::{InMemoryPosition, PositionKey};
use ibapi::{contracts::Contract, prelude::SecurityType};
use sqlx::PgPool;

use crate::{
    contract::{HashContract, LocalContractTypes, get_contract_from},
    database::{
        models::AssetType,
        models_crud::current_positions::current_positions::{
            CurrentPositionsFullKeys, CurrentPositionsOps,
        },
    },
    helpers::memoise::AnyMemoized,
    market_data::consolidator::{Consolidator, MemoisedConsolidatorFns},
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

impl<B: crate::broker::data_broker::SharedBroker, S: ContractScheduler + Send + Sync>
    GetStrategyValue for Consolidator<B, S>
{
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
            let positions = Self::_positions_from_account(strategy)?;

            Self::_get_positions_value(
                |contract| {
                    crate::broker::price_source::PriceSource::get_current_price(
                        &self.broker, contract, false,
                    )
                },
                positions,
            )
        }
    }
}

/// One position distilled for valuation: the contract to price plus its signed
/// quantity and quote currency.
struct ValuationPosition {
    stock: String,
    currency: String,
    quantity: f64,
    contract: Contract,
}

impl ValuationPosition {
    /// Builds a row from a database position, keeping the option identity that
    /// [`LocalContractTypes::CurrentPosFk`] encodes.
    fn from_current(position: CurrentPositionsFullKeys) -> Self {
        let (stock, currency, quantity) = match &position {
            CurrentPositionsFullKeys::Stock(v) => {
                (v.stock.clone(), v.currency.clone(), v.quantity)
            }
            CurrentPositionsFullKeys::Options(v) => {
                (v.stock.clone(), v.currency.clone(), v.quantity)
            }
        };
        let contract = get_contract_from(&LocalContractTypes::CurrentPosFk(position));

        Self {
            stock,
            currency,
            quantity,
            contract,
        }
    }

    /// Builds a row from a replay account. `CASH:<ccy>` rows are the cash leg,
    /// so they are priced as their IDEALPRO pair against SGD.
    #[cfg(feature = "backtest")]
    fn from_account(key: PositionKey, position: InMemoryPosition) -> Self {
        let contract = if key.stock == "CASH:SGD" {
            Contract {
                symbol: "SGD".into(),
                security_type: SecurityType::ForexPair,
                exchange: "IDEALPRO".into(),
                currency: "SGD".into(),
                ..Default::default()
            }
        } else if let Some(currency) = key.stock.strip_prefix("CASH:") {
            Contract {
                symbol: currency.to_string().into(),
                security_type: SecurityType::ForexPair,
                exchange: "IDEALPRO".into(),
                currency: "SGD".into(),
                ..Default::default()
            }
        } else {
            crate::contract::build_contract_from_stock(
                &key.stock,
                &key.primary_exchange,
                &key.currency,
            )
        };

        Self {
            stock: key.stock,
            currency: key.currency,
            quantity: position.quantity,
            contract,
        }
    }
}

impl<B: crate::broker::data_broker::SharedBroker, S: ContractScheduler + Send + Sync>
    Consolidator<B, S>
{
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
        let positions = Self::_positions_from_db(handle, pool, strategy)?
            .into_iter()
            .map(ValuationPosition::from_current)
            .collect();

        Self::_get_positions_value(
            |contract| {
                let boxed = get_current_price_fn.call_any(Box::new((
                    broker.clone(),
                    contract,
                    false,
                    Vec::<String>::new(),
                    false,
                )))?;
                boxed
                    .downcast::<f64>()
                    .map(|v| *v)
                    .map_err(|_| "GetPrice memoiser: unexpected return type".to_string())
            },
            positions,
        )
    }

    #[cfg(not(feature = "backtest"))]
    fn _positions_from_db(
        handle: &tokio::runtime::Handle,
        pool: &PgPool,
        strategy: &str,
    ) -> Result<Vec<CurrentPositionsFullKeys>, String> {
        let pool = pool.clone();
        let strategy = strategy.to_string();
        let join_handle = handle.spawn(async move {
            let mut db = crate::database::db::DbDirect::connect(&pool);
            let mut current_stock_positions_crud = db.current_positions(&AssetType::Stock);
            current_stock_positions_crud.get_pos_by_strat(&strategy).await
        });

        futures::executor::block_on(join_handle).map_err(|e| e.to_string())?
    }

    /// Replay positions come from the client's account for the strategy.
    #[cfg(feature = "backtest")]
    fn _positions_from_account(strategy: &str) -> Result<Vec<ValuationPosition>, String> {
        let session = crate::backtester::session::current().ok_or_else(|| {
            "strategy valuation requires an installed replay session".to_string()
        })?;
        let account = session
            .client()
            .account(strategy)
            .ok_or_else(|| format!("no account registered for '{strategy}'"))?;

        Ok(account
            .current_positions_snapshot()
            .into_iter()
            .map(|(key, position)| ValuationPosition::from_account(key, position))
            .collect())
    }

    /// Prices a list of positions and returns their signed SGD value.
    ///
    /// Skips zero quantities. A `ForexPair` position is itself the cash leg, so
    /// its own price is the rate (`CASH:SGD` is hard-coded to 1.0). Any other
    /// non-SGD currency is converted via `<currency>/SGD`; rates are cached for
    /// this call.
    ///
    /// # Errors
    ///
    /// Propagates price lookup failures. A missing `CASH:<ccy>` conversion pair
    /// surfaces as an error from the price request.
    fn _get_positions_value<P>(mut call_price: P, positions: Vec<ValuationPosition>) -> Result<f64, String>
    where
        P: FnMut(Contract) -> Result<f64, String>,
    {
        let mut sgd_value = 0.0;
        let mut exchange_rates: HashMap<HashContract<'static>, f64> = HashMap::new();

        for position in positions {
            if position.quantity == 0.0 {
                continue;
            }

            if position.contract.security_type == SecurityType::ForexPair {
                let hash_contract = HashContract::borrowed(&position.contract);
                if !exchange_rates.contains_key(&hash_contract) {
                    let rate = if position.stock == "CASH:SGD" {
                        1.0
                    } else {
                        call_price(position.contract.clone())?
                    };
                    exchange_rates.insert(hash_contract.static_clone(), rate);
                }
                sgd_value += exchange_rates.get(&hash_contract).unwrap() * position.quantity;
                continue;
            }

            if position.currency != "SGD" {
                let fx_contract = Contract {
                    symbol: position.currency.clone().into(),
                    security_type: SecurityType::ForexPair,
                    exchange: "IDEALPRO".into(),
                    currency: "SGD".into(),
                    ..Default::default()
                };
                let hash_contract = HashContract::borrowed(&fx_contract);
                let rate = if let Some(&rate) = exchange_rates.get(&hash_contract) {
                    rate
                } else {
                    let rate = call_price(fx_contract.clone())?;
                    exchange_rates.insert(hash_contract.static_clone(), rate);
                    rate
                };

                let mkt_value = call_price(position.contract)? * position.quantity;
                sgd_value += rate * mkt_value;
            } else {
                let mkt_value = call_price(position.contract)? * position.quantity;
                sgd_value += mkt_value;
            }
        }

        Ok(sgd_value)
    }
}

impl<B: crate::broker::data_broker::SharedBroker, S: ContractScheduler + Send + Sync>
    Consolidator<B, S>
{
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
    pub(crate) fn _get_fund_value(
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

        let get_current_price_fn = self
            .memoisers
            .get(&MemoisedConsolidatorFns::GetPrice)
            .unwrap();

        Self::_get_positions_value(
            |contract| {
                let boxed = get_current_price_fn.call_any(Box::new((
                    self.broker.clone(),
                    contract,
                    false,
                    Vec::<String>::new(),
                    false,
                )))?;
                boxed
                    .downcast::<f64>()
                    .map(|v| *v)
                    .map_err(|_| "GetPrice memoiser: unexpected return type".to_string())
            },
            positions
                .into_iter()
                .map(ValuationPosition::from_current)
                .collect(),
        )
    }
}
