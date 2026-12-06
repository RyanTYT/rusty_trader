//! SGD valuation of a strategy's book.
//!
//! [`GetStrategyValue`] is the read trait used by fund gates and the HTTP
//! strategy-value endpoint. A value is computed as:
//!
//! 1. read the strategy's current stock positions (the stock table already
//!    contains `CASH:<ccy>` rows, so cash is included);
//! 2. price each non-zero position in its own currency;
//! 3. convert to SGD — `CASH:SGD` is 1.0, any other cash row uses its FX pair,
//!    and a non-SGD instrument is converted through `<currency>/SGD` on
//!    IDEALPRO.
//!
//! Live, the whole result is memoised for 60 seconds and prices come from the
//! memoised `GetPrice` function (15-minute TTL). A replay build bypasses both
//! caches: positions come from the intercepted CRUD (account or SQL) and prices
//! from the replay [`PriceSource`].
//!
//! FX rates are cached per contract for the duration of one valuation, so a book
//! with many USD names performs one rate lookup.
//!
//! [`PriceSupplier`]: crate::market_data::traits::historical_data_supplier::PriceSupplier
//! [`PriceSource`]: crate::broker::price_source::PriceSource

use crate::database::tables::DbTables;
use std::collections::HashMap;

use ibapi::{contracts::Contract, prelude::SecurityType};
use sqlx::PgPool;

use crate::market_data::traits::historical_data_supplier::PriceSupplier;
use crate::schedule::contract_scheduler::ContractScheduler;
use crate::{
    contract::{HashContract, LocalContractTypes, get_contract_from},
    database::{
        models::AssetType,
        models_crud::current_positions::current_positions::{
            CurrentPositionsFullKeys, CurrentPositionsOps,
        },
    },
    market_data::consolidator::{Consolidator, MemoisedConsolidatorFns},
};

/// ```text
/// pub trait GetStrategyValue {
///     // Required method
///     fn get_strategy_sgd_value(&self, strategy: &str) -> Result<f64, String>;
/// }
/// ```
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

            Ok(*result.downcast::<f64>().unwrap_or_else(|_| {
                panic!("AnyMemoized: return type mismatch for GetStrategyValue")
            }))
        }
        #[cfg(feature = "backtest")]
        {
            Self::_strategy_sgd_value(&self.handle, &self.pool, strategy, |contract| {
                self.get_current_price(contract, false, &[])
            })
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
            CurrentPositionsFullKeys::Stock(v) => (v.stock.clone(), v.currency.clone(), v.quantity),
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
}

impl<B: crate::broker::data_broker::SharedBroker, S: ContractScheduler + Send + Sync>
    Consolidator<B, S>
{
    /// Reads the strategy's positions through the intercepted CRUD, then prices
    /// them. Shared by both lanes: live reads Postgres, replay reads the
    /// session's account (or Postgres when no session is installed).
    pub(crate) fn _strategy_sgd_value<P>(
        handle: &tokio::runtime::Handle,
        pool: &PgPool,
        strategy: &str,
        call_price: P,
    ) -> Result<f64, String>
    where
        P: FnMut(Contract) -> Result<f64, String>,
    {
        let pool = pool.clone();
        let strategy = strategy.to_string();
        let read = move || {
            let pool = pool.clone();
            let strategy = strategy.clone();
            async move {
                let mut db = crate::database::db::DbDirect::connect(&pool);
                let mut positions = Vec::new();
                for asset in [AssetType::Stock, AssetType::Option] {
                    positions.extend(
                        db.current_positions(&asset)
                            .get_pos_by_strat(&strategy)
                            .await?,
                    );
                }
                Ok::<_, String>(positions)
            }
        };
        // Inside a runtime (the replay's warm-up) blocking on the caller's
        // handle would panic; an installed session answers without waiting, and
        // SQL gets its own runtime on a scratch thread.
        #[cfg(feature = "backtest")]
        let positions = if crate::backtester::session::current().is_some() {
            futures::executor::block_on(read())
        } else if tokio::runtime::Handle::try_current().is_ok() {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .expect("valuation runtime")
                            .block_on(read())
                    })
                    .join()
                    .expect("valuation thread panicked")
            })
        } else {
            handle.block_on(read())
        };
        #[cfg(not(feature = "backtest"))]
        let positions = handle.block_on(read());
        let positions = positions.map_err(|e| format!("failed to read positions: {e:?}"))?;

        Self::_get_positions_value(
            call_price,
            positions
                .into_iter()
                .map(ValuationPosition::from_current)
                .collect(),
        )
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
    fn _get_positions_value<P>(
        mut call_price: P,
        positions: Vec<ValuationPosition>,
    ) -> Result<f64, String>
    where
        P: FnMut(Contract) -> Result<f64, String>,
    {
        let mut sgd_value = 0.0;
        let mut exchange_rates: HashMap<HashContract<'static>, f64> = HashMap::new();

        for position in positions {
            if position.quantity == 0.0 {
                continue;
            }

            if position.contract.security_type == Some(SecurityType::ForexPair) {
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
                    security_type: Some(SecurityType::ForexPair),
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
    /// Uses `get_all_pos_grouped` through the intercepted CRUD — Postgres live,
    /// the replay account (or Postgres) under the backtest feature.
    ///
    /// # Errors
    ///
    /// Fails when the grouped position read fails or a price lookup fails.
    pub(crate) fn _get_fund_value(&self) -> Result<f64, String> {
        let pool = self.pool.clone();

        let positions = self
            .handle
            .block_on(async move {
                let mut db = crate::database::db::DbDirect::connect(&pool);
                let mut positions = Vec::new();
                for asset in [AssetType::Stock, AssetType::Option] {
                    positions.extend(db.current_positions(&asset).get_all_pos_grouped().await?);
                }
                Ok::<_, String>(positions)
            })
            .map_err(|e| format!("failed to fetch all pos: {e:?}"))?;

        Self::_get_positions_value(
            |contract| self.get_current_price(contract, false, &[]),
            positions
                .into_iter()
                .map(ValuationPosition::from_current)
                .collect(),
        )
    }
}
