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

use crate::schedule::contract_scheduler::ContractScheduler;
use crate::{
    contract::{HashContract, LocalContractTypes, base_currency, get_contract_from},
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
///     async fn get_strategy_sgd_value(&self, strategy: &str) -> Result<f64, String>;
/// }
/// ```
#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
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
    async fn get_strategy_sgd_value(&self, strategy: &str) -> Result<f64, String>;
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl<B: crate::broker::data_broker::SharedBroker + 'static, S: ContractScheduler + Send + Sync>
    GetStrategyValue for Consolidator<B, S>
{
    async fn get_strategy_sgd_value(&self, strategy: &str) -> Result<f64, String> {
        #[cfg(not(feature = "backtest"))]
        {
            let entry = self
                .memoisers
                .get(&MemoisedConsolidatorFns::GetStrategyValue)
                .expect("all MemoisedConsolidatorFns variants must be registered");

            let result = entry.call_any_async(Box::new(strategy.to_string())).await?;

            Ok(*result.downcast::<f64>().unwrap_or_else(|_| {
                panic!("AnyMemoized: return type mismatch for GetStrategyValue")
            }))
        }
        #[cfg(feature = "backtest")]
        {
            let broker = self.broker.clone();
            Self::_strategy_sgd_value(&self.pool, strategy, |contract| {
                let broker = broker.clone();
                Box::pin(async move { broker.get_current_price(&contract, false).await })
            })
            .await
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

/// Boxed price lookup used by the valuation helpers: one `Contract` in, one
/// price out. Boxed rather than `AsyncFnMut` so the compiler can prove the
/// future is `Send` when the memoised live path needs it.
#[cfg(not(feature = "backtest"))]
pub(crate) type PriceFut =
    std::pin::Pin<Box<dyn Future<Output = Result<f64, String>> + Send + 'static>>;
#[cfg(feature = "backtest")]
pub(crate) type PriceFut = std::pin::Pin<Box<dyn Future<Output = Result<f64, String>> + 'static>>;

impl<B: crate::broker::data_broker::SharedBroker + 'static, S: ContractScheduler + Send + Sync>
    Consolidator<B, S>
{
    /// Reads the strategy's positions through the intercepted CRUD, then prices
    /// them. Shared by both lanes: live reads Postgres, replay reads the
    /// session's account (or Postgres when no session is installed).
    pub(crate) async fn _strategy_sgd_value<P>(
        pool: &PgPool,
        strategy: &str,
        mut call_price: P,
    ) -> Result<f64, String>
    where
        P: FnMut(Contract) -> PriceFut,
    {
        let mut db = crate::database::db::DbDirect::connect(pool);
        let mut positions = Vec::new();
        for asset in [AssetType::Stock, AssetType::Option] {
            let rows = db
                .current_positions(&asset)
                .get_pos_by_strat(strategy)
                .await?;
            positions.extend(rows.into_iter().map(ValuationPosition::from_current));
        }
        Self::_get_positions_value(&mut call_price, positions)
            .await
            .map(|v| v)
            .map_err(|e| format!("failed to read positions: {e:?}"))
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
    async fn _get_positions_value<P>(
        mut call_price: P,
        positions: Vec<ValuationPosition>,
    ) -> Result<f64, String>
    where
        P: FnMut(Contract) -> PriceFut,
    {
        let mut sgd_value = 0.0;
        let mut exchange_rates: HashMap<HashContract<'static>, f64> = HashMap::new();
        let base = base_currency();

        for position in positions {
            if position.quantity == 0.0 {
                continue;
            }

            if position.contract.security_type == Some(SecurityType::ForexPair) {
                let hash_contract = HashContract::borrowed(&position.contract);
                if !exchange_rates.contains_key(&hash_contract) {
                    let rate = if position.stock.strip_prefix("CASH:") == Some(base) {
                        1.0
                    } else {
                        call_price(position.contract.clone()).await?
                    };
                    exchange_rates.insert(hash_contract.static_clone(), rate);
                }
                sgd_value += exchange_rates.get(&hash_contract).unwrap() * position.quantity;
                continue;
            }

            if position.currency != base {
                let fx_contract = Contract {
                    symbol: position.currency.clone().into(),
                    security_type: Some(SecurityType::ForexPair),
                    exchange: "IDEALPRO".into(),
                    currency: base.into(),
                    ..Default::default()
                };
                let hash_contract = HashContract::borrowed(&fx_contract);
                let rate = if let Some(&rate) = exchange_rates.get(&hash_contract) {
                    rate
                } else {
                    let rate = call_price(fx_contract.clone()).await?;
                    exchange_rates.insert(hash_contract.static_clone(), rate);
                    rate
                };

                let mkt_value = call_price(position.contract).await? * position.quantity;
                sgd_value += rate * mkt_value;
            } else {
                let mkt_value = call_price(position.contract).await? * position.quantity;
                sgd_value += mkt_value;
            }
        }

        Ok(sgd_value)
    }
}

impl<B: crate::broker::data_broker::SharedBroker + 'static, S: ContractScheduler + Send + Sync>
    Consolidator<B, S>
{
    /// SGD value of one position that came from the broker rather than from our
    /// own tables (`GET /account`).
    ///
    /// Prices through the memoised `PriceSource` (15-minute TTL), so a broker
    /// snapshot values its positions with the same rates the allocator uses.
    /// A `ForexPair` position is priced as its own rate, mirroring
    /// `_get_positions_value`.
    ///
    /// # Errors
    ///
    /// Propagates the price/FX lookup failure for the contract.
    pub async fn sgd_value_of(&self, contract: &Contract, quantity: f64) -> Result<f64, String> {
        let position = ValuationPosition {
            stock: contract.symbol.to_string(),
            currency: contract.currency.to_string(),
            quantity,
            contract: contract.clone(),
        };
        let broker = self.broker.clone();
        Self::_get_positions_value(
            move |contract| {
                let broker = broker.clone();
                Box::pin(async move { broker.get_current_price(&contract, false).await })
            },
            vec![position],
        )
        .await
    }

    /// Valuates the **whole fund** (all strategies' grouped positions) in SGD.
    ///
    /// Uses `get_all_pos_grouped` through the intercepted CRUD — Postgres live,
    /// the replay account (or Postgres) under the backtest feature.
    ///
    /// # Errors
    ///
    /// Fails when the grouped position read fails or a price lookup fails.
    pub(crate) async fn _get_fund_value(&self) -> Result<f64, String> {
        let mut db = crate::database::db::DbDirect::connect(&self.pool);
        let mut positions = Vec::new();
        for asset in [AssetType::Stock, AssetType::Option] {
            positions.extend(db.current_positions(&asset).get_all_pos_grouped().await?);
        }

        let broker = self.broker.clone();
        Self::_get_positions_value(
            |contract| {
                let broker = broker.clone();
                Box::pin(async move { broker.get_current_price(&contract, false).await })
            },
            positions
                .into_iter()
                .map(ValuationPosition::from_current)
                .collect(),
        )
        .await
    }
}
