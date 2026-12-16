//! Read-side facade for prices, contracts and strategy values.
//!
//! [`Consolidator`] is the object strategies and the server hold. It combines
//!
//! - a [`MarketDataHandler`] (live subscriptions and the price cache),
//! - memoised price and strategy-value lookups, and
//! - a contract-details cache used for validation.
//!
//! The point of the type is to make the common reads cheap and consistent:
//! [`PriceSupplier`](crate::market_data::traits::historical_data_supplier::PriceSupplier)
//! prices are cached for 15 minutes, strategy values for 60
//! seconds, and contract details for 5 days (max 100 entries). In the live
//! build histogram freshness is maintained by `update_at_least_n_days_data`,
//! which checks bar counts in TimescaleDB before asking IBKR for more.
//!
//! Under `feature = "backtest"` the broker is the replay `BacktestClient` and
//! `Consolidator::new_for_backtest` is used; the rest of the API is unchanged.
//!
//! # Calendar rules
//!
//! Bar-availability helpers implement the market calendar used to decide
//! whether the newest bar is stale:
//!
//! - stocks/futures: 09:30–16:30 NY, 5-minute grid;
//! - options: 09:00–16:00 NY, 5-minute grid;
//! - FX/CFD: continuous from Sunday 17:00 to Friday 17:00 NY, with New Year,
//!   Christmas and Good Friday (Computus) excluded.
//!
//! These helpers `panic!` on asset types they do not model rather than guessing.

use std::{collections::HashMap, sync::Arc, time::Duration};

use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Timelike};
use chrono_tz::{America::New_York, Tz};
use ibapi::{Client, contracts::ContractDetails, prelude::Contract};
use moka::sync::Cache;
use sqlx::PgPool;

use crate::broker::data_broker::{DataBroker, DefaultDataBroker};
#[cfg(not(feature = "backtest"))]
use crate::helpers::memoise::{AnyMemoizedAsync, MemoizedAsync};

use crate::{
    contract::HashContract,
    database::models::AssetType,
    market_data::feed::MarketDataHandler,
    schedule::contract_scheduler::{ContractScheduler, IbkrContractScheduler},
};

const NYSE_OPEN_TIME: (u32, u32) = (9, 30);
const NYSE_CLOSE_TIME: (u32, u32) = (16, 30);

const OPTION_OPEN_TIME: (u32, u32) = (9, 0);
const OPTION_CLOSE_TIME: (u32, u32) = (16, 0);

const STOCK_BAR_GRANULARITY_MIN: u32 = 5;
const OPTION_BAR_GRANULARITY_MIN: u32 = 5;
// const FOREX_BAR_GRANULARITY_MIN: u32 = 1;

/// Names of the operations whose results are memoised in [`Consolidator`].
///
/// The map is keyed by this enum so each function can have its own TTL and
/// input/output types while sharing one type-erased store.
#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub enum MemoisedConsolidatorFns {
    /// Current price of a contract (15-minute TTL).
    GetPrice,
    /// SGD value of a strategy's positions (60-second TTL).
    GetStrategyValue,
    /// Available funds (reserved; not populated in the current build).
    GetAvailableFunds,
}

/// Shared read facade over live market data, caches and the database.
pub struct Consolidator<
    B: DataBroker = DefaultDataBroker,
    S: ContractScheduler + Send + Sync = IbkrContractScheduler,
> {
    /// Pool used for bar reads and strategy-value computation.
    ///
    /// For all means and purposes - populate_historical_data is used in strategy thread (plain OS thread)
    /// or main thread, which means PgPool should always be the main thread's PgPool and so,
    /// storing here should be fine (though is probably a bad design choice per se)
    pub pool: PgPool,
    /// Owns the live subscription threads; shut down via [`Consolidator::async_drop`].
    pub(crate) market_data_handler: MarketDataHandler,
    /// Type-erased memoised functions keyed by [`MemoisedConsolidatorFns`].
    ///
    /// Live entries are async (they await the broker inside the caller's task);
    /// the replay constructor installs an empty map, so its value type is only a
    /// placeholder.
    #[cfg(not(feature = "backtest"))]
    pub(super) memoisers: Arc<HashMap<MemoisedConsolidatorFns, Arc<Box<dyn AnyMemoizedAsync>>>>,
    /// Empty in the replay lane; see the live field for the real store.
    #[cfg(feature = "backtest")]
    pub(super) memoisers: Arc<HashMap<MemoisedConsolidatorFns, ()>>,
    /// Contract details by `contract_id`; 5-day TTL, 100 entries (live).
    pub(crate) memoised_contract_details: Arc<Cache<i32, ContractDetails>>,

    /// Decides whether a contract is currently trading (live only).
    #[cfg(not(feature = "backtest"))]
    pub(super) contract_scheduler: Arc<S>,

    /// Keeps `S` in the type where no scheduler is stored.
    #[cfg(feature = "backtest")]
    _scheduler: std::marker::PhantomData<S>,

    /// Broker-side data capabilities: prices, historical bars, contract details.
    pub(crate) broker: B,
}

#[cfg(not(feature = "backtest"))]
impl<S: ContractScheduler + Send + Sync> Consolidator<Arc<Client>, S> {
    /// Stops market-data threads and disconnects the IBKR client.
    ///
    /// Dropping cannot await the producer/consumer shutdown, so prefer this.
    pub async fn async_drop(&mut self) {
        self.market_data_handler.async_drop().await;
        tracing::info!("Client disconnected");
        self.broker.disconnect().await;
    }
}

#[cfg(not(feature = "backtest"))]
impl<B: crate::broker::data_broker::SharedBroker, S: ContractScheduler + Send + Sync>
    Consolidator<B, S>
{
    /// Builds the live consolidator and installs the memoised lookups.
    ///
    /// Memoiser keys:
    /// - price: `(HashContract, vwap, generic_ticks, is_second_try)` — `false`
    ///   and `true` are separate entries because the retry uses a different
    ///   request shape;
    /// - strategy value: the strategy name.
    ///
    /// Contract details get their own 5-day/100-entry cache.
    #[cfg(not(feature = "backtest"))]
    pub fn new(
        pool: PgPool,
        broker: B,
        market_data_handler: MarketDataHandler,
        contract_scheduler: Arc<S>,
    ) -> Self {
        let price_ttl = Duration::from_mins(15);
        let ttl = Duration::from_secs(60);
        let mut memoisers: HashMap<MemoisedConsolidatorFns, Arc<Box<dyn AnyMemoizedAsync>>> =
            HashMap::new();
        let get_price_fn: Arc<Box<dyn AnyMemoizedAsync>> = Arc::new(Box::new(MemoizedAsync::new(
            price_ttl,
            // I = (B, Contract, bool, Vec<String>, bool) — everything owned,
            // so it's Send + 'static and can go through the type-erased map.
            |input: &(B, Contract, bool, Vec<String>, bool)| {
                let (_, contract, vwap, generic_ticks, is_second_try) = input;
                (
                    HashContract::new(contract.clone()),
                    *vwap,
                    generic_ticks.clone(),
                    *is_second_try,
                )
            },
            {
                move |input: (B, Contract, bool, Vec<String>, bool)| {
                    Box::pin(async move {
                        let (broker, contract, vwap, generic_ticks, is_second_try) = input;
                        let ticks_refs: Vec<&str> =
                            generic_ticks.iter().map(String::as_str).collect();
                        Self::_get_current_price(
                            broker,
                            &contract,
                            vwap,
                            &ticks_refs,
                            is_second_try,
                        )
                        .await
                    })
                }
            },
        )));
        memoisers.insert(MemoisedConsolidatorFns::GetPrice, get_price_fn.clone());
        let (cloned_broker, cloned_pool) = (broker.clone(), pool.clone());
        memoisers.insert(
            MemoisedConsolidatorFns::GetStrategyValue,
            Arc::new(Box::new(MemoizedAsync::new(
                ttl,
                |input: &String| input.clone(),
                move |input: String| {
                    let price_fn = get_price_fn.clone();
                    let broker = cloned_broker.clone();
                    let pool = cloned_pool.clone();
                    Box::pin(async move {
                        Self::_strategy_sgd_value(&pool, &input, |contract| {
                            let price_fn = price_fn.clone();
                            let broker = broker.clone();
                            Box::pin(async move {
                                let boxed = price_fn
                                    .call_any_async(Box::new((
                                        broker,
                                        contract,
                                        false,
                                        Vec::<String>::new(),
                                        false,
                                    )))
                                    .await?;
                                boxed.downcast::<f64>().map(|v| *v).map_err(|_| {
                                    "GetPrice memoiser: unexpected return type".to_string()
                                })
                            })
                        })
                        .await
                    })
                },
            ))),
        );

        Self {
            pool: pool.clone(),
            broker,
            market_data_handler: market_data_handler,
            // contract_coordinator: Arc::new(IbkrContractScheduler::new(client)),
            memoisers: Arc::new(memoisers),
            memoised_contract_details: Arc::new(
                Cache::builder()
                    .time_to_live(Duration::from_hours(24 * 5))
                    .max_capacity(100)
                    .build(),
            ),
            contract_scheduler,
        }
    }

}

impl<B, S> Consolidator<B, S>
where
    B: DataBroker,
    S: ContractScheduler + Send + Sync,
{
    pub fn invalidate_strategy_value_cache(&self) {
        #[cfg(not(feature = "backtest"))]
        if let Some(entry) = self
            .memoisers
            .get(&MemoisedConsolidatorFns::GetStrategyValue)
        {
            entry.clear_any();
        }
    }
}

#[cfg(feature = "backtest")]
impl Consolidator<Arc<crate::backtester::client::BacktestClient>> {
    /// Builds a replay consolidator whose reads go to `broker`.
    ///
    /// Unlike `Consolidator::new`, this installs **no** memoised price or
    /// strategy-value functions (`memoisers` is empty); every read reaches the
    /// replay client. That keeps backtests deterministic and replayable.
    pub fn new_for_backtest(
        handle: tokio::runtime::Handle,
        pool: PgPool,
        broker: Arc<crate::backtester::client::BacktestClient>,
        market_data_handler: MarketDataHandler,
    ) -> Self {
        Self {
            pool,
            market_data_handler,
            memoisers: Arc::new(HashMap::new()),
            memoised_contract_details: Arc::new(
                Cache::builder()
                    .time_to_live(Duration::from_hours(24))
                    .max_capacity(100)
                    .build(),
            ),
            broker,
            _scheduler: std::marker::PhantomData,
        }
    }
}

/// Last FX trading minute at or before `now`.
///
/// Walks backwards one minute at a time until [`is_fx_trading_datetime`] agrees,
/// so it can cross a weekend or holiday. Always returns a value; callers using
/// it as "the newest bar that can exist" get the pre-open minute before the
/// session rather than `None`.
///
/// pub(crate) visibility ONLY for testing purposes
pub(crate) fn last_bar_available_time_forex(now: DateTime<Tz>) -> DateTime<Tz> {
    let mut cursor = now;
    while !is_fx_trading_datetime(&cursor) {
        cursor -= Duration::from_mins(1);
    }
    cursor
}

/// Grid-based variant used by stock and option: floor-to-grid, optionally
/// cap at a session close, then gate on a session-open threshold.
/// Returns `None` if we're before the open threshold (nothing to refresh yet).
///
/// Stocks/futures use a 09:30–16:30 NY session on a 5-minute grid; options use
/// 09:00–16:00 NY on a 5-minute grid; FX/CFD defer to
/// [`last_bar_available_time_forex`]. The result is the *start* of the newest
/// bucket that can be complete at `now`.
///
/// # Panics
///
/// Panics for asset types this calendar does not model (`CASH`, [`Unknown`](crate::strategy::unknown)), and
/// on impossible New York local times (DST gaps) when capping at the close.
///
/// pub(crate) visibility ONLY for testing purposes
pub(crate) fn last_bar_available(
    now: DateTime<Tz>,
    asset_type: &AssetType,
) -> Option<DateTime<Tz>> {
    let (open, close, granularity_minutes) = match asset_type {
        AssetType::Stock | AssetType::Future => {
            (NYSE_OPEN_TIME, NYSE_CLOSE_TIME, STOCK_BAR_GRANULARITY_MIN)
        }
        AssetType::Option => (
            OPTION_OPEN_TIME,
            OPTION_CLOSE_TIME,
            OPTION_BAR_GRANULARITY_MIN,
        ),
        AssetType::CFD | AssetType::ForexPair => return Some(last_bar_available_time_forex(now)),
        _ => panic!("Should not be using this function for AssetType not stock or option"),
    };
    let floored_minute = now.minute() - (now.minute() % granularity_minutes);
    let mut last_bar = now
        .with_minute(floored_minute as u32)
        .expect("Expected corrected minute")
        .with_second(0)
        .unwrap()
        .with_nanosecond(0)
        .unwrap()
        - Duration::from_mins(granularity_minutes as u64);

    let close_time = now
        .date_naive()
        .and_hms_opt(close.0, close.1, 0)
        .and_then(|t| New_York.from_local_datetime(&t).single())
        .expect("Invalid NY datetime");
    if last_bar >= close_time {
        last_bar = close_time - Duration::from_mins(granularity_minutes as u64);
    }

    let open_threshold = now
        .date_naive()
        .and_hms_opt(open.0, open.1, 0)
        .and_then(|t| New_York.from_local_datetime(&t).single())
        .expect("Invalid NY datetime");
    (last_bar > open_threshold).then_some(last_bar)
}

/// Whether `dt` falls inside an FX trading window.
///
/// New York time: Sunday from 17:00 through Friday before 17:00; Saturday is
/// closed. New Year's Day and Christmas are excluded on their observed weekday
/// (Saturday holidays observed Friday, Sunday holidays observed Monday), as is
/// Good Friday computed with the Meeus/Jones/Butcher (Computus) algorithm.
pub(crate) fn is_fx_trading_datetime(dt: &DateTime<Tz>) -> bool {
    fn is_fx_market_holiday(date: NaiveDate) -> bool {
        let year = date.year();

        // New Year's Day (observed)
        if is_observed_holiday(date, year, 1, 1) {
            return true;
        }
        // If New Year's Day falls on Sat -> Fri observes Holiday
        if is_observed_holiday(date, year + 1, 1, 1) {
            return true;
        }

        // Christmas Day (observed)
        if is_observed_holiday(date, year, 12, 25) {
            return true;
        }

        // Good Friday (Easter-based, varies each year)
        if date == calculate_good_friday(year) {
            return true;
        }

        false
    }

    /// Check if a holiday is observed on this date (handles weekend adjustments)
    fn is_observed_holiday(date: NaiveDate, year: i32, month: u32, day: u32) -> bool {
        if let Some(holiday) = NaiveDate::from_ymd_opt(year, month, day) {
            match holiday.weekday() {
                // If holiday falls on Saturday, observed on Friday
                chrono::Weekday::Sat => date == holiday - chrono::Days::new(1),
                // If holiday falls on Sunday, observed on Monday
                chrono::Weekday::Sun => date == holiday + chrono::Days::new(1),
                // Weekday holiday observed on actual day
                _ => date == holiday,
            }
        } else {
            false
        }
    }

    /// Calculate Good Friday for a given year using the Computus algorithm
    fn calculate_good_friday(year: i32) -> NaiveDate {
        // Meeus/Jones/Butcher algorithm for Gregorian calendar
        let a = year % 19;
        let b = year / 100;
        let c = year % 100;
        let d = b / 4;
        let e = b % 4;
        let f = (b + 8) / 25;
        let g = (b - f + 1) / 3;
        let h = (19 * a + b - d - g + 15) % 30;
        let i = c / 4;
        let k = c % 4;
        let l = (32 + 2 * e + 2 * i - h - k) % 7;
        let m = (a + 11 * h + 22 * l) / 451;
        let month = (h + l - 7 * m + 114) / 31;
        let day = ((h + l - 7 * m + 114) % 31) + 1;

        // Easter Sunday
        let easter = NaiveDate::from_ymd_opt(year, month as u32, day as u32).unwrap();

        // Good Friday is 2 days before Easter
        easter - chrono::Days::new(2)
    }

    // FX constants (New York time)
    const FX_WEEK_OPEN_HOUR: u32 = 17; // Sunday 17:00 NY
    const FX_WEEK_CLOSE_HOUR: u32 = 17; // Friday 17:00 NY

    // Check if it's a FX market holiday
    if is_fx_market_holiday(dt.date_naive()) {
        return false;
    }

    let weekday = dt.weekday();
    match weekday {
        chrono::Weekday::Sun => dt.hour() >= FX_WEEK_OPEN_HOUR,
        chrono::Weekday::Fri => dt.hour() < FX_WEEK_CLOSE_HOUR,
        chrono::Weekday::Sat => false,
        _ => true, // Mon–Thu always trading
    }
}

/// Start of the FX trading day that contains `date`: 17:00 New York on the
/// previous calendar day.
///
/// This mirrors IBKR's FX day boundary, which rolls at the New York close rather
/// than midnight.
///
/// pub(crate) instead of private visibility ONLY for testing purposes
pub(crate) fn fx_trading_day_start(date: &NaiveDate, tz: &Tz) -> DateTime<Tz> {
    const FX_WEEK_OPEN_HOUR: u32 = 17; // Sunday 17:00 NY
    //
    let prev_day = date.pred_opt().unwrap();
    tz.from_local_datetime(&prev_day.and_hms_opt(FX_WEEK_OPEN_HOUR, 0, 0).unwrap())
        .single()
        .unwrap()
}
