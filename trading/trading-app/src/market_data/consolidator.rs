//! Read-side facade for prices, contracts and strategy values.
//!
//! [`Consolidator`] is the object strategies and the server hold. It combines
//!
//! - a [`MarketDataHandler`] (live subscriptions and the price cache),
//! - memoised price and strategy-value lookups, and
//! - a contract-details cache used for validation.
//!
//! The point of the type is to make the common reads cheap and consistent:
//! [`PriceSupplier`] prices are cached for 15 minutes, strategy values for 60
//! seconds, and contract details for 5 days (max 100 entries). Histogram
//! freshness is maintained by [`Consolidator::update_at_least_n_days_data`],
//! which checks bar counts in TimescaleDB before asking IBKR for more.
//!
//! Under `feature = "backtest"` the client is replaced by a
//! [`PriceSupplier`] and `Consolidator::new_for_backtest` is used; the rest of
//! the API is unchanged.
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

use crate::database::tables::DbTables;
use std::{collections::HashMap, sync::Arc, time::Duration};

use chrono::{DateTime, Datelike, NaiveDate, NaiveTime, TimeZone, Timelike, Utc};
use chrono_tz::{America::New_York, Tz};
use ibapi::{
    Client,
    contracts::ContractDetails,
    market_data::historical::ToDuration,
    prelude::{Contract, SecurityType},
};
use moka::sync::Cache;
use nyse_holiday_cal::HolidayCal;
use sqlx::PgPool;

use crate::{
    database::{
        models::AssetType,
        models_crud::historical_data::historical_data::{
            HistoricalDataOps, HistoricalDataPrimaryKeysWoTime,
        },
    },
    helpers::contract::HashContract,
    market_data::{
        handler::MarketDataHandler,
        memoise::{AnyMemoized, Memoized},
        traits::current_price::{HistoricalDataConfig, PriceSupplier},
    },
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
pub struct Consolidator {
    /// Pool used for bar reads and strategy-value computation.
    pub pool: PgPool,
    /// Owns the live subscription threads; shut down via [`Consolidator::async_drop`].
    pub(crate) market_data_handler: MarketDataHandler,
    /// Type-erased memoised functions keyed by [`MemoisedConsolidatorFns`].
    pub(super) memoisers: Arc<HashMap<MemoisedConsolidatorFns, Arc<Box<dyn AnyMemoized>>>>,
    /// Contract details by `contract_id`; 5-day TTL, 100 entries (live).
    pub(super) memoised_contract_details: Arc<Cache<i32, ContractDetails>>,

    /// Decides whether a contract is currently trading (live only).
    #[cfg(not(feature = "backtest"))]
    contract_scheduler: Arc<IbkrContractScheduler>,

    /// IBKR client (live only).
    #[cfg(not(feature = "backtest"))]
    pub(crate) client: Arc<Client>,
    /// Replay price source (backtest only).
    #[cfg(feature = "backtest")]
    pub(crate) price_supplier: Arc<dyn PriceSupplier + Send + Sync>,
}

impl Consolidator {
    /// Stops market-data threads and disconnects the IBKR client.
    ///
    /// Prefer this over dropping: `Drop` disconnects but cannot await the
    /// producer/consumer shutdown.
    pub async fn async_drop(&mut self) {
        #[cfg(not(feature = "backtest"))]
        {
            self.market_data_handler.async_drop().await;
            tracing::info!("Client disconnected");
            self.client.disconnect();
        }
    }
}

#[cfg(not(feature = "backtest"))]
impl Drop for Consolidator {
    /// Best-effort disconnect when the consolidator is dropped outside
    /// [`Consolidator::async_drop`]. Thread shutdown is not awaited here.
    fn drop(&mut self) {
        if self.client.is_connected() {
            self.client.disconnect();
            tracing::info!("Client disconnected");
        }
    }
}

impl Consolidator {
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
        handle: tokio::runtime::Handle,
        pool: PgPool,
        client: Arc<Client>,
        market_data_handler: MarketDataHandler,
        contract_scheduler: Arc<IbkrContractScheduler>,
    ) -> Self {
        let price_ttl = Duration::from_mins(15);
        let ttl = Duration::from_secs(60);
        let mut memoisers: HashMap<MemoisedConsolidatorFns, Arc<Box<dyn AnyMemoized>>> =
            HashMap::new();
        let get_price_fn: Arc<Box<dyn AnyMemoized>> = Arc::new(Box::new(Memoized::new(
            price_ttl,
            // I = (Contract, bool, Vec<String>, bool) — everything owned,
            // so it's Send + 'static and can go through the type-erased map.
            |input: &(Arc<Client>, Contract, bool, Vec<String>, bool)| {
                let (_, contract, vwap, generic_ticks, is_second_try) = input;
                (
                    HashContract::new(contract.clone()),
                    *vwap,
                    generic_ticks.clone(),
                    *is_second_try,
                )
            },
            {
                let handle = handle.clone();
                move |input: &(Arc<Client>, Contract, bool, Vec<String>, bool)| {
                    let (client, contract, vwap, generic_ticks, is_second_try) = input;
                    let client_for_price = client.clone();
                    let ticks_refs: Vec<&str> = generic_ticks.iter().map(String::as_str).collect();
                    Self::_get_current_price(
                        client_for_price,
                        contract,
                        &handle,
                        *vwap,
                        &ticks_refs,
                        *is_second_try,
                    )
                }
            },
        )));
        memoisers.insert(MemoisedConsolidatorFns::GetPrice, get_price_fn.clone());
        let (cloned_client, cloned_handle, cloned_pool) =
            (client.clone(), handle.clone(), pool.clone());
        memoisers.insert(
            MemoisedConsolidatorFns::GetStrategyValue,
            Arc::new(Box::new(Memoized::new(
                ttl,
                // I = (Contract, bool, Vec<String>, bool) — everything owned,
                // so it's Send + 'static and can go through the type-erased map.
                |input: &String| input.clone(),
                move |input: &String| {
                    Self::_get_strategy_sgd_value(
                        &cloned_client,
                        &*get_price_fn,
                        &cloned_handle,
                        &cloned_pool,
                        &input.clone(),
                    )
                },
            ))),
        );

        Self {
            pool: pool.clone(),
            client: client.clone(),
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

    /// Builds a replay consolidator whose prices come from `price_supplier`.
    ///
    /// Unlike [`Consolidator::new`], this installs **no** memoised price or
    /// strategy-value functions (`memoisers` is empty); every read goes to the
    /// supplier. That keeps backtests deterministic and replayable.
    #[cfg(feature = "backtest")]
    pub fn new_for_backtest(
        pool: PgPool,
        price_supplier: Arc<dyn PriceSupplier + Send + Sync>,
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
            price_supplier,
        }
    }

    /// Refreshes the contract's bars only if its newest bucket is behind the
    /// calendar's last available bar.
    ///
    /// Skips entirely when the contract is not currently trading. Compares the
    /// latest stored bucket time with `last_bar_available`; a mismatch triggers
    /// [`Consolidator::populate_historical_data`] with `config`. All failures are
    /// logged, never returned, because this is a best-effort freshness check.
    #[cfg(not(feature = "backtest"))]
    async fn refresh_if_stale(&self, contract: &Contract, config: &HistoricalDataConfig) {
        let asset_type = AssetType::from_str(&contract.security_type);
        if self
            .contract_scheduler
            .is_trading(contract)
            .is_ok_and(|is_trading| !is_trading)
        {
            return;
        }

        // if this returns None -> last bar was previous trading day
        let target = match last_bar_available(Utc::now().with_timezone(&New_York), &asset_type) {
            Some(v) => v,
            None => {
                return;
            }
        };

        let mut db = crate::database::db::DbDirect::connect(&self.pool);
        let mut historical_data_crud = db.historical_data(&asset_type);

        match historical_data_crud
            .read_last_n(
                HistoricalDataPrimaryKeysWoTime::from_contract(&contract),
                if asset_type == AssetType::ForexPair || asset_type == AssetType::CFD {
                    1
                } else {
                    5
                },
                1,
            )
            .await
        {
            Ok(bars) => {
                if bars.full.is_empty() {
                    tracing::error!("Full bars is empty on fetch last bar")
                } else {
                    let bar = bars.full.first().unwrap();
                    if bar.get_time() != target {
                        if let Err(e) = self.populate_historical_data(contract, config).await {
                            tracing::error!(
                                "Failed to populate_historical_data in refresh_if_stale: {e:?}"
                            );
                        };
                    }
                }
            }
            Err(e) => {
                tracing::error!("Failed to fetch last available bar: {e:?}");
            }
        };
    }

    /// Assumes that each day has 78 5-min bars
    /// - today exclusive: 1 refers to yesterday/most recent trading days
    ///      - Note: most recent day of data will always be updated
    /// - gives leeway of one half day before requesting full data: 39 bars less
    /// - Always checks for most recent trading day at least
    /// - apply_batching bool should ONLY be set to true if you have opened the relevant crud
    /// channels beforehand - it WILL fail otherwise. After usage, remember to close the channel to
    /// free up the postgres connection
    /// - what_to_show: doesn't matter for ForexPair - fetches BOTH bid and ask to be updated as
    /// historical data
    ///
    /// Could be Betters
    /// - Can get last bar via historical_data, then request additional data since then, but fck it
    /// for me
    ///
    /// NOTE: Requests always for 5 minute data
    ///
    /// The bar budget is `days * 78` for stocks/options and `days * 1425` for
    /// FX/CFD. It counts rows since the earliest required trading session, then
    /// either refreshes the newest bar (budget already met) or populates the
    /// missing window.
    ///
    /// # Errors
    ///
    /// The `Result` is currently always `Ok`: row-count failures and population
    /// failures are logged and swallowed so a freshness check cannot abort a
    /// trading session.
    #[cfg(not(feature = "backtest"))]
    pub async fn update_at_least_n_days_data(
        &self,
        contract: &Contract,
        days: u32,
        use_batching: bool,
    ) -> Result<(), String> {
        // =====================================================
        // Calculate the required_num_bars and earliest_datetime
        // =====================================================
        const FX_BARS_PER_DAY: i64 = 1425; // 15 min of inactive trading
        const STOCK_BARS_PER_DAY: i64 = 78;

        let now_ny = Utc::now().with_timezone(&New_York);
        let mut earliest_datetime = now_ny;

        let required_num_bars = if matches!(contract.security_type, SecurityType::ForexPair)
            || matches!(contract.security_type, SecurityType::CFD)
        {
            // Start from the previous FX trading day (one minute before the day starts)
            let mut cursor = fx_trading_day_start(&now_ny.date_naive(), &New_York)
                - chrono::Duration::minutes(1);

            // Step backwards through N valid FX trading days
            let mut valid_days_found = 0;
            while valid_days_found < days {
                // Move to the previous FX trading day start (minus 1 minute to land in previous day)
                cursor = fx_trading_day_start(&cursor.date_naive(), &New_York)
                    - chrono::Duration::minutes(1);

                // Check if this is actually a valid FX trading datetime
                // (skips weekends and holidays)
                if is_fx_trading_datetime(&cursor) {
                    valid_days_found += 1;
                }
            }

            earliest_datetime = cursor;
            let required_num_bars = (days) as i64 * FX_BARS_PER_DAY;
            required_num_bars
        } else {
            let session_start = NaiveTime::from_hms_opt(9, 0, 0).unwrap();

            let required_num_bars = (days) as i64 * STOCK_BARS_PER_DAY;

            let mut days_counter = 0;
            for day in now_ny.date_naive().busday_iter().rev() {
                days_counter += 1;

                if days_counter == days {
                    earliest_datetime = New_York
                        .from_local_datetime(&day.and_time(session_start))
                        .single()
                        .unwrap();
                    break;
                }
            }
            required_num_bars
        };
        tracing::info!(
            "required_num_bars: {required_num_bars:?}, earliest_datetime: {earliest_datetime:?}"
        );
        // =====================================================
        // END OF
        // Calculate the required_num_bars and earliest_datetime
        // =====================================================

        let asset_type = AssetType::from_str(&contract.security_type);
        let mut db = crate::database::db::DbDirect::connect(&self.pool);
        let mut historical_data_crud = db.historical_data(&asset_type);
        let historical_data_pk = HistoricalDataPrimaryKeysWoTime::from_contract(&contract);
        match historical_data_crud
            .get_rows_since(
                historical_data_pk,
                required_num_bars as u64,
                &earliest_datetime,
            )
            .await
        {
            Ok(n_rows) => {
                let num_bars_in_day =
                    if asset_type == AssetType::ForexPair || asset_type == AssetType::CFD {
                        STOCK_BARS_PER_DAY * 5
                    } else {
                        STOCK_BARS_PER_DAY
                    };
                let num_days_required =
                    ((required_num_bars - n_rows) as f64 / num_bars_in_day as f64).ceil();
                let config = HistoricalDataConfig::new(
                    if n_rows >= (required_num_bars as i64) {
                        1.days()
                    } else {
                        (num_days_required as i32).days()
                    },
                    if asset_type == AssetType::ForexPair || asset_type == AssetType::CFD {
                        ibapi::market_data::historical::BarSize::Min
                    } else {
                        ibapi::market_data::historical::BarSize::Min5
                    },
                    if asset_type == AssetType::ForexPair || asset_type == AssetType::CFD {
                        ibapi::market_data::historical::WhatToShow::Bid
                    } else {
                        ibapi::market_data::historical::WhatToShow::Trades
                    },
                    use_batching,
                );
                if n_rows >= required_num_bars as i64 {
                    self.refresh_if_stale(&contract, &config).await;
                } else {
                    if let Err(e) = self.populate_historical_data(&contract, &config).await {
                        tracing::error!(
                            "Failed to populate_historical_data in update_at_least_n_days_data: {e:?}"
                        );
                    };
                }
            }
            Err(e) => tracing::error!("Failed to check for get_rows_since: {e:?}"),
        };
        Ok(())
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
