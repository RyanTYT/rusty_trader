//! The replay's bar dataset: the pre-loaded union grid plus a read cursor.
//!
//! The replayer carries every bar of the run in one slot-major grid
//! ([`HistoricalData::transpose`]). [`HistoricalData`] indexes that
//! grid by instrument so the read-side analytics
//! ([`HistoricalDataOps`](crate::database::models_crud::historical_data::historical_data::HistoricalDataOps))
//! can answer from memory instead of Postgres, and records the newest bar it
//! handed out so the warm-up prefix can be cut from the replay.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Datelike, TimeZone, Timelike, Utc};
use chrono_tz::America::New_York;
use chrono_tz::Tz;
use rust_decimal::prelude::ToPrimitive;
use sqlx::{FromRow, PgPool};

use crate::backtester::config::{BacktestConfig, BacktestPeriod};
use crate::contract::get_local_symbol;
use crate::database::models::HistoricalStockDataFullKeys;
use crate::database::models::HistoricalStockDataPrimaryKeysWoTime;
use crate::database::models_crud::historical_data::historical_data::{
    AggregatedBars, HistoricalDataFullKeys, HistoricalDataPrimaryKeysWoTime, VwapBarValue,
};

/// Bars of one run, indexed per instrument.
pub struct HistoricalData {
    grid: Arc<Vec<Vec<Option<HistoricalDataFullKeys>>>>,
    columns: Vec<Column>,
    index: HashMap<String, usize>,
    newest_returned: Mutex<Option<DateTime<Utc>>>,
    /// Next grid slot the replay will hand out.
    cursor: AtomicUsize,
    end: AtomicUsize,
    /// Replay clock in microseconds since the epoch (`0` = not installed).
    at: AtomicI64,
    /// Set while `warm_up_data` runs; the replay clears it before the loop.
    warm_up: AtomicBool,
}

/// One instrument's positions inside [`HistoricalData::grid`].
struct Column {
    /// Bar times in ascending order.
    times: Vec<DateTime<Utc>>,
    /// Parallel slot indices into the grid.
    slots: Vec<usize>,
    /// Parallel instrument indices inside each slot row.
    cells: Vec<usize>,
}

impl HistoricalData {
    /// Loads the chronological bar stream for the configured contracts and period.
    /// The only DB read of a run: one `market_data.historical_data` query per
    /// subscribed contract, run concurrently in `config.subscribed_contracts` order.
    ///
    /// # Errors
    ///
    /// Returns `Err` when any contract's read fails; a partial dataset is not built.
    pub async fn load(
        pool: &PgPool,
        config: &BacktestConfig,
        warmup_bars: usize,
    ) -> Result<Self, String> {
        let rows = futures::future::join_all(
            config
                .subscribed_contracts
                .iter()
                .map(|contract| Self::load_contract(pool, contract, &config.period, warmup_bars)),
        )
        .await
        .into_iter()
        .collect::<Result<Vec<_>, String>>()?;
        Ok(Self::from_bars(Self::transpose(rows)))
    }

    async fn load_contract(
        pool: &PgPool,
        contract: &ibapi::contracts::Contract,
        period: &BacktestPeriod,
        warmup_bars: usize,
    ) -> Result<Vec<HistoricalDataFullKeys>, String> {
        let stock = get_local_symbol(contract);
        let pe = contract.primary_exchange.to_string();
        let currency = contract.currency.to_string();

        #[derive(FromRow)]
        struct BarRow {
            stock: String,
            primary_exchange: String,
            currency: String,
            time: DateTime<Utc>,
            open: f64,
            high: f64,
            low: f64,
            close: f64,
            volume: rust_decimal::Decimal,
        }

        let rows: Vec<BarRow> = match period {
            BacktestPeriod::TimeRange { start, end } => {
                let mut rows: Vec<BarRow> = sqlx::query_as(
                    r#"SELECT stock, primary_exchange, currency, time, open, high, low, close, volume
                       FROM market_data.historical_data
                       WHERE stock = $1 AND primary_exchange = $2 AND currency = $3
                         AND time >= $4 AND time <= $5
                       ORDER BY time ASC"#,
                )
                .bind(stock.clone())
                .bind(pe.clone())
                .bind(currency.clone())
                .bind(*start)
                .bind(*end)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("load_contract (TimeRange window): {e:?}"))?;

                // The `warmup_bars` bars BEFORE `start`, so warm-up reads do not
                // eat into the replay window.
                if warmup_bars > 0 {
                    let mut prefix: Vec<BarRow> = sqlx::query_as(
                        r#"SELECT stock, primary_exchange, currency, time, open, high, low, close, volume
                           FROM market_data.historical_data
                           WHERE stock = $1 AND primary_exchange = $2 AND currency = $3
                             AND time < $4
                           ORDER BY time DESC
                           LIMIT $5"#,
                    )
                    .bind(stock.clone())
                    .bind(pe.clone())
                    .bind(currency.clone())
                    .bind(*start)
                    .bind(warmup_bars as i64)
                    .fetch_all(pool)
                    .await
                    .map_err(|e| format!("load_contract (TimeRange prefix): {e:?}"))?;
                    prefix.reverse();
                    prefix.append(&mut rows);
                    rows = prefix;
                }
                rows
            }
            BacktestPeriod::NumBars(n) => {
                let mut rows: Vec<BarRow> = sqlx::query_as(
                    r#"SELECT stock, primary_exchange, currency, time, open, high, low, close, volume
                       FROM market_data.historical_data
                       WHERE stock = $1 AND primary_exchange = $2 AND currency = $3
                       ORDER BY time DESC
                       LIMIT $4"#,
                )
                .bind(stock.clone())
                .bind(pe.clone())
                .bind(currency.clone())
                .bind(*n as i64)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("load_contract (NumBars): {e:?}"))?;
                rows.reverse();
                rows
            }
        };

        Ok(rows
            .into_iter()
            .map(|r| {
                HistoricalDataFullKeys::Stock(HistoricalStockDataFullKeys {
                    stock: r.stock,
                    primary_exchange: r.primary_exchange,
                    currency: r.currency,
                    time: r.time,
                    open: r.open,
                    high: r.high,
                    low: r.low,
                    close: r.close,
                    volume: r.volume,
                })
            })
            .collect())
    }

    /// Transposes per-contract bar vectors into one row per unique timestamp.
    ///
    /// The output has one row per timestamp in the union of all contracts'
    /// times (ascending) and one column per contract, in input order; missing
    /// bars are `None`. If the first contract has no bars the whole grid is
    /// empty.
    #[must_use]
    pub fn transpose(
        matrix: Vec<Vec<HistoricalDataFullKeys>>,
    ) -> Arc<Vec<Vec<Option<HistoricalDataFullKeys>>>> {
        if matrix.is_empty() || matrix[0].is_empty() {
            return Arc::new(vec![]);
        }

        let rows = matrix.len();

        let mut unique_times: BTreeSet<DateTime<Utc>> = BTreeSet::new();
        for bars in &matrix {
            for bar in bars {
                unique_times.insert(bar.get_time());
            }
        }

        let mut result: Vec<Vec<Option<HistoricalDataFullKeys>>> =
            vec![vec![None; rows]; unique_times.len()];

        let mut indices = vec![0; rows];
        for (res_idx, time) in unique_times.into_iter().enumerate() {
            indices = indices
                .into_iter()
                .enumerate()
                .map(|(stock_idx, idx)| {
                    if idx as usize >= matrix[stock_idx].len() {
                        return idx;
                    }
                    let bar = matrix[stock_idx][idx as usize].clone();
                    if bar.get_time() == time {
                        result[res_idx][stock_idx] = Some(bar);
                        idx + 1
                    } else {
                        idx
                    }
                })
                .collect()
        }

        Arc::new(result)
    }

    pub fn grid(&self) -> Arc<Vec<Vec<Option<HistoricalDataFullKeys>>>> {
        self.grid.clone()
    }

    /// Indexes a slot-major grid built by [`HistoricalData::transpose`].
    pub fn from_bars(grid: Arc<Vec<Vec<Option<HistoricalDataFullKeys>>>>) -> Self {
        let mut index = HashMap::new();
        let mut columns: Vec<Column> = Vec::new();

        for (slot, row) in grid.iter().enumerate() {
            for (cell, bar) in row.iter().enumerate() {
                let Some(bar) = bar else { continue };
                let column = *index.entry(bar_key(bar)).or_insert_with(|| {
                    columns.push(Column {
                        times: Vec::new(),
                        slots: Vec::new(),
                        cells: Vec::new(),
                    });
                    columns.len() - 1
                });
                let column = &mut columns[column];
                debug_assert!(
                    column.times.last().is_none_or(|t| *t < bar.get_time()),
                    "bars must be ascending per instrument"
                );
                column.times.push(bar.get_time());
                column.slots.push(slot);
                column.cells.push(cell);
            }
        }

        Self {
            grid,
            columns,
            index,
            newest_returned: Mutex::new(None),
            cursor: AtomicUsize::new(0),
            end: AtomicUsize::new(usize::MAX),
            at: AtomicI64::new(0),
            warm_up: AtomicBool::new(false),
        }
    }

    /// Starts the warm-up: the clock set by [`Self::publish`] bounds reads
    /// until [`Self::end_warm_up`].
    pub fn begin_warm_up(&self) {
        self.warm_up.store(true, Ordering::Release);
    }

    /// Ends the warm-up; the bar loop then calls [`Self::publish`] per slot.
    pub fn end_warm_up(&self) {
        self.warm_up.store(false, Ordering::Release);
    }

    /// Moves the replay clock to `at` (one grid slot).
    pub fn publish(&self, at: DateTime<Utc>) {
        self.at.store(at.timestamp_micros(), Ordering::Release);
    }

    /// The replay clock, or `None` before [`Self::begin_warm_up`].
    pub fn now(&self) -> Option<DateTime<Utc>> {
        match self.at.load(Ordering::Acquire) {
            0 => None,
            micros => DateTime::from_timestamp_micros(micros),
        }
    }

    /// Whether `warm_up_data` is still running.
    pub fn warm_up(&self) -> bool {
        self.warm_up.load(Ordering::Acquire)
    }

    /// The earliest bar time in the grid, or `None` for an empty run.
    pub fn first_time(&self) -> Option<DateTime<Utc>> {
        self.columns
            .iter()
            .filter_map(|column| column.times.first().copied())
            .min()
    }

    /// The next grid slot, advancing the cursor.
    /// Stop the cursor at `index` (end cut).
    pub fn set_end(&self, index: usize) {
        self.end.store(index, Ordering::SeqCst);
    }

    /// Position the cursor at `index` (post-warm-up split).
    pub fn seek(&self, index: usize) {
        self.cursor.store(index, Ordering::SeqCst);
    }

    /// Positions the cursor at the first slot carrying a bar after `time`.
    pub fn seek_from(&self, time: DateTime<Utc>) {
        let index = self
            .grid
            .iter()
            .position(|slot| slot.iter().flatten().any(|bar| bar.get_time() >= time))
            .unwrap_or(self.grid.len());
        self.cursor.store(index, Ordering::SeqCst);
    }

    pub fn next_bars(&self) -> Option<&[Option<HistoricalDataFullKeys>]> {
        if self.cursor.load(Ordering::SeqCst) >= self.end.load(Ordering::SeqCst) {
            return None;
        }
        let slot = self.cursor.fetch_add(1, Ordering::AcqRel);
        self.grid.get(slot).map(Vec::as_slice)
    }

    /// The newest bar time handed out since the run started.
    pub fn newest_returned(&self) -> Option<DateTime<Utc>> {
        *self.newest_returned.lock().unwrap()
    }

    /// Bars before `now` (or the oldest bars when `now` is `None`), oldest
    /// first: the replay's answer for
    /// [`HistoricalDataOps::read_last_n`](crate::database::models_crud::historical_data::historical_data::HistoricalDataOps::read_last_n).
    ///
    /// `timestep_minutes` is unused: the grid already carries the configured
    /// bar size and the warm-up lookback is a bar count.
    pub fn read_last_n(
        &self,
        pk: &HistoricalDataPrimaryKeysWoTime,
        _timestep_minutes: u32,
        limit: u32,
    ) -> Result<AggregatedBars, String> {
        let Some(column) = self.column(pk) else {
            return Ok(AggregatedBars {
                full: Vec::new(),
                incomplete: Vec::new(),
            });
        };

        let range = match self.now() {
            Some(time) => {
                let end = column.times.partition_point(|t| *t < time);
                end.saturating_sub(limit as usize)..end
            }
            None => 0..(limit as usize).min(column.times.len()),
        };

        let full: Vec<HistoricalDataFullKeys> =
            range.map(|i| self.bar(column, i).clone()).collect();

        if let Some(last) = full.last() {
            self.track(last.get_time());
        }

        Ok(AggregatedBars {
            full,
            incomplete: Vec::new(),
        })
    }

    /// Volume-weighted average of `value` over the bars from the local
    /// midnight before `now` up to `now`.
    ///
    /// Forex bars carry no volume column, so their bars weigh equally.
    pub fn read_last_vwap(
        &self,
        pk: &HistoricalDataPrimaryKeysWoTime,
        value: &VwapBarValue,
        timezone: Option<&str>,
    ) -> Option<f64> {
        let now = self.now()?;
        let column = self.column(pk)?;
        let tz: Tz = timezone
            .and_then(|name| name.parse().ok())
            .unwrap_or(New_York);
        let start = local_midnight(&tz, now);

        let begin = column.times.partition_point(|t| *t < start);
        let end = column.times.partition_point(|t| *t <= now);

        let mut volume_sum = 0.0;
        let mut weighted_sum = 0.0;
        for i in begin..end {
            let bar = self.bar(column, i);
            let Some(price) = value_of(bar, value) else {
                continue;
            };
            let weight = volume_of(bar).unwrap_or(1.0);
            volume_sum += weight;
            weighted_sum += price * weight;
        }

        (volume_sum > 0.0).then_some(weighted_sum / volume_sum)
    }

    /// Counts up to `n` bars at or after `datetime`.
    pub fn get_rows_since(
        &self,
        pk: &HistoricalDataPrimaryKeysWoTime,
        n: u64,
        datetime: DateTime<Utc>,
    ) -> i64 {
        let Some(column) = self.column(pk) else {
            return 0;
        };
        let begin = column.times.partition_point(|t| *t < datetime);
        let rows = column.times.len().saturating_sub(begin);
        rows.min(n as usize) as i64
    }

    /// Mean absolute move since the open over the sessions preceding the
    /// latest bar at or before `now`, measured at the same local time of day.
    pub fn avg_move_since_open(
        &self,
        pk: &HistoricalStockDataPrimaryKeysWoTime,
        lookback: i64,
    ) -> f64 {
        let Some(now) = self.now() else {
            return f64::NAN;
        };
        let key = HistoricalDataPrimaryKeysWoTime::Stock(pk.clone());
        let Some(column) = self.column(&key) else {
            return f64::NAN;
        };

        let end = column.times.partition_point(|t| *t <= now);
        let Some(latest) = end.checked_sub(1).map(|i| self.bar(column, i)) else {
            return f64::NAN;
        };
        let latest_local = latest.get_time().with_timezone(&New_York);
        let (hour, minute) = (latest_local.hour(), latest_local.minute());

        let mut moves = Vec::new();
        for i in (0..end).rev() {
            if moves.len() as i64 >= lookback {
                break;
            }
            let bar = self.bar(column, i);
            let local = bar.get_time().with_timezone(&New_York);
            if (local.hour(), local.minute()) != (hour, minute) {
                continue;
            }

            let Some(open) = self.session_open(column, local.date_naive()) else {
                continue;
            };
            let close = bar.get_price();
            if open <= 0.0 || close <= 0.0 {
                continue;
            }
            moves.push((close / open - 1.0).abs());
        }

        if moves.is_empty() {
            f64::NAN
        } else {
            moves.iter().sum::<f64>() / moves.len() as f64
        }
    }

    fn column(&self, pk: &HistoricalDataPrimaryKeysWoTime) -> Option<&Column> {
        let lookup = self.index.get(&key(pk))?;
        self.columns.get(*lookup)
    }

    fn bar(&self, column: &Column, i: usize) -> &HistoricalDataFullKeys {
        self.grid[column.slots[i]][column.cells[i]]
            .as_ref()
            .expect("indexed slot holds a bar")
    }

    /// The first bar of `day` in New York, as its open.
    fn session_open(&self, column: &Column, day: chrono::NaiveDate) -> Option<f64> {
        let first = column
            .times
            .partition_point(|t| t.with_timezone(&New_York).date_naive() < day);
        if first >= column.times.len() {
            return None;
        }
        Some(self.bar(column, first).get_open_price())
    }

    fn track(&self, time: DateTime<Utc>) {
        let mut newest = self.newest_returned.lock().unwrap();
        if newest.is_none_or(|current| time > current) {
            *newest = Some(time);
        }
    }
}

/// Canonical instrument key shared by reads and grid indexing.
fn key(pk: &HistoricalDataPrimaryKeysWoTime) -> String {
    match pk {
        HistoricalDataPrimaryKeysWoTime::Stock(k) => {
            format!("S|{}|{}|{}", k.stock, k.primary_exchange, k.currency)
        }
        HistoricalDataPrimaryKeysWoTime::Options(k) => format!(
            "O|{}|{}|{}|{}|{:?}|{}|{:?}",
            k.stock,
            k.primary_exchange,
            k.currency,
            k.expiry,
            k.strike,
            k.multiplier,
            k.option_type
        ),
        HistoricalDataPrimaryKeysWoTime::Forex(k) => format!("F|{}", k.pair),
    }
}

fn bar_key(bar: &HistoricalDataFullKeys) -> String {
    match bar {
        HistoricalDataFullKeys::Stock(v) => {
            format!("S|{}|{}|{}", v.stock, v.primary_exchange, v.currency)
        }
        HistoricalDataFullKeys::Options(v) => format!(
            "O|{}|{}|{}|{}|{:?}|{}|{:?}",
            v.stock,
            v.primary_exchange,
            v.currency,
            v.expiry,
            v.strike,
            v.multiplier,
            v.option_type
        ),
        HistoricalDataFullKeys::Forex(v) => format!("F|{}", v.pair),
    }
}

fn value_of(bar: &HistoricalDataFullKeys, value: &VwapBarValue) -> Option<f64> {
    match bar {
        HistoricalDataFullKeys::Stock(v) => match value {
            VwapBarValue::Open => Some(v.open),
            VwapBarValue::Close => Some(v.close),
            _ => None,
        },
        HistoricalDataFullKeys::Options(v) => match value {
            VwapBarValue::Open => Some(v.open),
            VwapBarValue::Close => Some(v.close),
            _ => None,
        },
        HistoricalDataFullKeys::Forex(v) => match value {
            VwapBarValue::BidOpen => v.bid_open,
            VwapBarValue::BidClose => v.bid_close,
            VwapBarValue::AskOpen => v.ask_open,
            VwapBarValue::AskClose => v.ask_close,
            _ => None,
        },
    }
}

fn volume_of(bar: &HistoricalDataFullKeys) -> Option<f64> {
    match bar {
        HistoricalDataFullKeys::Stock(v) => v.volume.to_f64(),
        HistoricalDataFullKeys::Options(v) => v.volume.to_f64(),
        HistoricalDataFullKeys::Forex(_) => None,
    }
}

fn local_midnight(tz: &Tz, now: DateTime<Utc>) -> DateTime<Utc> {
    let local = now.with_timezone(tz);
    let midnight = local
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .expect("midnight is a valid time");
    tz.from_local_datetime(&midnight)
        .earliest()
        .map(|t| t.with_timezone(&Utc))
        .unwrap_or(now)
}
