//! The replay's bar dataset: the pre-loaded union grid plus a read cursor.
//!
//! The replayer carries every bar of the run in one slot-major grid
//! ([`crate::backtester::methods::transpose`]). [`HistoricalData`] indexes that
//! grid by instrument so the read-side analytics
//! ([`HistoricalDataOps`](crate::database::models_crud::historical_data::historical_data::HistoricalDataOps))
//! can answer from memory instead of Postgres, and records the newest bar it
//! handed out so the warm-up prefix can be cut from the replay.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Datelike, TimeZone, Timelike, Utc};
use chrono_tz::America::New_York;
use chrono_tz::Tz;
use rust_decimal::prelude::ToPrimitive;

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
    /// Indexes a slot-major grid built by
    /// [`transpose`](crate::backtester::methods::transpose).
    pub fn new(grid: Arc<Vec<Vec<Option<HistoricalDataFullKeys>>>>) -> Self {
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
        }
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
        now: Option<DateTime<Utc>>,
    ) -> Result<AggregatedBars, String> {
        let Some(column) = self.column(pk) else {
            return Ok(AggregatedBars {
                full: Vec::new(),
                incomplete: Vec::new(),
            });
        };

        let range = match now {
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
        now: DateTime<Utc>,
    ) -> Option<f64> {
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
        now: DateTime<Utc>,
        lookback: i64,
    ) -> f64 {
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
            k.stock, k.primary_exchange, k.currency, k.expiry, k.strike, k.multiplier, k.option_type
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
            v.stock, v.primary_exchange, v.currency, v.expiry, v.strike, v.multiplier, v.option_type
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
