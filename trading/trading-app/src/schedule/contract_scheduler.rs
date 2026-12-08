//! Per-contract trading-hours schedules, answered from IBKR contract details.
//!
//! [`IbkrContractScheduler`] lazily asks a [`ContractBroker`] for a contract's
//! schedule on first use and keeps a queue of `[open, close]` intervals in UTC.
//! Callers ask "is this contract trading now?" or "when do these contracts next
//! become available/unavailable?".
//!
//! The IBKR gateway must have "Expose whole trading schedule to API" enabled;
//! otherwise only today's hours are returned and the queue drains rapidly.

use std::{
    cell::UnsafeCell,
    collections::{HashMap, VecDeque},
    str::FromStr,
    sync::{Arc, atomic::AtomicBool},
};

use chrono::{DateTime, NaiveDateTime, Utc};
use ibapi::{Client, prelude::Contract};

use crate::broker::contract_broker::ContractBroker;

// #[derive(Debug, Clone)]
// pub struct TradingHours {
//     open: i64,
//     close: i64,
// }
//
// #[derive(Debug, Clone)]
// pub struct Schedule {
//     time_zone: Tz,
//     schedule: BTreeMap<NaiveDate, Option<TradingHours>>,
// }

/// ```text
/// pub trait ContractScheduler {
///     // Required methods
///     async fn add_schedule(&mut self, contract: &Contract) -> Result<(), String>;
///
///     async fn add_all_schedules<I>(&mut self, contracts: I) -> Result<(), String> where I: IntoIterator<Item = Contract> + Send;
///
///     async fn update_schedule(&self, contract: &Contract) -> Result<(), String>;
///
///     fn is_trading(&self, contract: &Contract) -> Result<bool, String>;
///
///     fn get_next_latest_unavailable_data<'a>( &self, contracts: impl IntoIterator<Item = &'a Contract>, ) -> Result<DateTime<Utc>, String>;
///
///     fn get_next_earliest_available_data<'a>( &self, contracts: impl IntoIterator<Item = &'a Contract>, ) -> Result<DateTime<Utc>, String>;
/// }
/// ```
#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
pub trait ContractScheduler {
    /// Register one contract and fetch its schedule up front.
    async fn add_schedule(&mut self, contract: &Contract) -> Result<(), String>;
    /// Register several contracts, fetching their schedules in parallel threads.
    async fn add_all_schedules<I>(&mut self, contracts: I) -> Result<(), String>
    where
        I: IntoIterator<Item = Contract> + Send;
    /// Top up the contract's queue when it is empty; a no-op when an interval is
    /// still cached.
    async fn update_schedule(&self, contract: &Contract) -> Result<(), String>;
    /// `true` when `now` is inside the current `[open, close)` interval.
    fn is_trading(&self, contract: &Contract) -> Result<bool, String>;
    /// Latest close across the given contracts that are currently trading.
    ///
    /// Returns "now" when none of them is trading.
    fn get_next_latest_unavailable_data<'a>(
        &self,
        contracts: impl IntoIterator<Item = &'a Contract>,
    ) -> Result<DateTime<Utc>, String>;
    /// Earliest open among the given contracts.
    ///
    /// Returns "now" as soon as any contract is already trading.
    fn get_next_earliest_available_data<'a>(
        &self,
        contracts: impl IntoIterator<Item = &'a Contract>,
    ) -> Result<DateTime<Utc>, String>;
}

/// Releases a contract's edit flag on every exit path, including panics.
struct LockGuard<'a>(&'a AtomicBool);

impl Drop for LockGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// One `[open, close)` window, as UTC epoch seconds.
#[derive(Debug, Clone, Copy)]
pub struct Interval {
    open: i64,
    close: i64,
}

/// IBKR-backed scheduler: schedules keyed by `contract_id`.
///
/// Each contract has a queue of intervals plus an `AtomicBool` "under edit"
/// spin lock; the queue lives behind `UnsafeCell` and is only touched by the
/// lock holder.
#[derive(Debug)]
pub struct IbkrContractScheduler<C: ContractBroker + Send + Sync = Arc<Client>> {
    client: C,
    is_under_editing: Arc<HashMap<i32, AtomicBool>>,
    // Contract id -> Schedule
    schedules: Arc<HashMap<i32, UnsafeCell<VecDeque<Interval>>>>,
}

// SAFETY: every access to a `VecDeque` goes through its contract's
// `is_under_editing` flag (acquired with a CAS spin loop, released by an RAII
// guard). The maps themselves are only mutated while `&mut self` is held and
// no clones exist (`Arc::get_mut` asserts that).
unsafe impl<C: ContractBroker + Send + Sync> Send for IbkrContractScheduler<C> {}
unsafe impl<C: ContractBroker + Send + Sync> Sync for IbkrContractScheduler<C> {}

impl<C: ContractBroker + Send + Sync> IbkrContractScheduler<C> {
    /// Empty scheduler bound to a broker; schedules are added explicitly.
    pub fn new(client: C) -> Self {
        Self {
            client,
            is_under_editing: Arc::new(HashMap::new()),
            schedules: Arc::new(HashMap::new()),
        }
    }

    /// Whether a schedule is already tracked for this contract id.
    pub fn contains_contract(&self, contract: &Contract) -> bool {
        self.schedules.contains_key(&contract.contract_id)
    }

    /// Asks the broker for the contract's details and converts its hours to UTC
    /// intervals.
    ///
    /// Prefers `liquid_hours` when present, else `trading_hours`; skips empty
    /// entries and `:CLOSED` days; parses `YYYYMMDD:HHMM` in the contract's timezone.
    ///
    /// # Errors
    ///
    /// The broker returns no details, the timezone id is unknown, or a day
    /// string cannot be parsed.
    async fn fetch_schedule(&self, contract: &Contract) -> Result<VecDeque<Interval>, String> {
        let contract_details = self
            .client
            .get_contract_details(&contract)
            .await
            .ok_or_else(|| format!("No contract details returned for {contract:?}"))?;
        let tz = {
            let tz_res = chrono_tz::Tz::from_str(&contract_details.time_zone_id);
            if let Err(e) = tz_res {
                return Err(format!("Counldn't convert time_zone_id to string: {e:?}"));
            }
            tz_res.unwrap()
        };

        let mut schedule = VecDeque::new();
        let trading_hours = {
            if contract_details.liquid_hours.is_empty() {
                &contract_details.trading_hours
            } else {
                &contract_details.liquid_hours
            }
        };
        tracing::info!("Received: {trading_hours:?}");
        for day in trading_hours {
            // there are empty strings at beginning sometimes for some reason, wtf ibkr
            if day.is_empty() {
                continue;
            }

            if day.contains("-") {
                let split_dt = day.split_once("-");
                if let None = split_dt {
                    return Err(format!(
                        "Couldn't split dt string in schedule by -: {day:?}"
                    ));
                }
                let (open_dt, close_dt) = split_dt.unwrap();
                let open_formatted = {
                    let dt = NaiveDateTime::parse_from_str(&open_dt, "%Y%m%d:%H%M");
                    match dt {
                        Ok(dt) => dt,
                        Err(e) => {
                            return Err(format!(
                                "Failed to parse opening datetime {open_dt:?}: {e:?}"
                            ));
                        }
                    }
                };
                let close_formatted = {
                    let dt = NaiveDateTime::parse_from_str(&close_dt, "%Y%m%d:%H%M");
                    match dt {
                        Ok(dt) => dt,
                        Err(e) => {
                            return Err(format!(
                                "Failed to parse closing datetime {close_dt:?}: {e:?}"
                            ));
                        }
                    }
                };
                let (open, close) = (
                    open_formatted.and_local_timezone(tz).unwrap(),
                    close_formatted.and_local_timezone(tz).unwrap(),
                );
                schedule.push_back(Interval {
                    open: open.timestamp(),
                    close: close.timestamp(),
                });
            } else if day.contains(":CLOSED") {
            } else {
                tracing::warn!("Pattern for days returned in contract details not found: {day:?}")
            }
        }

        Ok(schedule)
    }

    /// Current time and the first not-yet-closed interval.
    ///
    /// Pops expired intervals under the edit flag; never fetches.
    fn get_interval(&self, contract: &Contract) -> Result<(i64, Interval), String> {
        let schedule_cell = self
            .schedules
            .get(&contract.contract_id)
            .unwrap_or_else(|| {
                panic!(
                    "Expected contract id entry to be in contract scheduler: ({},{},{})",
                    contract.symbol, contract.primary_exchange, contract.currency
                )
            });
        let now = Utc::now().timestamp();
        let schedule = unsafe {
            schedule_cell
                .get()
                .as_ref()
                .ok_or_else(|| format!("Schedule for {} is empty", contract.symbol))?
        };
        if let Some(interval) = schedule.front() {
            if now < interval.close {
                return Ok((now, *interval));
            }
        }

        let contract_under_edit = self
            .is_under_editing
            .get(&contract.contract_id)
            .ok_or_else(|| format!("Edit flag for {} is missing", contract.symbol))?;
        while contract_under_edit
            .compare_exchange_weak(
                false,
                true,
                std::sync::atomic::Ordering::Acquire,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_err()
        {
            std::hint::spin_loop();
        }
        let _guard = LockGuard(contract_under_edit);

        let schedule = unsafe {
            schedule_cell
                .get()
                .as_mut()
                .ok_or_else(|| format!("Schedule for {} is empty", contract.symbol))?
        };
        loop {
            let interval = *schedule
                .front()
                .ok_or_else(|| format!("No live interval for {}", contract.symbol))?;
            if now > interval.close {
                schedule.pop_front();
                continue;
            }
            return Ok((now, interval));
        }
    }
}

/// must set option in global config api settings to return 1 month of trading hours
/// option: 'Expose whole trading schedule to api ...'
#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl<C: ContractBroker + Send + Sync> ContractScheduler for IbkrContractScheduler<C> {
    async fn add_schedule(&mut self, contract: &Contract) -> Result<(), String> {
        if self.schedules.contains_key(&contract.contract_id) {
            return Ok(());
        }

        {
            Arc::get_mut(&mut self.schedules)
                .expect("Expected there to only be one strong reference to schedules")
                .insert(contract.contract_id, UnsafeCell::new(VecDeque::new()));
            Arc::get_mut(&mut self.is_under_editing)
                .expect("Expected there to only be one strong reference to schedules")
                .insert(contract.contract_id, AtomicBool::new(false));
        }

        self.update_schedule(contract).await?;

        Ok(())
    }

    async fn add_all_schedules<I>(&mut self, contracts: I) -> Result<(), String>
    where
        I: IntoIterator<Item = Contract> + Send,
    {
        let mut contracts_vec = Vec::new();
        for contract in contracts {
            if self.schedules.contains_key(&contract.contract_id) {
                continue;
            }

            {
                Arc::get_mut(&mut self.schedules)
                    .expect("Expected there to only be one strong reference to schedules")
                    .insert(contract.contract_id, UnsafeCell::new(VecDeque::new()));
                Arc::get_mut(&mut self.is_under_editing)
                    .expect("Expected there to only be one strong reference to schedules")
                    .insert(contract.contract_id, AtomicBool::new(false));
            }
            contracts_vec.push(contract);
        }

        let thread_handles = contracts_vec
            .iter()
            .map(async |contract| self.update_schedule(contract).await);
        let handles_res: Result<Vec<()>, String> = futures::future::join_all(thread_handles)
            .await
            .into_iter()
            .collect();
        handles_res.map_err(|e| format!("Failed to join contract schedules requests: {e:?}"))?;
        Ok(())
    }

    /// Top up the queue when no live interval is cached; a no-op otherwise.
    async fn update_schedule(&self, contract: &Contract) -> Result<(), String> {
        let contract_id = contract.contract_id;
        if !self.schedules.contains_key(&contract_id) {
            return Err("schedules tracked does not contain contract's schedule".to_string());
        }

        // Advisory: skip the lock when a live interval is already cached; the
        // check is repeated under the flag before fetching.
        {
            let schedule_cell = self
                .schedules
                .get(&contract_id)
                .expect("Expected schedule to be tracked");
            if let Some(schedule) = unsafe { schedule_cell.get().as_ref() } {
                if schedule
                    .front()
                    .is_some_and(|interval| Utc::now().timestamp() < interval.close)
                {
                    return Ok(());
                }
            }
        }

        let contract_under_edit = self
            .is_under_editing
            .get(&contract.contract_id)
            .expect("Expected is_under_editing to also have contract");

        while contract_under_edit
            .compare_exchange_weak(
                false,
                true,
                std::sync::atomic::Ordering::Acquire,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_err()
        {
            std::hint::spin_loop();
        }
        let _guard = LockGuard(contract_under_edit);

        let now = Utc::now().timestamp();
        {
            let schedule_cell = self
                .schedules
                .get(&contract_id)
                .expect("Expected schedule to be tracked");
            let cached = unsafe { schedule_cell.get().as_mut() }
                .expect("Expected to be able to get schedule for contract");
            while cached.front().is_some_and(|interval| now > interval.close) {
                cached.pop_front();
            }
            if cached.front().is_some() {
                return Ok(());
            }
        }

        let mut schedule = self.fetch_schedule(contract).await?;
        if schedule.is_empty() {
            return Err("Empty schedule returned!".to_string());
        }
        schedule
            .make_contiguous()
            .sort_by(|interval_a, interval_b| interval_a.open.cmp(&interval_b.open));

        while schedule.front().unwrap().close < now {
            schedule.pop_front();
        }

        let schedule_cell = self
            .schedules
            .get(&contract_id)
            .expect("Expected schedule to be tracked");
        let orig_schedule = unsafe { schedule_cell.get().as_mut() }
            .expect("Expected to be able to get schedule for contract");
        orig_schedule.extend(schedule);

        Ok(())
    }

    fn is_trading(&self, contract: &Contract) -> Result<bool, String> {
        let (now, interval) = self.get_interval(contract)?;
        Ok(now >= interval.open)
    }

    /// returns current time if no contracts being traded currently
    fn get_next_latest_unavailable_data<'a>(
        &self,
        contracts: impl IntoIterator<Item = &'a Contract>,
    ) -> Result<DateTime<Utc>, String> {
        let mut latest_time = Utc::now().timestamp();
        for contract in contracts {
            let (now, interval) = self.get_interval(contract)?;
            if now < interval.open {
                continue;
            }
            latest_time = latest_time.max(interval.close);
        }
        Ok(DateTime::from_timestamp(latest_time, 0).expect(
            "Expected Datetime utc to be constructible from get_next_latest_unavailable_data",
        ))
    }

    fn get_next_earliest_available_data<'a>(
        &self,
        contracts: impl IntoIterator<Item = &'a Contract>,
    ) -> Result<DateTime<Utc>, String> {
        let mut earliest_time = i64::MAX;
        for contract in contracts {
            let (now, interval) = self.get_interval(contract)?;
            if now >= interval.open {
                return Ok(Utc::now());
            }
            earliest_time = earliest_time.min(interval.open);
        }
        Ok(DateTime::from_timestamp(earliest_time, 0).expect(
            "Expected Datetime utc to be constructible from get_next_earliest_available_data",
        ))
    }
}
