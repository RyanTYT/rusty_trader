//! A [`ContractScheduler`] with hand-set trading hours.
//!
//! The live scheduler answers from IBKR contract details, which needs a
//! gateway connection. Tests that only care about the caller's decision —
//! subscribe or wait, poll or sleep — set the answer here instead.

use std::sync::Mutex;

use chrono::{DateTime, Utc};
use ibapi::contracts::Contract;
use trading_app::schedule::contract_scheduler::ContractScheduler;

/// Scheduler that reports a fixed trading state and fixed session boundaries.
pub struct FakeScheduler {
    state: Mutex<State>,
}

struct State {
    trading: bool,
    next_open: Option<DateTime<Utc>>,
    next_close: Option<DateTime<Utc>>,
    added: Vec<Contract>,
}

impl Default for FakeScheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl FakeScheduler {
    /// Trading, no boundaries set.
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                trading: true,
                next_open: None,
                next_close: None,
                added: Vec::new(),
            }),
        }
    }

    /// Between sessions.
    pub fn closed(mut self) -> Self {
        self.state.get_mut().unwrap().trading = false;
        self
    }

    /// Boundaries returned by the `get_next_*` lookups.
    pub fn with_boundaries(mut self, open: DateTime<Utc>, close: DateTime<Utc>) -> Self {
        let state = self.state.get_mut().unwrap();
        state.next_close = Some(close);
        state.next_open = Some(open);
        self
    }

    /// Contracts registered through [`ContractScheduler::add_schedule`].
    pub fn added(&self) -> Vec<Contract> {
        self.state.lock().unwrap().added.clone()
    }
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl ContractScheduler for FakeScheduler {
    async fn add_schedule(&mut self, contract: &Contract) -> Result<(), String> {
        self.state.get_mut().unwrap().added.push(contract.clone());
        Ok(())
    }

    async fn add_all_schedules<I>(&mut self, contracts: I) -> Result<(), String>
    where
        I: IntoIterator<Item = Contract> + Send,
    {
        self.state.get_mut().unwrap().added.extend(contracts);
        Ok(())
    }

    async fn update_schedule(&self, _contract: &Contract) -> Result<(), String> {
        Ok(())
    }

    fn is_trading(&self, _contract: &Contract) -> Result<bool, String> {
        Ok(self.state.lock().unwrap().trading)
    }

    fn get_next_latest_unavailable_data<'a>(
        &self,
        _contracts: impl IntoIterator<Item = &'a Contract>,
    ) -> Result<DateTime<Utc>, String> {
        let state = self.state.lock().unwrap();
        Ok(state.next_close.unwrap_or_else(Utc::now))
    }

    fn get_next_earliest_available_data<'a>(
        &self,
        _contracts: impl IntoIterator<Item = &'a Contract>,
    ) -> Result<DateTime<Utc>, String> {
        let state = self.state.lock().unwrap();
        Ok(state.next_open.unwrap_or_else(Utc::now))
    }
}
