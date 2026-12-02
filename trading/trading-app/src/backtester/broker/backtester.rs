//! The run-loop interface: the bars and the clock the replay advances.
//!
//! The loop asks the client for one grid slot at a time; each call moves the
//! client's clock to that slot, so the read-side analytics
//! ([`HistoricalDataOps`](crate::database::models_crud::historical_data::historical_data::HistoricalDataOps))
//! see exactly the bars published so far. Warm-up reads run before the loop and
//! are bounded by the clock the driver sets.

use crate::backtester::client::client::BacktestClient;
use crate::database::models_crud::historical_data::historical_data::HistoricalDataFullKeys;

/// One run's bar cursor.
///
/// ```text
/// pub trait Backtester {
///     // Required methods
///     fn begin_warm_up(&self);
///
///     fn end_warm_up(&self);
///
///     fn get_next_bars(&self) -> Option<Vec<Option<HistoricalDataFullKeys>>>;
/// }
/// ```
pub trait Backtester {
    /// Opens the warm-up: reads see the driver's clock until [`Self::end_warm_up`].
    fn begin_warm_up(&self);

    /// Closes the warm-up; the loop publishes one slot at a time from here on.
    fn end_warm_up(&self);

    /// The next slot, advancing the clock to its newest bar. `None` once the
    /// dataset is exhausted.
    fn get_next_bars(&self) -> Option<Vec<Option<HistoricalDataFullKeys>>>;
}

impl Backtester for BacktestClient {
    fn begin_warm_up(&self) {
        self.dataset().begin_warm_up();
    }

    fn end_warm_up(&self) {
        self.dataset().end_warm_up();
    }

    fn get_next_bars(&self) -> Option<Vec<Option<HistoricalDataFullKeys>>> {
        BacktestClient::get_next_bars(self)
    }
}
