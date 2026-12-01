//! Per-bar equity snapshot, held in-memory by the replayer (no DB schema
//! change — avoids a new migration that would also touch the prod DB).

use chrono::{DateTime, Utc};

/// One mark-to-market snapshot, taken after the bar's fills settle.
#[derive(Debug, Clone)]
pub struct EquitySnapshot {
    /// Bar time of the snapshot.
    pub time: DateTime<Utc>,
    /// Cash balance (CASH:SGD position value) after settling this bar's fills.
    pub cash: f64,
    /// Mark-to-market value of open positions (base currency, excl. CASH).
    pub positions_value: f64,
    /// `cash + positions_value`.
    pub equity: f64,
}

/// The run's equity history, in replay order.
#[derive(Debug, Default)]
pub struct EquityCurve {
    /// One snapshot per replay bar.
    pub snapshots: Vec<EquitySnapshot>,
}

impl EquityCurve {
    /// Empty curve.
    pub fn new() -> Self {
        Self {
            snapshots: Vec::new(),
        }
    }

    /// Append a snapshot.
    pub fn push(&mut self, snap: EquitySnapshot) {
        self.snapshots.push(snap);
    }

    /// Equity of the latest snapshot, or `None` for an empty curve.
    pub fn last_equity(&self) -> Option<f64> {
        self.snapshots.last().map(|s| s.equity)
    }

    /// Every snapshot in push order.
    pub fn points(&self) -> &[EquitySnapshot] {
        &self.snapshots
    }
}
