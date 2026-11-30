//! The in-memory account ledger — the backtest counterpart of the rows in
//! `trading.{current_stock_positions, target_stock_positions,
//! stock_transactions}` and the resting-order intents of the in-memory
//! reconciler. One [`InMemoryState`] per strategy; [`Accounts`] is the
//! run's registry, held by the [`BacktestClient`](crate::backtester::client::BacktestClient)
//! so every table access resolves an account by name — the same key the DB
//! rows use.
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};

use chrono::{DateTime, Utc};

use crate::backtester::methods::in_memory::bracket::RestingOrder;

/// Identity of one position in the in-memory mirror: the same key the DB
/// uses (`strategy` + instrument, plus the cash pseudo-symbol `CASH:<ccy>`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PositionKey {
    /// Owning strategy.
    pub strategy: String,
    /// Local symbol, or `CASH:<ccy>` for a cash balance row.
    pub stock: String,
    /// Exchange (empty for cash rows).
    pub primary_exchange: String,
    /// Currency of the instrument.
    pub currency: String,
}

/// Quantity and weighted-average cost of one in-memory position.
#[derive(Debug, Clone, Default)]
pub struct InMemoryPosition {
    /// Signed quantity (negative = short).
    pub quantity: f64,
    /// Weighted-average entry price; `0.0` once flat.
    pub avg_price: f64,
}

/// One realized execution in the in-memory mirror (the analogue of a row in
/// `trading.stock_transactions`).
#[derive(Debug, Clone)]
pub struct InMemoryTransaction {
    /// Owning strategy.
    pub strategy: String,
    /// Local symbol traded.
    pub stock: String,
    /// Exchange.
    pub primary_exchange: String,
    /// Instrument currency.
    pub currency: String,
    /// Fill time (bar time on the in-memory lane).
    pub time: DateTime<Utc>,
    /// Fill price.
    pub price: f64,
    /// Signed quantity.
    pub quantity: f64,
    /// Fees charged on this fill.
    pub fees: f64,
    /// `BOT` or `SLD`.
    pub action: String,
}

/// Complete DB-mirror state for one strategy on the in-memory lane.
///
/// Single-threaded at runtime (one replayer thread); `RwLock` only satisfies
/// the `Sync` requirement for `Arc` hand-off into `spawn_blocking`, so lock
/// contention never happens.
pub struct InMemoryState {
    /// Current positions (including `CASH:SGD`).
    pub current_positions: RwLock<HashMap<PositionKey, InMemoryPosition>>,
    /// Target positions set by the strategy.
    pub target_positions: RwLock<HashMap<PositionKey, InMemoryPosition>>,
    /// Realized fills, in arrival order.
    pub transactions: RwLock<Vec<InMemoryTransaction>>,
    /// The owning strategy's name.
    pub strategy_name: String,
    /// Limit/stop intents waiting for a bar (see [`RestingOrder`]).
    pub resting_orders: RwLock<Vec<RestingOrder>>,
    /// Foreign-currency instruments whose funding conversion has been charged
    /// (see `fx_funding_fee_sgd` in the reconcile module).
    pub fx_funded: Mutex<HashSet<String>>,
}

impl InMemoryState {
    /// Fresh state seeded with `CASH:SGD = starting_capital_sgd` at price
    /// `1.0`; targets and transactions start empty.
    pub fn new(strategy_name: String, starting_capital_sgd: f64) -> Self {
        let mut current = HashMap::new();
        // Seed CASH:SGD = starting capital (rate 1.0). The strategy's
        // `get_strategy_sgd_value` reads this as available cash.
        current.insert(
            PositionKey {
                strategy: strategy_name.clone(),
                stock: "CASH:SGD".to_string(),
                primary_exchange: "".to_string(),
                currency: "SGD".to_string(),
            },
            InMemoryPosition {
                quantity: starting_capital_sgd,
                avg_price: 1.0,
            },
        );
        Self {
            current_positions: RwLock::new(current),
            target_positions: RwLock::new(HashMap::new()),
            transactions: RwLock::new(Vec::new()),
            strategy_name,
            resting_orders: RwLock::new(Vec::new()),
            fx_funded: Mutex::new(HashSet::new()),
        }
    }

    /// Get the target quantity for a (strategy, stock, pe, currency) key.
    /// Returns 0.0 if no target is set (mirrors the DB `get_target_pos_diff`).
    pub fn target_qty(&self, key: &PositionKey) -> f64 {
        self.target_positions
            .read()
            .expect("InMemoryState target_positions poisoned")
            .get(key)
            .map(|p| p.quantity)
            .unwrap_or(0.0)
    }

    /// Get the current quantity for a key. Returns 0.0 if no position.
    pub fn current_qty(&self, key: &PositionKey) -> f64 {
        self.current_positions
            .read()
            .expect("InMemoryState current_positions poisoned")
            .get(key)
            .map(|p| p.quantity)
            .unwrap_or(0.0)
    }

    /// Set (create-or-replace) the target position for `key`.
    pub fn set_target(&self, key: PositionKey, qty: f64, avg_price: f64) {
        self.target_positions
            .write()
            .expect("InMemoryState target_positions poisoned")
            .insert(
                key,
                InMemoryPosition {
                    quantity: qty,
                    avg_price,
                },
            );
    }

    /// Delete the target position for `key` (mirrors `TargetPositionsCRUD::delete`).
    pub fn delete_target(&self, key: &PositionKey) {
        self.target_positions
            .write()
            .expect("InMemoryState target_positions poisoned")
            .remove(key);
    }

    /// Additively update the current position (weighted-avg cost, mirrors
    /// `update_positions_additive`). Buys (delta>0) increase qty + reweight
    /// avg_price; sells (delta<0) decrease qty (keep avg_price); zero-out
    /// sets avg_price=0.
    pub fn update_current_additive(&self, key: PositionKey, delta: f64, avg_price: f64) {
        let mut current = self
            .current_positions
            .write()
            .expect("InMemoryState current_positions poisoned");
        let pos = current.entry(key).or_insert(InMemoryPosition::default());
        let new_qty = pos.quantity + delta;
        if new_qty.abs() < 1e-9 {
            pos.quantity = 0.0;
            pos.avg_price = 0.0;
        } else if (pos.quantity >= 0.0) == (delta >= 0.0) {
            // Same direction: weighted-avg cost.
            let total_cost = pos.quantity * pos.avg_price + delta * avg_price;
            pos.avg_price = total_cost / new_qty;
            pos.quantity = new_qty;
        } else {
            // Cross-direction: keep existing avg_price (SIGN guard, mirrors prod).
            pos.quantity = new_qty;
        }
    }

    /// Record a transaction (mirrors `StockTransactionsCRUD::create`).
    pub fn record_transaction(&self, txn: InMemoryTransaction) {
        self.transactions
            .write()
            .expect("InMemoryState transactions poisoned")
            .push(txn);
    }

    /// Snapshot all current positions as `(key, position)` pairs (for the
    /// equity snapshot + `get_strategy_sgd_value`).
    ///
    /// Sorted for determinism.
    pub fn current_positions_snapshot(&self) -> Vec<(PositionKey, InMemoryPosition)> {
        let mut rows: Vec<(PositionKey, InMemoryPosition)> = self
            .current_positions
            .read()
            .expect("InMemoryState current_positions poisoned")
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        rows.sort_by(|a, b| {
            (
                &a.0.strategy,
                &a.0.stock,
                &a.0.primary_exchange,
                &a.0.currency,
            )
                .cmp(&(
                    &b.0.strategy,
                    &b.0.stock,
                    &b.0.primary_exchange,
                    &b.0.currency,
                ))
        });
        rows
    }
}

/// Every account in one backtest run, keyed by strategy name.
#[derive(Default)]
pub struct Accounts {
    by_name: RwLock<HashMap<String, Arc<InMemoryState>>>,
}

impl Accounts {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register (or replace) one strategy's account.
    pub fn insert(&self, name: impl Into<String>, state: Arc<InMemoryState>) {
        self.by_name
            .write()
            .expect("Accounts poisoned")
            .insert(name.into(), state);
    }

    /// The account registered for `name`, if any.
    pub fn get(&self, name: &str) -> Option<Arc<InMemoryState>> {
        self.by_name
            .read()
            .expect("Accounts poisoned")
            .get(name)
            .cloned()
    }

    /// All registered accounts, sorted by strategy name (deterministic).
    pub fn snapshot(&self) -> Vec<(String, Arc<InMemoryState>)> {
        let mut rows: Vec<(String, Arc<InMemoryState>)> = self
            .by_name
            .read()
            .expect("Accounts poisoned")
            .iter()
            .map(|(name, state)| (name.clone(), state.clone()))
            .collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }
}
