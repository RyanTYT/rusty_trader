//! Per-strategy ledger for the in-memory lane.
//!
//! An [`Account`] is the replay's rendition of the four `trading` tables the
//! engine reads and writes for one strategy: current positions, target
//! positions, open orders and transactions. The tables are keyed and shaped
//! exactly like their SQL counterparts, so the same CRUD methods answer from
//! memory when [`crate::backtester::session`] has an `InMemSession` installed
//! and reach Postgres otherwise.
//!
//! [`Accounts`] owns one account per strategy and hands out handles that
//! implement the table traits by borrowing the registry.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, RwLock};

use crate::contract::base_currency;
use crate::database::models::{
    CurrentOptionPositionsFullKeys, CurrentStockPositionsFullKeys, OpenOptionOrdersFullKeys,
    OpenStockOrdersFullKeys, OptionTransactionsFullKeys, OptionType, StockTransactionsFullKeys,
    TargetOptionPositionsFullKeys, TargetStockPositionsFullKeys,
};

pub mod current_positions;
pub mod open_orders;
pub mod target_positions;
pub mod transactions;

pub use current_positions::{
    MemCurrentPositions, MemOptionCurrentPositions, MemStockCurrentPositions,
};
pub use open_orders::{MemOpenOrders, MemOptionOpenOrders, MemStockOpenOrders};
pub use target_positions::{MemOptionTargetPositions, MemStockTargetPositions, MemTargetPositions};
pub use transactions::{MemOptionTransactions, MemStockTransactions, MemTransactions};

/// Position key: `(stock, primary_exchange, currency)`.
pub type PositionKey = (String, String, String);

/// Option key: `(stock, primary_exchange, currency, expiry, strike_bits, multiplier, option_type)`.
pub type OptionKey = (String, String, String, String, u64, u64, OptionType);

/// Open-order key: `(order_perm_id, order_id)`.
pub type OrderKey = (i64, i32);

/// One strategy's positions, targets, working orders and fills.
pub struct Account {
    /// Owning strategy; every row in the account carries the same name.
    pub(crate) strategy_name: String,
    pub(crate) current_positions: RwLock<HashMap<PositionKey, CurrentStockPositionsFullKeys>>,
    pub(crate) target_positions: RwLock<HashMap<PositionKey, TargetStockPositionsFullKeys>>,
    pub(crate) open_orders: RwLock<HashMap<OrderKey, OpenStockOrdersFullKeys>>,
    pub(crate) transactions: RwLock<VecDeque<StockTransactionsFullKeys>>,
    pub(crate) option_positions: RwLock<HashMap<OptionKey, CurrentOptionPositionsFullKeys>>,
    pub(crate) option_targets: RwLock<HashMap<OptionKey, TargetOptionPositionsFullKeys>>,
    pub(crate) option_orders: RwLock<HashMap<OrderKey, OpenOptionOrdersFullKeys>>,
    pub(crate) option_transactions: RwLock<VecDeque<OptionTransactionsFullKeys>>,
}

/// Every account in a run, keyed by strategy name.
#[derive(Clone)]
pub struct Accounts(Arc<RwLock<HashMap<String, Arc<Account>>>>);

impl Accounts {
    /// Opens an empty registry.
    pub fn new() -> Self {
        Self(Arc::new(RwLock::new(HashMap::new())))
    }

    /// Rebuilds the registry with one account per `(strategy, cash)` seed; a
    /// zero seed opens an account with no rows.
    pub fn with(seeds: &[(String, f64)], at: chrono::DateTime<chrono::Utc>) -> Self {
        let accounts = Self::new();
        accounts.replace(seeds, at);
        accounts
    }

    /// Replaces every account, returning the new accounts sorted by name.
    pub fn replace(
        &self,
        seeds: &[(String, f64)],
        at: chrono::DateTime<chrono::Utc>,
    ) -> Vec<Arc<Account>> {
        let mut map = HashMap::new();
        for (strategy_name, cash) in seeds {
            let mut current_positions = HashMap::new();
            if *cash != 0.0 {
                let base = base_currency();
                let cash_row = CurrentStockPositionsFullKeys {
                    stock: format!("CASH:{base}"),
                    primary_exchange: String::new(),
                    currency: base.to_string(),
                    strategy: strategy_name.clone(),
                    quantity: *cash,
                    avg_price: 1.0,
                    last_updated: at,
                };
                current_positions.insert(
                    (
                        cash_row.stock.clone(),
                        cash_row.primary_exchange.clone(),
                        cash_row.currency.clone(),
                    ),
                    cash_row,
                );
            }
            map.insert(
                strategy_name.clone(),
                Arc::new(Account {
                    strategy_name: strategy_name.clone(),
                    current_positions: RwLock::new(current_positions),
                    target_positions: RwLock::new(HashMap::new()),
                    open_orders: RwLock::new(HashMap::new()),
                    transactions: RwLock::new(VecDeque::new()),
                    option_positions: RwLock::new(HashMap::new()),
                    option_targets: RwLock::new(HashMap::new()),
                    option_orders: RwLock::new(HashMap::new()),
                    option_transactions: RwLock::new(VecDeque::new()),
                }),
            );
        }
        let mut accounts: Vec<Arc<Account>> = map.values().cloned().collect();
        accounts.sort_by(|a, b| a.strategy_name.cmp(&b.strategy_name));
        *self.0.write().expect("accounts poisoned") = map;
        accounts
    }

    /// Registers `account` under its strategy name.
    pub fn insert(&self, account: Arc<Account>) {
        self.0
            .write()
            .expect("accounts poisoned")
            .insert(account.strategy_name.clone(), account);
    }

    /// Resolves the account for `strategy`.
    pub fn read(&self, strategy: &str) -> Result<Arc<Account>, String> {
        self.0
            .read()
            .expect("accounts poisoned")
            .get(strategy)
            .cloned()
            .ok_or_else(|| format!("no account registered for '{strategy}'"))
    }

    /// Every account, sorted by strategy name.
    pub fn snapshot(&self) -> Vec<(String, Arc<Account>)> {
        let mut accounts: Vec<(String, Arc<Account>)> = self
            .0
            .read()
            .expect("accounts poisoned")
            .iter()
            .map(|(name, account)| (name.clone(), account.clone()))
            .collect();
        accounts.sort_by(|a, b| a.0.cmp(&b.0));
        accounts
    }

    /// Borrows the current-positions table of every account.
    pub fn current_positions(&self) -> MemCurrentPositions {
        MemCurrentPositions(self.clone(), None)
    }

    /// Borrows the current-positions rows of one asset class.
    pub fn current_positions_of(
        &self,
        asset: crate::database::models::AssetType,
    ) -> MemCurrentPositions {
        MemCurrentPositions(self.clone(), Some(asset))
    }

    /// Borrows the stock current-positions table of every account.
    pub fn stock_current_positions(&self) -> MemStockCurrentPositions {
        MemStockCurrentPositions(self.clone())
    }

    /// Borrows the option current-positions table of every account.
    pub fn option_current_positions(&self) -> MemOptionCurrentPositions {
        MemOptionCurrentPositions(self.clone())
    }

    /// Borrows the target-positions table of every account.
    pub fn target_positions(&self) -> MemTargetPositions {
        MemTargetPositions(self.clone())
    }

    /// Borrows the stock target-positions table of every account.
    pub fn stock_target_positions(&self) -> MemStockTargetPositions {
        MemStockTargetPositions(self.clone())
    }

    /// Borrows the option target-positions table of every account.
    pub fn option_target_positions(&self) -> MemOptionTargetPositions {
        MemOptionTargetPositions(self.clone())
    }

    /// Borrows the open-orders table of every account.
    pub fn open_orders(&self) -> MemOpenOrders {
        MemOpenOrders(self.clone())
    }

    /// Borrows the stock open-orders table of every account.
    pub fn stock_open_orders(&self) -> MemStockOpenOrders {
        MemStockOpenOrders(self.clone())
    }

    /// Borrows the option open-orders table of every account.
    pub fn option_open_orders(&self) -> MemOptionOpenOrders {
        MemOptionOpenOrders(self.clone())
    }

    /// Borrows the transactions of every account.
    pub fn transactions(&self) -> MemTransactions {
        MemTransactions(self.clone())
    }

    /// Borrows the stock transactions of every account.
    pub fn stock_transactions(&self) -> MemStockTransactions {
        MemStockTransactions(self.clone())
    }

    /// Borrows the option transactions of every account.
    pub fn option_transactions(&self) -> MemOptionTransactions {
        MemOptionTransactions(self.clone())
    }
}

impl Default for Accounts {
    fn default() -> Self {
        Self::new()
    }
}

/// Implements the eight [`crate::database::crud::CRUDTrait`] methods over one
/// [`Account`] table, keyed like the SQL table.
///
/// `map` handles a row map keyed by `$key`; `deque` handles an append-only
/// `VecDeque` keyed by `$row_id`. Both use the primary keys the SQL layer uses,
/// so `read`, `update` and `delete` hit the same rows. Rows without an owning
/// strategy in their primary key (`open_stock_orders`, `stock_transactions`)
/// are located by scanning every account.
macro_rules! implement_mem_crud {
    (
        map,
        $handle:ident,
        $table:ident,
        $full:ty,
        $pk:ty,
        $uk:ty,
        $key:ty,
        row_key = $row_key:expr,
        pk_key = $pk_key:expr,
        pk_strategy = $pk_strategy:expr,
        make = $make:expr,
        apply = $apply:expr $(,)?
    ) => {
        impl $crate::backtester::client::accounts::$handle {
            pub(crate) fn account(
                &self,
                strategy: &str,
            ) -> Result<
                std::sync::Arc<$crate::backtester::client::accounts::Account>,
                $crate::database::db::DbError,
            > {
                self.0
                    .read(strategy)
                    .map_err($crate::database::db::DbError::InMemory)
            }

            pub(crate) async fn create(
                &mut self,
                row: &$full,
            ) -> Result<(), $crate::database::db::DbError> {
                let account = self.account(&row.strategy)?;
                let mut table = account.$table.write().expect("account table poisoned");
                let key = ($row_key)(row);
                if table.contains_key(&key) {
                    return Err($crate::database::db::DbError::InMemory(format!(
                        "row already exists: {:?}",
                        key
                    )));
                }
                table.insert(key, row.clone());
                Ok(())
            }

            pub(crate) async fn create_or_ignore(
                &mut self,
                row: &$full,
            ) -> Result<(), $crate::database::db::DbError> {
                let account = self.account(&row.strategy)?;
                let mut table = account.$table.write().expect("account table poisoned");
                let key = ($row_key)(row);
                table.entry(key).or_insert_with(|| row.clone());
                Ok(())
            }

            pub(crate) async fn create_or_update(
                &mut self,
                pk: &$pk,
                uk: &$uk,
            ) -> Result<(), $crate::database::db::DbError> {
                if self.update(pk, uk).await? == 1 {
                    return Ok(());
                }
                let row = ($make)(pk, uk);
                let key = ($row_key)(&row);
                let account = self.account(&row.strategy)?;
                let mut table = account.$table.write().expect("account table poisoned");
                table.insert(key, row);
                Ok(())
            }

            pub(crate) async fn read(
                &mut self,
                pk: &$pk,
            ) -> Result<Option<$full>, $crate::database::db::DbError> {
                let key = ($pk_key)(pk);
                if let Some(strategy) = ($pk_strategy)(pk) {
                    let account = self.account(&strategy)?;
                    let table = account.$table.read().expect("account table poisoned");
                    return Ok(table.get(&key).cloned());
                }
                for (_, account) in self.0.snapshot() {
                    let table = account.$table.read().expect("account table poisoned");
                    if let Some(row) = table.get(&key) {
                        return Ok(Some(row.clone()));
                    }
                }
                Ok(None)
            }

            pub(crate) async fn read_for_update(
                &mut self,
                pk: &$pk,
            ) -> Result<Option<$full>, $crate::database::db::DbError> {
                self.read(pk).await
            }

            pub(crate) async fn read_all(
                &mut self,
            ) -> Result<Vec<$full>, $crate::database::db::DbError> {
                let mut rows = Vec::new();
                for (_, account) in self.0.snapshot() {
                    let table = account.$table.read().expect("account table poisoned");
                    rows.extend(table.values().cloned());
                }
                Ok(rows)
            }

            pub(crate) async fn update(
                &mut self,
                pk: &$pk,
                uk: &$uk,
            ) -> Result<u64, $crate::database::db::DbError> {
                if ::crud_insertable::Insertable::opt_column_names(uk).is_empty() {
                    return Ok(0);
                }
                let key = ($pk_key)(pk);
                let strategies: Vec<String> = match ($pk_strategy)(pk) {
                    Some(strategy) => vec![strategy],
                    None => self
                        .0
                        .snapshot()
                        .into_iter()
                        .map(|(name, _)| name)
                        .collect(),
                };
                for strategy in strategies {
                    let account = self.account(&strategy)?;
                    let mut table = account.$table.write().expect("account table poisoned");
                    if let Some(row) = table.get_mut(&key) {
                        ($apply)(row, uk);
                        return Ok(1);
                    }
                }
                Ok(0)
            }

            pub(crate) async fn delete(
                &mut self,
                pk: &$pk,
            ) -> Result<(), $crate::database::db::DbError> {
                let key = ($pk_key)(pk);
                let strategies: Vec<String> = match ($pk_strategy)(pk) {
                    Some(strategy) => vec![strategy],
                    None => self
                        .0
                        .snapshot()
                        .into_iter()
                        .map(|(name, _)| name)
                        .collect(),
                };
                for strategy in strategies {
                    let account = self.account(&strategy)?;
                    let mut table = account.$table.write().expect("account table poisoned");
                    if table.remove(&key).is_some() {
                        return Ok(());
                    }
                }
                Ok(())
            }
        }
    };
    (
        deque,
        $handle:ident,
        $table:ident,
        $full:ty,
        $pk:ty,
        $uk:ty,
        row_id = $row_id:expr,
        pk_id = $pk_id:expr,
        make = $make:expr,
        apply = $apply:expr $(,)?
    ) => {
        impl $crate::backtester::client::accounts::$handle {
            pub(crate) fn account(
                &self,
                strategy: &str,
            ) -> Result<
                std::sync::Arc<$crate::backtester::client::accounts::Account>,
                $crate::database::db::DbError,
            > {
                self.0
                    .read(strategy)
                    .map_err($crate::database::db::DbError::InMemory)
            }

            pub(crate) async fn create(
                &mut self,
                row: &$full,
            ) -> Result<(), $crate::database::db::DbError> {
                let account = self.account(&row.strategy)?;
                let id = ($row_id)(row);
                let mut table = account.$table.write().expect("account table poisoned");
                if table.iter().any(|existing| ($row_id)(existing) == id) {
                    return Err($crate::database::db::DbError::InMemory(format!(
                        "row already exists: {id}"
                    )));
                }
                table.push_back(row.clone());
                Ok(())
            }

            pub(crate) async fn create_or_ignore(
                &mut self,
                row: &$full,
            ) -> Result<(), $crate::database::db::DbError> {
                let account = self.account(&row.strategy)?;
                let id = ($row_id)(row);
                let mut table = account.$table.write().expect("account table poisoned");
                if !table.iter().any(|existing| ($row_id)(existing) == id) {
                    table.push_back(row.clone());
                }
                Ok(())
            }

            pub(crate) async fn create_or_update(
                &mut self,
                pk: &$pk,
                uk: &$uk,
            ) -> Result<(), $crate::database::db::DbError> {
                if self.update(pk, uk).await? == 1 {
                    return Ok(());
                }
                let row = ($make)(pk, uk);
                let account = self.account(&row.strategy)?;
                let mut table = account.$table.write().expect("account table poisoned");
                table.push_back(row);
                Ok(())
            }

            pub(crate) async fn read(
                &mut self,
                pk: &$pk,
            ) -> Result<Option<$full>, $crate::database::db::DbError> {
                let id = ($pk_id)(pk);
                for (_, account) in self.0.snapshot() {
                    let table = account.$table.read().expect("account table poisoned");
                    if let Some(row) = table.iter().find(|existing| ($row_id)(existing) == id) {
                        return Ok(Some(row.clone()));
                    }
                }
                Ok(None)
            }

            pub(crate) async fn read_for_update(
                &mut self,
                pk: &$pk,
            ) -> Result<Option<$full>, $crate::database::db::DbError> {
                self.read(pk).await
            }

            pub(crate) async fn read_all(
                &mut self,
            ) -> Result<Vec<$full>, $crate::database::db::DbError> {
                let mut rows = Vec::new();
                for (_, account) in self.0.snapshot() {
                    let table = account.$table.read().expect("account table poisoned");
                    rows.extend(table.iter().cloned());
                }
                Ok(rows)
            }

            pub(crate) async fn update(
                &mut self,
                pk: &$pk,
                uk: &$uk,
            ) -> Result<u64, $crate::database::db::DbError> {
                if ::crud_insertable::Insertable::opt_column_names(uk).is_empty() {
                    return Ok(0);
                }
                let id = ($pk_id)(pk);
                for (_, account) in self.0.snapshot() {
                    let mut table = account.$table.write().expect("account table poisoned");
                    if let Some(row) = table.iter_mut().find(|existing| ($row_id)(existing) == id) {
                        ($apply)(row, uk);
                        return Ok(1);
                    }
                }
                Ok(0)
            }

            pub(crate) async fn delete(
                &mut self,
                pk: &$pk,
            ) -> Result<(), $crate::database::db::DbError> {
                let id = ($pk_id)(pk);
                for (_, account) in self.0.snapshot() {
                    let mut table = account.$table.write().expect("account table poisoned");
                    if table.iter().any(|existing| ($row_id)(existing) == id) {
                        table.retain(|existing| ($row_id)(existing) != id);
                        return Ok(());
                    }
                }
                Ok(())
            }
        }
    };
}

pub(crate) use implement_mem_crud;
