//! `trading.open_stock_orders` and `trading.open_option_orders` answered from
//! every [`Accounts`] entry.
//!
//! The replay has no acknowledgements, so these maps stay empty until the DB
//! lane mirrors into them; cancels consult the engine's order store.
//!
//! [`Accounts`]: super::Accounts

use crate::database::models::{
    OpenOptionOrdersFullKeys, OpenOptionOrdersPrimaryKeys, OpenOptionOrdersUpdateKeys,
    OpenStockOrdersFullKeys, OpenStockOrdersPrimaryKeys, OpenStockOrdersUpdateKeys, OptionType,
};
use crate::database::models_crud::open_orders::open_orders::{OpenOrdersFullKeys, OpenOrdersOps};

use super::{Accounts, OrderKey, implement_mem_crud};

/// Borrowed handle to every account's open-order rows.
pub struct MemOpenOrders(pub(crate) Accounts);

/// Borrowed handle to every account's stock open-order rows.
pub struct MemStockOpenOrders(pub(crate) Accounts);

/// Borrowed handle to every account's option open-order rows.
pub struct MemOptionOpenOrders(pub(crate) Accounts);

#[async_trait::async_trait]
impl OpenOrdersOps for MemOpenOrders {
    /// Every working order of `strategy`, sorted by `(order_perm_id, order_id)`.
    async fn get_orders_for_strat(
        &mut self,
        strategy: &str,
    ) -> Result<Vec<OpenOrdersFullKeys>, String> {
        let account = self.0.read(strategy)?;
        let mut stock: Vec<(OrderKey, OpenStockOrdersFullKeys)> = account
            .open_orders
            .read()
            .expect("account orders poisoned")
            .iter()
            .filter(|(_, row)| row.strategy == strategy)
            .map(|(key, row)| (key.clone(), row.clone()))
            .collect();
        stock.sort_by(|a, b| a.0.cmp(&b.0));
        let mut options: Vec<(OrderKey, OpenOptionOrdersFullKeys)> = account
            .option_orders
            .read()
            .expect("account option orders poisoned")
            .iter()
            .filter(|(_, row)| row.strategy == strategy)
            .map(|(key, row)| (key.clone(), row.clone()))
            .collect();
        options.sort_by(|a, b| a.0.cmp(&b.0));
        let mut out: Vec<OpenOrdersFullKeys> = stock
            .into_iter()
            .map(|(_, row)| OpenOrdersFullKeys::Stock(row))
            .collect();
        out.extend(
            options
                .into_iter()
                .map(|(_, row)| OpenOrdersFullKeys::Options(row)),
        );
        Ok(out)
    }

    /// Deletes every working order of `strategy`, returning how many were held.
    async fn delete_orders_for_strat(&mut self, strategy: &str) -> Result<u64, String> {
        let account = self.0.read(strategy)?;
        let mut stock = account
            .open_orders
            .write()
            .expect("account orders poisoned");
        let mut options = account
            .option_orders
            .write()
            .expect("account option orders poisoned");
        let removed = (stock.len() + options.len()) as u64;
        stock.clear();
        options.clear();
        Ok(removed)
    }
}

implement_mem_crud!(
    map,
    MemStockOpenOrders,
    open_orders,
    OpenStockOrdersFullKeys,
    OpenStockOrdersPrimaryKeys,
    OpenStockOrdersUpdateKeys,
    OrderKey,
    row_key = |row: &OpenStockOrdersFullKeys| (row.order_perm_id, row.order_id),
    pk_key = |pk: &OpenStockOrdersPrimaryKeys| (pk.order_perm_id, pk.order_id),
    pk_strategy = |_pk: &OpenStockOrdersPrimaryKeys| None::<String>,
    make = |pk: &OpenStockOrdersPrimaryKeys, uk: &OpenStockOrdersUpdateKeys| {
        OpenStockOrdersFullKeys {
            order_perm_id: pk.order_perm_id,
            order_id: pk.order_id,
            strategy: uk.strategy.clone().unwrap_or_default(),
            stock: uk.stock.clone().unwrap_or_default(),
            primary_exchange: uk.primary_exchange.clone().unwrap_or_default(),
            currency: uk.currency.clone().unwrap_or_default(),
            time: uk.time.unwrap_or_else(chrono::Utc::now),
            quantity: uk.quantity.unwrap_or(0.0),
            parent_order_id: uk.parent_order_id.unwrap_or(0),
            filled: uk.filled.unwrap_or(0.0),
            executions: uk.executions.clone().unwrap_or_default(),
        }
    },
    apply = |row: &mut OpenStockOrdersFullKeys, uk: &OpenStockOrdersUpdateKeys| {
        if let Some(strategy) = &uk.strategy {
            row.strategy = strategy.clone();
        }
        if let Some(stock) = &uk.stock {
            row.stock = stock.clone();
        }
        if let Some(primary_exchange) = &uk.primary_exchange {
            row.primary_exchange = primary_exchange.clone();
        }
        if let Some(currency) = &uk.currency {
            row.currency = currency.clone();
        }
        if let Some(time) = uk.time {
            row.time = time;
        }
        if let Some(quantity) = uk.quantity {
            row.quantity = quantity;
        }
        if let Some(parent_order_id) = uk.parent_order_id {
            row.parent_order_id = parent_order_id;
        }
        if let Some(filled) = uk.filled {
            row.filled = filled;
        }
        if let Some(executions) = &uk.executions {
            row.executions = executions.clone();
        }
    },
);

implement_mem_crud!(
    map,
    MemOptionOpenOrders,
    option_orders,
    OpenOptionOrdersFullKeys,
    OpenOptionOrdersPrimaryKeys,
    OpenOptionOrdersUpdateKeys,
    OrderKey,
    row_key = |row: &OpenOptionOrdersFullKeys| (row.order_perm_id, row.order_id),
    pk_key = |pk: &OpenOptionOrdersPrimaryKeys| (pk.order_perm_id, pk.order_id),
    pk_strategy = |_pk: &OpenOptionOrdersPrimaryKeys| None::<String>,
    make = |pk: &OpenOptionOrdersPrimaryKeys, uk: &OpenOptionOrdersUpdateKeys| {
        OpenOptionOrdersFullKeys {
            order_perm_id: pk.order_perm_id,
            order_id: pk.order_id,
            strategy: uk.strategy.clone().unwrap_or_default(),
            stock: uk.stock.clone().unwrap_or_default(),
            primary_exchange: uk.primary_exchange.clone().unwrap_or_default(),
            currency: uk.currency.clone().unwrap_or_default(),
            expiry: uk.expiry.clone().unwrap_or_default(),
            strike: uk.strike.unwrap_or(0.0),
            multiplier: uk.multiplier.clone().unwrap_or_default(),
            option_type: uk.option_type.clone().unwrap_or(OptionType::Call),
            time: uk.time.unwrap_or_else(chrono::Utc::now),
            quantity: uk.quantity.unwrap_or(0.0),
            parent_order_id: uk.parent_order_id.unwrap_or(0),
            filled: uk.filled.unwrap_or(0.0),
            executions: uk.executions.clone().unwrap_or_default(),
        }
    },
    apply = |row: &mut OpenOptionOrdersFullKeys, uk: &OpenOptionOrdersUpdateKeys| {
        if let Some(strategy) = &uk.strategy {
            row.strategy = strategy.clone();
        }
        if let Some(stock) = &uk.stock {
            row.stock = stock.clone();
        }
        if let Some(primary_exchange) = &uk.primary_exchange {
            row.primary_exchange = primary_exchange.clone();
        }
        if let Some(currency) = &uk.currency {
            row.currency = currency.clone();
        }
        if let Some(expiry) = &uk.expiry {
            row.expiry = expiry.clone();
        }
        if let Some(strike) = uk.strike {
            row.strike = strike;
        }
        if let Some(multiplier) = &uk.multiplier {
            row.multiplier = multiplier.clone();
        }
        if let Some(option_type) = &uk.option_type {
            row.option_type = option_type.clone();
        }
        if let Some(time) = uk.time {
            row.time = time;
        }
        if let Some(quantity) = uk.quantity {
            row.quantity = quantity;
        }
        if let Some(parent_order_id) = uk.parent_order_id {
            row.parent_order_id = parent_order_id;
        }
        if let Some(filled) = uk.filled {
            row.filled = filled;
        }
        if let Some(executions) = &uk.executions {
            row.executions = executions.clone();
        }
    },
);
