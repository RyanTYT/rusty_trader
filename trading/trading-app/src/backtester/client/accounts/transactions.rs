//! `trading.stock_transactions` and `trading.option_transactions` answered from
//! every [`Accounts`] entry.
//!
//! Fills append here in execution order; `execution_id` is the idempotency key,
//! so a duplicate report is dropped on insert.
//!
//! [`Accounts`]: super::Accounts

use chrono::{DateTime, Utc};

use crate::database::models::{
    OptionTransactionsFullKeys, OptionTransactionsPrimaryKeys, OptionTransactionsUpdateKeys,
    OptionType, StockTransactionsFullKeys, StockTransactionsPrimaryKeys,
    StockTransactionsUpdateKeys,
};
use crate::database::models_crud::transactions::option_transactions::OptionTransactionsUnderlyingPrimaryKeys;
use crate::database::models_crud::transactions::stock_transactions::StockTransactionsUnderlyingPrimaryKeys;
use crate::database::models_crud::transactions::transactions::{
    TransactionsFullKeys, TransactionsOps, TransactionsUnderlyingPrimaryKeys,
};

use super::{Accounts, implement_mem_crud};

/// Borrowed handle to every account's fills.
pub struct MemTransactions(pub(crate) Accounts);

/// Borrowed handle to every account's stock fills.
pub struct MemStockTransactions(pub(crate) Accounts);

/// Borrowed handle to every account's option fills.
pub struct MemOptionTransactions(pub(crate) Accounts);

/// Sort key spanning stock and option fills.
fn transaction_sort_key(row: &TransactionsFullKeys) -> (DateTime<Utc>, u8, String) {
    match row {
        TransactionsFullKeys::Stock(row) => (row.time, 0, row.execution_id.clone()),
        TransactionsFullKeys::Options(row) => (row.time, 1, row.execution_id.clone()),
    }
}

#[async_trait::async_trait]
impl TransactionsOps for MemTransactions {
    /// The most recent fill of one instrument, across every strategy.
    async fn read_last_transaction(
        &mut self,
        pk: TransactionsUnderlyingPrimaryKeys,
    ) -> Result<Option<TransactionsFullKeys>, String> {
        match pk {
            TransactionsUnderlyingPrimaryKeys::Stock(StockTransactionsUnderlyingPrimaryKeys {
                stock,
                primary_exchange,
                currency,
            }) => {
                let mut last: Option<StockTransactionsFullKeys> = None;
                for (_, account) in self.0.snapshot() {
                    let rows = account
                        .transactions
                        .read()
                        .expect("account transactions poisoned");
                    for row in rows.iter() {
                        if row.stock != stock
                            || row.primary_exchange != primary_exchange
                            || row.currency != currency
                        {
                            continue;
                        }
                        if last.as_ref().is_none_or(|current| row.time > current.time) {
                            last = Some(row.clone());
                        }
                    }
                }
                Ok(last.map(TransactionsFullKeys::Stock))
            }
            TransactionsUnderlyingPrimaryKeys::Options(
                OptionTransactionsUnderlyingPrimaryKeys {
                    stock,
                    primary_exchange,
                    currency,
                    expiry,
                    strike,
                    multiplier,
                    option_type,
                },
            ) => {
                let mut last: Option<OptionTransactionsFullKeys> = None;
                for (_, account) in self.0.snapshot() {
                    let rows = account
                        .option_transactions
                        .read()
                        .expect("account option transactions poisoned");
                    for row in rows.iter() {
                        if row.stock != stock
                            || row.primary_exchange != primary_exchange
                            || row.currency != currency
                            || row.expiry != expiry
                            || row.strike != strike
                            || row.multiplier != multiplier
                            || row.option_type != option_type
                        {
                            continue;
                        }
                        if last.as_ref().is_none_or(|current| row.time > current.time) {
                            last = Some(row.clone());
                        }
                    }
                }
                Ok(last.map(TransactionsFullKeys::Options))
            }
        }
    }

    /// Every fill of `strategy` at or after `since_opt`, oldest first.
    async fn read_all_transactions_of_strat(
        &mut self,
        strategy: &str,
        since_opt: Option<DateTime<Utc>>,
    ) -> Result<Vec<TransactionsFullKeys>, String> {
        let account = self.0.read(strategy)?;
        let mut out: Vec<TransactionsFullKeys> = account
            .transactions
            .read()
            .expect("account transactions poisoned")
            .iter()
            .filter(|row| since_opt.is_none_or(|since| row.time >= since))
            .map(|row| TransactionsFullKeys::Stock(row.clone()))
            .collect();
        out.extend(
            account
                .option_transactions
                .read()
                .expect("account option transactions poisoned")
                .iter()
                .filter(|row| since_opt.is_none_or(|since| row.time >= since))
                .map(|row| TransactionsFullKeys::Options(row.clone())),
        );
        out.sort_by_key(transaction_sort_key);
        Ok(out)
    }
}

implement_mem_crud!(
    deque,
    MemStockTransactions,
    transactions,
    StockTransactionsFullKeys,
    StockTransactionsPrimaryKeys,
    StockTransactionsUpdateKeys,
    row_id = |row: &StockTransactionsFullKeys| row.execution_id.clone(),
    pk_id = |pk: &StockTransactionsPrimaryKeys| pk.execution_id.clone(),
    make = |pk: &StockTransactionsPrimaryKeys, uk: &StockTransactionsUpdateKeys| {
        StockTransactionsFullKeys {
            execution_id: pk.execution_id.clone(),
            strategy: uk.strategy.clone().unwrap_or_default(),
            stock: uk.stock.clone().unwrap_or_default(),
            primary_exchange: uk.primary_exchange.clone().unwrap_or_default(),
            currency: uk.currency.clone().unwrap_or_default(),
            order_perm_id: uk.order_perm_id.unwrap_or(-1),
            time: uk.time.unwrap_or_else(chrono::Utc::now),
            price: uk.price.unwrap_or(0.0),
            quantity: uk.quantity.unwrap_or(0.0),
            fees: uk.fees.unwrap_or_default(),
        }
    },
    apply = |row: &mut StockTransactionsFullKeys, uk: &StockTransactionsUpdateKeys| {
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
        if let Some(order_perm_id) = uk.order_perm_id {
            row.order_perm_id = order_perm_id;
        }
        if let Some(time) = uk.time {
            row.time = time;
        }
        if let Some(price) = uk.price {
            row.price = price;
        }
        if let Some(quantity) = uk.quantity {
            row.quantity = quantity;
        }
        if let Some(fees) = uk.fees {
            row.fees = fees;
        }
    },
);

implement_mem_crud!(
    deque,
    MemOptionTransactions,
    option_transactions,
    OptionTransactionsFullKeys,
    OptionTransactionsPrimaryKeys,
    OptionTransactionsUpdateKeys,
    row_id = |row: &OptionTransactionsFullKeys| row.execution_id.clone(),
    pk_id = |pk: &OptionTransactionsPrimaryKeys| pk.execution_id.clone(),
    make = |pk: &OptionTransactionsPrimaryKeys, uk: &OptionTransactionsUpdateKeys| {
        OptionTransactionsFullKeys {
            execution_id: pk.execution_id.clone(),
            strategy: uk.strategy.clone().unwrap_or_default(),
            stock: uk.stock.clone().unwrap_or_default(),
            primary_exchange: uk.primary_exchange.clone().unwrap_or_default(),
            currency: uk.currency.clone().unwrap_or_default(),
            expiry: uk.expiry.clone().unwrap_or_default(),
            strike: uk.strike.unwrap_or(0.0),
            multiplier: uk.multiplier.clone().unwrap_or_default(),
            option_type: uk.option_type.clone().unwrap_or(OptionType::Call),
            order_perm_id: uk.order_perm_id.unwrap_or(-1),
            time: uk.time.unwrap_or_else(chrono::Utc::now),
            price: uk.price.unwrap_or(0.0),
            quantity: uk.quantity.unwrap_or(0.0),
            fees: uk.fees.unwrap_or_default(),
        }
    },
    apply = |row: &mut OptionTransactionsFullKeys, uk: &OptionTransactionsUpdateKeys| {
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
        if let Some(order_perm_id) = uk.order_perm_id {
            row.order_perm_id = order_perm_id;
        }
        if let Some(time) = uk.time {
            row.time = time;
        }
        if let Some(price) = uk.price {
            row.price = price;
        }
        if let Some(quantity) = uk.quantity {
            row.quantity = quantity;
        }
        if let Some(fees) = uk.fees {
            row.fees = fees;
        }
    },
);
