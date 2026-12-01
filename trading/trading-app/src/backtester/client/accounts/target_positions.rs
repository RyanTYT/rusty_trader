//! `trading.target_stock_positions` and `trading.target_option_positions`
//! answered from every [`Accounts`] entry.
//!
//! The difference the engine trades on is derived from the target and current
//! maps; only the target rows are stored.
//!
//! [`Accounts`]: super::Accounts

use std::collections::BTreeMap;

use crate::database::models::{
    OptionType, TargetOptionPositionsFullKeys, TargetOptionPositionsPrimaryKeys,
    TargetOptionPositionsUpdateKeys, TargetStockPositionsFullKeys, TargetStockPositionsPrimaryKeys,
    TargetStockPositionsUpdateKeys,
};
use crate::database::models_crud::target_positions::target_option_positions::TargetOptionPositionsQtyDiff;
use crate::database::models_crud::target_positions::target_positions::{
    TargetPositionsOps, TargetPositionsPrimaryKeys, TargetPositionsQtyDiff,
};
use crate::database::models_crud::target_positions::target_stock_positions::TargetStockPositionsQtyDiff;

use super::{Accounts, OptionKey, PositionKey, implement_mem_crud};

/// Borrowed handle to every account's target-position rows.
pub struct MemTargetPositions(pub(crate) Accounts);

/// Borrowed handle to every account's stock target-position rows.
pub struct MemStockTargetPositions(pub(crate) Accounts);

/// Borrowed handle to every account's option target-position rows.
pub struct MemOptionTargetPositions(pub(crate) Accounts);

#[async_trait::async_trait]
impl TargetPositionsOps for MemTargetPositions {
    /// Signed `target - current` for the one instrument named by `pk`.
    async fn get_target_pos_diff_by_pk(
        &mut self,
        pk: TargetPositionsPrimaryKeys,
    ) -> Result<Vec<TargetPositionsQtyDiff>, String> {
        match pk {
            TargetPositionsPrimaryKeys::Stock(TargetStockPositionsPrimaryKeys {
                strategy,
                primary_exchange,
                currency,
                stock,
            }) => {
                let account = self.0.read(&strategy)?;
                let key = (stock.clone(), primary_exchange.clone(), currency.clone());
                let target = account
                    .target_positions
                    .read()
                    .expect("account targets poisoned")
                    .get(&key)
                    .cloned();
                let current = account
                    .current_positions
                    .read()
                    .expect("account positions poisoned")
                    .get(&key)
                    .map(|row| row.quantity);
                if target.is_none() && current.is_none() {
                    return Ok(Vec::new());
                }
                Ok(vec![TargetPositionsQtyDiff::Stock(
                    TargetStockPositionsQtyDiff {
                        strategy,
                        primary_exchange,
                        currency,
                        stock,
                        avg_price: target.as_ref().map(|row| row.avg_price).unwrap_or(0.0),
                        qty_diff: target.as_ref().map(|row| row.quantity).unwrap_or(0.0)
                            - current.unwrap_or(0.0),
                        current_qty: current.unwrap_or(0.0),
                    },
                )])
            }
            TargetPositionsPrimaryKeys::Options(TargetOptionPositionsPrimaryKeys {
                strategy,
                stock,
                primary_exchange,
                currency,
                expiry,
                strike,
                multiplier,
                option_type,
            }) => {
                let account = self.0.read(&strategy)?;
                let key: OptionKey = (
                    stock.clone(),
                    primary_exchange.clone(),
                    currency.clone(),
                    expiry.clone(),
                    strike.to_bits(),
                    multiplier.clone(),
                    option_type.clone(),
                );
                let target = account
                    .option_targets
                    .read()
                    .expect("account option targets poisoned")
                    .get(&key)
                    .cloned();
                let current = account
                    .option_positions
                    .read()
                    .expect("account option positions poisoned")
                    .get(&key)
                    .map(|row| row.quantity);
                if target.is_none() && current.is_none() {
                    return Ok(Vec::new());
                }
                Ok(vec![TargetPositionsQtyDiff::Options(
                    TargetOptionPositionsQtyDiff {
                        strategy,
                        stock,
                        primary_exchange,
                        currency,
                        expiry,
                        strike,
                        multiplier,
                        option_type,
                        avg_price: target.as_ref().map(|row| row.avg_price).unwrap_or(0.0),
                        qty_diff: target.as_ref().map(|row| row.quantity).unwrap_or(0.0)
                            - current.unwrap_or(0.0),
                        current_qty: current.unwrap_or(0.0),
                    },
                )])
            }
        }
    }

    /// Signed `target - current` for every instrument either side holds.
    async fn get_target_pos_diff_by_strat(
        &mut self,
        strategy: &str,
    ) -> Result<Vec<TargetPositionsQtyDiff>, String> {
        let account = self.0.read(strategy)?;
        let mut stock: BTreeMap<PositionKey, (f64, f64, f64)> = BTreeMap::new();
        for (key, row) in account
            .target_positions
            .read()
            .expect("account targets poisoned")
            .iter()
        {
            let entry = stock.entry(key.clone()).or_default();
            entry.0 = row.quantity;
            entry.1 = row.avg_price;
        }
        for (key, row) in account
            .current_positions
            .read()
            .expect("account positions poisoned")
            .iter()
        {
            stock.entry(key.clone()).or_default().2 = row.quantity;
        }
        let mut out: Vec<TargetPositionsQtyDiff> = stock
            .into_iter()
            .map(
                |((stock, primary_exchange, currency), (target, avg_price, current))| {
                    TargetPositionsQtyDiff::Stock(TargetStockPositionsQtyDiff {
                        strategy: strategy.to_string(),
                        primary_exchange,
                        currency,
                        stock,
                        avg_price,
                        qty_diff: target - current,
                        current_qty: current,
                    })
                },
            )
            .collect();

        type OptionSortKey = (String, String, String, String, u64, String, u8);
        let mut options: BTreeMap<OptionSortKey, (OptionKey, f64, f64, f64)> = BTreeMap::new();
        for (key, row) in account
            .option_targets
            .read()
            .expect("account option targets poisoned")
            .iter()
        {
            options
                .entry(option_sort_key(key))
                .or_insert_with(|| (key.clone(), 0.0, 0.0, 0.0))
                .1 = row.quantity;
            options
                .entry(option_sort_key(key))
                .or_insert_with(|| (key.clone(), 0.0, 0.0, 0.0))
                .2 = row.avg_price;
        }
        for (key, row) in account
            .option_positions
            .read()
            .expect("account option positions poisoned")
            .iter()
        {
            options
                .entry(option_sort_key(key))
                .or_insert_with(|| (key.clone(), 0.0, 0.0, 0.0))
                .3 = row.quantity;
        }
        out.extend(
            options
                .into_iter()
                .map(|(_, (key, target, avg_price, current))| {
                    TargetPositionsQtyDiff::Options(TargetOptionPositionsQtyDiff {
                        strategy: strategy.to_string(),
                        stock: key.0,
                        primary_exchange: key.1,
                        currency: key.2,
                        expiry: key.3,
                        strike: f64::from_bits(key.4),
                        multiplier: key.5,
                        option_type: key.6,
                        avg_price,
                        qty_diff: target - current,
                        current_qty: current,
                    })
                }),
        );
        out.sort_by_key(diff_sort_key);
        Ok(out)
    }

    /// Deletes every target row of `strategy`; current positions are untouched.
    async fn clear_strat_pos(&mut self, strategy: &str) -> Result<(), String> {
        let account = self.0.read(strategy)?;
        account
            .target_positions
            .write()
            .expect("account targets poisoned")
            .clear();
        account
            .option_targets
            .write()
            .expect("account option targets poisoned")
            .clear();
        Ok(())
    }
}

/// Sort key spanning stock and option diff rows.
fn diff_sort_key(
    row: &TargetPositionsQtyDiff,
) -> (String, String, String, u8, String, u64, String, u8) {
    match row {
        TargetPositionsQtyDiff::Stock(row) => (
            row.stock.clone(),
            row.primary_exchange.clone(),
            row.currency.clone(),
            0,
            String::new(),
            0,
            String::new(),
            0,
        ),
        TargetPositionsQtyDiff::Options(row) => (
            row.stock.clone(),
            row.primary_exchange.clone(),
            row.currency.clone(),
            1,
            row.expiry.clone(),
            row.strike.to_bits(),
            row.multiplier.clone(),
            match row.option_type {
                OptionType::Call => 0,
                OptionType::Put => 1,
            },
        ),
    }
}

/// Deterministic sort key for an [`OptionKey`] (`Call` before `Put`).
fn option_sort_key(key: &OptionKey) -> (String, String, String, String, u64, String, u8) {
    (
        key.0.clone(),
        key.1.clone(),
        key.2.clone(),
        key.3.clone(),
        key.4,
        key.5.clone(),
        match key.6 {
            OptionType::Call => 0,
            OptionType::Put => 1,
        },
    )
}

implement_mem_crud!(
    map,
    MemStockTargetPositions,
    target_positions,
    TargetStockPositionsFullKeys,
    TargetStockPositionsPrimaryKeys,
    TargetStockPositionsUpdateKeys,
    PositionKey,
    row_key = |row: &TargetStockPositionsFullKeys| (
        row.stock.clone(),
        row.primary_exchange.clone(),
        row.currency.clone()
    ),
    pk_key = |pk: &TargetStockPositionsPrimaryKeys| (
        pk.stock.clone(),
        pk.primary_exchange.clone(),
        pk.currency.clone()
    ),
    pk_strategy = |pk: &TargetStockPositionsPrimaryKeys| Some(pk.strategy.clone()),
    make = |pk: &TargetStockPositionsPrimaryKeys, uk: &TargetStockPositionsUpdateKeys| {
        TargetStockPositionsFullKeys {
            strategy: pk.strategy.clone(),
            primary_exchange: pk.primary_exchange.clone(),
            currency: pk.currency.clone(),
            stock: pk.stock.clone(),
            avg_price: uk.avg_price.unwrap_or(0.0),
            quantity: uk.quantity.unwrap_or(0.0),
        }
    },
    apply = |row: &mut TargetStockPositionsFullKeys, uk: &TargetStockPositionsUpdateKeys| {
        if let Some(avg_price) = uk.avg_price {
            row.avg_price = avg_price;
        }
        if let Some(quantity) = uk.quantity {
            row.quantity = quantity;
        }
    },
);

implement_mem_crud!(
    map,
    MemOptionTargetPositions,
    option_targets,
    TargetOptionPositionsFullKeys,
    TargetOptionPositionsPrimaryKeys,
    TargetOptionPositionsUpdateKeys,
    OptionKey,
    row_key = |row: &TargetOptionPositionsFullKeys| (
        row.stock.clone(),
        row.primary_exchange.clone(),
        row.currency.clone(),
        row.expiry.clone(),
        row.strike.to_bits(),
        row.multiplier.clone(),
        row.option_type.clone()
    ),
    pk_key = |pk: &TargetOptionPositionsPrimaryKeys| (
        pk.stock.clone(),
        pk.primary_exchange.clone(),
        pk.currency.clone(),
        pk.expiry.clone(),
        pk.strike.to_bits(),
        pk.multiplier.clone(),
        pk.option_type.clone()
    ),
    pk_strategy = |pk: &TargetOptionPositionsPrimaryKeys| Some(pk.strategy.clone()),
    make = |pk: &TargetOptionPositionsPrimaryKeys, uk: &TargetOptionPositionsUpdateKeys| {
        TargetOptionPositionsFullKeys {
            strategy: pk.strategy.clone(),
            stock: pk.stock.clone(),
            primary_exchange: pk.primary_exchange.clone(),
            currency: pk.currency.clone(),
            expiry: pk.expiry.clone(),
            strike: pk.strike,
            multiplier: pk.multiplier.clone(),
            option_type: pk.option_type.clone(),
            avg_price: uk.avg_price.unwrap_or(0.0),
            quantity: uk.quantity.unwrap_or(0.0),
        }
    },
    apply = |row: &mut TargetOptionPositionsFullKeys, uk: &TargetOptionPositionsUpdateKeys| {
        if let Some(avg_price) = uk.avg_price {
            row.avg_price = avg_price;
        }
        if let Some(quantity) = uk.quantity {
            row.quantity = quantity;
        }
    },
);
