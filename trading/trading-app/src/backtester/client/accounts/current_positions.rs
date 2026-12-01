//! `trading.current_stock_positions` and `trading.current_option_positions`
//! answered from every [`Accounts`] entry.
//!
//! [`Accounts`]: super::Accounts

use std::collections::HashMap;

use chrono::{DateTime, Utc};

use crate::database::models::{
    AssetType, CurrentOptionPositionsFullKeys, CurrentOptionPositionsPrimaryKeys,
    CurrentOptionPositionsUpdateKeys, CurrentStockPositionsFullKeys,
    CurrentStockPositionsPrimaryKeys, CurrentStockPositionsUpdateKeys, OptionType,
};
use crate::database::models_crud::current_positions::current_positions::{
    CurrentPositionsFullKeys, CurrentPositionsOps, CurrentPositionsPrimaryKeys,
    CurrentPositionsUpdateKeys,
};

use super::{Accounts, OptionKey, PositionKey, implement_mem_crud};

/// Borrowed handle to every account's current-position rows.
///
/// `None` reads both tables; `Some(asset)` mirrors the CRUD enum's table choice.
pub struct MemCurrentPositions(pub(crate) Accounts, pub(crate) Option<AssetType>);

impl MemCurrentPositions {
    fn includes(&self, stock: bool) -> bool {
        match &self.1 {
            None => true,
            Some(AssetType::Option) => !stock,
            Some(_) => stock,
        }
    }
}

/// Borrowed handle to every account's stock current-position rows.
pub struct MemStockCurrentPositions(pub(crate) Accounts);

/// Borrowed handle to every account's option current-position rows.
pub struct MemOptionCurrentPositions(pub(crate) Accounts);

#[async_trait::async_trait]
impl CurrentPositionsOps for MemCurrentPositions {
    /// Every position of `strategy`, sorted by key.
    async fn get_pos_by_strat(
        &mut self,
        strategy: &str,
    ) -> Result<Vec<CurrentPositionsFullKeys>, String> {
        let account = self.0.read(strategy)?;
        let mut out: Vec<CurrentPositionsFullKeys> = Vec::new();
        if self.includes(true) {
            out.extend(
                account
                    .current_positions
                    .read()
                    .expect("account positions poisoned")
                    .values()
                    .map(|row| CurrentPositionsFullKeys::Stock(row.clone())),
            );
        }
        if self.includes(false) {
            out.extend(
                account
                    .option_positions
                    .read()
                    .expect("account option positions poisoned")
                    .values()
                    .map(|row| CurrentPositionsFullKeys::Options(row.clone())),
            );
        }
        out.sort_by_key(position_sort_key);
        Ok(out)
    }

    /// The position row for one instrument.
    async fn get_pos_by_pk(
        &mut self,
        pk: CurrentPositionsPrimaryKeys,
    ) -> Result<Option<CurrentPositionsFullKeys>, String> {
        match pk {
            CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
                stock,
                primary_exchange,
                currency,
                strategy,
            }) => {
                let account = self.0.read(&strategy)?;
                let row = account
                    .current_positions
                    .read()
                    .expect("account positions poisoned")
                    .get(&(stock, primary_exchange, currency))
                    .cloned();
                Ok(row.map(CurrentPositionsFullKeys::Stock))
            }
            CurrentPositionsPrimaryKeys::Options(CurrentOptionPositionsPrimaryKeys {
                stock,
                primary_exchange,
                currency,
                strategy,
                expiry,
                strike,
                multiplier,
                option_type,
            }) => {
                let account = self.0.read(&strategy)?;
                let key = option_key(
                    stock,
                    primary_exchange,
                    currency,
                    expiry,
                    strike,
                    multiplier,
                    option_type,
                );
                let row = account
                    .option_positions
                    .read()
                    .expect("account option positions poisoned")
                    .get(&key)
                    .cloned();
                Ok(row.map(CurrentPositionsFullKeys::Options))
            }
        }
    }

    /// Every instrument across every strategy, summed and weighted by quantity.
    async fn get_all_pos_grouped(&mut self) -> Result<Vec<CurrentPositionsFullKeys>, String> {
        grouped(&self.0, false, &self.1)
    }

    /// Every instrument per strategy, summed and weighted by quantity.
    async fn get_all_pos_grouped_by_strat(
        &mut self,
    ) -> Result<Vec<CurrentPositionsFullKeys>, String> {
        grouped(&self.0, true, &self.1)
    }

    /// Adds `uk.quantity` to the row, applying the SQL average-price rules.
    async fn update_positions_additive(
        &mut self,
        pk: CurrentPositionsPrimaryKeys,
        uk: CurrentPositionsUpdateKeys,
    ) -> Result<(), String> {
        match (pk, uk) {
            (
                CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
                    stock,
                    primary_exchange,
                    currency,
                    strategy,
                }),
                CurrentPositionsUpdateKeys::Stock(CurrentStockPositionsUpdateKeys {
                    quantity: Some(quantity),
                    avg_price,
                    last_updated,
                }),
            ) => {
                let price = avg_price.unwrap_or(0.0);
                let key = (stock.clone(), primary_exchange.clone(), currency.clone());
                let account = self.0.read(&strategy)?;
                let mut rows = account
                    .current_positions
                    .write()
                    .expect("account positions poisoned");
                let (quantity, avg_price) = match rows.get(&key) {
                    None => (quantity, price),
                    Some(current) => additive(current.quantity, current.avg_price, quantity, price),
                };
                rows.insert(
                    key,
                    CurrentStockPositionsFullKeys {
                        stock,
                        primary_exchange,
                        currency,
                        strategy,
                        quantity,
                        avg_price,
                        last_updated: last_updated.unwrap_or_else(Utc::now),
                    },
                );
                Ok(())
            }
            (
                CurrentPositionsPrimaryKeys::Options(CurrentOptionPositionsPrimaryKeys {
                    stock,
                    primary_exchange,
                    currency,
                    strategy,
                    expiry,
                    strike,
                    multiplier,
                    option_type,
                }),
                CurrentPositionsUpdateKeys::Options(CurrentOptionPositionsUpdateKeys {
                    quantity: Some(quantity),
                    avg_price,
                    last_updated,
                    ..
                }),
            ) => {
                let price = avg_price.unwrap_or(0.0);
                let key = option_key(
                    stock.clone(),
                    primary_exchange.clone(),
                    currency.clone(),
                    expiry.clone(),
                    strike,
                    multiplier.clone(),
                    option_type.clone(),
                );
                let account = self.0.read(&strategy)?;
                let mut rows = account
                    .option_positions
                    .write()
                    .expect("account option positions poisoned");
                let (quantity, avg_price) = match rows.get(&key) {
                    None => (quantity, price),
                    Some(current) => additive(current.quantity, current.avg_price, quantity, price),
                };
                rows.insert(
                    key,
                    CurrentOptionPositionsFullKeys {
                        stock,
                        primary_exchange,
                        currency,
                        strategy,
                        expiry,
                        strike,
                        multiplier,
                        option_type,
                        quantity,
                        avg_price,
                        last_updated: last_updated.unwrap_or_else(Utc::now),
                    },
                );
                Ok(())
            }
            _ => Err("update_positions_additive: in-memory rows require a quantity".to_string()),
        }
    }
}

/// Net quantity and average price after adding `quantity` at `price`.
fn additive(current: f64, current_avg: f64, quantity: f64, price: f64) -> (f64, f64) {
    let net = current + quantity;
    let average = if net == 0.0 {
        0.0
    } else if current.signum() != quantity.signum() {
        if quantity.abs() > current.abs() {
            price
        } else {
            current_avg
        }
    } else {
        (current * current_avg + quantity * price) / net
    };
    (net, average)
}

/// Groups every account's stock rows by instrument, or by `(strategy, instrument)`,
/// followed by the option rows grouped the same way.
fn grouped(
    accounts: &Accounts,
    by_strategy: bool,
    asset: &Option<AssetType>,
) -> Result<Vec<CurrentPositionsFullKeys>, String> {
    let skip_stock = matches!(asset, Some(AssetType::Option));
    let skip_options = matches!(asset, Some(AssetType::Stock));
    struct Group {
        strategy: String,
        quantity: f64,
        notional: f64,
        last_updated: DateTime<Utc>,
    }

    let mut stock_groups: HashMap<(String, String, String, String), Group> = HashMap::new();
    for (_, account) in accounts.snapshot().iter().filter(|_| !skip_stock) {
        let rows = account
            .current_positions
            .read()
            .expect("account positions poisoned");
        for row in rows.values() {
            let entry = stock_groups
                .entry((
                    if by_strategy {
                        row.strategy.clone()
                    } else {
                        String::new()
                    },
                    row.stock.clone(),
                    row.primary_exchange.clone(),
                    row.currency.clone(),
                ))
                .or_insert_with(|| Group {
                    strategy: if by_strategy {
                        row.strategy.clone()
                    } else {
                        String::new()
                    },
                    quantity: 0.0,
                    notional: 0.0,
                    last_updated: row.last_updated,
                });
            entry.quantity += row.quantity;
            entry.notional += row.quantity * row.avg_price;
        }
    }

    let mut out: Vec<(
        String,
        String,
        String,
        String,
        CurrentStockPositionsFullKeys,
    )> = stock_groups
        .into_iter()
        .map(|((strategy, stock, primary_exchange, currency), group)| {
            let row = CurrentStockPositionsFullKeys {
                stock,
                primary_exchange,
                currency,
                strategy: group.strategy,
                quantity: group.quantity,
                avg_price: if group.quantity == 0.0 {
                    0.0
                } else {
                    group.notional / group.quantity
                },
                last_updated: group.last_updated,
            };
            (
                strategy,
                row.stock.clone(),
                row.primary_exchange.clone(),
                row.currency.clone(),
                row,
            )
        })
        .collect();
    let mut rows: Vec<CurrentPositionsFullKeys> = out
        .into_iter()
        .map(|(_, _, _, _, row)| CurrentPositionsFullKeys::Stock(row))
        .collect();

    let mut option_groups: HashMap<(String, OptionKey), Group> = HashMap::new();
    for (_, account) in accounts.snapshot().iter().filter(|_| !skip_options) {
        let rows = account
            .option_positions
            .read()
            .expect("account option positions poisoned");
        for (key, row) in rows.iter() {
            let entry = option_groups
                .entry((
                    if by_strategy {
                        row.strategy.clone()
                    } else {
                        String::new()
                    },
                    key.clone(),
                ))
                .or_insert_with(|| Group {
                    strategy: if by_strategy {
                        row.strategy.clone()
                    } else {
                        String::new()
                    },
                    quantity: 0.0,
                    notional: 0.0,
                    last_updated: row.last_updated,
                });
            entry.quantity += row.quantity;
            entry.notional += row.quantity * row.avg_price;
        }
    }

    let mut options: Vec<(
        String,
        (String, String, String, String, u64, String, u8),
        CurrentOptionPositionsFullKeys,
    )> = option_groups
        .into_iter()
        .map(|((strategy, key), group)| {
            let row = CurrentOptionPositionsFullKeys {
                stock: key.0.clone(),
                primary_exchange: key.1.clone(),
                currency: key.2.clone(),
                strategy: group.strategy,
                expiry: key.3.clone(),
                strike: f64::from_bits(key.4),
                multiplier: key.5.clone(),
                option_type: key.6.clone(),
                quantity: group.quantity,
                avg_price: if group.quantity == 0.0 {
                    0.0
                } else {
                    group.notional / group.quantity
                },
                last_updated: group.last_updated,
            };
            (strategy, option_sort_key(&key), row)
        })
        .collect();
    rows.extend(
        options
            .into_iter()
            .map(|(_, _, row)| CurrentPositionsFullKeys::Options(row)),
    );
    rows.sort_by_key(grouped_sort_key);
    Ok(rows)
}

/// Builds the stored key for one option row.
fn option_key(
    stock: String,
    primary_exchange: String,
    currency: String,
    expiry: String,
    strike: f64,
    multiplier: String,
    option_type: OptionType,
) -> OptionKey {
    (
        stock,
        primary_exchange,
        currency,
        expiry,
        strike.to_bits(),
        multiplier,
        option_type,
    )
}

/// Sort key spanning stock and option rows of one strategy.
fn position_sort_key(
    row: &CurrentPositionsFullKeys,
) -> (String, String, String, u8, String, u64, String, u8) {
    let (stock, primary_exchange, currency, class, expiry, strike, multiplier, option_type) =
        match row {
            CurrentPositionsFullKeys::Stock(row) => (
                &row.stock,
                &row.primary_exchange,
                &row.currency,
                0,
                &String::new(),
                0,
                &String::new(),
                0,
            ),
            CurrentPositionsFullKeys::Options(row) => (
                &row.stock,
                &row.primary_exchange,
                &row.currency,
                1,
                &row.expiry,
                row.strike.to_bits(),
                &row.multiplier,
                option_type_rank(&row.option_type),
            ),
        };
    (
        stock.clone(),
        primary_exchange.clone(),
        currency.clone(),
        class,
        expiry.clone(),
        strike,
        multiplier.clone(),
        option_type,
    )
}

/// Sort key for grouped rows: strategy first, then [`position_sort_key`].
fn grouped_sort_key(
    row: &CurrentPositionsFullKeys,
) -> (String, String, String, String, u8, String, u64, String, u8) {
    let strategy = match row {
        CurrentPositionsFullKeys::Stock(row) => row.strategy.clone(),
        CurrentPositionsFullKeys::Options(row) => row.strategy.clone(),
    };
    let (stock, primary_exchange, currency, class, expiry, strike, multiplier, option_type) =
        position_sort_key(row);
    (
        strategy,
        stock,
        primary_exchange,
        currency,
        class,
        expiry,
        strike,
        multiplier,
        option_type,
    )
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
        option_type_rank(&key.6),
    )
}

/// `Call` sorts before `Put`.
fn option_type_rank(option_type: &OptionType) -> u8 {
    match option_type {
        OptionType::Call => 0,
        OptionType::Put => 1,
    }
}

implement_mem_crud!(
    map,
    MemStockCurrentPositions,
    current_positions,
    CurrentStockPositionsFullKeys,
    CurrentStockPositionsPrimaryKeys,
    CurrentStockPositionsUpdateKeys,
    PositionKey,
    row_key = |row: &CurrentStockPositionsFullKeys| (
        row.stock.clone(),
        row.primary_exchange.clone(),
        row.currency.clone()
    ),
    pk_key = |pk: &CurrentStockPositionsPrimaryKeys| (
        pk.stock.clone(),
        pk.primary_exchange.clone(),
        pk.currency.clone()
    ),
    pk_strategy = |pk: &CurrentStockPositionsPrimaryKeys| Some(pk.strategy.clone()),
    make = |pk: &CurrentStockPositionsPrimaryKeys, uk: &CurrentStockPositionsUpdateKeys| {
        CurrentStockPositionsFullKeys {
            stock: pk.stock.clone(),
            primary_exchange: pk.primary_exchange.clone(),
            currency: pk.currency.clone(),
            strategy: pk.strategy.clone(),
            quantity: uk.quantity.unwrap_or(0.0),
            avg_price: uk.avg_price.unwrap_or(0.0),
            last_updated: uk.last_updated.unwrap_or_else(chrono::Utc::now),
        }
    },
    apply = |row: &mut CurrentStockPositionsFullKeys, uk: &CurrentStockPositionsUpdateKeys| {
        if let Some(quantity) = uk.quantity {
            row.quantity = quantity;
        }
        if let Some(avg_price) = uk.avg_price {
            row.avg_price = avg_price;
        }
        if let Some(last_updated) = uk.last_updated {
            row.last_updated = last_updated;
        }
    },
);

implement_mem_crud!(
    map,
    MemOptionCurrentPositions,
    option_positions,
    CurrentOptionPositionsFullKeys,
    CurrentOptionPositionsPrimaryKeys,
    CurrentOptionPositionsUpdateKeys,
    OptionKey,
    row_key = |row: &CurrentOptionPositionsFullKeys| option_key(
        row.stock.clone(),
        row.primary_exchange.clone(),
        row.currency.clone(),
        row.expiry.clone(),
        row.strike,
        row.multiplier.clone(),
        row.option_type.clone()
    ),
    pk_key = |pk: &CurrentOptionPositionsPrimaryKeys| option_key(
        pk.stock.clone(),
        pk.primary_exchange.clone(),
        pk.currency.clone(),
        pk.expiry.clone(),
        pk.strike,
        pk.multiplier.clone(),
        pk.option_type.clone()
    ),
    pk_strategy = |pk: &CurrentOptionPositionsPrimaryKeys| Some(pk.strategy.clone()),
    make = |pk: &CurrentOptionPositionsPrimaryKeys, uk: &CurrentOptionPositionsUpdateKeys| {
        CurrentOptionPositionsFullKeys {
            stock: pk.stock.clone(),
            primary_exchange: pk.primary_exchange.clone(),
            currency: pk.currency.clone(),
            strategy: pk.strategy.clone(),
            expiry: pk.expiry.clone(),
            strike: pk.strike,
            multiplier: pk.multiplier.clone(),
            option_type: pk.option_type.clone(),
            quantity: uk.quantity.unwrap_or(0.0),
            avg_price: uk.avg_price.unwrap_or(0.0),
            last_updated: uk.last_updated.unwrap_or_else(chrono::Utc::now),
        }
    },
    apply = |row: &mut CurrentOptionPositionsFullKeys, uk: &CurrentOptionPositionsUpdateKeys| {
        if let Some(quantity) = uk.quantity {
            row.quantity = quantity;
        }
        if let Some(avg_price) = uk.avg_price {
            row.avg_price = avg_price;
        }
        if let Some(last_updated) = uk.last_updated {
            row.last_updated = last_updated;
        }
    },
);
