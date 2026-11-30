//! The write half of applying a fill.
//!
//! One transaction row plus the two position rows the fill moves: the
//! instrument it bought or sold and the currency leg it paid or received.
//! Both lanes call this — the live handler with the broker's
//! [`ExecutionData`], the replay client with the one it synthesises.

use chrono::{DateTime, Utc};
use ibapi::orders::ExecutionData;
use rust_decimal::Decimal;

use crate::database::tables::DbTables;
use crate::database::models::AssetType;
use crate::database::models_crud::current_positions::current_positions::{
    CurrentPositionsOps, CurrentPositionsPrimaryKeys, CurrentPositionsUpdateKeys,
};
use crate::database::crud::CRUDTrait;
use crate::database::models_crud::transactions::transactions::TransactionsFullKeys;

/// Apply `execution` to `db` for `strategy`.
///
/// Writes the transaction row (with `fees`), the instrument position and the
/// currency position. `remap_fx` turns an `FX:<base>/<quote>` instrument row
/// into the `CASH:<base>` row the live handler uses for conversions; the
/// replay client passes `false` because it settles conversions separately.
pub async fn apply_execution<D: DbTables + Send>(
    db: &mut D,
    strategy: &str,
    execution: &ExecutionData,
    execution_time: DateTime<Utc>,
    fees: Decimal,
    remap_fx: bool,
) -> Result<(), String> {
    let asset_type = AssetType::from_str(&execution.contract.security_type);
    let transaction =
        TransactionsFullKeys::from_execution_at(strategy, execution, execution_time)
            .with_fees(fees);
    db.transactions(&asset_type).create(&transaction).await?;

    let position_pk =
        CurrentPositionsPrimaryKeys::from_strat_and_contract(strategy, &execution.contract);
    let position_pk = if remap_fx {
        cash_key(position_pk)
    } else {
        position_pk
    };
    let position_uk = CurrentPositionsUpdateKeys::from_execution(execution);
    db.current_positions(&asset_type)
        .update_positions_additive(position_pk, position_uk)
        .await?;

    let currency_pk = CurrentPositionsPrimaryKeys::from_strat_and_contract_currency(
        strategy,
        &execution.contract,
    );
    let currency_uk = CurrentPositionsUpdateKeys::from_execution_currency(execution);
    db.current_positions(&asset_type)
        .update_positions_additive(currency_pk, currency_uk)
        .await?;
    Ok(())
}

/// `FX:SGD/USD` → `CASH:SGD`; any other key is returned unchanged.
fn cash_key(pk: CurrentPositionsPrimaryKeys) -> CurrentPositionsPrimaryKeys {
    let CurrentPositionsPrimaryKeys::Stock(mut keys) = pk else {
        return pk;
    };
    if let Some(currencies) = keys.stock.strip_prefix("FX:") {
        let base = currencies.split(':').next().unwrap_or(currencies);
        keys.stock = format!("CASH:{base}");
    }
    CurrentPositionsPrimaryKeys::Stock(keys)
}
