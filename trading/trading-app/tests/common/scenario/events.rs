//! Execution and commission event decoding.
//!
//! Event rows carry the scripted fill (`id`, `order_id`, `perm_id`, `shares`,
//! `price`, `cumulative`, `reference`, `side`, optional `symbol`/`option`) or
//! the commission report (`execution_id`, `fees`). Defaults mirror the ibapi
//! `Default` values the old per-runner builders used: stock `AAPL`, execution
//! time `20261125 10:00:00 US/Eastern`, side empty (the syncer case files
//! always spell the side out).

use ibapi::contracts::Contract;
use ibapi::orders::{CommissionAndFeesReport, Execution, ExecutionData};
use serde_json::Value;

use super::traits::{FromJson, JsonError, integer, number, opt_integer, opt_string, string};

pub const EXECUTION_TIME: &str = "20261125 10:00:00 US/Eastern";

impl FromJson for ExecutionData {
    fn from_json(value: &Value) -> Result<Self, JsonError> {
        let shares = number(value, "shares")?;
        let price = number(value, "price")?;
        let cumulative_quantity = value
            .get("cumulative")
            .and_then(Value::as_f64)
            .unwrap_or(shares);
        let contract = if value.get("symbol").is_some() {
            Contract::from_json(value)?
        } else {
            Contract::stock("AAPL").build()
        };

        Ok(ExecutionData {
            request_id: 1,
            contract,
            execution: Execution {
                order_id: integer(value, "order_id")? as i32,
                perm_id: opt_integer(value, "perm_id").unwrap_or(0) as i64,
                execution_id: string(value, "id")?,
                time: opt_string(value, "time").unwrap_or_else(|| EXECUTION_TIME.to_string()),
                shares,
                price,
                cumulative_quantity,
                average_price: price,
                order_ref: opt_string(value, "reference").unwrap_or_default(),
                side: match opt_string(value, "side").as_deref() {
                    Some("BOT") => ibapi::orders::ExecutionSide::Bought,
                    Some("SLD") => ibapi::orders::ExecutionSide::Sold,
                    // Legacy fixtures omit `side`; the wire always carries it.
                    // They were written for a sell, so an omitted side is Sold.
                    None | Some("") => ibapi::orders::ExecutionSide::Sold,
                    Some(other) => {
                        panic!("Invalid JSON for ExecutionSide: not 'BOT' or 'SLD': {other}")
                    }
                },
                ..Default::default()
            },
        })
    }
}

impl FromJson for CommissionAndFeesReport {
    fn from_json(value: &Value) -> Result<Self, JsonError> {
        // The 6.x report calls it `commission_and_fees`; older fixtures (and
        // the wire's own wording) say `fees`.
        let amount = value
            .get("commission_and_fees")
            .or_else(|| value.get("fees"))
            .ok_or_else(|| JsonError::missing("commission_and_fees"))?;
        Ok(CommissionAndFeesReport {
            execution_id: string(value, "execution_id")?,
            commission_and_fees: amount
                .as_f64()
                .ok_or_else(|| JsonError::expected("commission_and_fees", "number"))?,
            ..Default::default()
        })
    }
}
