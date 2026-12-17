//! Contract vocabulary and row ⇄ IBKR contract conversions.
//!
//! Local symbols encode the instrument in the `stock` column:
//! `FUT:<sym>`, `FX:<base>/<quote>`, `CFD:<sym>`, `CASH:<ccy>`; a bare symbol
//! is a stock (or the underlying of an option, whose identity lives in the
//! separate option columns).
//!
//! [`HashContract`](crate::contract::HashContract) is the map key used
//! across the crate. Its equality and hash deliberately ignore most of
//! `Contract`: they compare trimmed `primary_exchange`, `symbol`, `currency`,
//! `security_type` and — only for options — right, expiry/month, strike
//! (ordered float) and multiplier. Two contracts built from different sources
//! therefore match when they denote the same instrument, and the key hits a
//! map without a fallback scan.

use ibapi::{
    contracts::{Currency, Exchange, ExpirationDate},
    prelude::{Contract, ContractMonth, SecurityType, Symbol},
};
use std::{borrow::Cow, collections::HashMap, hash::Hash, str::FromStr, sync::OnceLock};

use crate::database::{
    models::{
        AssetType, CurrentOptionPositionsFullKeys, CurrentStockPositionsFullKeys,
        OpenOptionOrdersFullKeys, OpenStockOrdersFullKeys,
    },
    models_crud::{
        current_positions::current_positions::CurrentPositionsFullKeys,
        open_orders::open_orders::OpenOrdersFullKeys,
        target_positions::{
            target_option_positions::TargetOptionPositionsQtyDiff,
            target_positions::TargetPositionsQtyDiff,
            target_stock_positions::TargetStockPositionsQtyDiff,
        },
    },
};

// #[derive(Debug, Clone)]
// pub struct HashContract {
//     pub contract: Contract,
// }

/// Fallback used when `BASE_CURRENCY` is not set (preserves the SGD default).
pub const DEFAULT_BASE_CURRENCY: &str = "SGD";

static BASE_CURRENCY: OnceLock<String> = OnceLock::new();

fn parse_base_currency(raw: &str) -> Result<String, String> {
    let code = raw.trim().to_ascii_uppercase();
    if code.len() != 3 || !code.bytes().all(|b| b.is_ascii_alphabetic()) {
        return Err(format!(
            "BASE_CURRENCY={raw:?} is not a 3-letter ISO currency code"
        ));
    }
    Ok(code)
}

/// Reads and validates the `BASE_CURRENCY` environment variable.
///
/// Call once at startup. Unset defaults to [`DEFAULT_BASE_CURRENCY`]; a value
/// shorter or longer than three ASCII letters, or a conflicting second
/// initialisation with a different code, is an error. Repeating the same code
/// is idempotent.
///
/// # Errors
/// Returns a message when the variable is not a three-letter alphabetic currency
/// code, or was already initialised to a different currency.
pub fn init_base_currency() -> Result<(), String> {
    let raw = std::env::var("BASE_CURRENCY").unwrap_or_else(|_| DEFAULT_BASE_CURRENCY.to_string());
    let code = parse_base_currency(&raw)?;
    match BASE_CURRENCY.get() {
        Some(existing) if *existing != code => Err(format!(
            "BASE_CURRENCY already initialised as {existing}"
        )),
        _ => {
            let _ = BASE_CURRENCY.set(code);
            Ok(())
        }
    }
}

/// The account base currency everything is valued and funded in.
///
/// Falls back to [`DEFAULT_BASE_CURRENCY`] when [`init_base_currency`] was not
/// called (tests, library consumers), so behaviour matches the old SGD constant.
pub fn base_currency() -> &'static str {
    BASE_CURRENCY
        .get_or_init(|| DEFAULT_BASE_CURRENCY.to_string())
        .as_str()
}

/// Fixed SGD-per-unit FX rates, ~2026-08-26; reversed pairs are inverted on lookup.
const FIXED_SGD_RATES: &[(&str, f64)] = &[
    ("USD", 1.2713),
    ("EUR", 1.4819),
    ("GBP", 1.7287),
    ("JPY", 0.007983),
    ("CNY", 0.1891),
    ("HKD", 0.1622),
    ("AUD", 0.9132),
    ("NZD", 0.7564),
    ("CAD", 0.9163),
    ("CHF", 1.5794),
    ("SEK", 0.1335),
    ("NOK", 0.1360),
    ("DKK", 0.1982),
    ("PLN", 0.3437),
    ("CZK", 0.06142),
    ("HUF", 0.004092),
    ("RON", 0.2819),
    ("BGN", 0.7577),
    ("RUB", 0.01506),
    ("TRY", 0.02641),
    ("ILS", 0.4267),
    ("AED", 0.3462),
    ("SAR", 0.3383),
    ("QAR", 0.3488),
    ("KWD", 4.1182),
    ("BHD", 3.3724),
    ("OMR", 3.3066),
    ("JOD", 1.7932),
    ("EGP", 0.02532),
    ("ZAR", 0.07975),
    ("NGN", 0.0009374),
    ("KES", 0.009823),
    ("GHS", 0.1136),
    ("MAD", 0.1375),
    ("DZD", 0.009554),
    ("TND", 0.4386),
    ("INR", 0.01332),
    ("IDR", 0.00007154),
    ("MYR", 0.3158),
    ("THB", 0.03877),
    ("PHP", 0.02063),
    ("VND", 0.00004870),
    ("KRW", 0.0009185),
    ("TWD", 0.03995),
    ("PKR", 0.004579),
    ("BDT", 0.01035),
    ("LKR", 0.003870),
    ("NPR", 0.008333),
    ("KHR", 0.0003143),
    ("MMK", 0.0006055),
    ("BND", 1.0011),
    ("MOP", 0.1575),
    ("SGD", 1.0),
    ("MXN", 0.07502),
    ("BRL", 0.2469),
    ("ARS", 0.0008396),
    ("CLP", 0.001382),
    ("COP", 0.0004109),
    ("PEN", 0.3793),
    ("UYU", 0.03163),
];

/// Fixed SGD-per-unit rate for `ccy` from the built-in table.
pub fn fixed_sgd_rate(ccy: &str) -> Option<f64> {
    FIXED_SGD_RATES
        .iter()
        .find(|(code, _)| *code == ccy)
        .map(|(_, rate)| *rate)
}

/// Fixed-table value of one unit of `ccy` in [`base_currency()`].
pub fn default_fx_rate(ccy: &str) -> Option<f64> {
    let base_sgd = fixed_sgd_rate(base_currency())?;
    Some(fixed_sgd_rate(ccy)? / base_sgd)
}

/// The fixed built-in FX table rebased to [`base_currency()`].
///
/// Keys are `(currency, base_currency())`; values are units of the base
/// currency per unit of `currency`. Self-pair entries are `1.0`.
pub fn default_fx_map() -> HashMap<(String, String), f64> {
    let base = base_currency();
    let mut map = HashMap::new();
    map.insert((base.to_string(), base.to_string()), 1.0);
    let Some(base_sgd) = fixed_sgd_rate(base) else {
        return map;
    };
    for (ccy, sgd) in FIXED_SGD_RATES {
        map.insert(((*ccy).to_string(), base.to_string()), *sgd / base_sgd);
    }
    map
}

/// Borrowed-or-owned contract used as a `HashMap` key.
///
/// Hash/equality use the instrument identity described in the module docs, so
/// keys built from DB rows match keys built from IBKR contracts.
#[derive(Debug, Clone)]
pub struct HashContract<'a> {
    /// The contract, borrowed when possible to avoid a clone on lookups.
    pub contract: Cow<'a, Contract>,
}

impl<'a> HashContract<'a> {
    /// Own an already-built contract.
    pub fn new(contract: Contract) -> Self {
        Self {
            contract: Cow::Owned(contract),
        }
    }

    /// Borrow a contract for a short-lived key (no clone).
    pub fn borrowed(contract: &'a Contract) -> Self {
        Self {
            contract: Cow::Borrowed(contract),
        }
    }

    /// Detach from the borrowed lifetime, cloning only if needed.
    pub fn into_owned(self) -> HashContract<'static> {
        HashContract {
            contract: Cow::Owned(self.contract.into_owned()),
        }
    }

    /// Clone the underlying contract into a `'static` key.
    pub fn static_clone(&self) -> HashContract<'static> {
        HashContract {
            contract: Cow::Owned(Contract::clone(&self.contract)),
        }
    }
}

/// The fields a [`HashContract`](crate::contract)/`HashContractRef` is hashed + eq'd on
/// (primary_exchange trimmed, symbol, currency, security_type + option
/// fields) — NOT the full `Contract`. Two contracts with the same
/// (pe, symbol, currency, security_type) [+ option fields] are equal even
/// if other `Contract` fields (exchange, trading_class, etc.) differ. This
/// makes the HashMap key match a caller's contract (e.g. constructed from a
/// `PositionKey`) to the published contract — so the `publish_close` cache
/// hits O(1) instead of falling through to a search.
fn contracts_eq(a: &Contract, b: &Contract) -> bool {
    let option_fields_match = if a
        .security_type
        .as_ref()
        .is_some_and(|v| v == &SecurityType::Option)
    {
        a.right == b.right
            && a.last_trade_date_or_contract_month == b.last_trade_date_or_contract_month
            // `OrderedFloat` canonicalises NaN and signed zero, matching the hash
            // above; plain `f64` equality would make a NaN-strike key unfindable
            // and leave `Eq` unsound.
            && a.strike.map(ordered_float::OrderedFloat) == b.strike.map(ordered_float::OrderedFloat)
            && a.multiplier.map(ordered_float::OrderedFloat)
                == b.multiplier.map(ordered_float::OrderedFloat)
    } else {
        true
    };
    a.primary_exchange.as_str().trim() == b.primary_exchange.as_str().trim()
        && a.symbol == b.symbol
        && a.currency == b.currency
        && a.security_type == b.security_type
        && option_fields_match
}

fn hash_contract<H: std::hash::Hasher>(contract: &Contract, state: &mut H) {
    contract.primary_exchange.as_str().trim().hash(state);
    contract.symbol.as_str().hash(state);
    contract.currency.as_str().hash(state);
    contract
        .security_type
        .as_ref()
        .map_or("null", |v| v.as_str())
        .hash(state);
    if contract
        .security_type
        .as_ref()
        .is_some_and(|v| v == &SecurityType::Option)
    {
        contract.right.hash(state);
        contract.last_trade_date_or_contract_month.hash(state);
        if let Some(strike) = contract.strike {
            ordered_float::OrderedFloat(strike).hash(state);
        }
        if let Some(mult) = contract.multiplier {
            ordered_float::OrderedFloat(mult).hash(state);
        }
    }
}

impl<'a> PartialEq for HashContract<'a> {
    fn eq(&self, other: &Self) -> bool {
        contracts_eq(&self.contract, &other.contract)
    }
}

impl<'a> Eq for HashContract<'a> {}

impl<'a> Hash for HashContract<'a> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        hash_contract(&self.contract, state)
    }
}

// /// A borrowed [`HashContract`] — wraps a `&Contract` (no clone). Hash + Eq on
// /// the SAME fields as `HashContract`. Use to look up a `HashMap<HashContract, _>`
// /// without cloning the `Contract` into a `HashContract`: build a
// /// `HashContractRef` from the `&Contract` + scan the map (the std `Borrow`
// /// path doesn't work because `Contract` isn't `Hash+Eq` + the borrowed form
// /// has a lifetime). Cross-`PartialEq` with `HashContract` so
// /// `slot_map.iter().find(|(hc, _)| ref_key == *hc)` works.
// #[derive(Debug, Clone, Copy)]
// pub struct HashContractRef<'a> {
//     pub contract: &'a Contract,
// }
//
// impl<'a> HashContractRef<'a> {
//     pub fn new(contract: &'a Contract) -> Self {
//         Self { contract }
//     }
// }
//
// impl<'a> PartialEq for HashContractRef<'a> {
//     fn eq(&self, other: &Self) -> bool {
//         contracts_eq(self.contract, other.contract)
//     }
// }
//
// impl<'a> Eq for HashContractRef<'a> {}
//
// impl<'a> Hash for HashContractRef<'a> {
//     fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
//         hash_contract(self.contract, state)
//     }
// }
//
// /// `HashContractRef == HashContract` (cross-comparison — same fields).
// impl<'a> PartialEq<HashContract<'a>> for HashContractRef<'a> {
//     fn eq(&self, other: &HashContract) -> bool {
//         contracts_eq(self.contract, &other.contract)
//     }
// }
//
// /// `HashContract == HashContractRef` (cross-comparison — same fields).
// impl<'a> PartialEq<HashContractRef<'a>> for HashContract<'a> {
//     fn eq(&self, other: &HashContractRef<'a>) -> bool {
//         contracts_eq(&self.contract, other.contract)
//     }
// }

/// The local-symbol form of a contract's instrument identity.
///
/// Mirrors the prefixes accepted by [`build_contract_from_stock`]; options and
/// unknown security types return the bare symbol (the option identity is stored
/// separately). A `CASH` security type is not expected here and is logged.
pub fn get_local_symbol(contract: &Contract) -> String {
    match AssetType::from_str(&contract.security_type) {
        AssetType::Stock => contract.symbol.as_str().to_string(),
        AssetType::Future => {
            format!("FUT:{}", contract.symbol.as_str())
        }
        AssetType::ForexPair => format!(
            "FX:{}/{}",
            contract.symbol.as_str(),
            contract.currency.as_str()
        ),
        AssetType::CFD => format!("CFD:{}", contract.symbol.as_str()),
        AssetType::Option | AssetType::Unknown => contract.symbol.as_str().to_string(),
        AssetType::CASH => {
            tracing::error!("Should not be getting a local symbol from AssetType cash");
            format!("CASH:{}", contract.symbol.to_string())
        }
    }
}

/// A DB row or strategy diff that a contract can be built from.
pub enum LocalContractTypes {
    /// A target-vs-current diff row.
    TargetPosQtyDiff(TargetPositionsQtyDiff),
    /// A current-position row.
    CurrentPosFk(CurrentPositionsFullKeys),
    /// An open-order row.
    OpenOrders(OpenOrdersFullKeys),
}

/// Build the IBKR contract for a local symbol plus its row columns.
///
/// Prefix dispatch: `CFD:` → CFD on SMART; `FX:<a>/<b>` → IDEALPRO pair;
/// `FUT:` → next-quarter future on SMART in the row currency; `CASH:<ccy>` →
/// the `<ccy>/<base>` IDEALPRO pair (cash rows are always valued in the
/// account base currency); anything else → stock on SMART with the row
/// exchange/currency.
pub fn build_contract_from_stock(
    stock: &String,
    primary_exchange: &String,
    currency: &String,
) -> Contract {
    let prior = stock.split(":").next();
    if prior == Some("CFD") {
        let symbol = stock.strip_prefix("CFD:").unwrap();
        Contract {
            symbol: symbol.into(),
            security_type: Some(SecurityType::CFD),
            exchange: "SMART".into(),
            currency: currency.into(),
            ..Default::default()
        }
    } else if prior == Some("FX") {
        let mut currencies = stock.strip_prefix("FX:").unwrap().split("/");
        // Contract::forex(currencies.next().unwrap(), currencies.next().unwrap()).build()
        Contract {
            symbol: Symbol::new(currencies.next().unwrap()),
            security_type: Some(ibapi::prelude::SecurityType::ForexPair),
            exchange: "IDEALPRO".into(),
            currency: ibapi::prelude::Currency(currencies.next().unwrap().to_string()),
            ..Default::default()
        }
    } else if prior == Some("FUT") {
        Contract::futures(stock.strip_prefix("FUT:").unwrap())
            .in_currency(currency)
            .on_exchange("SMART")
            .expires_in(ContractMonth::next_quarter())
            .build()
    } else if prior == Some("CASH") {
        Contract {
            symbol: Symbol::new(stock.strip_prefix("CASH:").unwrap()),
            security_type: Some(ibapi::prelude::SecurityType::ForexPair),
            exchange: "IDEALPRO".into(),
            currency: base_currency().into(),
            ..Default::default()
        }
    } else {
        Contract::stock(stock.to_string())
            .primary(primary_exchange)
            .on_exchange("SMART")
            .in_currency(currency)
            .build()
    }
}

/// Build the contract for a target diff, position row or open-order row.
///
/// Option variants are matched first and rebuilt from the option columns
/// (right, expiry, strike, multiplier, exchange, currency); the stock variants
/// go through [`build_contract_from_stock`] and its local-symbol prefixes.
pub(crate) fn get_contract_from(pos_diff: &LocalContractTypes) -> Contract {
    match pos_diff {
        LocalContractTypes::TargetPosQtyDiff(v) => match v {
            TargetPositionsQtyDiff::Stock(TargetStockPositionsQtyDiff {
                primary_exchange,
                currency,
                stock,
                ..
            }) => build_contract_from_stock(stock, primary_exchange, currency),
            TargetPositionsQtyDiff::Options(TargetOptionPositionsQtyDiff {
                stock,
                expiry,
                strike,
                option_type,
                multiplier,
                currency,
                primary_exchange,
                ..
            }) => {
                let mut contract = Contract::option(
                    stock,
                    ExpirationDate::from_str(expiry)
                        .expect("Expected to be able to validate expiration date of option"),
                    *strike,
                    match option_type {
                        crate::database::models::OptionType::Put => {
                            ibapi::contracts::OptionRight::Put
                        }
                        crate::database::models::OptionType::Call => {
                            ibapi::contracts::OptionRight::Call
                        }
                    },
                );
                contract.primary_exchange = Exchange::from(primary_exchange);
                contract.currency = Currency::from(currency);
                contract.multiplier = Some(*multiplier);
                contract
            }
        },
        LocalContractTypes::CurrentPosFk(v) => match v {
            CurrentPositionsFullKeys::Stock(CurrentStockPositionsFullKeys {
                stock,
                primary_exchange,
                currency,
                ..
            }) => build_contract_from_stock(stock, primary_exchange, currency),
            CurrentPositionsFullKeys::Options(CurrentOptionPositionsFullKeys {
                stock,
                expiry,
                strike,
                option_type,
                primary_exchange,
                currency,
                multiplier,
                ..
            }) => {
                let mut contract = Contract::option(
                    stock,
                    ExpirationDate::from_str(expiry)
                        .expect("Expected to be able to convert expiry string to ExpirationDate"),
                    *strike,
                    match option_type {
                        crate::database::models::OptionType::Put => {
                            ibapi::contracts::OptionRight::Put
                        }
                        crate::database::models::OptionType::Call => {
                            ibapi::contracts::OptionRight::Call
                        }
                    },
                );
                contract.primary_exchange = Exchange::from(primary_exchange);
                contract.currency = Currency::from(currency);
                contract.multiplier = Some(*multiplier);
                contract
            }
        },
        LocalContractTypes::OpenOrders(v) => match v {
            OpenOrdersFullKeys::Stock(OpenStockOrdersFullKeys {
                stock,
                primary_exchange,
                currency,
                ..
            }) => build_contract_from_stock(stock, primary_exchange, currency),
            OpenOrdersFullKeys::Options(OpenOptionOrdersFullKeys {
                stock,
                expiry,
                strike,
                option_type,
                primary_exchange,
                currency,
                multiplier,
                ..
            }) => {
                let mut contract = Contract::option(
                    stock,
                    ExpirationDate::from_str(expiry)
                        .expect("Expected to be able to convert expiry string to ExpirationDate"),
                    *strike,
                    match option_type {
                        crate::database::models::OptionType::Put => {
                            ibapi::contracts::OptionRight::Put
                        }
                        crate::database::models::OptionType::Call => {
                            ibapi::contracts::OptionRight::Call
                        }
                    },
                );
                contract.primary_exchange = Exchange::from(primary_exchange);
                contract.currency = Currency::from(currency);
                contract.multiplier = Some(*multiplier);
                contract
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_base_currency_normalises_and_validates() {
        assert_eq!(parse_base_currency("  eur ").as_deref(), Ok("EUR"));
        assert_eq!(parse_base_currency("SGD").as_deref(), Ok("SGD"));
        for bad in ["", "US", "USDD", "U1D", "U D", "€UR"] {
            assert!(
                parse_base_currency(bad).is_err(),
                "{bad:?} should be rejected"
            );
        }
        let err = parse_base_currency("US").unwrap_err();
        assert_eq!(err, "BASE_CURRENCY=\"US\" is not a 3-letter ISO currency code");
    }

    #[test]
    fn default_fx_rates_are_rebased_to_base_currency() {
        let base = base_currency();
        assert_eq!(default_fx_rate(base), Some(1.0));

        let base_sgd = fixed_sgd_rate(base).expect("base currency is in the fixed table");
        for (ccy, sgd) in FIXED_SGD_RATES {
            let expected = Some(*sgd / base_sgd);
            let actual = default_fx_rate(ccy);
            match (expected, actual) {
                (Some(a), Some(b)) => assert!(
                    (a - b).abs() < 1e-12,
                    "{ccy}: expected {a}, got {b}"
                ),
                (None, None) => {}
                _ => panic!("{ccy}: expected {expected:?}, got {actual:?}"),
            }
        }
        assert_eq!(default_fx_rate("NOT_A_CURRENCY"), None);

        let map = default_fx_map();
        assert_eq!(map.len(), FIXED_SGD_RATES.len());
        for (ccy, sgd) in FIXED_SGD_RATES {
            let key = ((*ccy).to_string(), base.to_string());
            let rate = map[&key];
            assert!(
                (rate - *sgd / base_sgd).abs() < 1e-12,
                "{ccy}: map rate {rate} is not rebased"
            );
        }
        assert_eq!(map[&(base.to_string(), base.to_string())], 1.0);
    }
}
