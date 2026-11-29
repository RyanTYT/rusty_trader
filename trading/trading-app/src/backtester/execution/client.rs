//! Replay client: the backtest lane's stand-in for the live [`Client`].
//!
//! [`BacktestClient`] carries the state the live client carries — a clock, a
//! point-in-time close cache, an FX-rate table and the database pool — and
//! implements the broker-side ports the core reads through:
//! [`PriceSource`] and [`ContractBroker`]. Wrapping it in an [`Arc`] yields the
//! [`DataBroker`] the replay [`Consolidator`] is generic over, mirroring
//! `Arc<Client>` in a live build.
//!
//! The replayer publishes each replayed bar's close via
//! [`BacktestClient::publish_close`]; [`BacktestClient`] never touches
//! IBKR. The slow path for contracts that were never published (a point-in-time
//! database lookup at the replay clock) is not implemented.
//!
//! [`Client`]: ibapi::Client
//! [`Consolidator`]: crate::market_data::consolidator::Consolidator

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use sqlx::PgPool;

use ibapi::contracts::Contract;
use ibapi::market_data::historical::Bar;
use ibapi::prelude::SecurityType;

use crate::broker::contract_broker::ContractBroker;
use crate::broker::data_broker::DataBroker;
use crate::broker::price_source::{HistoricalBarsRequest, PriceSource};
use crate::contract::HashContract;

use crate::backtester::setup::clock::BacktestClock;

/// Point-in-time broker used by every backtest method.
///
/// Resolution order in [`BacktestClient::get_current_price`]:
/// 1. the lock-free per-contract cache last written by
///    [`BacktestClient::publish_close`];
/// 2. the fixed FX-rate map for FX pairs that are not in the bar stream;
/// 3. an error (the point-in-time database slow path is not implemented).
pub struct BacktestClient {
    clock: Arc<BacktestClock>,
    /// Fixed-size lock-free cache: slot `i` holds the latest published close
    /// for the contract assigned to slot `i`, packed via [`f64::to_bits`].
    /// `0` = not yet published.
    cache: Box<[AtomicU64]>,
    /// [`HashContract`] → slot index. Immutable after [`BacktestClient::new`].
    slot_map: HashMap<HashContract<'static>, usize>,
    /// Fixed FX rates for pairs not in the bar stream, keyed by
    /// `(base_symbol, quote_currency)`.
    fx_map: HashMap<(String, String), f64>,
    #[allow(dead_code)]
    pool: PgPool,
}

impl BacktestClient {
    /// Builds the client with a fixed set of contracts, one cache slot each.
    ///
    /// The replayer passes `config.subscribed_contracts`, the union the run can
    /// price, so the cache size and the slot map are immutable afterwards.
    /// Duplicate contracts collapse in the slot map (last one wins); an empty
    /// input still allocates one unused slot.
    pub fn new(clock: Arc<BacktestClock>, pool: PgPool, contracts: &[Contract]) -> Self {
        let n = contracts.len().max(1);
        let cache = (0..n).map(|_| AtomicU64::new(0)).collect::<Box<[_]>>();
        let slot_map = contracts
            .iter()
            .enumerate()
            .map(|(i, c)| (HashContract::new(c.clone()), i))
            .collect();

        Self {
            clock,
            cache,
            slot_map,
            fx_map: default_fx_map(),
            pool,
        }
    }

    /// Publishes the current bar's close for `contract`.
    ///
    /// Lock-free: an atomic store into the contract's pre-assigned slot. A
    /// close of exactly `0.0` is indistinguishable from "not yet published":
    /// the cache uses `0` as its sentinel. Unknown contracts are logged and
    /// ignored.
    pub fn publish_close(&self, contract: &Contract, close: f64) {
        let key = HashContract::borrowed(contract);
        match self.slot_map.get(&key) {
            Some(&slot) => {
                self.cache[slot].store(close.to_bits(), Ordering::Release);
            }
            None => {
                tracing::warn!(
                    "BacktestClient: contract {} not in the fixed cache set; ignoring publish_close",
                    contract.symbol
                );
            }
        }
    }

    /// Looks up a fixed FX rate for `contract` (a [`SecurityType::ForexPair`]),
    /// checking both the pair and its reverse. Returns a rate in the same
    /// direction as the contract (1 base symbol = rate quote currency).
    fn fx_map_lookup(&self, contract: &Contract) -> Option<f64> {
        if contract.security_type != SecurityType::ForexPair {
            return None;
        }
        let base = contract.symbol.to_string();
        let quote = contract.currency.to_string();
        if let Some(&rate) = self.fx_map.get(&(base.clone(), quote.clone())) {
            return Some(rate);
        }
        match self.fx_map.get(&(quote, base)) {
            Some(&rate) if rate != 0.0 => Some(1.0 / rate),
            _ => None,
        }
    }
}

impl PriceSource for Arc<BacktestClient> {
    /// Returns the latest published close for `contract`, else a fixed FX
    /// rate, else an error.
    ///
    /// `vwap` is ignored: the client always serves the replayed bar's close.
    fn get_current_price(&self, contract: Contract, _vwap: bool) -> Result<f64, String> {
        let key = HashContract::borrowed(&contract);
        if let Some(&slot) = self.slot_map.get(&key) {
            let bits = self.cache[slot].load(Ordering::Acquire);
            if bits != 0 {
                return Ok(f64::from_bits(bits));
            }
        }
        if let Some(rate) = self.fx_map_lookup(&contract) {
            tracing::debug!(
                "BacktestClient: FX map fallback for {} -> {} = {}",
                contract.symbol,
                contract.currency,
                rate
            );
            return Ok(rate);
        }

        let _ = self.clock.now();
        Err(format!(
            "BacktestClient: no published close for {} (slow path not yet implemented)",
            contract.symbol
        ))
    }

    /// Replay bars are seeded by the data-loader phase, not fetched per
    /// request, so this port keeps the live shape and reports unavailability.
    fn historical_bars(&self, _request: &HistoricalBarsRequest) -> Result<Vec<Bar>, String> {
        Err("historical bars are not available from the replay client".to_string())
    }
}

impl ContractBroker for Arc<BacktestClient> {
    fn get_validated_contract(&self, contract: Contract) -> Option<Contract> {
        Some(contract)
    }

    fn get_contract_details(&self, contract: Contract) -> Option<ibapi::contracts::ContractDetails> {
        let _ = contract;
        None
    }
}

impl DataBroker for Arc<BacktestClient> {}

/// Snapshot FX rates to SGD, ~2026-08-26 (source: exchange-rates.org).
/// Key: `(base_symbol, "SGD")`, value: units of SGD per 1 unit of base.
/// Reverse pairs (SGD → base) are resolved by inverting.
fn default_fx_map() -> HashMap<(String, String), f64> {
    let mut fx_map = HashMap::new();
    let sgd = "SGD".to_string();

    let rates: &[(&str, f64)] = &[
        // Majors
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
        // Europe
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
        // Middle East
        ("ILS", 0.4267),
        ("AED", 0.3462),
        ("SAR", 0.3383),
        ("QAR", 0.3488),
        ("KWD", 4.1182),
        ("BHD", 3.3724),
        ("OMR", 3.3066),
        ("JOD", 1.7932),
        // Africa
        ("EGP", 0.02532),
        ("ZAR", 0.07975),
        ("NGN", 0.0009374),
        ("KES", 0.009823),
        ("GHS", 0.1136),
        ("MAD", 0.1375),
        ("DZD", 0.009554),
        ("TND", 0.4386),
        // Asia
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
        // Americas
        ("MXN", 0.07502),
        ("BRL", 0.2469),
        ("ARS", 0.0008396),
        ("CLP", 0.001382),
        ("COP", 0.0004109),
        ("PEN", 0.3793),
        ("UYU", 0.03163),
    ];

    for (base, rate) in rates {
        fx_map.insert((base.to_string(), sgd.clone()), *rate);
    }

    fx_map
}
