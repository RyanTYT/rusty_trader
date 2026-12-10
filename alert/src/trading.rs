//! Client for the trading app's read-only HTTP surface (`/account`).

use anyhow::Result;
use reqwest::Client;
use serde::Deserialize;

#[derive(Clone)]
pub struct TradingApi {
    http: Client,
    base: String,
}

#[derive(Debug, Deserialize)]
pub struct Snapshot {
    pub broker: Option<Broker>,
    pub broker_error: Option<String>,
    pub strategies: Vec<StrategyEquity>,
    pub hub_sgd: f64,
    pub total_sgd: f64,
    pub reconcile: Reconciliation,
    pub open_orders: i64,
    /// Newest `last_updated` across the book rows behind `reconcile`.
    #[serde(default)]
    pub book_updated_at: Option<String>,
    pub updated_at: String,
}

#[derive(Debug, Deserialize)]
pub struct Broker {
    pub account: String,
    pub net_liquidation: Option<f64>,
    pub total_cash: Option<f64>,
    #[serde(default)]
    pub base_currency: String,
    /// Cash held in the base currency. `BASE` rows are totals, not balances.
    #[serde(default)]
    pub base_cash: Option<f64>,
    /// True when `base_cash` was backed out of `total_cash`.
    #[serde(default)]
    pub base_cash_derived: bool,
    pub cash: Vec<Cash>,
    pub fetched_at: String,
}

#[derive(Debug, Deserialize)]
pub struct Reconciliation {
    pub rows: Vec<PositionRow>,
    pub mismatches: usize,
    pub broker_only: usize,
    pub book_only: usize,
    pub abs_delta_sgd: f64,
    pub book_cash: Vec<Cash>,
}

#[derive(Debug, Deserialize)]
pub struct PositionRow {
    pub symbol: String,
    pub asset: String,
    pub currency: String,
    pub broker_qty: f64,
    pub book_qty: f64,
    pub delta: f64,
    pub avg_cost: Option<f64>,
    pub sgd: Option<f64>,
    pub status: RowStatus,
}

#[derive(Debug, Deserialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum RowStatus {
    Ok,
    Mismatch,
    BrokerOnly,
    BookOnly,
}

#[derive(Debug, Deserialize)]
pub struct Cash {
    pub currency: String,
    pub quantity: f64,
    /// SGD valuation at the FX syncer's own rate; `None` without a pair.
    #[serde(default)]
    pub sgd: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct StrategyEquity {
    pub name: String,
    pub sgd: Option<f64>,
    #[serde(default)]
    pub positions: Vec<Holding>,
}

/// One book row of one strategy: the stock table's rows (cash legs included as
/// `CASH:<CCY>`) plus the option table's rows with their identity attached.
#[derive(Debug, Clone, Deserialize)]
pub struct Holding {
    pub stock: String,
    pub currency: String,
    pub quantity: f64,
    pub avg_price: f64,
    #[serde(default)]
    pub expiry: Option<String>,
    #[serde(default)]
    pub strike: Option<f64>,
    #[serde(default)]
    pub option_type: Option<String>,
}

impl TradingApi {
    pub fn new(base: String) -> Self {
        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(20))
            .build()
            .expect("reqwest client");
        Self {
            http,
            base: base.trim_end_matches('/').to_string(),
        }
    }

    pub async fn account(&self) -> Result<Snapshot> {
        let response = self
            .http
            .get(format!("{}/account", self.base))
            .send()
            .await?
            .error_for_status()?;
        Ok(response.json::<Snapshot>().await?)
    }
}
