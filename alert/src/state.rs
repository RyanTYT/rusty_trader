//! Shared handle passed to every task. Cheap to clone (`Arc`), never mutable
//! after construction.

use std::sync::Arc;

use sqlx::{PgPool, SqlitePool};
use tokio::sync::mpsc;

use crate::alert::Alert;
use crate::config::Config;
use crate::prom::Prom;
use crate::trading::TradingApi;
use crate::tg::Tg;

pub struct State {
    pub cfg: Config,
    pub db: SqlitePool,
    /// Postgres, when `DATABASE_URL` is set: `logs.logs` today, account snapshots later.
    pub pg: Option<PgPool>,
    pub tg: Tg,
    pub prom: Prom,
    pub trading: TradingApi,
    /// Inbound webhook alerts, drained by [`crate::streams::alerts`].
    pub alerts: mpsc::Sender<Alert>,
}

pub type Shared = Arc<State>;
