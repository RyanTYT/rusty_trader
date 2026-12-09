//! Strategy roster: what the database says should be running, and what
//! hotpath's per-thread CPU series says actually is.
//!
//! Shared by `/strategies` (the full table) and `/health` (one summary row) so
//! both always agree on what "live" means: a strategy thread is spawned as
//! `<name>_strat`, truncated to 15 bytes by the kernel and hashed by
//! [`crate::thread_name::strategy_thread`] when too long.

use std::collections::BTreeMap;

use crate::state::Shared;

#[derive(Debug, Clone)]
pub struct Entry {
    pub strategy: String,
    /// `active` / `stopping` / `inactive`; `None` for threads with no row.
    pub status: Option<String>,
    pub cpu: Option<f64>,
}

impl Entry {
    pub fn live(&self) -> bool {
        self.cpu.is_some()
    }
}

pub struct Roster {
    /// `false` when the bot never connected to Postgres at boot.
    pub connected: bool,
    pub error: Option<String>,
    pub entries: Vec<Entry>,
}

impl Roster {
    pub fn expected(&self) -> impl Iterator<Item = &Entry> {
        self.entries
            .iter()
            .filter(|entry| entry.status.as_deref() == Some("active"))
    }

    pub fn missing(&self) -> Vec<&Entry> {
        self.expected().filter(|entry| !entry.live()).collect()
    }

    pub fn live_count(&self) -> usize {
        self.expected().filter(|entry| entry.live()).count()
    }

    pub fn expected_count(&self) -> usize {
        self.expected().count()
    }

    pub fn strays(&self) -> Vec<&Entry> {
        self.entries
            .iter()
            .filter(|entry| entry.status.is_none())
            .collect()
    }
}

pub async fn load(state: &Shared) -> Roster {
    let threads = live_threads(state).await;

    let Some(pg) = &state.pg else {
        return Roster {
            connected: false,
            error: None,
            entries: threads
                .into_iter()
                .map(|(name, cpu)| Entry {
                    strategy: name,
                    status: None,
                    cpu,
                })
                .collect(),
        };
    };

    match sqlx::query_as::<_, (String, String)>(
        "SELECT strategy, status::text FROM trading.strategy
          WHERE strategy <> '__unallocated__' ORDER BY strategy",
    )
    .fetch_all(pg)
    .await
    {
        Ok(rows) => {
            let entries = rows
                .into_iter()
                .map(|(strategy, status)| {
                    let name = crate::thread_name::strategy_thread(&strategy);
                    Entry {
                        cpu: threads.get(&name).copied().flatten(),
                        strategy,
                        status: Some(status),
                    }
                })
                .collect();
            Roster {
                connected: true,
                error: None,
                entries,
            }
        }
        Err(err) => Roster {
            connected: true,
            error: Some(format!("{err:#}")),
            entries: Vec::new(),
        },
    }
}

/// Live thread names → CPU%. Names are already in *comm* form (15 bytes), so
/// they compare directly with [`crate::thread_name::strategy_thread`] output.
async fn live_threads(state: &Shared) -> BTreeMap<String, Option<f64>> {
    let series = state
        .prom
        .instant_all("sum by (name) (hotpath_thread_cpu_percent)")
        .await
        .unwrap_or_default();

    let mut out = BTreeMap::new();
    for (label, value) in series {
        if let Some(name) = label.strip_prefix("name=") {
            out.insert(name.to_string(), value);
        }
    }
    out
}
