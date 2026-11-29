//! Tests for `src/schedule` (broker maintenance windows, contract schedules,
//! the program supervisor loop).
//!
//! Scope: pure, deterministic logic only — no IB client, no DB, no network,
//! no wall-clock-dependent assertions beyond "the next window is in the future".
//!
//! Coverage map:
//!   - `broker_scheduler.rs` — `IbkrRegion::schedule` / `is_in_maintenance`
//!     (exact UTC boundaries, ET weekday, DST offsets), `IbkrStateService`,
//!     trait-object dispatch, `get_next_*` invariants.
//!   - `contract_scheduler.rs` — lazy fetch through a fake `ContractBroker`,
//!     hours parsing (liquid over trading, `:CLOSED`/empty entries, NY to UTC),
//!     interval queue pruning, `is_trading` and both `get_next_*` queries,
//!     `add_all_schedules` fan-out and error reporting, concurrent reads.
//!   - `program_scheduler.rs` — `AppReturnState` construction/payloads;
//!     `run_program` needs signal handlers + an IB Gateway (see module doc).

#[path = "../common/mod.rs"]
mod common;

mod broker_scheduler;
mod contract_scheduler;
mod program_scheduler;
