//! Strategy wrappers — composable, pure transforms over bar payloads.
//!
//! A wrapped strategy is a chain: a head emits an initial payload, each gate
//! transforms the upstream emission, and the tail turns sizing intents into
//! whole shares. Gates perform no I/O and read no global state, so a chain can
//! be replayed identically in live trading and backtests.
//!
//! - [`payload`](crate::strategy_wrappers::payload) — [`BarFrame`](crate::strategy_wrappers::payload::BarFrame) (app-native bars), [`Payload`](crate::strategy_wrappers::payload::Payload), [`RealisedFill`](crate::strategy_wrappers::payload::RealisedFill).
//! - [`intent`](crate::strategy_wrappers::intent) — [`Intent`](crate::strategy_wrappers::intent::Intent) and [`shares_from_intents`](crate::strategy_wrappers::intent::shares_from_intents): sizing before truncation.
//! - [`gate`](crate::strategy_wrappers::gate) — [`GateLogic`](crate::strategy_wrappers::gate::GateLogic), [`strategy_gate_enum!`], the [`GateEnum`](crate::strategy_wrappers::gate::GateEnum)
//!   registration, and the [`BasicStrategy`](crate::strategy_wrappers::strategy::BasicStrategy) head wiring.
//! - [`strategy`] — [`BasicStrategy`](crate::strategy_wrappers::strategy::BasicStrategy) and [`ClockCtx`](crate::strategy_wrappers::strategy::ClockCtx): the head contract and the
//!   push-model context (the fund pushes date/session/scale; gates never pull).
//! - [`chain`](crate::strategy_wrappers::chain) — [`run_chain`](crate::strategy_wrappers::chain::run_chain): the forward driver. Fill feedback enters only
//!   through the fund's `on_fill` → [`GateLogic::on_realised`](crate::strategy_wrappers::gate::GateLogic::on_realised); no inferred
//!   fills and no memoisation.
//! - `gates/` — concrete gates: share truncation, carry weights, regime
//!   filters, the fund gate, and the streaming map builders.
//!
//! The engine-facing fund gate builds one chain per sleeve and drives it via
//! [`run_chain`](crate::strategy_wrappers::chain::run_chain); [`GateEnum`](crate::strategy_wrappers::gate::GateEnum) never implements [`StrategyExecutor`](crate::strategy::strategy).
//!
//! ## Contract
//!
//! - **Pure transforms.** [`GateLogic::on_bar_update`](crate::strategy_wrappers::gate::GateLogic::on_bar_update) takes the upstream
//!   emission (`None` at the head) and returns either intents or shares; it
//!   performs no I/O and never reads global state.
//! - **One truncation.** Gates size via [`Intent`](crate::strategy_wrappers::intent::Intent)(crate::strategy_wrappers::intent::Intent)s and the chain tail
//!   ([`SharesGate`](crate::strategy_wrappers::gates::impls::shares)) performs the single share truncation; [`run_chain`](crate::strategy_wrappers::chain::run_chain)(crate::strategy_wrappers::chain::run_chain)
//!   rejects a chain that emits intents at the tail.
//! - **Engine-cleared fills only.** Feedback enters exclusively through the
//!   fund's `on_fill` → [`GateLogic::on_realised`](crate::strategy_wrappers::gate::GateLogic::on_realised)(crate::strategy_wrappers::gate::GateLogic::on_realised); nothing infers fills from
//!   position deltas.
//! - **One nesting point.** [`GateEnum::Chain`](crate::strategy_wrappers::gate::GateEnum::Chain) is the only place a gate calls
//!   another gate, so individual gates stay reusable and never route each
//!   other.
//! - **The enum is not a strategy.** [`GateEnum`](crate::strategy_wrappers::gate::GateEnum)(crate::strategy_wrappers::gate) is driven by the fund; it
//!   never implements [`StrategyExecutor`](crate::strategy::strategy) itself.

pub mod chain;
pub mod gate;
pub mod gates;
pub mod intent;
pub mod payload;
pub mod strategy;


pub use chain::run_chain;
pub use gate::{basic, GateEnum, GateLogic};
pub use intent::{Intent, IntentMap, shares_from_intents};
pub use payload::{BarFrame, Payload, RealisedFill};
pub use strategy::{BasicStrategy, ClockCtx};
