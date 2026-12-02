# Known bugs

Tracked, reproducible defects that are intentionally left unfixed so the
behaviour is visible in the test suite. Each entry names the failing test.

## Open

_None._

## Fixed

### `logs` / `notifications` identity keys and append-only CRUD

- Fixed: both tables are append-only. `src/database/models.rs` hand-writes
  `LogsFullKeys { id: Option<i64>, time, level, name, message }` /
  `NotificationFullKeys { id: Option<i64>, title, body, alert_type }` with
  `*PrimaryKeys { id }` and `*UpdateKeys` over the non-id fields. The `id` is
  `GENERATED ALWAYS`; `None` omits it on insert and `SELECT *` fills `Some`.
  `src/database/models_crud/{logs,notification}.rs` no longer invoke
  `implement_all_crud_methods!` and expose only inherent `create`/`read_all`,
  so `create_or_update` / `update` / `delete` are `E0599` compile errors.
- Tests: `tests/database/models_crud/logs.rs` has two append tests; the
  concurrency transaction tests now use `staged_commissions`.

### Option openings funded from the shared cash budget

- Fixed: `src/execution/order_engine.rs` `handle_bar_update_outcome` now
  collates the stock and option target diffs before building one
  `get_fx_attachments` plan: stock `CASH:` rows are always included, action
  diffs only for asset types that fail `requires_reconciliation`. Option
  openings therefore draw the same currency cash as stock openings, and
  same-slot stock closing proceeds can fund them.
  `on_new_qty_diff_for_strat` already derives the asset type per head
  (`AssetType::from_str(&contract.security_type)`).
- Test: `tests/execution/order_engine/handle_bar.json` case
  `option_opening_is_funded_from_stock_cash` (the `known_bug` flag and the
  Rust marker are gone).


### Transaction and position signs disagree for non-BOT/SLD sides

- Fixed: `src/database/models_crud/current_positions/current_positions.rs:217-234`
  and `:256-269` now sign the position and cash quantity from `side == "BOT"`,
  the same predicate as
  `src/database/models_crud/transactions/transactions.rs:68-72,86-90`. An
  execution with an empty `side` therefore records `quantity = -10` in the
  transaction, `-10` in the instrument position and `+1000` in cash.
- Test: `tests/execution/syncer.json` case
  `executions_without_a_side_flag_follow_the_transaction_sign` (renamed from
  `executions_without_a_side_flag_are_inconsistent`; the `known_bug` flag is
  gone and the case now passes). The execution-handler cases that omit `side`
  were updated to the same consistent signs.

### Execution and commission concurrency

- Fixed: `trading.apply_staged_commission_stocks` / `_options` now use one
  data-modifying CTE that applies the latest staged fee (last wins) and deletes
  only the staged ids it applied;
  `trading.try_apply_commission_to_transaction` takes
  `SELECT ... FOR UPDATE` on the transaction row before deciding, so it waits
  for an in-flight fill instead of staging a row nobody merges.
- Test:
  `tests/execution/order_update_stream/event_handlers/execution.rs::concurrent_execution_and_commission_without_stagger_are_applied_once`
  (un-ignored; the staggered companion still passes).


### Warm-up replay poisoned the fund ledger

`FundGate::on_bar_update` participates in the pool whenever `PoolState::ready`.
Warm-up replays the gate chain over historical bars with a fabricated flush
context whose `own_eq_sgd` is `0.0`, so every replayed bar marked the pool as
"has pushed" and stored a zero equity for that sleeve. On the first live session
the producer mask completed with the zero still in place, `FundLedger::on_slot`
seeded `saved_own` from it, and the next reconcile booked the sleeve's entire
equity (~11.6 k on 12.5 k) as profit. The ledger then sized that sleeve at 5.4×
for the rest of the month, and the error propagated through the month-end
reallocation to every sleeve: 2.45 % of the pooled result.

The fix is a `warming` flag on `PoolState` that `SleeveExecutor::warm_up_data`
sets around the warm replay; the gate returns empty intents while it is set.
The earlier symptom guard in `on_slot` (skip a reconcile whose previous equity
is non-positive) was removed with it — the root cause is that warm-up must
never submit, not that zero equities must be special-cased.

### `last_bar_available` close-time off-by-one (fixed; do not use)

- `src/market_data/consolidator.rs:426` used `if last_bar > close_time`, so a
  5-minute bar starting exactly at the session close was returned: stock
  `16:35–16:39` → `16:30` (expected `16:25`); options `16:05–16:09` → `16:00`
  (expected `15:55`). Changed to `>=`.
- The function is retained for compatibility only; it should not be used in new
  code.

## Notes

### CASH executions cannot reach the CASH guard

`SecurityType` has no `Cash` variant, and `AssetType::from_str`
(`src/database/models.rs:93-107`) maps `ForexPair` to `AssetType::ForexPair` and
every exotic type to `AssetType::Unknown`; no `Contract` can produce
`AssetType::CASH`. The `AssetType::CASH` arm in
`src/execution/order_update_stream/event_handlers/execution.rs:73-80` is
therefore unreachable. The `cash_execution_is_rejected` case decodes `"Cash"`
as `SecurityType::Other("CASH")`, which lands on the `Unknown` rejection arm and
still proves the execution is rejected before any write.
