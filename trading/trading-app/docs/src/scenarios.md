# JSON scenario suites

Deep behaviour tests for `src/execution` are data-driven. Each suite's JSON
file sits next to the module test that runs it:

| JSON | Runner | Subject |
|---|---|---|
| `tests/execution/syncer.json` | `syncer::scenarios` | `sync_executions` / `sync_open_orders` / `sync_positions` |
| `tests/execution/order_engine/handle_bar.json` | `order_engine::handle_bar::scenarios` | `handle_bar_update_outcome` |
| `tests/execution/fx_organiser.json` | `fx_organiser::scenarios` | `get_fx_attachments` funding plans |
| `tests/execution/order_update_stream/event_handlers/execution.json` | `order_update_stream::event_handlers::execution::scenarios` | execution + commission event interleavings |

Every runner is a single `#[tokio::test] #[ignore = "requires a live database"]
async fn scenarios()`, so `cargo test --test execution scenarios` runs exactly
these four suites. Each loop panics with the case name on failure.

## Shared layer

The decoders/encoders live in `tests/common/scenario/` and nothing else does:

| File | Contents |
|---|---|
| `traits.rs` | `FromJson`, `ToJson`, path-carrying `JsonError`, JSON accessors |
| `contract.rs` | `FromJson for ibapi::contracts::Contract` |
| `order.rs` | `FromJson`/`ToJson for `OrderIBKR`, `FromJson for ibapi::orders::Order` and `BarUpdateOutcome`, store-map encoder |
| `events.rs` | `FromJson` for `ExecutionData` and `CommissionAndFeesReport` |
| `keys.rs` | `FromJson` for the database row types used as seeds (`StrategyFullKeys`, position/order/target `*FullKeys`) |
| `plan.rs` | `FromJson for` target diffs and `FxFundingPlan`, `ToJson for FxFundingPlan` |
| `read.rs` | whole-table dumps (DB -> JSON encoders) |
| `assert.rs` | float normalisation and exact whole-table comparison |

Decoders are trait impls on the type itself, so a runner writes
`BarUpdateOutcome::from_json(&case["outcome"])?` rather than calling a free
`*_from_json` helper. `JsonError` carries a JSON-ish location such as
`cases[2].events[0].id: expected string`; runners prefix the case/index they are
decoding.

## Shape

```json
{
  "module": "syncer",
  "cases": [
    { "name": "positions_zero_local_missing_at_broker", "...": "inputs",
      "expect": { "positions": [ ... ] } }
  ]
}
```

Every case is named, independent, and starts from a truncated database
(`TestDb::setup` truncates all test tables).

Row decoders accept the short spellings used by the case files: `qty` or
`quantity`, `price` or `avg_price`, and `exchange` for a row's
`primary_exchange`. `strategy` defaults to `strat` (the `handle_bar` suite's
name); other suites spell it out. `option_type` accepts `Call`/`C` and
`Put`/`P`.

## Exactness

Expectations are **whole tables**, every column of every row, sorted by primary
key. Runners use:

- `scenario::cases(path)` — read the named cases from the suite's own JSON.
- `scenario::read::current_positions`, `open_orders`, `transactions`,
  `staged_commissions`, `targets` — canonical JSON rows.
- `scenario::assert_exact(label, actual, expected)` — normalizes floats to 6
  decimals and asserts full equality, printing the differing rows.

No counts, no spot checks. Volatile columns (`last_updated`, `created_at`) are
omitted from dumps; `open_orders.time` and `transactions.time` come from the
scripted event, so they are deterministic. `option_type` is rendered with
`Display` (`C` / `P`) in every dump.

## Running

```sh
TEST_DATABASE_URL=postgres://ryantan@127.0.0.1:5432/test_trading_system \
  cargo test --test execution scenarios -- --include-ignored
```

## Known-bug cases

A case that exposes a real `src` defect stays in the JSON with
`"known_bug": true`. The runner skips it with an `eprintln!` naming the case,
and the defect is recorded in `docs/known_bugs.md`. Expectations are never
weakened to make a bug pass.
