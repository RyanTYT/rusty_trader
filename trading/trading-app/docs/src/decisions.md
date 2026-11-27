# Decisions and trade-offs

This page is the design log. Each entry records the choice, why it was made, and
what it costs. The costs are real; none of these is free.

## 1. Synchronous `ibapi`, one OS thread per contract

**Choice.** Compile `ibapi` with its `sync` feature and keep every blocking call
on a kernel thread, bridging to Tokio for database work.

**Why.** The async IBKR clients hid subscription state behind global callbacks;
with the sync client, every subscription is explicit and the strategy boundary
stays synchronous. A shower thought, not a benchmark, decided it — and it remains
the choice with the biggest downstream effect.

**Cost.** Threads are expensive, calls cannot be cancelled, and every async
consumer needs a `Handle::block_on` bridge.

**Again?** Yes, at this scale. At hundreds of contracts it would need a
thread-pool redesign.

## 2. Strategies are pure functions of bars

**Choice.** `on_bar_update(&mut self, &Contract, &HistoricalDataFullKeys,
&Arc<Consolidator>) -> Result<BarUpdateOutcome, String>`. No client, no pool, no
futures.

**Why.** It makes strategies deterministic and testable, and keeps broker
knowledge in one place.

**Cost.** Any I/O a strategy wants must be expressed as an outcome or go through
the consolidator; the return type is a small, coarse protocol.

## 3. SPMC rings between producers and consumers

**Choice.** One producer per subscription pushes 5 s bars into
`SpmcRingBuffer<Bar, 128, 10>`; the DB and each strategy consume independently.

**Why.** A slow database write must not stall a strategy, and N strategies on one
contract must not create N subscriptions.

**Cost.** Bounded rings drop bars under sustained backpressure (no blocking), and
capacity is a compile-time constant.

## 4. One order-update controller, not per-order listeners

**Choice.** A process singleton owns the IBKR order/execution subscription and
routes every event to a handler.

**Why.** The first version listened per order; events arrived for orders nobody
was listening to, and reconnects lost state. A single stream makes recovery and
deduplication tractable.

**Cost.** Only one controller per process; tests must exercise handlers directly,
and the controller's OS thread must be joined asynchronously.

## 5. Optimistic open-order rows

**Choice.** Write `(perm_id = -1, order_id)` before IBKR acknowledges, replace it
when the acknowledgement arrives.

**Why.** The bot can reconcile immediately after placing, even if the ack is
delayed or lost.

**Cost.** Every consumer must understand the `-1` sentinel, and a crash between
submit and ack leaves a row that only the reconciler can repair.

## 6. One database transaction per business event

**Choice.** A fill is one `DbTxn` covering the duplicate check, the open-order
mutation, the transaction insert, and both position deltas. Hooks and parked
orders run after commit.

**Why.** The previous code spawned independent tasks per write; partial failures
left orders deleted but positions unmoved. The transaction makes the group
observable only in consistent states.

**Cost.** Longer-held locks, and a lost-update race that had to be closed with
`read_for_update`. Transaction boundaries now have to be chosen deliberately per
event.

## 7. Typed CRUD macros, then executor-holding handles

**Choice.** Derive the key structs from `Option`-ness, generate SQL binders, and
make `CRUD<'a, FK, PK, UK>` hold an `Exec<'a>` instead of a pool.

**Why.** The derives removed ~100 hand-written methods; the executor seam made
"run these writes in one transaction" expressible in the type system. A CRUD
handle that outlives its session is now a compile error.

**Cost.** Lifetimes leak into call sites, handles are exclusive, and the macro
layer cannot express joins.

**Again?** Yes for the derives; the executor migration was worth the weekend of
mechanical edits.

## 8. Split stock and option tables, runtime dispatch

**Choice.** Two physical tables per concept, an interface enum selected by
`AssetType`, and a `KeyVariantMismatch` error instead of a union key.

**Why.** Option identity has four extra columns; a single table would be mostly
NULLs and every index would carry them.

**Cost.** Runtime dispatch where a compile-time one would be nicer, and twice the
migrations.

## 9. Commissions applied by SQL triggers

**Choice.** Stage commission reports; triggers merge them into the transaction
row with `SELECT … FOR UPDATE` and last-write-wins.

**Why.** Commissions and fills arrive independently. Doing the merge in Rust
meant every writer had to remember it; a trigger cannot be bypassed.

**Cost.** The logic lives in SQL, invisible to the Rust type system, and must be
tested through the database. The first version (apply only when `fees = 0`) lost
or stuck commissions under concurrency.

## 10. Parked orders in redb

**Choice.** Orders that cannot be funded are serialised to a local redb store
keyed by strategy.

**Why.** They must survive restarts without polluting the trading tables, and
must not be visible to the broker.

**Cost.** A second persistence system with its own failure modes, a string-keyed
`order_ref` protocol, and manual reconciliation against working orders.

## 11. Fund state per run, captured by `Arc`

**Choice.** `PoolState` is created at construction, captured by every gate, and
never looked up globally at flush time. The ledger lives behind an `RwLock`
inside the run.

**Why.** Two concurrent backtests must not share capital; a process-global pool
made that impossible.

**Cost.** Construction-time thread-local lookup, an `unsafe impl Sync` justified
by a single-thread execution contract, and a rule that warm-up must run on the
run's own thread.

## 12. Trait seams and a mirrored test tree

**Choice.** `OrderRouter`, `PriceSupplier`, `ContractBroker`, `PositionsTracker`;
tests live under `tests/` mirroring `src/`, with a generic CRUD macro and JSON
scenario cases.

**Why.** Live-gateway smoke tests were slow, flaky and could not express failure
modes. The seams make the engine deterministic; the mirrored tree keeps test
code out of production files.

**Cost.** More upfront interfaces, fakes that can drift from reality, and a
scenario runner that is deliberately sequential.

## 13. Private strategies, generated public skeleton

**Choice.** The public repo is produced by a marker-based patch export that
strips private regions and regenerates entry points; strategies never leave the
private tree.

**Why.** The framework is worth sharing; the alpha is not.

**Cost.** Two trees to keep honest, generated files that must compile after
stripping, and a leak audit that has to be maintained alongside the code.

## 14. Two backtest lanes

**Choice.** `InMemory` for speed, `Db` for realism, sharing strategies and fill
models.

**Why.** Parameter sweeps cannot afford a database round trip per bar; parity
checks need the real CRUD path.

**Cost.** The lanes are not bit-identical, and bugs can hide in the difference.

---

## What I would revisit

- **`order_ref` is stringly-typed.** A small enum or a typed key would remove the
  most error-prone convention in the system.
- **Hard-coded SGD and account id.** They are constants in several modules; a
  `RunConfig` would be cleaner.
- **`unsafe impl Sync` for `PoolState`.** It is justified by the run contract,
  but the justification lives in a comment, not in the type system.
- **Thread-per-contract.** Fine now; the first thing to redesign at scale.
- **Global controller latch.** Correct for one process, hostile to embedding.
- **Documentation drift.** The docs are now part of the reviewed tree, but
  nothing fails the build when they fall behind; a link/example check in CI
  would help.
