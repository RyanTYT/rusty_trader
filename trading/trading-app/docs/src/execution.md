# Execution and the OMS

Execution is split into three pieces: an **order engine** that turns strategy
outcomes into IBKR orders, an **order-update stream** that turns IBKR events into
database transactions, and a **syncer** that replays broker state once at boot
(after every process start). All three write through the same handlers, so live
and recovery paths cannot drift.

## Orders

`OrderEngine` is a namespace struct, not an owner: it carries no pool, no
runtime handle and no broker. Every entry point is an `async fn` that takes the
`PgPool` and a `&Weak<T>` broker per call (`place_order`, `place_order_checked`,
`place_orders`, `cancel_orders`, `handle_bar_update_outcome`,
`on_new_qty_diff_for_strat`), so the engine owns no lifecycle and fire-and-forget
work is a plain `tokio::spawn` on the caller's runtime. Passing the pool by
value is a refcount bump, not a connection copy.

`OrderIBKR` pairs a `Contract` with an `Order` and a parent index. Its equality
is deliberately suffix-insensitive: `order_ref` is truncated at the first `:` so
`"strat:123.4"` and `"strat"` are the same order. That is what lets a parked
order be matched against the working order it becomes.

Placement:

- `place_order` allocates an id through the `OrderRouter`, submits, and writes an
  **optimistic open-order row** keyed by `(perm_id = -1, order_id)` before IBKR
  confirms. It returns the id immediately.
- `place_orders` links bracket legs by `references_parent_order` and rewrites
  each leg's `parent_id`; if the head fails, the batch aborts, later legs are
  logged.
- `place_order_checked` returns `Err` instead of panicking when the client is
  dead; the unchecked variant still panics, because a dead client at that point
  is a programming error.

Cancellation is always attempted **before** placement for the same bar, so the
broker never briefly holds both the old and the new position.

## Reconciliation and funding

`PendingDbQuery` is the engine's slow path:

1. Read the strategy's target differences (`get_target_pos_diff_by_strat`).
2. Read its working orders and overlay parked orders from redb.
3. Ask `requires_reconciliation`: is every target difference already covered by
   working quantity? If yes, do nothing.
4. Build one `FxFundingPlan` from the collated stock **and** option diffs —
   `CASH:` rows are the shared cash budget, and closing sales can fund openings
   in either asset class.
5. Run each ready batch through `on_new_qty_diff_for_strat`.
6. Place root FX orders directly; park anything that is only partially funded.

`on_new_qty_diff_for_strat` is where sizing happens. It looks up working orders
under the **head order's** `order_ref` (bare `strategy` for closes and FX roots,
`strategy:price` for openings), computes signed current exposure as
`(|Σqty| − Σfilled) × sign(Σqty)`, then:

- target 0 → cancel everything;
- opposite sign or over-sized → cancel everything, resubmit the full target;
- under-sized → submit the residual;
- equal → nothing.

The `order_ref` convention is load-bearing and stringly-typed; it is the main
sharp edge of this subsystem.

## The order-update stream

`OrderUpdateStreamController` is a process singleton. It owns one OS thread
(`order_update_stream`) that runs its own `current_thread` Tokio runtime,
opens a private 2-connection `PgPool`, and awaits the async account order
stream. Each event is awaited straight into `on_order_update_received` — no
channel, no per-event thread, no dispatch task. If the subscription errors or
returns `None`, the loop sleeps briefly and keeps polling; shutdown is a watch
channel awaited in the same `select!`.

Routing:

| Event | Handler |
|---|---|
| `OrderStatus::Submitted` | `order_status::submitted` (read-only consistency check) |
| `OrderStatus::PendingCancel / Cancelled / Inactive / ApiCancelled` | `order_status::cancelled` (delete both tables) |
| `OpenOrder::Submitted / PreSubmitted` | `open_order::submitted` (replace optimistic row) |
| `ExecutionData` | `execution::on_execution_update` |
| `CommissionAndFeesReport` | `commission_report::on_commission_update` |

`open_order::submitted` validates the contract through `ContractBroker`, then in
one transaction deletes `(-1, order_id)` and inserts the acknowledged row. It is
idempotent: a replay leaves one row.

## One fill, one transaction

`on_execution_update` validates the contract and the asset type synchronously,
resolves the strategy, then spawns a task that owns a single `DbTxn`:

1. Reject a duplicate `execution_id` (silent no-op; IBKR re-sends).
2. `read_for_update` the open order by `(perm_id, order_id)`; this serialises
   concurrent fills for the same order.
3. If there is no open order: insert the transaction, apply both position deltas
   (instrument and `CASH:<currency>`), commit, then run the strategy hook and
   release parked orders.
4. If there is an open order: update or delete it, insert the transaction,
   apply the same deltas, commit, then hooks and release.

The following rules are in place:

- **Full fill** is `cumulative_quantity == ⟨order quantity⟩`; the row is deleted.
  There is no over-fill check.
- **Partial fill** keeps the row and stores
  `filled = max(existing, cumulative_quantity)`; the position moves by the
  execution's `shares`, not by the cumulative. IBKR's cumulative is authoritative
  for the counter because a reconnect can deliver a fill whose earlier partials
  were never seen.
- **Cash**: position rows whose `stock` is `CASH:<currency>` are cash balances;
  for non-FX strategies an instrument position named `FX:a:b` is rewritten to
  `CASH:a` before the delta is applied.

Hooks and parked-order placement happen **after** commit. A failed write rolls
the whole group back; the hook never fires for a fill that was not persisted.

## Commissions

Commission reports are staged in `trading.staged_commissions`, not applied
directly. SQL triggers merge them into the transaction row:

- the `try_apply` trigger locks the transaction row (`SELECT … FOR UPDATE`) and
  overwrites `fees` with the latest report;
- if the transaction does not exist yet, the row stays staged;
- when the transaction is inserted, a data-modifying CTE applies the latest staged
  fee and deletes only the rows it applied.

Last report wins. The race that matters is a commission arriving while its fill is
still uncommitted: `FOR UPDATE` cannot see a row another transaction has inserted
but not committed, so the commission would find nothing, the fill's insert trigger
would find no staged fee, and the commission would never be applied. The fix is an
**execution-id lock**: `pg_advisory_xact_lock(hashtextextended(NEW.execution_id, 0))`
is taken in the `BEFORE INSERT` trigger on `stock_transactions` and
`option_transactions` and again at the top of `try_apply_commission_to_transaction`.
Both sides serialise on the same execution id, so whichever arrives second sees
the other's committed row.

## Drawbacks

- `order_ref` parsing is a string protocol shared across strategies, the engine
  and the parked-order store. It is the most likely source of future bugs.
- A dead client panics in `place_order`; only the checked variant is safe.
- Over-fills are not detected; the code trusts IBKR's cumulative quantity (though I doubt this ever happens in reality)
- The controller is a process global, which makes two engines in one process
  impossible (intentional, but it also means tests must exercise the handlers
  directly rather than the controller).
