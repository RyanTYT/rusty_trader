# Decisions and trade-offs

Many decisions were made along the way - whether to use a combined table for Stock and Options;
whether to use async or sync design; what DB crate to use; how to design the BarUpdateOutcome; 
how to subscribe to and distribute data, etc, etc. Alas, here are seven that I think either were
particularly interesting, or a decision learned from an experience.

## 1. CRUD magic

**Choice**: 

As with basically any other app today, a database is used, and as with any other app,
the basic CRUD operations are probably required on every table. Rather than have 200+
lines of boilerplate code for each table (and there are *many* tables), I designed a 
macro for which one defines primary keys via `Option`-ness. So, non-primary keys will
all be Optionals.

**Why not an ORM**:

I used an ORM back in Y1 of my university days, but didn't find they were much more
useful than writing the sql query yourself. "Oh, but the ORM can optimise your query!".
Well, a fun fact about sqlx is that it caches the queries for me so it basically does the
efficiency work already, while sql query wise, it is my understanding that ORMs don't contribute
much in that regard, not to mention that once the sql query gets more complex, the ORM all
but fails to be a decent alternative.

**Benefits:**

- One macro to rule them all: just one macro to call on the CRUD and it initialises all 
  the boilerplate SQL code
- More complex queries could simply be defined on the impl itself
- Compile-time checks with sqlx queries

**Costs:**

- took a while to design the full macro, even with AI's help
- Lifetimes leak into call sites (`CRUD<'a, …>`), two handles from one
session cannot be alive at once, and the macro cannot express a join. 

## 2. Optimistic open-order rows

**Choice:**

When the order engine submits an open order to IBKR, it simultaneounly writes a new 
row to the OpenOrders table with `(order_perm_id = -1, order_id)`. I initially thought 
this wasn't necessary, but this is actually basically necessary for correctness. In 
handle_bar_update_outcome, when it handles the PendingDbQuery arm, it checks the tables
for open orders, if the open order hadn't received an ack, there would be no open order
stored, and a duplicate open order would be sent. This, thus, acts as an internal ledger.

**Benefits:**

The benefits are more so an avoidance of the costs:

- without this, duplicate open orders are very likely to occur, resulting in very wrong positions

**Costs:** 

- Slightly more annoying code: every reader must understand `-1`. The parked-order path and the
reconciler both special-case it
- When updating from the ack, one has to delete the row and add it (because one cannot update primary key of a row)

## 3. Split stock and option tables, runtime dispatch

**Choice:** 

When trying to incorporate multiple asset types, one has a choice - attributes as colums
or incorporated directly into the stock name string. I know many implementations do the latter.
However, with a DB, searching then adds another layer of inconvenience - one cannot easily directlyquery for a particular strike price for an option or a particular expiry date for an option. Thus,
I deemed the option attributes *must-be queryable* attributes and why I needed those columns. Why they are a different table? - I was betting that the options table is likely to get clogged up with
a lot of data if ever used and so it would be better to separate the 2 for clarity and not to
muddy the waters between the 2.

Two physical tables per concept (`current_*`, `target_*`, `open_*_orders`, `*_transactions`), 
an interface enum selected by `AssetType`, and `DbError::KeyVariantMismatch` when 
a key's variant does not match the table.

An option's identity is `(stock, primary_exchange, currency, expiry,
strike, multiplier, option_type)`; a stock's is the first three.

**Benefits:**

- Good indexes for the tables
- No wastage of space with NULLs
- The recombination of the tables under the exposed surface largely mitigates the cost of more verbose/harder to follow code

**Costs:**

- Runtime dispatch where a compile-time one would be nicer; a wrong
`AssetType` is a runtime error, not a compile error.
- Migrations double, and every new concept must be added in both shapes or explicitly documented as stock-only.

## 4. Commissions applied by SQL triggers

**Choice:**

As far as I could tell, there were 2 broad solutions for this, to either implement
this in the DB directly, or match internally, tracking using internal structures.
However, doing the latter would incur a persistence cost. Let's say a commission report came,
but not the execution report, and the system crashes unexpectedly. Using this latter solution,
the DB would be completely empty and one would have no trace of a transaction even happening.
The former solution, however, has a much better chance of at least the commission being recorded.

Yet, even implementing in the DB has different routes. A tempting solution for me was to implement
as another sql call right after insertion. If it was done this way, that would mean at every point,
one would have to find every point of insertion of the execution or otherwise and add this code.

Notably, with a separate table staged_commissions, that exists solely to stage commissions for the
execution report, a directly designed trigger on the table fixes the issues elegantly:

- the trigger acquires a lock: `pg_advisory_xact_lock(hashtextextended(NEW.execution_id, 0))` based on the execution id
- Commission reports are staged in `trading.staged_commissions`; 
trigger on the transaction tables merges them, and a trigger on the staging table
applies to an existing transaction. Latest report wins.
- ordering is now serial for a particular execution id!

**Costs**
- Business logic in SQL, invisible to the Rust type system
- Additional lock on the recording path

## 5. Trait seams and a mirrored test tree

**Choice:**

Define the client's capabilities as traits — `PriceSource`,
`ContractBroker`, `MarketDataFeed`, `OrderFeed`, `PositionsTracker`,
`OrderRouter`, `DataBroker` — and build the consolidator and the order engine
against them. Each defined trait on the client represents the scope of functions
required to be implemented for any new broker.


**Benefits:**
- Tests live under `tests/` mirroring `src/`, with one `FakeClient`
implementing every trait and JSON scenario cases.
- Backtester basically implements its own custom Client that impl all the traits and
  everything flows easily from there.
- If new broker interfaces are ever required, the implementation surface should be 
  clear and simple to understand
- The generics used (instead of dyn) allows for Rust's generic monomorphisation to
  abstract the code into a zero-cost abstraction without any runtime vtable cost
  (at the cost of some compile-time)

**Costs:**
- More interfaces

Take a look at:
The same three implementations everywhere: `Arc<Client>` live,
`Arc<BacktestClient>` in replay, `Arc<FakeClient>` in tests. See
[Code architecture](code-architecture.md) for the trait table and what is built
on it.

## 6. Zero-copy by default: borrow, don't clone

**Choice:**

Every internal boundary takes data by reference. Trait methods that used to
consume a `Contract` take `&Contract` (`ContractBroker::get_validated_contract`,
`ContractBroker::get_contract_details`, `StrategyBrokerCore::validate_contract`),
the order engine keeps borrowed `&OrderIBKR` rows and only clones the single
copy that a database row must own, and clients/consolidators travel as `Arc` or
`Weak` handles rather than being cloned per call. `PgPool` is passed by value
because a pool handle is already an `Arc` inside — moving it copies a refcount,
not a connection.

The `Contract` type is the one that hurts most: it carries a `Ticker`, a
`ContractDetails`-sized surface and combo legs, so a deep clone on the hot bar
path is a real allocation storm. Where a clone survives it is deliberate: the
optimistic open-order row owns its contract because the row outlives the call,
and parked orders own theirs because redb persists them.

**Benefits:**

- No accidental deep copy at a call site the caller cannot see; a signature
  that says `&Contract` cannot quietly cost an allocation.
- The async rewiring made the compiler enforce this: borrowed futures need
  lifetimes, so any place that "worked" only because of a clone now fails to
  compile instead of silently copying.
- `tokio::spawn` of fire-and-forget work receives `Arc`/`Weak` handles, which
  is what makes `Send + 'static` cheap to satisfy.

**Costs:**

- Lifetimes leak into async signatures; `Send` bounds on boxed futures become
  boilerplate (the price memo needs a boxed `PriceFut` for exactly this reason).
- A few sites still clone where `'static` is unavoidable, and that asymmetry
  needs a comment so it does not look like an oversight.

Take a look at:
`docs/src/code-architecture.md` (the trait table) and
[Execution](execution.md) for the per-call `pool`/`&Weak<T>` contract.

## 7. Async IBKR waits, synchronous strategies

**Choice:**

`ibapi` is compiled with its `async` feature (`=6.1.0`, no default features).
Every thread that waits on the broker owns a `current_thread` Tokio runtime:
the main thread (bootstrap and supervisor), the bar producer (`grp_prod`), the
order-update controller (`order_update_stream`), and the HTTP server
(`Trading Bot Server`). The controller awaits the account order stream and then
awaits each handler directly in the same loop — no channel, no per-event thread,
no dispatch task.

The strategy layer stays synchronous: one OS thread per strategy spins its ring
cursors and calls `on_bar_update` as a plain `fn`. Where it needs async work
it bridges with `handle.block_on` (`OrderEngine::handle_bar_update_outcome`,
warm-up queries, cancellations). The grouped DB consumer is also a synchronous
loop; it spawns its writes onto the main runtime handle with `rt_handle.spawn`.

**Why:**

- Async gives broker waits real timeouts and cancellation. A blocking call
  cannot be cancelled, so the old `sync_timeout` leaked a thread per timeout.
- `current_thread` runtimes keep every event loop on one known OS thread, which
  is what makes the [CPU layout](operations.md#threads-and-cpu-pinning) hold —
  a multi-threaded pool would run tasks wherever it liked.
- Strategies keep the benefits of plain synchronous code: no async colour
  propagation into strategy logic, readable backtraces, a deterministic order
  per contract, and tests that drive the same code under `spawn_blocking`.

**Costs:**

- `Handle::block_on` panics on a Tokio worker, so strategy threads must own no
  runtime and `on_bar_update` must never run on a runtime thread.
- Two worlds meet at the strategy boundary, so the bridge stays explicit: the
  `Handle` is passed in, not stored in a global.
