# Lifecycle and operations

The trading process is expected to run for weeks across IBKR's nightly restarts,
gateway disconnects and market closures. Most of the operational design is about
making those events boring.

## Boot order

`init_app` wires the live process in a deliberate order:

1. Connect the IBKR client (client id 0; retries with 30 s sleeps).
2. Open the parked-order store (redb).
3. Build the strategy roster and ensure its `trading.strategy` rows exist.
4. Start the contract scheduler, market-data handler and consolidator.
5. Create the per-strategy execution-event rings and run the boot replay
   (syncer): executions, open orders, positions — through the same handlers
   as live.
6. Allocate fund capital and arm the ledger.
7. Start the order-update controller, warm up strategies and attach consumers.

Nothing trades before step 7, and step 5 means the database already matches the
broker before the first bar is processed. A gateway reconnect restarts the whole
app through the supervisor, so the replay always runs from a clean start.

## The supervisor

`run_program` alternates between "broker available" and "broker unavailable":

- it initialises the application behind `with_gateway_retry`;
- publishes a weak `ApplicationState` for the HTTP server;
- selects on the next maintenance window, connection alerts and termination
  signals;
- tears everything down through `async_drop` (stop the order stream, join the
  producers/consumers, wait for the consolidator's last strong reference);
- restarts on market-hours instability, outside-hours, broken pipe or the APAC
  session; SIGINT/SIGTERM are terminal.

IBKR's weekly maintenance window (Friday 23:00 → Saturday 03:00 Eastern) is
modelled explicitly; outside it, an unstable connection still triggers a fresh
gateway session.

## Teardown

`OrderUpdateStreamController::async_drop` resets the process-global latch, sends
shutdown over the watch channel its loop selects on, and joins the OS thread via
`spawn_blocking`.
Every `MarketDataProducer` and consumer has a signal-only `Drop` plus an
`async_drop` that actually joins. Teardown order matters: handlers drop before
the consolidator, because weak references would otherwise panic.

## Threads and CPU pinning

The process owns a small, fixed set of OS threads: the main thread (with the
order-update controller on the same core), `grp_prod` (all market-data
subscriptions), one grouped db consumer, one `{name}_strat` thread per live
strategy, and the HTTP server on its own thread. `helpers::cpu_affinity` pins
them once at boot against the process affinity mask and logs the result:

| role | core (n = usable CPUs) |
|------|------------------------|
| main + `order_update_stream` | 0 |
| `grp_prod` | 1 |
| grouped db consumer | 2 |
| strategy threads | `3 ..= n-2`, round-robin by name |
| HTTP server | `n-1` |

Below five CPUs the producer and the db consumer share a core before any
strategy does. The container's cpuset (`DB_CPUSET`, `TRADING_CPUSET`,
`MONITORING_CPUSET`) is the outer layer and must be satisfiable, otherwise
`docker compose up` aborts before the app starts. `log_plan` warns with any
sharing; `pin_strategy` warns when two strategies land on one core. See
[Architecture](architecture.md#concurrency-and-blocking).

## Deployment

The repository ships Docker stacks rather than a single compose file:

- `compose/trading.yml` — database, IB Gateway, trading bot, hotpath console;
- `compose/platform.yml` — backend, LLM service, scraper and their volumes;
- `compose/monitoring.yml` — Prometheus, Alertmanager, Grafana;
- `compose/tests.yml` — test database, backtester and optimizer jobs.

`scripts/up.sh <stack>` creates the shared network and starts a stack. Release
and deploy are separate: `scripts/release.sh` builds immutable tags into a
bundle, `scripts/deploy.sh` copies it to the host, switches the active symlink
and starts the stacks in order; `scripts/rollback.sh` reverses it.

## Observability

- The bot exposes Prometheus metrics (order submissions, wire latency, target
  diffs, FX plan shape, bar arrival lag) and serves a small read-only HTTP API:
  current price, contracts, FX rate, strategy value, health.
- `hotpath` instruments hot spans; the console container attaches to the bot's
  network namespace for profiling.
- Logs go through `tracing` with a pretty layer for humans and a compact layer
  for IBKR messages. A `ChannelLayer` forwards `WARN` and above to
  `logs.logs` (writing to Postgres via `init_db_logger`) so the alert bot can
  read them; `LOG_DB=false` disables the DB write path.

## Operational constraints

- The database pool is the only shared mutable resource; sessions are short and
  are never held across IBKR calls.
- The IBKR client is a singleton with client id 0. A second controller in the
  same process is refused.
- The order-update controller must be dropped asynchronously; dropping it
  synchronously leaves the subscription thread running.
- `sync_timeout` is no longer used by production code (it is kept as a test
  helper / re-export): a blocking call could not be cancelled, so timeouts now
  wrap futures instead of leaking worker threads.

## Failure modes seen in practice

| Symptom | Cause | Response |
|---|---|---|
| No bars after a gateway restart | Subscription silently dead | Producer resubscribes after 12 missed bars; supervisor restarts the whole app if the client is gone |
| Positions drift after a reconnect | Missed executions/orders while offline | Boot replay (syncer) reruns after the supervisor restarts the app, through the live handlers |
| Cash-negative funding | Parked orders released against a stale balance | Release happens only after the fill transaction commits; the balance is re-read inside it |
| Duplicate transaction rows | IBKR resends an execution | Duplicate `execution_id` check inside the fill transaction |
