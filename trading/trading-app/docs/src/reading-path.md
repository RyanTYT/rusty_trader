# Reading path — follow `init_app`

`init_app` is the whole live system in one function: it connects to IB Gateway, opens the parked-order store, builds the strategy roster, wires the bar rings, reconciles against the broker, allocates capital, starts the order stream, and warms each strategy up. Everything else is reachable from there.

Each step below links to the rustdoc page for that item; every rustdoc page has a **[src]** link in its header that jumps to the exact source line.

## The spine

1. **Connect** — [`init_app`](reference/trading_app/init_app/fn.init_app.html) starts with
   [`connect_to_client_with_retry`](reference/trading_app/init_app/fn.connect_to_client_with_retry.html),
   client id `0` (the master session that also owns the order-update subscription).
2. **Parked orders** — [`OrderStore::open`](reference/trading_app/execution/fx_backed_up_order/struct.OrderStore.html)
   opens the redb file named by `ORDERS_FILE_PATH`.
3. **Order engine** — [`OrderEngine::new`](reference/trading_app/execution/order_engine/struct.OrderEngine.html)
   is just `(pool, handle)`; IBKR and the store are passed per call, so the engine owns no lifecycle.
4. **Roster** — [`init_strategies`](reference/trading_app/init_app/fn.init_strategies.html) builds the
   [`StrategyParameters`](reference/trading_app/init_app/struct.StrategyParameters.html) list and
   `create_or_ignore`s every strategy row.
5. **Trading hours** — [`IbkrContractScheduler::new`](reference/trading_app/schedule/contract_scheduler/struct.IbkrContractScheduler.html)
   plus `add_all_schedules`; IBKR contract details become UTC intervals.
6. **Bar plane** — [`MarketDataHandler::new`](reference/trading_app/market_data/handler/struct.MarketDataHandler.html)
   then `load_all_subscription_producers`: one producer thread per [`DataSubscription`](reference/trading_app/market_data/handler/struct.DataSubscription.html),
   one SPMC ring per subscription.
7. **Read facade** — [`Consolidator::new`](reference/trading_app/market_data/consolidator/struct.Consolidator.html)
   wraps the handler with memoised prices, contracts and strategy values.
8. **Execution events** — one `SpmcRingBuffer<ExecutionData, 64, 1>` per strategy, then
   [`SyncerEngine::new`](reference/trading_app/execution/syncer/struct.SyncerEngine.html) and the three
   [`SyncOps`](reference/trading_app/execution/syncer/trait.SyncOps.html) passes (executions, open orders, positions).
9. **Capital** — [`fund_strategies`](reference/trading_app/helpers/allocator/fn.fund_strategies.html)
   runs on a blocking thread; the fund ledger is armed later, in warm-up.
10. **Order updates** — [`OrderUpdateStreamController::new`](reference/trading_app/execution/order_update_stream/controller/struct.OrderUpdateStreamController.html)
    takes the IBKR subscription and dispatches status/open-order/execution/commission events.
11. **Warm-up** — [`StrategyExecutor::warm_up_data`](reference/trading_app/strategy/strategy/trait.StrategyExecutor.html)
    per strategy, on the consolidator.
12. **Consumers** — [`StrategyDataBundler::hook_strategy`](reference/trading_app/market_data/consumer/strategy_consumer/struct.StrategyDataBundler.html)
    connects bar consumers and the execution-event consumer to the strategy, engine and store.
13. **State** — the result is [`ApplicationState::IbkrState`](reference/trading_app/init_app/enum.ApplicationState.html)
    holding [`IbkrState`](reference/trading_app/init_app/struct.IbkrState.html)
    (consolidator, strategy handlers, controller), which the HTTP server reads through.

## Where to branch off

- **Bars and prices** → [`market_data`](reference/trading_app/market_data/index.html): producer, consumers, handler, consolidator.
- **Orders and fills** → [`execution`](reference/trading_app/execution/index.html): `OrderEngine`, the four event handlers, `SyncerEngine`, `OrderStore`.
- **Strategy contract** → [`strategy`](reference/trading_app/strategy/strategy/trait.StrategyExecutor.html): `on_bar_update`, `BarUpdateOutcome`, `StrategyDetails`.
- **Persistence** → [`database`](reference/trading_app/database/index.html): `DbTxn`/`DbDirect`, `DbTables`, `CRUD`.
- **Replay** → [Backtesting](backtesting.md); the `backtester` module is only compiled with the `backtest` feature, so it is absent from the default rustdoc build.

## Why the guide is separate

Rustdoc shows one item at a time; it cannot render an annotated copy of a function with links on each line. This chapter is the narrative equivalent: the order is the call order, and each step links to the item. If the code order changes, update this page — it is the one place that asserts a reading sequence.
