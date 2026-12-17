# Data plane: ring, producers, consumers

Live bars move through three things: one single-producer/multi-consumer ring per
subscription, one producer thread that fills them, and consumers that drain them
into Postgres and into strategies.

## The SPMC ring

Each `DataSubscription` (instrument + what-to-show) owns a ring of 128 slots.
The market-data thread is the only writer; every consumer keeps its own cursor
and pops independently, so a slow consumer neither blocks the producer nor the
other consumers. A push that finds the ring full is retried a bounded number of
times and then dropped — the ring is a decoupling buffer, not a queue with
guaranteed delivery, and its capacity is what bounds how far behind a consumer
can fall before it sees a gap.

## Producers

The bot's contract set is the union of what every strategy asks for plus the
contracts needed for prices and FX. Duplicates collapse on `DataSubscription`, so
each instrument is subscribed once no matter how many strategies use it.

One OS thread (`grp_prod`) owns every stream. It builds its own
`current_thread` Tokio runtime and awaits the async bar streams on it
(`block_on`), publishing each closed bar to the grid every 5 seconds and
pushing it into that subscription's ring. Waiting is suspending the runtime,
not parking a kernel thread.

The loop never blocks on a consumer: it pushes and moves on. Resubscription is
driven from the same thread after missed bars (`STALE_AFTER = 60 s`), and equities
start a little before the open so the first bar is not lost.

## Consumers

Two kinds of consumer drain the rings, and they are deliberately separate.
Bars arrive at 5 seconds and for the DB consumer, are aggregated to the storage timeframe (60 s for
FX, 300 s for equities) while for Strategy consumer, are aggregated to whatever timeframe each strategy asked for. 

### DB consumer

One synchronous thread drains every ring, aggregates bars to the storage
timeframe, updates the in-memory price cache, then fires a fire-and-forget
upsert with `rt_handle.spawn` onto the main runtime; a slow database therefore
delays storage but not trading. Because all DB consumers share one thread, one
slow table does not multiply into one slow thread per instrument.

### Strategy consumer

Each strategy has its own synchronous OS thread (`{name}_strat`; long names
are shortened and hashed to fit the 15-byte kernel limit — see
[the CPU-pinning roles](operations.md#threads-and-cpu-pinning)). It drains the
rings for its contracts, calls `on_bar_update` directly, and bridges the async
seams with `handle.block_on` (`OrderEngine::handle_bar_update_outcome`, warm-up
queries, cancellations). The thread owns no Tokio runtime; the handle points at
the main one.

If a strategy is slow, it can miss or delay the next bar, and that delay
compounds for that strategy. It does not affect the others: every strategy has
its own thread and its own ring cursors, so one heavy strategy cannot stall a
light one, and none of them can stall the DB consumer. The ring's fixed capacity
is the limit on how much slack exists before the producer starts dropping bars
for the slow consumer; proper backpressure accounting there is a known gap.

## Consolidator and prices

Consumers do not read the ring directly for prices. The consolidator sits in
front of it and memoises: 15 minutes for a current price, 60 seconds for a
strategy's base-currency value (`sgd`), and a 5-day / 100-entry contract-details cache. It also
owns the session calendar: equities 09:30–16:30 New York on a 5-minute grid,
options 09:00–16:00, FX Sunday 17:00 to Friday 17:00, with New York holidays and
Good Friday excluded. That calendar is what decides whether "the last bar" is
current or stale.

## Drawbacks

- A missed bar is silent; only the consumer's missed-bar count reveals it
    - Notably, if a warning shows, it simply means that for that "round" of polling, no bar arrived (but the bar might very well arrive and be drained on the next poll)
- Tick-level data is not supported yet, but if needed, requires little engineering to incorporate (just update the subscription call site, and pass the config to the strategy consumer function)
