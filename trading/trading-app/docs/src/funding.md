# Funding and FX

A strategy's target book says what it wants to hold. It does not say what it can
afford, in which currency, or in what order. Funding is the layer that turns
targets into executable orders without letting the account go cash-negative
mid-flight.

## Cash is a position

Cash is stored as an ordinary row in the current-positions table whose `stock` is
`CASH:<currency>` (for example `CASH:USD`) and whose `quantity` is the available
balance. Two consequences:

- Funding decisions are queries over the same table as instrument positions.
- Every fill updates the instrument position and its cash leg in the **same
  transaction**, so the two cannot diverge.

The cash row's own `currency` column is the account base (`BASE_CURRENCY`,
default SGD), a quirk that predates multi-currency support and is preserved for
compatibility.

## Building a plan

`get_fx_attachments` receives the strategy's target-vs-current differences and
returns an `FxFundingPlan`:

- `order_batches` — ready-to-place groups (`[head, legs…]`);
- `root_orders` — standalone FX orders that fund another batch;
- `parked_orders` — orders that cannot be funded yet.

Classification:

- `CASH:` rows contribute their positive balance to that currency's budget and
  otherwise ignore `qty_diff`.
- A target is **closing** when the current position and the target move in
  opposite directions (`current != 0 && current * qty_diff < 0`). The closing
  quantity is `min(|qty_diff|, |current|)`; the remainder opens a new position.
- Closing orders are limit orders at the position's average price (market if the
  average is zero); opening orders are market orders.
- Reconciling a flat target against a flat position produces a zero-quantity,
  non-transmitting batch — a deliberate no-op that keeps the pipeline uniform.

Funding tries, in order: the opening's own currency budget; other currencies
(largest base value first, emitting a root `Sell` FX order); a same-currency
closing sale; and finally one cross-currency closing with a single FX leg. The
first three are one hop; deeper chains are not attempted. Everything uses an
epsilon of `1e-9`.

An opening that is fully covered becomes a ready batch. A partially funded one is
parked. An unfunded one is dropped with an error — **openings require 100 % of
their notional in cash, including sells**, because the account trades cash
equities rather than margin.

## Order references

The plan encodes state in `order_ref`:

| Order | `order_ref` | Why |
|---|---|---|
| Opening head | `"{strategy}:{price}"` | The price is the reference for later funding; the suffix is also the parked-store key. The `":{price}"` portion is later stripped on order submission |
| Closing head | `"{strategy}"` | Matches the working orders it replaces. |
| FX root | `"{strategy}"` | Executed immediately. |

When the engine reconciles a batch, it looks up working and parked orders under
the **head's** reference, so an opening is matched against its own suffixed key
while a close is matched against the bare strategy. `OrderIBKR` equality ignores
the suffix, which lets a parked order be recognised once IBKR acknowledges it.

## Settling the hub's debit

`__unallocated__` is the funding hub. Its `CASH:` rows can be negative when a
previous pass converted more than it held. `flush_hub_debit` clears that debit
from the hub's own positive balances before allocating: non-base-currency debts
first, largest debt from the largest positive balance, one market order at a
time, with the row re-read after each fill. A source is never drained below
zero, so the operation is leverage-neutral.

IBKR charges every FX commission in the base currency, so each conversion adds
a cost in the base currency that the cash rows do not see during the run. The
pass accumulates `fee = 0.20 bp of trade value, USD 2.00 minimum` (converted
with the USD/base rate) for the orders it submits, and once the
non-base-currency debts are cleared it settles the base-currency side with a
single top-up order sized to cover its own commission:

- below roughly USD 100k notional the USD 2.00 minimum binds:
  `q = deficit + 2 USD in the base currency`;
- above it the bps term binds: `q = deficit / (1 − 0.00002)`.

With nothing to allocate (no funded strategy outside `unknown` and the hub), a
failing flatten is logged and the pass proceeds instead of failing.

## Parking

Orders that cannot be funded are serialised into redb (`OrderStore`), keyed by
the bare strategy name. After any fill commits, the handler calls
`place_backed_up_orders`: it reads the strategy's cash row, walks the parked
orders in order, and releases whatever the new balance covers
(`remove_all_valid_orders` parses the limit price from `order_ref`, applies the
option multiplier, and stops when the budget is exhausted). Released orders get
the bare strategy as `order_ref` and are submitted; failures are re-parked.

## The fund layer

The fund layer runs several sleeves against one pool. `PoolState` is **per
run**, not process-global:

- It is created lazily by `FundGate::new` on the constructing thread; a
  thread-local holds the current run only during construction.
- Gates capture an `Arc<PoolState>`; every later use (flushes, reallocation)
  goes through that `Arc`, never through TLS. Two backtests on two threads are
  therefore independent.
- The ledger lives inside the run behind an `RwLock`. It is armed once during
  sleeve warm-up, with capital derived from the sleeves'
  `get_strategy_sgd_value` and residual `0`; each sleeve's share is
  `capital / N`.
- Month-end reallocation moves each sleeve's base-currency cash row
  (`CASH:<base>`) toward its equal share.

The interior mutability assumes the run's single-thread execution contract; the
`unsafe impl Sync` in `fund_gate.rs` documents why that is sound.

## Drawbacks

- The allocator is the most intricate code in the system; the epsilon rules and
  funding ladder are easy to break and are covered by scenario cases for exactly
  that reason.
- Only one FX hop; a chain of three currencies is not funded automatically.
- Identifier names keep the `sgd` suffix (`abs_delta_sgd`,
  `get_strategy_sgd_value`, `sgd_topup_qty`) although the base itself is
  `BASE_CURRENCY` (default SGD).
- Sells require full cash coverage, which is conservative and occasionally
  leaves profitable rotations parked.
