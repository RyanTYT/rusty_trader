# AGENTS.md — operational rules for agents working in this repo

## NEVER READ .env FILES — NO PERMISSION

**Rule: agents have NO PERMISSION to read any `.env` file (any directory, any
naming variant). Credentials, DB URLs, API keys and secrets live there and are
the user's private property. If a task genuinely requires a value from a `.env`
file, STOP and ASK THE USER, clearly flagging what you need and why — before
any read attempt.** This includes indirect reads (`cat`, `grep`, `source`,
python dotenv loading, shell expansion of the file, copying it, printing it
with any tool). Derive connection strings from the user's explicit
instructions instead.

## Running long scripts: use opencode's native BACKGROUND FUNCTION

**Rule: run long work with the shell tool's built-in background option
(`background: true`). opencode then returns control automatically and notifies
you when the command actually finishes — you continue other work in the
meantime.**

Correct — the command itself goes in the background, verbatim, no shell tricks:
```
shell(command="PYTHONPATH=. .venv/bin/python -u study/.../script.py",
      background=true)
```
Then **do not wait for the user and do not poll**. Keep working or end your
response. When the completion notification arrives, read the artefacts then.

**Never do this — do not detach the process yourself:**
```bash
nohup .venv/bin/python -u script.py > /tmp/log.txt 2>&1 &   # WRONG
```
and then any of:
```bash
sleep 400; cat /tmp/log.txt     # WRONG — blocking turn burn
cat /tmp/log.txt               # WRONG — that's polling, and usually too early
```

**Why:** `nohup ... &` returns instantly, so the tool call "completes" while the
job is still running. That forces you into a sleep-and-poll loop, which burns
turns, usually returns before the work is done, and leaves you guessing whether a
process is alive. opencode's background function is precisely the feature that
handles this: it tracks the process and returns a notification on real
completion. Use that mechanism instead of hand-rolling detachment.

Also: keep `-u` (unbuffered) on any Python whose stdout is redirected, otherwise
output is block-buffered and a log looks empty while the job is healthy.

## Repo-specific gotchas that have cost real time (verify these before trusting a number)

1. **Daily panel: never use `uni.resample(Timeframe.daily())` for indicators.**
   It returns **1583 rows for 1443 sessions** — the ~140 half-day sessions emit a
   duplicate bucket. Any rolling indicator built on it is silently corrupt (it
   produced 0 setups once). Build the daily series as the last bar of each session:
   `uni.grid_close.groupby(level=0).last()` (+ `.max()` for high, `.min()` for low,
   `.sum()` for volume).
2. **`.loc[date]` on a `(et_date, mso)` MultiIndex returns a 1-row DataFrame, not
   a Series.** Use `.loc[(date, mso)]` or `.xs(date, level=0)`. This silently
   yields empty/NaN per-day slices and Nones instead of numbers.
3. **Date-constant features (breadth, market indices) have no cross-sectional IC**
   by construction — they are one number per slice. Report them as slice-constant
   instead of feeding them to a per-name ranker.
4. **2-D boolean masking (`df[m]` with a 2-D mask) can return a mostly-NaN ragged
   array.** `.stack()` the mask once and build an explicit index of the selected
   (date, asset) pairs; index from that thereafter.
5. **`stratlab.metrics.rust` Sharpe/Sortino are computed on per-bar percentage
   returns**, so they are scale-free but window-dependent and **not additive**
   across subperiods. Sub-universe H1/H2 runs are also cold-start (fresh 200-day
   SMA200 warmup), so their trade counts do not partition the full-sample run —
   pad the window when you need a fair gate.
6. zsh does **not** word-split unquoted variables — pass CLI args literally.
7. **Every performance report quotes Sortino alongside Sharpe** (both annualised). `met()`/`pretty()` already carry it; keep it in every table, README bullet, and user-facing summary, even when the table gets wider. This is now a contract: `playbooks/reporting.md` — including its **capital-base rule: `starting_equity` stays at the 100K base unless the user explicitly specified another figure.**
8. **Auxiliary minute-pivots have different date sets (half-days lack the 15:55 bar) — always `aux = aux.reindex(primary.index)` before `.iloc`-positioning.** Otherwise `iloc[j]` silently reads wrong dates and manufactures impossible values. And when numbers look insane, audit the analysis script's own alignment BEFORE blaming the data (`flow_mechanisms/THEORY_LEDGER.md` §7d-audit).

