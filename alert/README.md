# alert — Telegram alert bot

One process, two sources of alerts and a handful of commands:

- **Metric** alerts arrive from Alertmanager via `POST /alert` (Prometheus rules:
  `infra/prometheus/rules.yml`). These are digest-style: repeated occurrences
  edit one message and count themselves.
- **System** alerts come from the bot's own streams (a stream that dies is
  reported once and then parked). These are pinned while firing.
- Commands are driven by Telegram long-poll, journaled with an id before they
  run, and answered in place.

## Configuration

| env | meaning | default |
| --- | --- | --- |
| `TG_BOT_TOKEN` | BotFather token (required) | — |
| `TG_CHAT_ID` | the only chat the bot listens to (required) | — |
| `ALERT_TOKEN` | shared secret in the webhook URL; compose also substitutes it into the Alertmanager template | none (no check, startup warning) |
| `ALERT_BIND` | HTTP bind address | `0.0.0.0:8080` |
| `ALERT_DB` | sqlite path | `data/alert.db` |
| `PROM_URL` | Prometheus base URL | `http://prometheus:9090` |
| `DATABASE_URL` | Postgres for `/logs`, `/strategies` and log alerts | none (logged off) |
| `TG_API_BASE` | Bot API root, for smoke tests against a mock | `https://api.telegram.org` |
| `TRADING_API_URL` | trading app base URL for `/account` | `http://trading-bot:8000` |
| `TRADING_CONTAINER` | container `/restart` recycles | `autotrader-trading-trading-bot-1` |
| `DOCKER_SOCKET` | Docker API socket used by `/restart` and the container-epoch check | `/var/run/docker.sock` |
| `ALERT_LOG_REPEAT_SECS` | an identical ERROR log older than this posts a new message instead of editing | `3600` |
| `ALERT_EPOCH_CHECK_SECS` | how often the trading container identity is polled | `30` |
| `RUST_LOG` | log filter | `info,alert=debug` |

State lives in sqlite: `messages` (one row per fingerprint, editable Telegram
message id), `commands` (journal) and `meta` (Telegram update offset).

The bot is **DM-only**: it ignores group and channel traffic, serves exactly one
chat id, and publishes its command list with `setMyCommands` so Telegram shows
the "/" menu. `/help` also renders tap-able inline buttons.

## Running

```sh
# dev, on the host (needs PROM_URL pointing at a reachable Prometheus)
DATABASE_URL=postgresql://... TG_BOT_TOKEN=... TG_CHAT_ID=... cargo run

# in the stack
docker compose --env-file .env -f compose/monitoring.yml up -d
```

Dev builds use the overlay: `-f compose/monitoring.yml -f compose/monitoring.build.yml`.

Alertmanager must point its receiver at `http://alert:8080/alert?token=...`
(see `infra/alertmanager/alertmanager.example.yml`).

## Commands

- `/status` — process rows (threads, CPU, RSS, uptime, order-submit wire p99)
  plus **every** `hotpath_gauge`, discovered at query time so a new gauge needs
  no bot change; `bar_sub_errors_*` collapses into one row (`N series · Σ ·
  worst <contract>`) with a "Show contracts" / "Collapse" button that edits the
  pinned message to one row per contract, sorted by count. 60-minute
  sparklines on the first eight gauges.
- `/health` — Telegram `getMe`, Prometheus `/-/healthy`, sqlite counts and the
  roster (active strategies with no live thread are named), with timings.
- `/logs [level] [n]` — the most recent `logs.logs` rows, e.g. `/logs ERROR 40`.
- `/account` — broker header (account, net liquidation, total cash, and the
  base-currency **balance**, e.g. `SGD cash -5.00`; a `*` marks one backed out
  of the totals because the broker sent no balance row), a cash table per
  currency (broker vs book vs Δ, plus Δ valued in the account base currency and
  Σ|Δ|; the base comes from the server's `BASE_CURRENCY`, default SGD; the caption
  carries when the book was last written — the sync is boot-only), then a
  **reconciliation** table
  merged row by row on symbol + currency: broker qty, book qty, IBKR's raw
  `avg_cost`, our base-currency valuation and `Δ`, marked `✓ ok`, `⚠ mismatch`,
  `＋ broker-only`, `− book-only`; the caption carries the counts and Σ|Δ| in
  the base currency. The list shows top 5 by value with "Show all" / "Top 5"
  buttons that edit the same message in place; the toggle is also armed whenever
  strategy holdings would be omitted by the message length limit, and expands
  to show all of them. Below it base-currency equity per strategy (largest
  first, `?` when a
  valuation failed) and total vs hub. When IBKR does not answer the broker
  block is replaced by the error and the cash/equity halves still render. Needs
  `TRADING_API_URL` (default `http://trading-bot:8000`).
- `/strategies` — roster (`trading.strategy`) against the live threads hotpath
  reports: ✅ with CPU%, ❌ for a dead or missing thread. Thread names are capped
  at 15 bytes by Linux (`comm`), so the app names them via
  `helpers::thread_name::strategy_thread` (`example_sleeve_one` →
  `example_s~7965d`) and this crate mirrors that function byte for byte.
- `/restart [force]` — recycle the trading container through the Docker API,
  in two button steps ("Yes, restart" → "Restart now"). Refused inside a
  10-minute cooldown, and while any order is working unless `force`; the
  confirmation nonce is single-use and expires after 120 s. The name comes
  from `TRADING_CONTAINER`, never from the message. 120 s of METRIC alerts are
  suppressed afterwards so the boot does not page.
- `/cancel <id> [, <id> ...]` — mark open command(s) cancelled; commas or
  spaces, duplicates collapse, non-ids are reported back.

Commands render as Bot API 10.1 **rich messages** (native tables) via
`sendRichMessage`. If Telegram rejects the rich payload the bot retries once as
a `<pre>` text message; transport errors never retry, so a timeout cannot post
twice.
- `/help` — the list, with buttons.

Log alerting: the app's migration `20261209120000_logs_notify.sql` installs an
`AFTER INSERT ... WHEN (level IN ('WARN','ERROR'))` trigger that pg_notifies the
row id. The bot drains `id > cursor` (cursor in sqlite), alerts on ERROR with
dedupe by `(name, message)`, and polls every 30 s in case a notification is
missed. Log alerts keep the full message in sqlite, show a 700-character body
with a "Show more" / "Show less" button when it is longer, and edit the alert
in place on a press. `LOG_DB=false` turns the app-side write path off.

`/restart` needs the Docker socket mounted (compose does). Mounting it gives
this container root-equivalent power over the host daemon, so the command is
the only code path that touches it and it accepts no container name from input.

## Component preview (opt-in)

`tests` cannot assert what a Telegram client renders, so the preview is a
guided manual check: one message that embeds every interactive component the
bot can produce, with a numbered description of what each must do.

```sh
cd APP/alert
set -a; source ../.env; set +a        # the test reads TG_BOT_TOKEN / TG_CHAT_ID from the environment
cargo test --features preview preview -- --ignored --nocapture
```

The test passes on **delivery** and prints the message id plus the checklist;
whether the rendering is right is yours to confirm. It sends nothing when the
token or chat id is unset.

The message exercises: a rich table with caption, left/right column alignment,
heading levels, a footer, an external link, two working toggles over this same
message (Show all / Top 5 over 5 reconciliation rows and 12 holdings; Status ·
all / Status · top over the gauge table), a deliberately unregistered
`Restart?` prompt that must answer "confirmation expired" and restart nothing,
and the `/` command menu.

The in-place buttons only answer while the bot runs with the feature:

```sh
cargo run --features preview    # or: cargo build --features preview, then run the binary
```

Release builds omit the feature, and with it off the `pv:` / `sv:` callbacks
are dropped like any unknown payload.
