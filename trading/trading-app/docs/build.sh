#!/usr/bin/env bash
# Build the mdbook, with the rustdoc reference copied in so the "reference/…"
# links in the guide resolve.
set -euo pipefail
cd "$(dirname "$0")/.."
SQLX_OFFLINE=true cargo doc --no-deps \
  -p trading-app -p crud_insertable -p crud_insertable_macro \
  --features trading-app/backtest
rm -rf docs/src/reference
mkdir -p docs/src/reference
cp -R target/doc/trading_app target/doc/crud_insertable target/doc/crud_insertable_macro \
      target/doc/static.files target/doc/src docs/src/reference/
mdbook build docs
