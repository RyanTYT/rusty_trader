#!/usr/bin/env bash
# Build the mdbook, with the rustdoc reference copied in so the "reference/…"
# links in the guide resolve.
#
# The primary reference is the live build (`reference/trading_app`), because the
# guide walks `init_app` and the live modules. The replay build is published
# alongside it as `reference/trading_app_backtest`.
set -euo pipefail
cd "$(dirname "$0")/.."

SQLX_OFFLINE=true cargo doc --no-deps \
  -p trading-app -p crud_insertable -p crud_insertable_macro
rm -rf docs/src/reference
mkdir -p docs/src/reference
cp -R target/doc/trading_app target/doc/crud_insertable target/doc/crud_insertable_macro \
      target/doc/static.files target/doc/src docs/src/reference/

SQLX_OFFLINE=true cargo doc --no-deps -p trading-app --features backtest
mkdir -p docs/src/reference/trading_app_backtest
cp -R target/doc/trading_app/. docs/src/reference/trading_app_backtest/

mdbook build docs
