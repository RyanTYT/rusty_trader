#!/usr/bin/env bash
# Regenerate the rustdoc reference, then serve the book with live reload.
# Plain `mdbook serve` does not rebuild rustdoc, so `reference/…` links can go stale.
set -euo pipefail
cd "$(dirname "$0")/.."
./docs/build.sh
exec mdbook serve docs -p "${1:-3000}" -n 127.0.0.1
