# Building these docs

The guide links to rustdoc at `reference/…`. That directory is generated, not
committed (`docs/src/reference/` is gitignored), so a plain `mdbook build` or
`mdbook serve` will leave those links stale or broken.

Use the wrappers:

- `./docs/build.sh` — `cargo doc` for `trading-app` plus the two `crud_*` crates,
  copies the output to `docs/src/reference/`, then runs `mdbook build`.
- `./docs/serve.sh [port]` — the same, then `mdbook serve` on `127.0.0.1:3000`.

Requires `mdbook` and `mdbook-mermaid`:

```sh
brew install mdbook
cargo install mdbook-mermaid --locked
```
