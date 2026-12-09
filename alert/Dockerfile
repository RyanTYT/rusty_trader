# Build the bot with the same base image as the trading app (rust 1.92).
FROM rust:1.92-bookworm AS builder
WORKDIR /app

# Cache dependencies: a stub main compiles every crate we depend on.
COPY Cargo.toml ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && touch src/lib.rs \
 && cargo build --release && rm -rf src

COPY src ./src
RUN cargo build --release

FROM debian:trixie-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/alert /usr/local/bin/alert
ENV ALERT_DB=/data/alert.db ALERT_BIND=0.0.0.0:8080 RUST_LOG=info
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["alert"]
