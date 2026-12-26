# Multi-stage lean Linux release build for Render (targeting ~30-85 MB RSS)
# Build context should be the repository root (c:\Apps\PWHL):
#   docker build -f rust_app/Dockerfile -t pwhl-rust-app .

FROM rust:1-slim-bookworm AS builder

# C++ toolchain required to compile bundled DuckDB amalgamation cleanly
RUN apt-get update \
    && apt-get install -y --no-install-recommends g++ pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build/rust_app

# Cache dependency compilation separately from source changes
COPY rust_app/Cargo.toml rust_app/Cargo.lock* ./
RUN mkdir -p src && echo "fn main() {}" > src/main.rs \
    && cargo build --release \
    && rm -rf src

COPY rust_app/src ./src
# Touch main.rs so cargo rebuilds the real binary over the cached deps
RUN touch src/main.rs && cargo build --release

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /build/rust_app/target/release/pwhl_rust_app /app/pwhl_rust_app
COPY templates /app/templates
COPY static /app/static
COPY Teams.csv /app/Teams.csv
COPY models/xg_model.json /app/models/xg_model.json

ENV PORT=10000 \
    DATA_ROOT=/app \
    RUST_LOG=info,tower_http=info

EXPOSE 10000

CMD ["/app/pwhl_rust_app"]
