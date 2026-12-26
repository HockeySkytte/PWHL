# Multi-stage lean Linux release build for Render (targeting ~40-105 MB runtime RSS, <2 GB build RAM)
# Uses official prebuilt libduckdb.so (no C++ compilation -> fast builds & zero OOM on Render).
# Build context is the repository root (`.`):
#   docker build -f rust_app/Dockerfile -t pwhl-rust-app .

FROM rust:1-slim-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

# Download prebuilt libduckdb.so matching libduckdb-sys 1.20001.0 (DuckDB v2.0.1)
RUN mkdir -p /usr/local/lib/duckdb \
    && curl -fsSL https://install.duckdb.org/v2.0.1/duckdb-shared-libs-linux-amd64.tar.gz \
       | tar -xz -C /usr/local/lib/duckdb \
    && cp /usr/local/lib/duckdb/libduckdb.so /usr/local/lib/libduckdb.so

ENV DUCKDB_LIB_DIR=/usr/local/lib/duckdb \
    DUCKDB_INCLUDE_DIR=/usr/local/lib/duckdb \
    CARGO_BUILD_JOBS=2

WORKDIR /build/rust_app

# Cache dependency compilation separately from source changes
COPY rust_app/Cargo.toml rust_app/Cargo.lock* rust_app/build.rs ./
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

COPY --from=builder /usr/local/lib/libduckdb.so /usr/local/lib/libduckdb.so
RUN ldconfig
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
