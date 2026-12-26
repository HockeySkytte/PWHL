# PWHL Analytics — Rust Web App (`rust_app/`)

High-performance, low-memory Rust web server for PWHL Analytics using **Axum**, **Tokio**, **DuckDB (Parquet)**, **Reqwest (rustls)**, **MiniJinja**, and **Moka**. Designed to comfortably fit within Render's 512 MB RAM tier (~40–105 MB RSS) with sub-5ms queries over Cloudflare R2-hosted Parquet snapshots (with optional Supabase PostgREST fallback).

`rust_app/` reuses `../templates/`, `../static/`, `../Teams.csv`, and `../models/xg_model.json` directly.

---

## Running Locally

Prerequisites: Rust toolchain (`rustc` / `cargo`). Run against either local `data_parquet/` (via `python scripts/export_parquet_duckdb.py`) or live Cloudflare R2 (`https://data.hockey-statistics.com/pwhl`):

```powershell
cd rust_app
$env:PORT = "8502"
$env:PWHL_PARQUET_BASE_URL = "https://data.hockey-statistics.com/pwhl"
cargo run --release
```

Then open `http://localhost:8502/` (or `http://localhost:8502/health`).

### Environment Variables

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `PWHL_PARQUET_BASE_URL` | Recommended | Unset | Public HTTPS base URL for Parquet snapshots (e.g. `https://data.hockey-statistics.com/pwhl`). Synced to local disk via ETag/If-None-Match on boot, every `PWHL_PARQUET_REFRESH_SECS`, and on `POST /api/report/reload`. |
| `PWHL_DATA_BACKEND` | No | `auto` | `auto` (DuckDB if `PWHL_PARQUET_BASE_URL` or local `data_parquet/` exists, else Supabase), `duckdb`, or `supabase` |
| `PWHL_PARQUET_REFRESH_SECS` | No | `1800` | Background ETag check interval (seconds) for remote Parquet updates (`0` disables) |
| `DUCKDB_MEMORY_LIMIT` | No | `150MB` | DuckDB memory limit |
| `DUCKDB_THREADS` | No | `2` | DuckDB worker threads |
| `SUPABASE_URL` / `SUPABASE_KEY` | Optional | Unset / `.env` | Only needed if `PWHL_DATA_BACKEND=supabase` (not needed on Render when using Cloudflare R2!) |
| `PORT` | No | `8501` | TCP port to bind on `0.0.0.0` (Render sets `PORT` automatically) |
| `STRIPE_SECRET_KEY` | No | Unset | Enables `/coffee` donation buttons and `/api/stripe/create-checkout-session` |
| `PWHL_DISABLE_PREWARM` | No | `0` | Set to `1` to skip background schedule prewarm for seasons 11 & 8 on startup |
| `DATA_ROOT` | No | Auto-detected (`..` or `.`) | Directory containing `templates/`, `static/`, `Teams.csv`, `models/xg_model.json` |
| `RUST_LOG` | No | `info,tower_http=info` | Tracing filter level |

### Development & Tests
```powershell
cd rust_app
cargo check
cargo test
```

---

## Deploying on Render

### Option A: Docker (Recommended — fastest cold starts, smallest image)
1. Create a new **Web Service** on Render pointing to this repository.
2. Set **Environment** to **Docker**.
3. Set **Dockerfile Path** to `rust_app/Dockerfile` and **Docker Context Directory** to `.` (repository root, so `templates/`, `static/`, `Teams.csv`, and `models/xg_model.json` are copied into the runtime image).
4. Set environment variables in Render Dashboard:
   - `PWHL_PARQUET_BASE_URL=https://data.hockey-statistics.com/pwhl` *(no R2 API keys needed — Render only reads public Parquet files!)*
   - `STRIPE_SECRET_KEY` (optional)
5. Set **Health Check Path** to `/health`.

### Option B: Native Rust Build on Render
- **Root Directory**: `.` (repository root)
- **Build Command**: `cargo build --release --manifest-path rust_app/Cargo.toml`
- **Start Command**: `./rust_app/target/release/pwhl_rust_app`
- **Health Check Path**: `/health`

---

## Architecture Highlights
- **Single Shared Compact Store (`src/store/analytics.rs`)**: Eliminates the 3× duplicate Python copies of `pwhl_pbp` + `pwhl_lineups` across `report_data.py` and `player_pages_api.py`. Strings are interned (`Sym(u32)`), PostgREST pages stream in 4-page waves under a single-flight `Semaphore(1)` gate, and snapshots refresh atomically (`1800s` TTL or `POST /api/report/reload`).
- **Bounded Memory Caches (`moka`)**: Schedule games (60s active / 600s historical), game summaries (256 entries), player profiles (1024 entries), game bundles (64 entries), Line Tool shifts/PBP, and proxied images (16 MB byte-weighted cap).
- **Direct Template Reuse (`minijinja`)**: Renders all 10 existing Flask Jinja2 templates verbatim with zero edits, including a safe `url_for('static', ...)` global.
- **Native Rust xG & Zone Engine (`src/domain/`)**: Evaluates `models/xg_model.json` (35-feature logistic regression) and `static/zones.json` (58 rink polygons) natively with zero Python/ML overhead.
