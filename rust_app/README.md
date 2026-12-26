# PWHL Analytics — Rust Web App (`rust_app/`)

High-performance, low-memory Rust rebuild of the PWHL Flask web application (`flask_app.py`) using **Axum**, **Tokio**, **Reqwest (rustls)**, **MiniJinja**, and **Moka**. Designed to comfortably fit within Render's 512 MB RAM tier (~30–60 MB RSS) while remaining 100% API-, HTML-, and CSV-compatible with the existing Flask app and frontend templates.

The existing Flask app in the repository root is completely untouched; `rust_app/` reuses `../templates/`, `../static/`, `../Teams.csv`, and `../models/xg_model.json` directly.

---

## Running Locally (Alongside Flask)

Prerequisites: Rust toolchain (`rustc` / `cargo`) and a `.env` file in the repository root containing `SUPABASE_URL` and `SUPABASE_KEY` (see `../.env.example`).

### Run on a separate port alongside Flask
```powershell
# Terminal 1 (existing Flask app on default port 8501):
python flask_app.py

# Terminal 2 (Rust app on port 8502):
cd rust_app
$env:PORT = "8502"
cargo run --release
```

Then open `http://localhost:8502/` (or `http://localhost:8502/health`).

### Environment Variables

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `SUPABASE_URL` | Yes | From `.env` | Supabase project URL |
| `SUPABASE_KEY` | Yes | Falls back to `SUPABASE_SERVICE_ROLE_KEY` / `SUPABASE_SERVICE_KEY` / `SUPABASE_ANON_KEY` | Supabase PostgREST API key |
| `PORT` | No | `8501` | TCP port to bind on `0.0.0.0` (Render sets `PORT` automatically) |
| `STRIPE_SECRET_KEY` | No | Unset | Enables `/coffee` donation buttons and `/api/stripe/create-checkout-session` |
| `STRIPE_CURRENCY` | No | `usd` | Stripe Checkout currency |
| `STRIPE_PRODUCT_NAME` | No | `PWHL Analytics - Coffee` | Stripe Checkout line item label |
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
   - `SUPABASE_URL`
   - `SUPABASE_KEY`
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
