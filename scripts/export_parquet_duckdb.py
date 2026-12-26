"""Export the 8 PWHL web-app Supabase tables to ZSTD Parquet + DuckDB View Catalog.

Decouples `rust_app` from Supabase by storing all 8 core web-app tables in
columnar, ZSTD-compressed, pre-sorted Parquet files under `data_parquet/` with
a lightweight DuckDB SQL `VIEW` catalog (`data_parquet/pwhl.duckdb`, < 1 MB).

Supports both local Parquet paths (default) and remote HTTPS / Cloudflare R2
URLs via `--base-url https://...` so switching to R2 is a single command.

Usage:
  python scripts/export_parquet_duckdb.py --verify
  python scripts/export_parquet_duckdb.py --views-only
  python scripts/export_parquet_duckdb.py --views-only --base-url https://pub-xxx.r2.dev/pwhl
  python scripts/export_parquet_duckdb.py --query "SELECT season, COUNT(*) FROM pwhl_pbp GROUP BY 1"
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT_DIR = REPO_ROOT / "data_parquet"
ROW_GROUP_SIZE = 25_000
PAGE_SIZE = 1000

# ---------------------------------------------------------------------------
# Explicit PyArrow schemas & optimal DuckDB zone-map sort keys for all 8 tables
# ---------------------------------------------------------------------------
# Keeping explicit types guarantees:
#   - Nullable integer columns NEVER turn into float64 / "35.0" strings.
#   - Float columns whose first rows happen to be whole numbers stay float64.
#   - All-null optional columns (e.g. zone entries/exits) retain proper SQL types.
#   - ISO dates (`game_date`, `updated_at`) stay UTF-8 strings matching PostgREST JSON.

TABLE_SPECS: list[dict[str, Any]] = [
    {
        "name": "pwhl_teams",
        "category": "reference",
        "fetch_order": "id.asc",
        "sort_keys": ["id"],
        "schema": [
            ("id", pa.int64()),
            ("name", pa.string()),
            ("nickname", pa.string()),
            ("team_code", pa.string()),
            ("logo", pa.string()),
            ("color", pa.string()),
            ("updated_at", pa.string()),
        ],
    },
    {
        "name": "pwhl_players",
        "category": "reference",
        "fetch_order": "player_id.asc",
        "sort_keys": ["player_id"],
        "schema": [
            ("player_id", pa.int64()),
            ("first_name", pa.string()),
            ("last_name", pa.string()),
            ("name", pa.string()),
            ("jersey_number", pa.int64()),
            ("position", pa.string()),
            ("team_id", pa.int64()),
            ("updated_at", pa.string()),
        ],
    },
    {
        "name": "pwhl_tracked_games",
        "category": "tracking_meta",
        "fetch_order": "game_id.asc",
        "sort_keys": ["season", "game_id"],
        "schema": [
            ("game_id", pa.int64()),
            ("season", pa.string()),
            ("state", pa.string()),
            ("game_date", pa.string()),
            ("home_team", pa.string()),
            ("away_team", pa.string()),
            ("home_code", pa.string()),
            ("away_code", pa.string()),
            ("periods_tracked", pa.string()),
            ("pbp_video_url", pa.string()),
            ("pbp_events_total", pa.int64()),
            ("pbp_events_with_video_time", pa.int64()),
            ("shifts_count", pa.int64()),
            ("official_game_sec", pa.int64()),
            ("tracked_game_sec", pa.int64()),
            ("video_coverage_ratio", pa.float64()),
            ("updated_at", pa.string()),
        ],
    },
    {
        "name": "pwhl_lineups",
        "category": "core",
        "fetch_order": "id.asc",
        "sort_keys": ["season", "game_id", "venue", "name"],
        "schema": [
            ("id", pa.int64()),
            ("game_id", pa.int64()),
            ("game_date", pa.string()),
            ("team", pa.string()),
            ("team_color", pa.string()),
            ("venue", pa.string()),
            ("number", pa.int64()),
            ("name", pa.string()),
            ("position", pa.string()),
            ("toi", pa.int64()),
            ("competition", pa.string()),
            ("season", pa.string()),
            ("state", pa.string()),
            ("updated_at", pa.string()),
        ],
    },
    {
        "name": "pwhl_pbp",
        "category": "core",
        "fetch_order": "id.asc",
        "sort_keys": ["season", "game_id", "event_id"],
        "schema": [
            ("id", pa.int64()),
            ("game_id", pa.int64()),
            ("event_id", pa.int64()),
            ("game_date", pa.string()),
            ("timestamp", pa.string()),
            ("event", pa.string()),
            ("team", pa.string()),
            ("venue", pa.string()),
            ("team_home", pa.string()),
            ("team_away", pa.string()),
            ("period", pa.string()),
            ("perspective", pa.string()),
            ("strength", pa.string()),
            ("p1_no", pa.string()),
            ("p1_name", pa.string()),
            ("p2_no", pa.string()),
            ("p2_name", pa.string()),
            ("p3_no", pa.string()),
            ("p3_name", pa.string()),
            ("g_no", pa.string()),
            ("goalie_name", pa.string()),
            ("home_players", pa.string()),
            ("home_players_names", pa.string()),
            ("away_players", pa.string()),
            ("away_players_names", pa.string()),
            ("x", pa.float64()),
            ("y", pa.float64()),
            ("xg", pa.float64()),
            ("score_state", pa.string()),
            ("box_id", pa.string()),
            ("competition", pa.string()),
            ("season", pa.string()),
            ("state", pa.string()),
            ("updated_at", pa.string()),
            ("video_time", pa.float64()),
            ("video_url", pa.string()),
            ("shift_index", pa.int64()),
            ("home_goalie", pa.string()),
            ("away_goalie", pa.string()),
        ],
    },
    {
        "name": "pwhl_shifts",
        "category": "core",
        "fetch_order": "id.asc",
        "sort_keys": ["season", "team", "game_id", "shift_index"],
        "schema": [
            ("id", pa.int64()),
            ("shift_index", pa.int64()),
            ("game_id", pa.int64()),
            ("season", pa.string()),
            ("state", pa.string()),
            ("team", pa.string()),
            ("player_id", pa.string()),
            ("players_numbers", pa.string()),
            ("goalie_id", pa.int64()),
            ("period", pa.int64()),
            ("duration", pa.float64()),
            ("strength_state", pa.string()),
            ("video_start", pa.float64()),
            ("video_end", pa.float64()),
        ],
    },
    {
        "name": "pwhl_zone_time",
        "category": "zone_time",
        "fetch_order": "game_id.asc,team.asc,period.asc,strength.asc",
        "sort_keys": ["season", "game_id", "team", "period", "strength"],
        "schema": [
            ("game_id", pa.int64()),
            ("season", pa.string()),
            ("state", pa.string()),
            ("team", pa.string()),
            ("team_name", pa.string()),
            ("period", pa.string()),
            ("strength", pa.string()),
            ("live_s", pa.float64()),
            ("oz_s", pa.float64()),
            ("nz_s", pa.float64()),
            ("dz_s", pa.float64()),
            ("oz_pct", pa.float64()),
            ("nz_pct", pa.float64()),
            ("dz_pct", pa.float64()),
            ("entries_for", pa.int64()),
            ("entry_carry", pa.int64()),
            ("entry_pass", pa.int64()),
            ("entry_dump", pa.int64()),
            ("entry_controlled_pct", pa.float64()),
            ("entries_against", pa.int64()),
            ("exits_for", pa.int64()),
            ("exit_carry", pa.int64()),
            ("exit_pass", pa.int64()),
            ("exit_clear", pa.int64()),
            ("exit_failed", pa.int64()),
            ("exit_controlled_pct", pa.float64()),
        ],
    },
    {
        "name": "pwhl_zone_time_players",
        "category": "zone_time",
        "fetch_order": "game_id.asc,team.asc,player_id.asc",
        "sort_keys": ["season", "game_id", "team", "player_id"],
        "schema": [
            ("game_id", pa.int64()),
            ("season", pa.string()),
            ("state", pa.string()),
            ("team", pa.string()),
            ("player_id", pa.int64()),
            ("number", pa.int64()),
            ("name", pa.string()),
            ("position", pa.string()),
            ("unit", pa.string()),
            ("live_on_ice_s", pa.float64()),
            ("oz_s", pa.float64()),
            ("nz_s", pa.float64()),
            ("dz_s", pa.float64()),
            ("oz_pct", pa.float64()),
            ("nz_pct", pa.float64()),
            ("dz_pct", pa.float64()),
            ("ev5v5_live_s", pa.float64()),
            ("ev5v5_oz_pct", pa.float64()),
            ("ev5v5_dz_pct", pa.float64()),
            ("entries", pa.int64()),
            ("entry_carry", pa.int64()),
            ("entry_pass", pa.int64()),
            ("entry_dump", pa.int64()),
            ("exits", pa.int64()),
            ("exit_carry", pa.int64()),
            ("exit_pass", pa.int64()),
            ("exit_clear", pa.int64()),
            ("exit_failed", pa.int64()),
        ],
    },
]

TABLE_SPEC_BY_NAME: dict[str, dict[str, Any]] = {s["name"]: s for s in TABLE_SPECS}


# ---------------------------------------------------------------------------
# Supabase credential loading & concurrent REST pagination
# ---------------------------------------------------------------------------

def load_supabase_creds() -> tuple[str, str]:
    """Load `(SUPABASE_URL, SUPABASE_KEY)` from env or fallback `.env` files."""
    url = (os.environ.get("SUPABASE_URL") or "").strip().rstrip("/")
    key = ""
    for env_k in ("SUPABASE_SERVICE_ROLE_KEY", "SUPABASE_SERVICE_KEY", "SUPABASE_KEY", "SUPABASE_ANON_KEY"):
        val = (os.environ.get(env_k) or "").strip()
        if val and "your-" not in val:
            key = val
            break
    if url and "your-" not in url and key:
        return url, key

    candidates = [
        REPO_ROOT / ".env",
        Path(r"C:\Apps\NHL\.env"),
        Path(r"C:\Apps\Community\.env"),
    ]
    re_url = re.compile(r'SUPABASE_URL\s*=\s*"?([^"\s]+)')
    re_key = re.compile(r'SUPABASE_(?:SERVICE_ROLE_KEY|SERVICE_KEY|ANON_KEY|KEY)\s*=\s*"?([^"\s]+)')
    for path in candidates:
        if not path.is_file():
            continue
        txt = path.read_text(encoding="utf-8", errors="ignore")
        mu = re_url.search(txt)
        mk = re_key.search(txt)
        if mu and mk and "your-" not in mu.group(1) and "your-" not in mk.group(1):
            return mu.group(1).rstrip("/"), mk.group(1)

    raise RuntimeError(
        "SUPABASE_URL and SUPABASE_KEY must be set in environment or .env to export from Supabase."
    )


def make_http_session(pool_size: int = 16) -> requests.Session:
    sess = requests.Session()
    adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
    sess.mount("https://", adapter)
    sess.mount("http://", adapter)
    return sess


def fetch_table_rows(
    sess: requests.Session,
    sb_url: str,
    sb_key: str,
    table: str,
    fetch_order: str,
    workers: int = 8,
) -> list[dict[str, Any]]:
    """Fetch every row of a Supabase table via deterministic ordered pagination."""
    base = f"{sb_url}/rest/v1/{table}"
    headers = {
        "apikey": sb_key,
        "Authorization": f"Bearer {sb_key}",
        "Range-Unit": "items",
    }

    # Probe exact row count
    probe = sess.get(
        base,
        params={"select": "*", "order": fetch_order},
        headers={**headers, "Prefer": "count=exact", "Range": "0-0"},
        timeout=30,
    )
    probe.raise_for_status()
    cr = probe.headers.get("Content-Range", "")
    total = 0
    if "/" in cr:
        try:
            total = int(cr.split("/", 1)[1])
        except ValueError:
            total = 0
    if total <= 0:
        return []
    if total == 1:
        data = probe.json()
        return data if isinstance(data, list) else []

    offsets = list(range(0, total, PAGE_SIZE))

    def _fetch_page(offset: int) -> list[dict[str, Any]]:
        rng = f"{offset}-{offset + PAGE_SIZE - 1}"
        for attempt in range(4):
            try:
                resp = sess.get(
                    base,
                    params={"select": "*", "order": fetch_order},
                    headers={**headers, "Range": rng},
                    timeout=45,
                )
                if resp.status_code == 416:
                    return []
                resp.raise_for_status()
                page = resp.json()
                return page if isinstance(page, list) else []
            except Exception:
                if attempt == 3:
                    raise
                time.sleep(0.5 * (attempt + 1))
        return []

    rows: list[dict[str, Any]] = []
    max_workers = max(1, min(workers, len(offsets)))
    wave_size = max_workers * 2
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for i in range(0, len(offsets), wave_size):
            wave = offsets[i : i + wave_size]
            for page in pool.map(_fetch_page, wave):
                if page:
                    rows.extend(page)
    return rows


# ---------------------------------------------------------------------------
# Strict PyArrow typed conversion & ZSTD Parquet writing
# ---------------------------------------------------------------------------

def _coerce_int(v: Any) -> int | None:
    if v is None or v == "":
        return None
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return int(v)
    try:
        return int(str(v).strip())
    except ValueError:
        try:
            return int(float(str(v).strip()))
        except ValueError:
            return None


def _coerce_float(v: Any) -> float | None:
    if v is None or v == "":
        return None
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return float(v)
    try:
        return float(str(v).strip())
    except ValueError:
        return None


def _coerce_str(v: Any) -> str | None:
    if v is None:
        return None
    if isinstance(v, str):
        return v
    return str(v)


def rows_to_arrow_table(rows: list[dict[str, Any]], spec: dict[str, Any]) -> pa.Table:
    """Convert raw PostgREST JSON rows into a strictly-typed, sorted PyArrow Table."""
    schema_cols: list[tuple[str, pa.DataType]] = list(spec["schema"])
    known_names = {name for name, _ in schema_cols}

    # Preserve any extra columns added in Supabase later without losing data
    extra_cols: list[str] = []
    if rows:
        for k in rows[0].keys():
            if k not in known_names:
                extra_cols.append(k)

    arrays: list[pa.Array] = []
    fields: list[pa.Field] = []

    for col_name, dtype in schema_cols:
        if pa.types.is_integer(dtype):
            vals = [_coerce_int(r.get(col_name)) for r in rows]
        elif pa.types.is_floating(dtype):
            vals = [_coerce_float(r.get(col_name)) for r in rows]
        else:
            vals = [_coerce_str(r.get(col_name)) for r in rows]
        arrays.append(pa.array(vals, type=dtype))
        fields.append(pa.field(col_name, dtype, nullable=True))

    for col_name in extra_cols:
        vals = [_coerce_str(r.get(col_name)) for r in rows]
        arrays.append(pa.array(vals, type=pa.string()))
        fields.append(pa.field(col_name, pa.string(), nullable=True))

    table = pa.Table.from_arrays(arrays, schema=pa.schema(fields))

    # Sort for optimal DuckDB Parquet row-group min/max zone-map pruning
    sort_keys = [k for k in spec["sort_keys"] if k in table.column_names]
    if sort_keys and table.num_rows > 1:
        table = table.sort_by([(k, "ascending") for k in sort_keys])

    return table


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def export_tables(
    out_dir: Path,
    table_names: list[str] | None = None,
    workers: int = 8,
) -> dict[str, dict[str, Any]]:
    """Export requested Supabase tables to ZSTD Parquet files in `out_dir`."""
    sb_url, sb_key = load_supabase_creds()
    out_dir.mkdir(parents=True, exist_ok=True)
    sess = make_http_session(pool_size=max(16, workers * 2))

    specs = (
        [TABLE_SPEC_BY_NAME[t] for t in table_names]
        if table_names
        else list(TABLE_SPECS)
    )

    manifest_tables: dict[str, dict[str, Any]] = {}
    t_all = time.perf_counter()

    print(f"Exporting {len(specs)} Supabase tables -> {out_dir} (ZSTD, row_group_size={ROW_GROUP_SIZE:,})", flush=True)
    for spec in specs:
        name = spec["name"]
        t0 = time.perf_counter()
        rows = fetch_table_rows(sess, sb_url, sb_key, name, spec["fetch_order"], workers=workers)
        t_fetch = time.perf_counter() - t0

        table = rows_to_arrow_table(rows, spec)
        out_path = out_dir / f"{name}.parquet"
        tmp_path = out_dir / f".{name}.parquet.tmp"
        pq.write_table(
            table,
            tmp_path,
            compression="zstd",
            row_group_size=ROW_GROUP_SIZE,
            use_dictionary=True,
            write_statistics=True,
        )
        os.replace(tmp_path, out_path)

        size_bytes = out_path.stat().st_size
        t_tot = time.perf_counter() - t0
        print(
            f"  {name:24s} | {table.num_rows:8,d} rows | {table.num_columns:2d} cols | "
            f"{size_bytes / 1024.0:8.1f} KB | fetch={t_fetch:.2f}s total={t_tot:.2f}s",
            flush=True,
        )
        manifest_tables[name] = {
            "file": f"{name}.parquet",
            "category": spec["category"],
            "rows": table.num_rows,
            "columns": table.num_columns,
            "bytes": size_bytes,
            "sort_keys": spec["sort_keys"],
            "sha256": _sha256_file(out_path),
        }

    # Merge into existing manifest if exporting a subset
    manifest_path = out_dir / "manifest.json"
    existing_tables: dict[str, Any] = {}
    if table_names and manifest_path.is_file():
        try:
            existing_tables = json.loads(manifest_path.read_text(encoding="utf-8")).get("tables") or {}
        except Exception:
            existing_tables = {}
    existing_tables.update(manifest_tables)

    total_rows = sum(v["rows"] for v in existing_tables.values())
    total_bytes = sum(v["bytes"] for v in existing_tables.values())
    manifest = {
        "exported_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "compression": "zstd",
        "row_group_size": ROW_GROUP_SIZE,
        "duckdb_version": duckdb.__version__,
        "pyarrow_version": pa.__version__,
        "total_rows": total_rows,
        "total_bytes": total_bytes,
        "total_mb": round(total_bytes / (1024.0 * 1024.0), 3),
        "tables": existing_tables,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

    print(
        f"Export complete: {total_rows:,} total rows, {total_bytes / (1024.0 * 1024.0):.2f} MB "
        f"in {time.perf_counter() - t_all:.2f}s -> {manifest_path}",
        flush=True,
    )
    return existing_tables


# ---------------------------------------------------------------------------
# DuckDB View Catalog setup (modeled on C:\Apps\halo\setup_duckdb.py)
# ---------------------------------------------------------------------------

def _source_uri(out_dir: Path, table_name: str, base_url: str | None) -> str:
    if base_url:
        return f"{base_url.rstrip('/')}/{table_name}.parquet"
    return (out_dir / f"{table_name}.parquet").resolve().as_posix()


def refresh_views(
    out_dir: Path = DEFAULT_OUT_DIR,
    db_path: Path | None = None,
    base_url: str | None = None,
) -> list[tuple[str, str, str]]:
    """Create or replace all 8 Parquet SQL `VIEW`s + `_catalog` in `data_parquet/pwhl.duckdb`."""
    t0 = time.perf_counter()
    db_file = db_path or (out_dir / "pwhl.duckdb")
    db_file.parent.mkdir(parents=True, exist_ok=True)

    specs: list[tuple[str, str, str]] = []
    for spec in TABLE_SPECS:
        name = spec["name"]
        if not base_url and not (out_dir / f"{name}.parquet").exists():
            continue
        specs.append((name, spec["category"], _source_uri(out_dir, name, base_url)))

    if not specs:
        raise RuntimeError(f"No Parquet files found in {out_dir}. Run without --views-only first.")

    con = duckdb.connect(str(db_file))
    try:
        if base_url:
            con.execute("INSTALL httpfs; LOAD httpfs;")

        existing_views = {
            r[0]
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main' AND table_type = 'VIEW'"
            ).fetchall()
        }
        target_names = {s[0] for s in specs} | {"_catalog"}
        for stale in sorted(existing_views - target_names):
            con.execute(f'DROP VIEW IF EXISTS "{stale}"')

        for vname, _, uri in specs:
            escaped = uri.replace("'", "''")
            con.execute(
                f'CREATE OR REPLACE VIEW "{vname}" AS SELECT * FROM read_parquet(\'{escaped}\')'
            )

        catalog_rows_sql = ",\n    ".join(
            f"('{vn}', '{cat}', '{uri.replace(chr(39), chr(39) * 2)}')"
            for vn, cat, uri in specs
        )
        con.execute(
            f"""
            CREATE OR REPLACE VIEW "_catalog" AS
            SELECT * FROM (VALUES
                {catalog_rows_sql}
            ) AS t(view_name, category, source_uri)
            """
        )
        con.execute("CHECKPOINT")
    finally:
        con.close()

    sz_kb = db_file.stat().st_size / 1024.0
    print(
        f"Refreshed {len(specs)} Parquet views + `_catalog` -> {db_file} "
        f"({sz_kb:.1f} KB, DuckDB {duckdb.__version__}, {time.perf_counter() - t0:.2f}s)",
        flush=True,
    )
    return specs


def verify_and_benchmark(out_dir: Path = DEFAULT_OUT_DIR, db_path: Path | None = None) -> int:
    """Open `pwhl.duckdb` in `read_only=True`, print counts, sizes, `DESCRIBE` schemas, & benchmarks."""
    db_file = db_path or (out_dir / "pwhl.duckdb")
    print(f"\n=== VERIFYING {db_file} (read_only=True) ===", flush=True)
    sz_kb = db_file.stat().st_size / 1024.0
    print(f"DuckDB catalog size: {sz_kb:.1f} KB (< 1,024 KB gate: {'PASS' if sz_kb < 1024.0 else 'FAIL'})")

    con = duckdb.connect(str(db_file), read_only=True)
    try:
        cat_rows = con.execute("SELECT view_name, category, source_uri FROM _catalog").fetchall()
        print(f"Total Parquet views in `_catalog`: {len(cat_rows)}")
        print(f"\n{'View':26s} | {'Category':14s} | {'Rows':>10s} | {'Cols':>4s} | {'Parquet KB':>10s}")
        print("-" * 76)

        total_rows = 0
        total_bytes = 0
        schemas: dict[str, list[tuple[str, str]]] = {}
        for vname, cat, _ in cat_rows:
            n_rows = con.execute(f'SELECT COUNT(*) FROM "{vname}"').fetchone()[0]
            desc = con.execute(f'DESCRIBE "{vname}"').fetchall()
            schemas[vname] = [(r[0], r[1]) for r in desc]
            pq_path = out_dir / f"{vname}.parquet"
            pq_bytes = pq_path.stat().st_size if pq_path.is_file() else 0
            total_rows += n_rows
            total_bytes += pq_bytes
            print(f"{vname:26s} | {cat:14s} | {n_rows:10,d} | {len(desc):4d} | {pq_bytes / 1024.0:10.1f}")
        print("-" * 76)
        print(f"{'TOTAL':26s} | {'8 tables':14s} | {total_rows:10,d} | {'':>4s} | {total_bytes / 1024.0:10.1f} ({total_bytes / (1024.0*1024.0):.2f} MB)")

        print("\n=== DUCKDB VIEW SCHEMAS (DESCRIBE) ===")
        for vname, cols in schemas.items():
            col_str = ", ".join(f"{c}: {t}" for c, t in cols)
            print(f"\n[{vname}] ({len(cols)} cols):\n  {col_str}")

        print("\n=== BENCHMARKS (read_only=True) ===", flush=True)

        # Benchmark 1: Full AnalyticsSnapshot PBP load (cold + warm)
        pbp_sql = """
            SELECT game_id, event_id, game_date, timestamp, event, team, venue,
                   team_home, team_away, period, strength, score_state,
                   p1_name, p2_name, p3_name, goalie_name,
                   home_players_names, away_players_names, x, y, xg, box_id,
                   season, state, video_time, video_url, shift_index
            FROM pwhl_pbp
            WHERE event IN ('Shot','Goal','Block','Miss','Penalty','Penaltyshot')
            ORDER BY game_date ASC, game_id ASC, event_id ASC
        """
        t0 = time.perf_counter()
        n_pbp = len(con.execute(pbp_sql).fetchall())
        dt_b1_cold = (time.perf_counter() - t0) * 1000.0
        t0 = time.perf_counter()
        con.execute(pbp_sql).fetchall()
        dt_b1_warm = (time.perf_counter() - t0) * 1000.0
        print(f"1. Analytics PBP full load ({n_pbp:,} rows): cold={dt_b1_cold:.1f} ms | warm={dt_b1_warm:.1f} ms")

        # Benchmark 2: Line Tool per-(team, season) shifts slice (tests zone-map pruning!)
        lt_sql = """
            SELECT shift_index, game_id, period, season, state, team,
                   player_id, goalie_id, duration, strength_state
            FROM pwhl_shifts
            WHERE season = '2025/2026' AND team = 'MTL'
        """
        t0 = time.perf_counter()
        n_lt = len(con.execute(lt_sql).fetchall())
        dt_b2_cold = (time.perf_counter() - t0) * 1000.0
        t0 = time.perf_counter()
        con.execute(lt_sql).fetchall()
        dt_b2_warm = (time.perf_counter() - t0) * 1000.0
        print(f"2. Line Tool shifts slice (2025/2026 MTL, {n_lt:,} rows): cold={dt_b2_cold:.1f} ms | warm={dt_b2_warm:.1f} ms")

        # Benchmark 3: Shifts TOI full aggregation (was ~15.8s cold on Supabase!)
        toi_sql = """
            SELECT season, state, game_id, player_id, goalie_id, duration, strength_state
            FROM pwhl_shifts
        """
        t0 = time.perf_counter()
        n_sh = len(con.execute(toi_sql).fetchall())
        dt_b3 = (time.perf_counter() - t0) * 1000.0
        print(f"3. Full pwhl_shifts scan ({n_sh:,} rows): {dt_b3:.1f} ms")

        # Benchmark 4: Game bundle 5-table slice for game_id = 349
        t0 = time.perf_counter()
        g_pbp = len(con.execute("SELECT * FROM pwhl_pbp WHERE game_id = 349 ORDER BY event_id").fetchall())
        g_lin = len(con.execute("SELECT * FROM pwhl_lineups WHERE game_id = 349").fetchall())
        g_sh = len(con.execute("SELECT * FROM pwhl_shifts WHERE game_id = 349 ORDER BY period, shift_index").fetchall())
        g_ztp = len(con.execute("SELECT * FROM pwhl_zone_time_players WHERE game_id = 349").fetchall())
        g_tg = len(con.execute("SELECT * FROM pwhl_tracked_games WHERE game_id = 349").fetchall())
        dt_b4 = (time.perf_counter() - t0) * 1000.0
        print(
            f"4. Game 349 bundle 5-table query (pbp={g_pbp}, lineups={g_lin}, shifts={g_sh}, ztp={g_ztp}, tracked={g_tg}): "
            f"{dt_b4:.1f} ms"
        )

        # Benchmark 5: Data Hub filtered PBP page + count
        t0 = time.perf_counter()
        dh_cnt = con.execute(
            "SELECT COUNT(*) FROM pwhl_pbp WHERE season = '2025/2026' AND event IN ('Shot','Goal')"
        ).fetchone()[0]
        dh_page = con.execute(
            "SELECT * FROM pwhl_pbp WHERE season = '2025/2026' AND event IN ('Shot','Goal') "
            "ORDER BY game_date DESC, game_id DESC, event_id ASC LIMIT 100 OFFSET 0"
        ).fetchall()
        dt_b5 = (time.perf_counter() - t0) * 1000.0
        print(f"5. Data Hub filtered PBP count ({dh_cnt:,}) + page ({len(dh_page)} rows): {dt_b5:.1f} ms")
    finally:
        con.close()
    return 0


def run_cli_query(sql: str, db_path: Path) -> int:
    """Run an ad-hoc SQL query against `pwhl.duckdb` in `read_only=True` mode."""
    if not db_path.exists():
        print(f"Database not found at {db_path}. Run export_parquet_duckdb.py first.", file=sys.stderr)
        return 1
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        t0 = time.perf_counter()
        rel = con.sql(sql)
        if rel is None:
            print("Query executed (no result set).")
            return 0
        cols = rel.columns
        rows = rel.fetchall()
        dt_ms = (time.perf_counter() - t0) * 1000.0

        widths = [len(str(c)) for c in cols]
        str_rows = []
        for r in rows[:100]:
            sr = ["" if v is None else (f"{v:.4f}" if isinstance(v, float) else str(v)) for v in r]
            for i, s in enumerate(sr):
                if len(s) > widths[i]:
                    widths[i] = min(len(s), 42)
            str_rows.append(sr)

        header = " | ".join(str(c)[: widths[i]].ljust(widths[i]) for i, c in enumerate(cols))
        print(header)
        print("-" * len(header))
        for sr in str_rows:
            print(" | ".join(sr[i][: widths[i]].ljust(widths[i]) for i in range(len(cols))))
        if len(rows) > 100:
            print(f"... ({len(rows) - 100:,} more rows omitted)")
        print(f"\n({len(rows):,} rows in {dt_ms:.1f} ms)")
    finally:
        con.close()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out-dir",
        type=str,
        default=str(DEFAULT_OUT_DIR),
        help="Directory for Parquet files, pwhl.duckdb, and manifest.json (default: data_parquet/)",
    )
    parser.add_argument(
        "--db",
        type=str,
        default="",
        help="Explicit DuckDB catalog path (default: <out-dir>/pwhl.duckdb)",
    )
    parser.add_argument(
        "--base-url",
        type=str,
        default="",
        help="Optional HTTPS/R2 base URL for DuckDB views (e.g. https://pub-xxx.r2.dev/pwhl)",
    )
    parser.add_argument(
        "--tables",
        type=str,
        default="",
        help="Optional comma-separated subset of tables to export",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Concurrent Supabase REST page workers (default: 8)",
    )
    parser.add_argument(
        "--views-only",
        action="store_true",
        help="Skip Supabase export; only create/refresh DuckDB views over existing Parquet files",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Verify all views (counts, DESCRIBE schemas, benchmarks) in read_only=True mode",
    )
    parser.add_argument(
        "--query",
        type=str,
        default="",
        help="Run an ad-hoc SQL query against pwhl.duckdb in read_only=True mode",
    )
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    db_path = Path(args.db) if args.db else (out_dir / "pwhl.duckdb")

    if args.query:
        return run_cli_query(args.query, db_path=db_path)

    if not args.views_only:
        tables = [t.strip() for t in args.tables.split(",") if t.strip()] if args.tables else None
        if tables:
            unknown = [t for t in tables if t not in TABLE_SPEC_BY_NAME]
            if unknown:
                print(f"Unknown table(s): {unknown}. Valid: {list(TABLE_SPEC_BY_NAME)}", file=sys.stderr)
                return 2
        export_tables(out_dir=out_dir, table_names=tables, workers=args.workers)

    refresh_views(out_dir=out_dir, db_path=db_path, base_url=args.base_url.strip() or None)

    if args.verify:
        return verify_and_benchmark(out_dir=out_dir, db_path=db_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
