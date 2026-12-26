#!/usr/bin/env python3
"""
Upload PWHL Parquet files + manifest.json to Cloudflare R2 (S3-compatible API).

Default layout (multi-project bucket `hockey-data` -> https://data.hockey-statistics.com):
  s3://hockey-data/pwhl/pwhl_teams.parquet
  s3://hockey-data/pwhl/pwhl_players.parquet
  s3://hockey-data/pwhl/pwhl_lineups.parquet
  s3://hockey-data/pwhl/pwhl_pbp.parquet
  s3://hockey-data/pwhl/pwhl_shifts.parquet
  s3://hockey-data/pwhl/pwhl_zone_time.parquet
  s3://hockey-data/pwhl/pwhl_zone_time_players.parquet
  s3://hockey-data/pwhl/pwhl_tracked_games.parquet
  s3://hockey-data/pwhl/manifest.json

Required env vars (from process env or repo `.env`):
  R2_ACCOUNT_ID          (default: 185957b95e9b6823d72459341e181e83)
  R2_ACCESS_KEY_ID       (Cloudflare R2 API Token Access Key ID)
  R2_SECRET_ACCESS_KEY   (Cloudflare R2 API Token Secret Access Key)
Optional env vars:
  R2_BUCKET              (default: hockey-data)
  R2_PREFIX              (default: pwhl)
  R2_PUBLIC_BASE_URL     (default: https://data.hockey-statistics.com)

Usage:
  python scripts/upload_parquet_r2.py
  python scripts/upload_parquet_r2.py --export-first
  python scripts/upload_parquet_r2.py --reload-url https://pwhl.hockey-statistics.com/api/report/reload
  python scripts/upload_parquet_r2.py --dry-run
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import urllib.request
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = REPO_ROOT / "data_parquet"
DEFAULT_ACCOUNT_ID = "185957b95e9b6823d72459341e181e83"
DEFAULT_BUCKET = "hockey-data"
DEFAULT_PREFIX = "pwhl"
DEFAULT_PUBLIC_BASE = "https://data.hockey-statistics.com"

UPLOAD_FILES = [
    ("pwhl_teams.parquet", "application/vnd.apache.parquet"),
    ("pwhl_players.parquet", "application/vnd.apache.parquet"),
    ("pwhl_lineups.parquet", "application/vnd.apache.parquet"),
    ("pwhl_pbp.parquet", "application/vnd.apache.parquet"),
    ("pwhl_shifts.parquet", "application/vnd.apache.parquet"),
    ("pwhl_zone_time.parquet", "application/vnd.apache.parquet"),
    ("pwhl_zone_time_players.parquet", "application/vnd.apache.parquet"),
    ("pwhl_tracked_games.parquet", "application/vnd.apache.parquet"),
    ("manifest.json", "application/json"),
]


def load_env() -> None:
    if load_dotenv is not None:
        env_path = REPO_ROOT / ".env"
        if env_path.is_file():
            load_dotenv(env_path, override=False)


def main() -> int:
    parser = argparse.ArgumentParser(description="Upload PWHL Parquet files to Cloudflare R2")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR, help="Local Parquet directory")
    parser.add_argument("--account-id", default=None, help="Cloudflare Account ID")
    parser.add_argument("--bucket", default=None, help="R2 bucket name (default: hockey-data)")
    parser.add_argument("--prefix", default=None, help="Key prefix inside bucket (default: pwhl)")
    parser.add_argument("--export-first", action="store_true", help="Run export_parquet_duckdb.py before uploading")
    parser.add_argument(
        "--reload-url",
        default=None,
        help="Optional POST URL to notify after upload (e.g. https://pwhl.hockey-statistics.com/api/report/reload)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Print planned uploads without calling R2")
    args = parser.parse_args()

    load_env()

    if args.export_first:
        export_script = REPO_ROOT / "scripts" / "export_parquet_duckdb.py"
        print(f"Running {export_script} ...")
        subprocess.run([sys.executable, str(export_script), "--verify"], check=True)

    account_id = (args.account_id or os.getenv("R2_ACCOUNT_ID") or DEFAULT_ACCOUNT_ID).strip()
    bucket = (args.bucket or os.getenv("R2_BUCKET") or DEFAULT_BUCKET).strip()
    prefix = (args.prefix if args.prefix is not None else os.getenv("R2_PREFIX", DEFAULT_PREFIX)).strip("/")
    public_base = (os.getenv("R2_PUBLIC_BASE_URL") or DEFAULT_PUBLIC_BASE).rstrip("/")
    access_key = (os.getenv("R2_ACCESS_KEY_ID") or "").strip()
    secret_key = (os.getenv("R2_SECRET_ACCESS_KEY") or "").strip()

    data_dir: Path = args.data_dir
    if not data_dir.is_dir():
        print(f"ERROR: Parquet directory not found: {data_dir}", file=sys.stderr)
        print("Run `python scripts/export_parquet_duckdb.py` first.", file=sys.stderr)
        return 1

    to_upload: list[tuple[Path, str, str]] = []
    total_bytes = 0
    for filename, content_type in UPLOAD_FILES:
        path = data_dir / filename
        if not path.is_file():
            if filename == "manifest.json":
                continue
            print(f"ERROR: Missing required Parquet file: {path}", file=sys.stderr)
            return 1
        key = f"{prefix}/{filename}" if prefix else filename
        to_upload.append((path, key, content_type))
        total_bytes += path.stat().st_size

    endpoint_url = f"https://{account_id}.r2.cloudflarestorage.com"
    print(f"Target R2 endpoint : {endpoint_url}")
    print(f"Target bucket/pfx  : s3://{bucket}/{prefix}/ ({len(to_upload)} files, {total_bytes / (1024 * 1024):.2f} MB)")

    if args.dry_run:
        for path, key, content_type in to_upload:
            print(f"  [dry-run] {path.name} ({path.stat().st_size:,} B) -> s3://{bucket}/{key} ({content_type})")
        return 0

    if not access_key or not secret_key:
        print(
            "ERROR: Missing R2_ACCESS_KEY_ID and/or R2_SECRET_ACCESS_KEY.\n"
            "Create a scoped R2 API Token (Object Read & Write on bucket 'hockey-data') at:\n"
            f"  https://dash.cloudflare.com/{account_id}/r2/api-tokens\n"
            "Then add R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, and R2_SECRET_ACCESS_KEY to .env.",
            file=sys.stderr,
        )
        return 2

    import boto3
    from botocore.config import Config

    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="auto",
        config=Config(signature_version="s3v4"),
    )

    for path, key, content_type in to_upload:
        size = path.stat().st_size
        s3.upload_file(
            str(path),
            bucket,
            key,
            ExtraArgs={
                "ContentType": content_type,
                "CacheControl": "public, max-age=300, must-revalidate",
            },
        )
        print(f"  Uploaded {key:42s} ({size / 1024:8.1f} KB) -> {public_base}/{key}")

    print(f"\nDone! Base URL for Render env `PWHL_PARQUET_BASE_URL`: {public_base}/{prefix}")

    if args.reload_url:
        print(f"Triggering reload webhook: POST {args.reload_url}")
        req = urllib.request.Request(args.reload_url, method="POST", data=b"")
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                body = resp.read().decode("utf-8", errors="replace")
                print(f"  Reload response ({resp.status}): {body[:300]}")
        except Exception as exc:
            print(f"  WARNING: Reload webhook failed (upload itself succeeded): {exc}", file=sys.stderr)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
