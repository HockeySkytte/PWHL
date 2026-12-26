use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use duckdb::types::{TimeUnit, Value as DuckValue, ValueRef};
use duckdb::{params_from_iter, Connection};
use futures::stream::{self, StreamExt};
use reqwest::header::{ETAG, IF_NONE_MATCH};
use reqwest::{Client, StatusCode};
use serde::de::DeserializeOwned;
use serde_json::{Map, Number, Value};
use tokio::sync::Mutex as AsyncMutex;

use crate::config::AppConfig;

/// The 8 PWHL web-app Parquet tables exposed as DuckDB SQL views.
pub const PWHL_TABLES: [&str; 8] = [
    "pwhl_teams",
    "pwhl_players",
    "pwhl_lineups",
    "pwhl_pbp",
    "pwhl_shifts",
    "pwhl_zone_time",
    "pwhl_zone_time_players",
    "pwhl_tracked_games",
];

/// Owned, `Send`-safe SQL bind parameter for `DuckDbStore` queries.
#[derive(Debug, Clone)]
pub enum SqlParam {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

impl SqlParam {
    fn to_duck(&self) -> DuckValue {
        match self {
            Self::Null => DuckValue::Null,
            Self::Bool(b) => DuckValue::Boolean(*b),
            Self::Int(i) => DuckValue::BigInt(*i),
            Self::Float(f) => DuckValue::Double(*f),
            Self::Text(s) => DuckValue::Text(s.clone()),
        }
    }
}

impl From<bool> for SqlParam {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}
impl From<i32> for SqlParam {
    fn from(v: i32) -> Self {
        Self::Int(v as i64)
    }
}
impl From<i64> for SqlParam {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}
impl From<usize> for SqlParam {
    fn from(v: usize) -> Self {
        Self::Int(v as i64)
    }
}
impl From<f64> for SqlParam {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}
impl From<String> for SqlParam {
    fn from(v: String) -> Self {
        Self::Text(v)
    }
}
impl From<&str> for SqlParam {
    fn from(v: &str) -> Self {
        Self::Text(v.to_string())
    }
}
impl<T: Into<SqlParam>> From<Option<T>> for SqlParam {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(inner) => inner.into(),
            None => Self::Null,
        }
    }
}

struct RemoteSyncState {
    base_url: String,
    cache_dir: PathBuf,
    etags: HashMap<String, String>,
}

/// Thread-safe in-memory DuckDB query engine backed by version-agnostic Parquet `VIEW`s
/// (supporting both local `data_parquet/*.parquet` and ETag-cached Cloudflare R2 HTTPS sync).
///
/// All blocking DuckDB calls run inside `tokio::task::spawn_blocking` so Tokio worker
/// threads are never stalled.
#[derive(Clone)]
pub struct DuckDbStore {
    conn: Arc<Mutex<Connection>>,
    source_desc: Arc<String>,
    remote: Option<Arc<AsyncMutex<RemoteSyncState>>>,
}

impl DuckDbStore {
    /// Open an in-memory DuckDB instance with views over all 8 Parquet files if enabled.
    ///
    /// When `PWHL_PARQUET_BASE_URL` (e.g. `https://data.hockey-statistics.com/pwhl`) is set,
    /// downloads the 8 Parquet files concurrently into `config.parquet_cache_dir` using
    /// ETag caching + atomic renames, then points DuckDB views at those local files for
    /// sub-5ms local SSD queries with zero `httpfs` binary extension dependency.
    pub async fn open_async(config: &AppConfig, http: &Client) -> Result<Option<Self>> {
        if !config.should_use_duckdb() {
            return Ok(None);
        }

        let store = if let Some(base_url) = config.parquet_base_url.as_deref() {
            Self::open_for_remote_url(
                base_url,
                &config.parquet_cache_dir,
                http,
                &config.duckdb_memory_limit,
                config.duckdb_threads,
            )
            .await?
        } else {
            Self::open_for_local_dir(
                &config.parquet_dir,
                &config.duckdb_memory_limit,
                config.duckdb_threads,
            )?
        };

        Ok(Some(store))
    }

    /// Synchronous open helper for local-only tests.
    pub fn open(config: &AppConfig) -> Result<Option<Self>> {
        if !config.should_use_duckdb() {
            return Ok(None);
        }
        Self::open_for_local_dir(
            &config.parquet_dir,
            &config.duckdb_memory_limit,
            config.duckdb_threads,
        )
        .map(Some)
    }

    /// Build a `DuckDbStore` backed by local `{parquet_dir}/<table>.parquet` files.
    pub fn open_for_local_dir(
        parquet_dir: &Path,
        memory_limit: &str,
        threads: usize,
    ) -> Result<Self> {
        let (conn, loaded_views) = open_views_over_dir(parquet_dir, memory_limit, threads)?;
        let dir_str = parquet_dir
            .to_string_lossy()
            .replace('\\', "/")
            .trim_end_matches('/')
            .to_string();

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            source_desc: Arc::new(format!("local:{dir_str} ({loaded_views} views)")),
            remote: None,
        })
    }

    /// Download all 8 Parquet files from a remote base URL (e.g. Cloudflare R2) into
    /// `cache_dir` and mount local DuckDB views over them.
    pub async fn open_for_remote_url(
        base_url: &str,
        cache_dir: &Path,
        http: &Client,
        memory_limit: &str,
        threads: usize,
    ) -> Result<Self> {
        let clean_base = base_url.trim_end_matches('/').to_string();
        std::fs::create_dir_all(cache_dir).with_context(|| {
            format!(
                "failed creating remote Parquet cache dir {}",
                cache_dir.display()
            )
        })?;

        let mut etags = HashMap::new();
        let (updated, downloaded_bytes) =
            sync_remote_tables(http, &clean_base, cache_dir, &mut etags).await?;
        tracing::info!(
            base_url = %clean_base,
            cache_dir = %cache_dir.display(),
            updated_files = updated,
            downloaded_kb = downloaded_bytes / 1024,
            "Synced remote Parquet bundle to local cache"
        );

        let (conn, loaded_views) = open_views_over_dir(cache_dir, memory_limit, threads)?;
        let dir_str = cache_dir.to_string_lossy().replace('\\', "/");

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            source_desc: Arc::new(format!(
                "r2:{clean_base} -> {dir_str} ({loaded_views} views)"
            )),
            remote: Some(Arc::new(AsyncMutex::new(RemoteSyncState {
                base_url: clean_base,
                cache_dir: cache_dir.to_path_buf(),
                etags,
            }))),
        })
    }

    pub fn is_remote(&self) -> bool {
        self.remote.is_some()
    }

    /// Check remote R2/HTTPS Parquet files using `If-None-Match` (ETag) and atomically update
    /// any changed files on disk. Returns `Ok(true)` if at least one file changed.
    pub async fn sync_remote(&self, http: &Client) -> Result<bool> {
        let Some(remote_lock) = self.remote.as_ref() else {
            return Ok(false);
        };
        let mut guard = remote_lock.lock().await;
        let base_url = guard.base_url.clone();
        let cache_dir = guard.cache_dir.clone();
        let (updated, downloaded_bytes) =
            sync_remote_tables(http, &base_url, &cache_dir, &mut guard.etags).await?;
        if updated > 0 {
            tracing::info!(
                base_url = %base_url,
                updated_files = updated,
                downloaded_kb = downloaded_bytes / 1024,
                "Refreshed remote Parquet files from R2"
            );
        }
        Ok(updated > 0)
    }

    pub fn is_configured(&self) -> bool {
        true
    }

    pub fn source_description(&self) -> &str {
        self.source_desc.as_str()
    }

    /// Run a custom closure directly against the locked DuckDB `Connection` on Tokio's
    /// blocking threadpool — ideal for zero-JSON-overhead bulk scans (`pwhl_pbp`, `pwhl_shifts`).
    pub async fn with_conn<F, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce(&Connection) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|_| anyhow!("DuckDB connection mutex poisoned"))?;
            f(&guard)
        })
        .await
        .context("DuckDB blocking task panicked")?
    }

    /// Execute any SQL query and return rows mapped to `serde_json::Value::Object`
    /// preserving exact JSON types (integers, floats, strings, booleans, nulls).
    pub async fn query_json_rows(&self, sql: &str, params: Vec<SqlParam>) -> Result<Vec<Value>> {
        let sql_owned = sql.to_string();
        self.with_conn(move |conn| query_json_rows_sync(conn, &sql_owned, &params))
            .await
    }

    /// Execute a paginated SQL query (`SELECT * FROM (<sql>) AS _p LIMIT ? OFFSET ?`)
    /// returning `Vec<serde_json::Value>` for Data Hub pages & streaming CSV chunks.
    pub async fn query_page_json(
        &self,
        base_select_sql: &str,
        mut params: Vec<SqlParam>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Value>> {
        let paged_sql = format!(
            "SELECT * FROM ({}) AS _pwhl_page LIMIT ? OFFSET ?",
            base_select_sql.trim_end_matches(';')
        );
        params.push(SqlParam::Int(limit as i64));
        params.push(SqlParam::Int(offset as i64));
        self.query_json_rows(&paged_sql, params).await
    }

    /// Execute a scalar count query (e.g. `SELECT COUNT(*) FROM ...`) and return `usize`.
    pub async fn query_count(&self, count_sql: &str, params: Vec<SqlParam>) -> Result<usize> {
        let sql_owned = count_sql.to_string();
        self.with_conn(move |conn| {
            let mut stmt = conn
                .prepare(&sql_owned)
                .with_context(|| format!("DuckDB prepare failed: {sql_owned}"))?;
            let duck_params: Vec<DuckValue> = params.iter().map(SqlParam::to_duck).collect();
            let mut rows = stmt
                .query(params_from_iter(duck_params))
                .with_context(|| format!("DuckDB count query failed: {sql_owned}"))?;
            if let Some(row) = rows.next()? {
                let n: i64 = row.get(0)?;
                Ok(n.max(0) as usize)
            } else {
                Ok(0)
            }
        })
        .await
    }

    /// Execute a SQL query and deserialize rows into `Vec<T>` via `serde`.
    pub async fn query_typed<T>(&self, sql: &str, params: Vec<SqlParam>) -> Result<Vec<T>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let json_rows = self.query_json_rows(sql, params).await?;
        let mut out = Vec::with_capacity(json_rows.len());
        for val in json_rows {
            let item: T = serde_json::from_value(val)
                .context("failed deserializing DuckDB JSON row into typed struct")?;
            out.push(item);
        }
        Ok(out)
    }
}

fn open_views_over_dir(
    parquet_dir: &Path,
    memory_limit: &str,
    threads: usize,
) -> Result<(Connection, usize)> {
    let conn = Connection::open_in_memory().context("failed to open in-memory DuckDB")?;
    configure_connection(&conn, memory_limit, threads)?;

    let mut loaded_views = 0usize;
    for table in PWHL_TABLES {
        let file_path = parquet_dir.join(format!("{table}.parquet"));
        if !file_path.is_file() {
            tracing::warn!(
                table,
                path = %file_path.display(),
                "Parquet file missing; skipping DuckDB view"
            );
            continue;
        }
        let escaped = file_path
            .to_string_lossy()
            .replace('\\', "/")
            .replace('\'', "''");
        let ddl = format!(
            "CREATE OR REPLACE VIEW {table} AS SELECT * FROM read_parquet('{escaped}');"
        );
        conn.execute_batch(&ddl)
            .with_context(|| format!("failed creating DuckDB view {table} over {escaped}"))?;
        loaded_views += 1;
    }

    if loaded_views == 0 {
        return Err(anyhow!(
            "No PWHL Parquet files found in {}",
            parquet_dir.display()
        ));
    }

    Ok((conn, loaded_views))
}

async fn sync_remote_tables(
    http: &Client,
    base_url: &str,
    cache_dir: &Path,
    etags: &mut HashMap<String, String>,
) -> Result<(usize, usize)> {
    let jobs: Vec<(String, String, Option<String>, PathBuf)> = PWHL_TABLES
        .iter()
        .map(|&table| {
            let url = format!("{base_url}/{table}.parquet");
            let dest = cache_dir.join(format!("{table}.parquet"));
            let etag = if dest.is_file() {
                etags.get(table).cloned()
            } else {
                None
            };
            (table.to_string(), url, etag, dest)
        })
        .collect();

    let results: Vec<Result<(String, Option<String>, usize, bool)>> = stream::iter(jobs)
        .map(|(table, url, prev_etag, dest)| {
            let http = http.clone();
            async move {
                let mut req = http.get(&url).timeout(Duration::from_secs(60));
                if let Some(tag) = prev_etag.as_deref() {
                    req = req.header(IF_NONE_MATCH, tag);
                }
                let resp = req
                    .send()
                    .await
                    .with_context(|| format!("failed downloading remote Parquet {url}"))?;
                if resp.status() == StatusCode::NOT_MODIFIED {
                    return Ok((table, prev_etag, 0usize, false));
                }
                if !resp.status().is_success() {
                    return Err(anyhow!(
                        "remote Parquet {url} returned HTTP {}",
                        resp.status()
                    ));
                }
                let new_etag = resp
                    .headers()
                    .get(ETAG)
                    .and_then(|v| v.to_str().ok())
                    .map(ToString::to_string);
                let bytes = resp
                    .bytes()
                    .await
                    .with_context(|| format!("failed reading body for {url}"))?;
                let len = bytes.len();
                let tmp = dest.with_extension("parquet.tmp");
                tokio::fs::write(&tmp, &bytes)
                    .await
                    .with_context(|| format!("failed writing {}", tmp.display()))?;
                if let Err(err) = tokio::fs::rename(&tmp, &dest).await {
                    // Windows fallback when overwriting an existing file
                    let _ = tokio::fs::remove_file(&dest).await;
                    tokio::fs::rename(&tmp, &dest).await.with_context(|| {
                        format!("failed replacing {} ({err})", dest.display())
                    })?;
                }
                Ok((table, new_etag, len, true))
            }
        })
        .buffer_unordered(4)
        .collect()
        .await;

    let mut updated = 0usize;
    let mut total_bytes = 0usize;
    for res in results {
        let (table, new_etag, len, changed) = res?;
        if let Some(tag) = new_etag {
            etags.insert(table, tag);
        }
        if changed {
            updated += 1;
            total_bytes += len;
        }
    }
    Ok((updated, total_bytes))
}

fn configure_connection(conn: &Connection, memory_limit: &str, threads: usize) -> Result<()> {
    let safe_limit = memory_limit.replace('\'', "");
    let threads = threads.max(1);
    let pragmas = format!(
        "SET memory_limit = '{safe_limit}';\nSET threads = {threads};\nSET preserve_insertion_order = false;"
    );
    conn.execute_batch(&pragmas)
        .context("failed configuring DuckDB memory_limit/threads")?;
    Ok(())
}

fn query_json_rows_sync(
    conn: &Connection,
    sql: &str,
    params: &[SqlParam],
) -> Result<Vec<Value>> {
    let mut stmt = conn
        .prepare(sql)
        .with_context(|| format!("DuckDB prepare failed: {sql}"))?;
    let duck_params: Vec<DuckValue> = params.iter().map(SqlParam::to_duck).collect();
    let mut rows = stmt
        .query(params_from_iter(duck_params))
        .with_context(|| format!("DuckDB query failed: {sql}"))?;

    let mut col_names: Vec<String> = Vec::new();
    let mut out = Vec::new();

    while let Some(row) = rows.next()? {
        if col_names.is_empty() {
            let stmt_ref = row.as_ref();
            let ncols = stmt_ref.column_count();
            col_names = (0..ncols)
                .map(|i| {
                    stmt_ref
                        .column_name(i)
                        .map(|s| s.to_string())
                        .unwrap_or_else(|_| format!("col_{i}"))
                })
                .collect();
        }
        let mut obj = Map::with_capacity(col_names.len());
        for (idx, name) in col_names.iter().enumerate() {
            let vref = row.get_ref(idx)?;
            obj.insert(name.clone(), value_ref_to_json(vref));
        }
        out.push(Value::Object(obj));
    }

    Ok(out)
}

fn value_ref_to_json(vref: ValueRef<'_>) -> Value {
    match vref {
        ValueRef::Null => Value::Null,
        ValueRef::Boolean(b) => Value::Bool(b),
        ValueRef::TinyInt(i) => Value::Number(Number::from(i)),
        ValueRef::SmallInt(i) => Value::Number(Number::from(i)),
        ValueRef::Int(i) => Value::Number(Number::from(i)),
        ValueRef::BigInt(i) => Value::Number(Number::from(i)),
        ValueRef::HugeInt(i) => {
            if let Ok(i64v) = i64::try_from(i) {
                Value::Number(Number::from(i64v))
            } else {
                Value::String(i.to_string())
            }
        }
        ValueRef::UTinyInt(u) => Value::Number(Number::from(u)),
        ValueRef::USmallInt(u) => Value::Number(Number::from(u)),
        ValueRef::UInt(u) => Value::Number(Number::from(u)),
        ValueRef::UBigInt(u) => Value::Number(Number::from(u)),
        ValueRef::Float(f) => Number::from_f64(f as f64)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        ValueRef::Double(f) => Number::from_f64(f)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        ValueRef::Decimal(d) => {
            let s = d.to_string();
            s.parse::<f64>()
                .ok()
                .and_then(Number::from_f64)
                .map(Value::Number)
                .unwrap_or(Value::String(s))
        }
        ValueRef::Text(bytes) => Value::String(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) => Value::String(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Date32(days) => {
            let base = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            let d = base + chrono::Duration::days(days as i64);
            Value::String(d.format("%Y-%m-%d").to_string())
        }
        ValueRef::Timestamp(unit, raw) => {
            let secs = match unit {
                TimeUnit::Second => raw,
                TimeUnit::Millisecond => raw / 1_000,
                TimeUnit::Microsecond => raw / 1_000_000,
                TimeUnit::Nanosecond => raw / 1_000_000_000,
            };
            if let Some(dt) = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0) {
                Value::String(dt.to_rfc3339())
            } else {
                Value::Number(Number::from(raw))
            }
        }
        other => Value::String(format!("{other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[tokio::test]
    async fn test_duckdb_local_parquet_views_if_present() {
        let parquet_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("data_parquet");
        if !parquet_dir.join("pwhl_teams.parquet").is_file() {
            return;
        }
        let store = DuckDbStore::open_for_local_dir(&parquet_dir, "150MB", 2)
            .expect("open local parquet DuckDbStore");

        let team_cnt = store
            .query_count("SELECT COUNT(*) FROM pwhl_teams", vec![])
            .await
            .expect("count pwhl_teams");
        assert!(team_cnt >= 6, "expected >=6 teams, got {team_cnt}");

        let sample = store
            .query_page_json(
                "SELECT game_id, event, x, y, xg FROM pwhl_pbp ORDER BY game_id, event_id",
                vec![],
                5,
                0,
            )
            .await
            .expect("page pwhl_pbp");
        assert_eq!(sample.len(), 5);
        assert!(sample[0].get("game_id").and_then(Value::as_i64).is_some());
    }
}
