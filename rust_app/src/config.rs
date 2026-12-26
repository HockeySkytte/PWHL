use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use regex::Regex;
use serde::Serialize;

/// Data backend selection controlled by `PWHL_DATA_BACKEND`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataBackend {
    /// Use DuckDB/Parquet if `PWHL_PARQUET_BASE_URL` is set, `parquet_dir/pwhl_pbp.parquet`
    /// exists, or `duckdb_path` exists; otherwise fall back to Supabase.
    Auto,
    /// Force DuckDB over local Parquet or remote HTTPS Parquet (`PWHL_PARQUET_BASE_URL`).
    DuckDb,
    /// Force Supabase PostgREST backend.
    Supabase,
}

impl DataBackend {
    pub fn parse(raw: Option<&str>) -> Self {
        match raw
            .unwrap_or("auto")
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "duckdb" | "parquet" | "local" => Self::DuckDb,
            "supabase" | "postgrest" => Self::Supabase,
            _ => Self::Auto,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::DuckDb => "duckdb",
            Self::Supabase => "supabase",
        }
    }
}

/// Application configuration resolved from environment variables and repository paths.
#[derive(Debug, Clone)]
pub struct AppConfig {
    pub port: u16,
    pub data_backend: DataBackend,
    pub parquet_dir: PathBuf,
    pub parquet_cache_dir: PathBuf,
    pub duckdb_path: PathBuf,
    pub parquet_base_url: Option<String>,
    pub parquet_refresh_secs: u64,
    pub duckdb_memory_limit: String,
    pub duckdb_threads: usize,

    pub supabase_url: Option<String>,
    pub supabase_key: Option<String>,
    pub stripe_secret_key: Option<String>,
    pub stripe_currency: String,
    pub stripe_product_name: String,
    pub disable_prewarm: bool,

    pub repo_root: PathBuf,
    pub templates_dir: PathBuf,
    pub static_dir: PathBuf,
    pub xg_model_path: PathBuf,
    pub teams_csv_path: PathBuf,
    pub zones_json_path: PathBuf,

    pub hockeytech_base_url: String,
    pub hockeytech_api_key: String,
    pub hockeytech_client_code: String,

    pub season_years: Vec<String>,
    pub season_states: Vec<String>,
    pub all_seasons: Vec<i32>,
    pub active_season_ids: Vec<i32>,
    pub season_mapping: BTreeMap<String, BTreeMap<String, i32>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SeasonsResponse {
    pub season_years: Vec<String>,
    pub season_states: Vec<String>,
    pub season_mapping: BTreeMap<String, BTreeMap<String, i32>>,
}

impl AppConfig {
    /// Load configuration from process env + `.env` (via dotenvy + fallback `.env` scan).
    pub fn from_env() -> Self {
        let repo_root = detect_repo_root();

        // Try loading .env from cwd first, then repo_root/.env
        let _ = dotenvy::dotenv();
        let root_env = repo_root.join(".env");
        if root_env.exists() {
            let _ = dotenvy::from_path(&root_env);
        }

        let port = env::var("PORT")
            .ok()
            .and_then(|v| v.trim().parse::<u16>().ok())
            .unwrap_or(8501);

        let data_backend = DataBackend::parse(env_non_empty("PWHL_DATA_BACKEND").as_deref());
        let parquet_dir = env_path("PWHL_PARQUET_DIR")
            .unwrap_or_else(|| repo_root.join("data_parquet"));
        let parquet_cache_dir = env_path("PWHL_PARQUET_CACHE_DIR")
            .unwrap_or_else(|| env::temp_dir().join("pwhl_parquet_cache"));
        let duckdb_path = env_path("PWHL_DUCKDB_PATH")
            .unwrap_or_else(|| parquet_dir.join("pwhl.duckdb"));
        let parquet_base_url = env_non_empty("PWHL_PARQUET_BASE_URL")
            .map(|u| u.trim_end_matches('/').to_string());
        let parquet_refresh_secs = env_non_empty("PWHL_PARQUET_REFRESH_SECS")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(1800);
        let duckdb_memory_limit = env_non_empty("DUCKDB_MEMORY_LIMIT")
            .unwrap_or_else(|| "150MB".to_string());
        let duckdb_threads = env_non_empty("DUCKDB_THREADS")
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n >= 1)
            .unwrap_or(2);

        // If `SUPABASE_URL` is explicitly set to empty string in the process env (e.g. testing
        // decoupled DuckDB mode with `SUPABASE_URL=""`), do NOT read fallback `.env` files!
        let (supabase_url, supabase_key) = load_supabase_creds(&repo_root);

        let stripe_secret_key = env_non_empty("STRIPE_SECRET_KEY");
        let stripe_currency = env_non_empty("STRIPE_CURRENCY")
            .unwrap_or_else(|| "usd".to_string())
            .to_lowercase();
        let stripe_product_name = env_non_empty("STRIPE_PRODUCT_NAME")
            .unwrap_or_else(|| "PWHL Analytics - Coffee".to_string());

        let disable_prewarm = env::var("PWHL_DISABLE_PREWARM")
            .map(|v| v.trim() == "1")
            .unwrap_or(false);

        let templates_dir = env_path("TEMPLATES_DIR")
            .unwrap_or_else(|| repo_root.join("templates"));
        let static_dir = env_path("STATIC_DIR")
            .unwrap_or_else(|| repo_root.join("static"));
        let xg_model_path = env_path("XG_MODEL_PATH")
            .unwrap_or_else(|| repo_root.join("models").join("xg_model.json"));
        let teams_csv_path = env_path("TEAMS_CSV_PATH")
            .unwrap_or_else(|| repo_root.join("Teams.csv"));
        let zones_json_path = static_dir.join("zones.json");

        let mut season_mapping: BTreeMap<String, BTreeMap<String, i32>> = BTreeMap::new();
        season_mapping.insert(
            "2023/2024".to_string(),
            BTreeMap::from([
                ("Regular Season".to_string(), 1),
                ("Playoffs".to_string(), 3),
            ]),
        );
        season_mapping.insert(
            "2024/2025".to_string(),
            BTreeMap::from([
                ("Regular Season".to_string(), 5),
                ("Playoffs".to_string(), 6),
            ]),
        );
        season_mapping.insert(
            "2025/2026".to_string(),
            BTreeMap::from([
                ("Regular Season".to_string(), 8),
                ("Playoffs".to_string(), 9),
            ]),
        );
        season_mapping.insert(
            "2026/2027".to_string(),
            BTreeMap::from([("Regular Season".to_string(), 11)]),
        );

        Self {
            port,
            data_backend,
            parquet_dir,
            parquet_cache_dir,
            duckdb_path,
            parquet_base_url,
            parquet_refresh_secs,
            duckdb_memory_limit,
            duckdb_threads,
            supabase_url,
            supabase_key,
            stripe_secret_key,
            stripe_currency,
            stripe_product_name,
            disable_prewarm,
            repo_root,
            templates_dir,
            static_dir,
            xg_model_path,
            teams_csv_path,
            zones_json_path,
            hockeytech_base_url: "https://lscluster.hockeytech.com/feed/index.php".to_string(),
            hockeytech_api_key: "446521baf8c38984".to_string(),
            hockeytech_client_code: "pwhl".to_string(),
            season_years: vec![
                "2023/2024".to_string(),
                "2024/2025".to_string(),
                "2025/2026".to_string(),
                "2026/2027".to_string(),
            ],
            season_states: vec!["Regular Season".to_string(), "Playoffs".to_string()],
            all_seasons: vec![1, 3, 5, 6, 8, 9, 11],
            active_season_ids: vec![11],
            season_mapping,
        }
    }

    /// True if DuckDB/Parquet should be used as the active data backend.
    pub fn should_use_duckdb(&self) -> bool {
        match self.data_backend {
            DataBackend::DuckDb => true,
            DataBackend::Supabase => false,
            DataBackend::Auto => {
                self.parquet_base_url.is_some()
                    || self.parquet_dir.join("pwhl_pbp.parquet").is_file()
                    || self.duckdb_path.is_file()
            }
        }
    }

    pub fn stripe_enabled(&self) -> bool {
        self.stripe_secret_key.as_deref().is_some_and(|s| !s.is_empty())
    }

    pub fn seasons_response(&self) -> SeasonsResponse {
        SeasonsResponse {
            season_years: self.season_years.clone(),
            season_states: self.season_states.clone(),
            season_mapping: self.season_mapping.clone(),
        }
    }

    /// Map UI `(season_year, season_state)` to HockeyTech season IDs.
    pub fn season_ids_for_filters(&self, season_year: &str, season_state: &str) -> Vec<i32> {
        let mut ids = Vec::new();
        if season_year == "All" && season_state == "All" {
            return self.all_seasons.clone();
        }
        if season_year != "All" && season_state != "All" {
            if let Some(sid) = self
                .season_mapping
                .get(season_year)
                .and_then(|m| m.get(season_state))
            {
                ids.push(*sid);
            }
            return ids;
        }
        if season_year != "All" && season_state == "All" {
            if let Some(states) = self.season_mapping.get(season_year) {
                for sid in states.values() {
                    ids.push(*sid);
                }
            }
            return ids;
        }
        // season_year == "All" && season_state != "All"
        for states in self.season_mapping.values() {
            if let Some(sid) = states.get(season_state) {
                ids.push(*sid);
            }
        }
        ids
    }

    /// Determine `(season_year, season_state)` for a HockeyTech season ID.
    pub fn season_meta_for_id(season_id: i32) -> (&'static str, &'static str) {
        let state = match season_id {
            3 | 6 | 9 => "Playoffs",
            _ => "Regular Season",
        };
        let year = match season_id {
            1 | 3 => "2023/2024",
            5 | 6 => "2024/2025",
            8 | 9 => "2025/2026",
            11 => "2026/2027",
            _ => "Unknown",
        };
        (year, state)
    }

    pub fn is_active_season(&self, season_id: i32) -> bool {
        self.active_season_ids.contains(&season_id)
    }
}

fn env_non_empty(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_path(name: &str) -> Option<PathBuf> {
    env_non_empty(name).map(PathBuf::from)
}

fn detect_repo_root() -> PathBuf {
    if let Some(root) = env_path("DATA_ROOT") {
        return root;
    }
    let cwd = env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let mut candidates = vec![cwd.clone()];
    if let Some(parent) = cwd.parent() {
        candidates.push(parent.to_path_buf());
    }
    if let Ok(exe) = env::current_exe() {
        for ancestor in exe.ancestors().skip(1).take(5) {
            candidates.push(ancestor.to_path_buf());
        }
    }
    for cand in &candidates {
        if cand.join("templates").is_dir() && cand.join("static").is_dir() {
            return cand.clone();
        }
    }
    cwd
}

fn load_supabase_creds(repo_root: &Path) -> (Option<String>, Option<String>) {
    // Respect explicit blank SUPABASE_URL="" in environment (e.g. offline/DuckDB-only testing)
    if let Ok(raw_url) = env::var("SUPABASE_URL") {
        if raw_url.trim().is_empty() {
            return (None, None);
        }
    }

    let url = env_non_empty("SUPABASE_URL")
        .map(|u| u.trim_end_matches('/').to_string())
        .filter(|u| !u.contains("your-"));
    let key = env_non_empty("SUPABASE_SERVICE_ROLE_KEY")
        .or_else(|| env_non_empty("SUPABASE_SERVICE_KEY"))
        .or_else(|| env_non_empty("SUPABASE_ANON_KEY"))
        .or_else(|| env_non_empty("SUPABASE_KEY"))
        .filter(|k| !k.contains("your-"));

    if url.is_some() && key.is_some() {
        return (url, key);
    }

    // Fallback scan matching legacy ENV_CANDIDATES
    let candidates = [
        repo_root.join(".env"),
        PathBuf::from(r"C:\Apps\NHL\.env"),
        PathBuf::from(r"C:\Apps\Community\.env"),
    ];
    let re_url = Regex::new(r#"SUPABASE_URL\s*=\s*"?([^"\s]+)"#).ok();
    let re_key =
        Regex::new(r#"SUPABASE_(?:SERVICE_ROLE_KEY|SERVICE_KEY|ANON_KEY|KEY)\s*=\s*"?([^"\s]+)"#)
            .ok();

    for path in &candidates {
        if !path.is_file() {
            continue;
        }
        let Ok(txt) = fs::read_to_string(path) else {
            continue;
        };
        let found_url = re_url
            .as_ref()
            .and_then(|re| re.captures(&txt))
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty() && !s.contains("your-"));
        let found_key = re_key
            .as_ref()
            .and_then(|re| re.captures(&txt))
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().to_string())
            .filter(|s| !s.is_empty() && !s.contains("your-"));
        if found_url.is_some() && found_key.is_some() {
            return (found_url, found_key);
        }
    }

    (url, key)
}
