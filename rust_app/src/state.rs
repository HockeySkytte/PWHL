use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use bytes::Bytes;
use moka::future::Cache;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use tokio::sync::Semaphore;

use crate::clients::duckdb_store::DuckDbStore;
use crate::clients::hockeytech::HockeyTechClient;
use crate::clients::stripe::StripeClient;
use crate::clients::supabase::SupabaseClient;
use crate::config::{AppConfig, DataBackend};
use crate::domain::xg::XgModel;
use crate::domain::zones::ZoneClassifier;
use crate::store::analytics::AnalyticsStore;
use crate::store::schedule::ScheduleStore;
use crate::store::teams::TeamDirectory;
use crate::templates::TemplateEngine;

/// Cached skater profile fields fetched from HockeyTech `gameSummary` (6h TTL).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CachedSkaterProfile {
    pub jersey: String,
    pub position: String,
    #[serde(rename = "birthDate")]
    pub birth_date: String,
    pub age: Option<i32>,
}

/// Compact shift row for bounded Line Tool per-(team, season) cache.
#[derive(Debug, Clone)]
pub struct LineToolShift {
    pub game_id: i32,
    pub shift_index: i32,
    pub period: i16,
    pub season: String,
    pub state: String,
    pub team: String,
    pub strength_state: String,
    pub duration: f64,
    pub skater_pids: SmallVec<[i32; 6]>,
    pub goalie_pid: Option<i32>,
}

/// Compact PBP event for bounded Line Tool per-season cache.
#[derive(Debug, Clone)]
pub struct LineToolPbp {
    pub game_id: i32,
    pub shift_index: i32,
    pub game_date: String,
    pub period: String,
    pub timestamp: String,
    pub event: String,
    pub team_code: String,
    pub opponent_code: String,
    pub box_id: String,
    pub xg: f64,
    pub p1_name: String,
    pub p1_norm: String,
    pub p2_norm: String,
    pub p3_norm: String,
    pub goalie_norm: String,
    pub video_id: String,
    pub video_time: Option<f64>,
}

/// League-wide shift summary for Line Tool baseline comparisons.
#[derive(Debug, Clone)]
pub struct LeagueShiftSummary {
    pub packed_keys: HashSet<u64>,
    pub total_duration: f64,
}

/// Cached proxied image payload `(bytes, content_type)`.
#[derive(Debug, Clone)]
pub struct CachedImage {
    pub data: Bytes,
    pub content_type: String,
}

/// Cached `/api/game/<id>/bundle` entry with completion flag for dynamic TTL.
#[derive(Debug, Clone)]
pub struct CachedGameBundle {
    pub fetched_at: Instant,
    pub is_final_supabase: bool,
    pub payload: Arc<serde_json::Value>,
}

/// Shared application state injected into every Axum route handler.
pub struct AppState {
    pub config: Arc<AppConfig>,
    pub http: Client,
    pub duckdb: Option<Arc<DuckDbStore>>,
    pub supabase: SupabaseClient,
    pub hockeytech: HockeyTechClient,
    pub stripe: StripeClient,
    pub templates: TemplateEngine,
    pub teams: Arc<TeamDirectory>,
    pub schedule: ScheduleStore,
    pub analytics: AnalyticsStore,
    pub zones: ZoneClassifier,
    pub xg_model: XgModel,

    /// Global gate serializing heavy cold-cache builds (mirrors `cache_gate.COLD_LOAD`).
    pub cold_load_gate: Arc<Semaphore>,
    /// Concurrency limiter for heavy streaming Data Hub exports (mirrors `_HEAVY_SEM = Semaphore(2)`).
    pub data_hub_heavy_sem: Arc<Semaphore>,

    // Bounded TTL caches (moka) keeping RAM strictly capped on Render 512 MB instances
    pub game_summary_cache: Cache<i32, Arc<serde_json::Value>>,
    pub player_profile_cache: Cache<String, CachedSkaterProfile>,
    pub game_bundle_cache: Cache<(i32, bool), CachedGameBundle>,
    pub image_proxy_cache: Cache<String, CachedImage>,
    pub lt_shifts_cache: Cache<(String, String), Arc<Vec<LineToolShift>>>,
    pub lt_pbp_cache: Cache<String, Arc<Vec<LineToolPbp>>>,
    pub lt_league_cache: Cache<(String, String, String), Arc<LeagueShiftSummary>>,
}

impl AppState {
    pub async fn init(config: AppConfig) -> Result<Arc<Self>> {
        let config = Arc::new(config);

        let http = Client::builder()
            .pool_max_idle_per_host(16)
            .tcp_keepalive(Duration::from_secs(60))
            .gzip(true)
            .build()?;

        let duckdb = match DuckDbStore::open_async(&config, &http).await {
            Ok(opt) => opt.map(Arc::new),
            Err(err) => {
                if config.data_backend == DataBackend::DuckDb {
                    return Err(err);
                }
                tracing::warn!(
                    error = %err,
                    "Failed initializing DuckDB/Parquet backend in auto mode; falling back to Supabase"
                );
                None
            }
        };

        let supabase = SupabaseClient::new(
            http.clone(),
            config.supabase_url.clone(),
            config.supabase_key.clone(),
        );
        let hockeytech = HockeyTechClient::new(http.clone(), &config);
        let stripe = StripeClient::new(http.clone(), &config);
        let templates = TemplateEngine::new(&config.templates_dir)?;

        let teams = Arc::new(
            TeamDirectory::load(duckdb.as_deref(), &supabase, &config.teams_csv_path).await,
        );
        let schedule = ScheduleStore::new(
            hockeytech.clone(),
            Arc::clone(&config),
            Arc::clone(&teams),
        );
        let cold_load_gate = Arc::new(Semaphore::new(1));
        let analytics = AnalyticsStore::new(
            duckdb.clone(),
            supabase.clone(),
            Arc::clone(&teams),
            Arc::clone(&cold_load_gate),
        );

        let zones = ZoneClassifier::load(&config.zones_json_path).unwrap_or_else(|err| {
            tracing::warn!(
                path = %config.zones_json_path.display(),
                error = %err,
                "Failed loading zones.json; falling back to empty ZoneClassifier"
            );
            ZoneClassifier::default()
        });
        let xg_model = XgModel::load(&config.xg_model_path).unwrap_or_else(|err| {
            tracing::warn!(
                path = %config.xg_model_path.display(),
                error = %err,
                "Failed loading xg_model.json; falling back to default XgModel"
            );
            XgModel::default()
        });

        let game_summary_cache = Cache::builder()
            .max_capacity(256)
            .time_to_live(Duration::from_secs(600))
            .build();

        let player_profile_cache = Cache::builder()
            .max_capacity(1024)
            .time_to_live(Duration::from_secs(6 * 3600))
            .build();

        let game_bundle_cache = Cache::builder()
            .max_capacity(64)
            .time_to_live(Duration::from_secs(600))
            .build();

        // Byte-weighted cap (~16 MB max) for proxied headshots & team logos
        let image_proxy_cache = Cache::builder()
            .weigher(|_k: &String, v: &CachedImage| -> u32 {
                (v.data.len().min(u32::MAX as usize) as u32).saturating_add(64)
            })
            .max_capacity(16 * 1024 * 1024)
            .time_to_live(Duration::from_secs(86_400))
            .build();

        let lt_shifts_cache = Cache::builder()
            .max_capacity(6)
            .time_to_live(Duration::from_secs(900))
            .build();

        let lt_pbp_cache = Cache::builder()
            .max_capacity(2)
            .time_to_live(Duration::from_secs(900))
            .build();

        let lt_league_cache = Cache::builder()
            .max_capacity(4)
            .time_to_live(Duration::from_secs(900))
            .build();

        Ok(Arc::new(Self {
            config,
            http,
            duckdb,
            supabase,
            hockeytech,
            stripe,
            templates,
            teams,
            schedule,
            analytics,
            zones,
            xg_model,
            cold_load_gate,
            data_hub_heavy_sem: Arc::new(Semaphore::new(2)),
            game_summary_cache,
            player_profile_cache,
            game_bundle_cache,
            image_proxy_cache,
            lt_shifts_cache,
            lt_pbp_cache,
            lt_league_cache,
        }))
    }

    /// Invalidate derived in-memory caches after remote Parquet files update.
    pub fn invalidate_data_caches(&self) {
        self.game_bundle_cache.invalidate_all();
        self.lt_shifts_cache.invalidate_all();
        self.lt_pbp_cache.invalidate_all();
        self.lt_league_cache.invalidate_all();
    }

    /// Fetch game summary through bounded `game_summary_cache` (600s TTL).
    pub async fn get_game_summary_cached(&self, game_id: i32) -> Option<Arc<serde_json::Value>> {
        if let Some(hit) = self.game_summary_cache.get(&game_id).await {
            return Some(hit);
        }
        match self.hockeytech.fetch_game_summary(game_id).await {
            Ok(Some(val)) => {
                let arc = Arc::new(val);
                self.game_summary_cache
                    .insert(game_id, Arc::clone(&arc))
                    .await;
                Some(arc)
            }
            _ => None,
        }
    }
}
