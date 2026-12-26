use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use tokio::sync::{Mutex, RwLock, Semaphore};

use crate::clients::duckdb_store::DuckDbStore;
use crate::clients::supabase::{SupabaseClient, DEFAULT_PAGE_SIZE};
use crate::store::intern::{extract_yt_id, norm_name, split_on_ice_names, StringInterner, Sym};
use crate::store::teams::TeamDirectory;

pub const ANALYTICS_TTL: Duration = Duration::from_secs(1800);
pub const SHIFTS_TOI_TTL: Duration = Duration::from_secs(600);

const PBP_SELECT: &str = "game_id,event_id,game_date,timestamp,event,team,venue,team_home,team_away,\
period,strength,score_state,p1_name,p2_name,p3_name,goalie_name,\
home_players_names,away_players_names,x,y,xg,box_id,season,state,video_time,video_url,shift_index";

const LINEUPS_SELECT: &str = "game_id,game_date,team,venue,number,name,position,toi,season,state";
const PLAYERS_SELECT: &str = "player_id,first_name,last_name,name,jersey_number,position,team_id";
const ZONE_TIME_SELECT: &str = "game_id,season,state,team,team_name,period,strength,live_s,oz_s,nz_s,dz_s,oz_pct,nz_pct,dz_pct";
const ZONE_TIME_PLAYERS_SELECT: &str = "game_id,season,state,team,player_id,number,name,position,unit,live_on_ice_s,oz_s,nz_s,dz_s,oz_pct,nz_pct,dz_pct,ev5v5_live_s,ev5v5_oz_pct,ev5v5_dz_pct";
const TRACKED_GAMES_SELECT: &str = "game_id,season,state,game_date,home_team,away_team,home_code,away_code,periods_tracked,pbp_video_url,pbp_events_total,pbp_events_with_video_time,shifts_count,official_game_sec,tracked_game_sec,video_coverage_ratio";
const SHIFTS_TOI_SELECT: &str = "season,state,game_id,player_id,goalie_id,duration,strength_state";

// Strength bucket codes for compact ShiftsToiSnapshot keys
pub const BUCKET_5V5: u8 = 0;
pub const BUCKET_PP: u8 = 1;
pub const BUCKET_SH: u8 = 2;
pub const BUCKET_OTHER: u8 = 3;

pub fn shift_bucket_code(raw: &str) -> u8 {
    match raw.trim() {
        "5v5" => BUCKET_5V5,
        "5v4" | "5v3" | "4v3" => BUCKET_PP,
        "4v5" | "3v5" | "3v4" => BUCKET_SH,
        _ => BUCKET_OTHER,
    }
}

pub fn shift_bucket_str(raw: &str) -> &'static str {
    match shift_bucket_code(raw) {
        BUCKET_5V5 => "5v5",
        BUCKET_PP => "pp",
        BUCKET_SH => "sh",
        _ => "other",
    }
}

/// Compact event kind bit-tag for zero-allocation event filtering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum EventKind {
    Shot = 0,
    Goal = 1,
    Block = 2,
    Miss = 3,
    Penalty = 4,
    Penaltyshot = 5,
}

impl EventKind {
    pub fn parse(ev: &str) -> Option<Self> {
        match ev.trim() {
            "Shot" => Some(Self::Shot),
            "Goal" => Some(Self::Goal),
            "Block" => Some(Self::Block),
            "Miss" => Some(Self::Miss),
            "Penalty" => Some(Self::Penalty),
            "Penaltyshot" => Some(Self::Penaltyshot),
            _ => None,
        }
    }

    #[inline]
    pub fn is_goal(self) -> bool {
        self == Self::Goal
    }

    #[inline]
    pub fn is_shot_on_net(self) -> bool {
        matches!(self, Self::Shot | Self::Goal | Self::Penaltyshot)
    }

    #[inline]
    pub fn is_report_shot(self) -> bool {
        matches!(self, Self::Shot | Self::Goal)
    }

    #[inline]
    pub fn is_block(self) -> bool {
        self == Self::Block
    }

    #[inline]
    pub fn is_miss(self) -> bool {
        self == Self::Miss
    }

    #[inline]
    pub fn is_penalty(self) -> bool {
        self == Self::Penalty
    }

    #[inline]
    pub fn is_corsi(self) -> bool {
        matches!(self, Self::Shot | Self::Goal | Self::Block | Self::Miss | Self::Penaltyshot)
    }

    #[inline]
    pub fn is_fenwick(self) -> bool {
        matches!(self, Self::Shot | Self::Goal | Self::Miss | Self::Penaltyshot)
    }

    /// True for events loaded by `player_pages_api.py` (excludes Penalty).
    #[inline]
    pub fn is_shot_attempt(self) -> bool {
        self != Self::Penalty
    }

    /// True for events loaded by `report_data.py` (excludes Penaltyshot).
    #[inline]
    pub fn is_report_event(self) -> bool {
        self != Self::Penaltyshot
    }

    pub fn outcome_str(self) -> &'static str {
        match self {
            Self::Goal => "Goal",
            Self::Shot | Self::Penaltyshot => "On Net",
            Self::Block => "Block",
            Self::Miss => "Miss",
            Self::Penalty => "",
        }
    }
}

/// Compact string-interned PBP row shared across Report, Teams, Skaters, Goalies, and Player Pages.
#[derive(Debug, Clone)]
pub struct CompactPbpRow {
    pub game_id: i32,
    pub event_id: i32,
    pub kind: EventKind,
    pub date: Sym,
    pub season: Sym,
    pub state: Sym,
    pub period: Sym,
    pub timestamp: Sym,
    pub strength: Sym,
    pub score_state: Sym,
    pub event: Sym,
    pub team_for: Sym,
    pub team_against: Sym,
    pub team_home: Sym,
    pub team_away: Sym,
    pub is_home_for: bool,
    pub shooter: Sym,
    pub assist1: Sym,
    pub assist2: Sym,
    pub goalie: Sym,
    pub box_id: Sym,
    pub x: Option<f32>,
    pub y: Option<f32>,
    pub adj_x: Option<f32>,
    pub adj_y: Option<f32>,
    pub xg: Option<f64>,
    pub shot_distance: Option<f32>,
    pub on_ice_home: SmallVec<[Sym; 6]>,
    pub on_ice_away: SmallVec<[Sym; 6]>,
    pub video_id: Sym,
    pub video_url: Sym,
    pub video_time: Option<f64>,
    pub shift_index: Option<i32>,
}

impl CompactPbpRow {
    #[inline]
    pub fn has_on_ice(&self, sym: Sym) -> bool {
        self.on_ice_home.contains(&sym) || self.on_ice_away.contains(&sym)
    }
}

#[derive(Debug, Clone)]
pub struct CompactLineupRow {
    pub game_id: i32,
    pub game_date: Sym,
    pub team: Sym,
    pub venue: Sym,
    pub number: Option<i32>,
    pub name: Sym,
    pub position: Sym,
    pub toi_sec: i32,
    pub season: Sym,
    pub state: Sym,
}

#[derive(Debug, Clone)]
pub struct LineupDetail {
    pub team: Sym,
    pub venue: Sym,
    pub position: Sym,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayerRecord {
    pub player_id: i32,
    pub first_name: String,
    pub last_name: String,
    pub name: String,
    pub jersey_number: Option<i32>,
    pub position: String,
    pub team_id: Option<i32>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PlayerProfile {
    pub player_id: Option<i32>,
    pub name: String,
    pub team: String,
    pub team_code: String,
    pub team_color: String,
    pub position: String,
    pub jersey: String,
    pub headshot_url: String,
}

#[derive(Debug, Clone)]
pub struct ZoneTimeTeamRow {
    pub game_id: i32,
    pub season: Sym,
    pub state: Sym,
    pub team: Sym,
    pub team_name: Sym,
    pub strength: Sym,
    pub live_s: f64,
    pub oz_s: f64,
    pub nz_s: f64,
    pub dz_s: f64,
    pub oz_pct: Option<f64>,
    pub nz_pct: Option<f64>,
    pub dz_pct: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct ZoneTimePlayerRow {
    pub game_id: i32,
    pub season: Sym,
    pub state: Sym,
    pub team: Sym,
    pub player_id: i32,
    pub number: Option<i32>,
    pub name: Sym,
    pub position: Sym,
    pub unit: Sym,
    pub live_on_ice_s: f64,
    pub oz_s: f64,
    pub nz_s: f64,
    pub dz_s: f64,
    pub oz_pct: Option<f64>,
    pub nz_pct: Option<f64>,
    pub dz_pct: Option<f64>,
    pub ev5v5_live_s: Option<f64>,
    pub ev5v5_oz_pct: Option<f64>,
    pub ev5v5_dz_pct: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrackedGameRow {
    pub game_id: i32,
    pub season: String,
    pub state: String,
    pub game_date: Option<String>,
    pub home_team: Option<String>,
    pub away_team: Option<String>,
    pub home_code: Option<String>,
    pub away_code: Option<String>,
    pub periods_tracked: Option<String>,
    pub pbp_video_url: Option<String>,
    pub pbp_events_total: Option<i32>,
    pub pbp_events_with_video_time: Option<i32>,
    pub shifts_count: Option<i32>,
    pub official_game_sec: Option<i32>,
    pub tracked_game_sec: Option<i32>,
    pub video_coverage_ratio: Option<f64>,
}

#[derive(Debug, Clone, Default)]
pub struct GameMeta {
    pub game_id: i32,
    pub date: String,
    pub season: String,
    pub state: String,
    pub home_team: String,
    pub away_team: String,
}

/// Unified, immutable, string-interned analytics snapshot replacing both
/// `report_data.ReportDataStore` and `player_pages_api._CACHE_DATA`.
pub struct AnalyticsSnapshot {
    pub strings: StringInterner,
    pub pbp: Vec<CompactPbpRow>,
    pub lineups: Vec<CompactLineupRow>,
    pub toi_lookup: HashMap<(i32, Sym), i32>,
    pub lineup_detail: HashMap<(i32, Sym), LineupDetail>,
    /// Fast per-player game/TOI index: `player_sym -> Vec<(game_id, toi_sec)>`.
    pub player_games: HashMap<Sym, Vec<(i32, i32)>>,
    pub players: Vec<PlayerRecord>,
    pub player_by_id: HashMap<i32, usize>,
    pub player_by_norm: HashMap<String, usize>,
    pub zone_time_teams: Vec<ZoneTimeTeamRow>,
    pub zone_time_players: Vec<ZoneTimePlayerRow>,
    pub tracked_games: Vec<TrackedGameRow>,
    pub tracked_by_gid: HashMap<i32, usize>,
    pub game_meta: HashMap<i32, GameMeta>,

    // Indexes for O(1) player/video/filter lookup
    pub by_shooter: HashMap<Sym, Vec<u32>>,
    pub by_goalie: HashMap<Sym, Vec<u32>>,
    pub video_exact: HashMap<(i32, Sym, Sym, Sym, Sym), (Sym, f64)>,
    pub video_fallback: HashMap<(i32, Sym, Sym, Sym), (Sym, f64)>,
    pub profiles: HashMap<String, PlayerProfile>,
    pub skaters: Vec<String>,
    pub goalies: Vec<String>,
    pub norm_skater_map: HashMap<String, String>,
    pub norm_goalie_map: HashMap<String, String>,
    pub seasons: Vec<String>,
    pub season_states: Vec<String>,
    pub strengths: Vec<String>,
}

impl AnalyticsSnapshot {
    #[inline]
    pub fn s(&self, sym: Sym) -> &str {
        self.strings.resolve(sym)
    }

    #[inline]
    pub fn sym(&self, value: &str) -> Option<Sym> {
        self.strings.get(value)
    }
}

/// Lazy strength-filtered TOI snapshot aggregated from `pwhl_shifts`.
pub struct ShiftsToiSnapshot {
    /// `(season, state, game_id, bucket_code, player_id) -> seconds`
    pub skater_sec: HashMap<(String, String, i32, u8, i32), f64>,
    /// `(season, state, game_id, bucket_code, goalie_id) -> seconds`
    pub goalie_sec: HashMap<(String, String, i32, u8, i32), f64>,
    pub tracked_game_ids: HashSet<i32>,
}

/// Thread-safe, single-flight, TTL-cached manager for `AnalyticsSnapshot` and `ShiftsToiSnapshot`.
pub struct AnalyticsStore {
    duckdb: Option<Arc<DuckDbStore>>,
    supabase: SupabaseClient,
    teams: Arc<TeamDirectory>,
    cold_load_gate: Arc<Semaphore>,
    snapshot: RwLock<Option<(Instant, Arc<AnalyticsSnapshot>)>>,
    load_mutex: Mutex<()>,
    shifts_toi: RwLock<Option<(Instant, Arc<ShiftsToiSnapshot>)>>,
    shifts_toi_mutex: Mutex<()>,
}

impl AnalyticsStore {
    pub fn new(
        duckdb: Option<Arc<DuckDbStore>>,
        supabase: SupabaseClient,
        teams: Arc<TeamDirectory>,
        cold_load_gate: Arc<Semaphore>,
    ) -> Self {
        Self {
            duckdb,
            supabase,
            teams,
            cold_load_gate,
            snapshot: RwLock::new(None),
            load_mutex: Mutex::new(()),
            shifts_toi: RwLock::new(None),
            shifts_toi_mutex: Mutex::new(()),
        }
    }

    /// Return the current `Arc<AnalyticsSnapshot>`, loading or refreshing if missing/expired.
    pub async fn get(&self) -> Result<Arc<AnalyticsSnapshot>> {
        self.load(false).await
    }

    /// Load or refresh the unified analytics snapshot (if `force` is true, bypasses TTL).
    pub async fn load(&self, force: bool) -> Result<Arc<AnalyticsSnapshot>> {
        if !force {
            let guard = self.snapshot.read().await;
            if let Some((ts, snap)) = guard.as_ref() {
                if ts.elapsed() < ANALYTICS_TTL {
                    return Ok(Arc::clone(snap));
                }
            }
        }

        // Single-flight mutex so concurrent cold requests share one build.
        let _flight = self.load_mutex.lock().await;
        if !force {
            let guard = self.snapshot.read().await;
            if let Some((ts, snap)) = guard.as_ref() {
                if ts.elapsed() < ANALYTICS_TTL {
                    return Ok(Arc::clone(snap));
                }
            }
        }

        let _permit = self.cold_load_gate.acquire().await?;
        let started = Instant::now();
        let snap = Arc::new(
            build_analytics_snapshot(self.duckdb.as_deref(), &self.supabase, &self.teams).await?,
        );
        tracing::info!(
            backend = if self.duckdb.is_some() { "duckdb" } else { "supabase" },
            pbp_rows = snap.pbp.len(),
            lineup_rows = snap.lineups.len(),
            players = snap.players.len(),
            interned_strings = snap.strings.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "Built unified AnalyticsSnapshot"
        );

        {
            let mut guard = self.snapshot.write().await;
            *guard = Some((Instant::now(), Arc::clone(&snap)));
        }
        Ok(snap)
    }

    /// Lazy-load aggregated shift TOI (`pwhl_shifts`) under `cold_load_gate` (TTL 600s).
    pub async fn get_shifts_toi(&self, force: bool) -> Result<Arc<ShiftsToiSnapshot>> {
        if !force {
            let guard = self.shifts_toi.read().await;
            if let Some((ts, snap)) = guard.as_ref() {
                if ts.elapsed() < SHIFTS_TOI_TTL {
                    return Ok(Arc::clone(snap));
                }
            }
        }

        let _flight = self.shifts_toi_mutex.lock().await;
        if !force {
            let guard = self.shifts_toi.read().await;
            if let Some((ts, snap)) = guard.as_ref() {
                if ts.elapsed() < SHIFTS_TOI_TTL {
                    return Ok(Arc::clone(snap));
                }
            }
        }

        let _permit = self.cold_load_gate.acquire().await?;
        let started = Instant::now();
        let snap = Arc::new(
            build_shifts_toi_snapshot(self.duckdb.as_deref(), &self.supabase).await?,
        );
        tracing::info!(
            backend = if self.duckdb.is_some() { "duckdb" } else { "supabase" },
            skater_entries = snap.skater_sec.len(),
            goalie_entries = snap.goalie_sec.len(),
            tracked_games = snap.tracked_game_ids.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "Built ShiftsToiSnapshot"
        );

        {
            let mut guard = self.shifts_toi.write().await;
            *guard = Some((Instant::now(), Arc::clone(&snap)));
        }
        Ok(snap)
    }
}

// ============================================================================
// Raw PostgREST deserialization structs (dropped immediately per page)
// ============================================================================

#[derive(Debug, Deserialize)]
struct RawLineupRow {
    game_id: Option<i32>,
    game_date: Option<String>,
    team: Option<String>,
    venue: Option<String>,
    number: Option<i32>,
    name: Option<String>,
    position: Option<String>,
    toi: Option<i32>,
    season: Option<String>,
    state: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RawPlayerRow {
    player_id: Option<i32>,
    first_name: Option<String>,
    last_name: Option<String>,
    name: Option<String>,
    jersey_number: Option<i32>,
    position: Option<String>,
    team_id: Option<i32>,
}

#[derive(Debug, Deserialize)]
struct RawZoneTimeTeamRow {
    game_id: Option<i32>,
    season: Option<String>,
    state: Option<String>,
    team: Option<String>,
    team_name: Option<String>,
    strength: Option<String>,
    live_s: Option<f64>,
    oz_s: Option<f64>,
    nz_s: Option<f64>,
    dz_s: Option<f64>,
    oz_pct: Option<f64>,
    nz_pct: Option<f64>,
    dz_pct: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct RawZoneTimePlayerRow {
    game_id: Option<i32>,
    season: Option<String>,
    state: Option<String>,
    team: Option<String>,
    player_id: Option<i32>,
    number: Option<i32>,
    name: Option<String>,
    position: Option<String>,
    unit: Option<String>,
    live_on_ice_s: Option<f64>,
    oz_s: Option<f64>,
    nz_s: Option<f64>,
    dz_s: Option<f64>,
    oz_pct: Option<f64>,
    nz_pct: Option<f64>,
    dz_pct: Option<f64>,
    ev5v5_live_s: Option<f64>,
    ev5v5_oz_pct: Option<f64>,
    ev5v5_dz_pct: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct RawPbpRow {
    game_id: Option<i32>,
    event_id: Option<i32>,
    game_date: Option<String>,
    timestamp: Option<String>,
    event: Option<String>,
    team: Option<String>,
    venue: Option<String>,
    team_home: Option<String>,
    team_away: Option<String>,
    period: Option<serde_json::Value>,
    strength: Option<String>,
    score_state: Option<serde_json::Value>,
    p1_name: Option<String>,
    p2_name: Option<String>,
    p3_name: Option<String>,
    goalie_name: Option<String>,
    home_players_names: Option<String>,
    away_players_names: Option<String>,
    x: Option<f64>,
    y: Option<f64>,
    xg: Option<f64>,
    box_id: Option<String>,
    season: Option<String>,
    state: Option<String>,
    video_time: Option<f64>,
    video_url: Option<String>,
    shift_index: Option<i32>,
}

#[derive(Debug, Deserialize)]
struct RawShiftToiRow {
    season: Option<String>,
    state: Option<String>,
    game_id: Option<i32>,
    player_id: Option<String>,
    goalie_id: Option<i32>,
    duration: Option<f64>,
    strength_state: Option<String>,
}

fn json_val_to_string(v: Option<serde_json::Value>) -> String {
    match v {
        Some(serde_json::Value::String(s)) => s.trim().to_string(),
        Some(serde_json::Value::Number(n)) => n.to_string(),
        Some(serde_json::Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

async fn build_analytics_snapshot(
    duckdb: Option<&DuckDbStore>,
    supabase: &SupabaseClient,
    teams: &TeamDirectory,
) -> Result<AnalyticsSnapshot> {
    let mut strings = StringInterner::new();

    // 1. Fetch smaller metadata tables (DuckDB/Parquet if active, else Supabase)
    let (raw_lineups, raw_players, raw_zt_teams, raw_zt_players, tracked_games) =
        if let Some(db) = duckdb {
            load_metadata_from_duckdb(db).await?
        } else {
            let lineups_params = [
                ("select", LINEUPS_SELECT),
                ("order", "game_date.asc,game_id.asc"),
            ];
            let players_params = [("select", PLAYERS_SELECT), ("order", "player_id.asc")];
            let zt_teams_params = [("select", ZONE_TIME_SELECT), ("period", "eq.ALL")];
            let zt_players_params = [("select", ZONE_TIME_PLAYERS_SELECT)];
            let tracked_params = [("select", TRACKED_GAMES_SELECT)];

            let lineups_fut =
                supabase.fetch_all::<RawLineupRow, _, _>("pwhl_lineups", &lineups_params);
            let players_fut =
                supabase.fetch_all::<RawPlayerRow, _, _>("pwhl_players", &players_params);
            let zt_teams_fut =
                supabase.fetch_all::<RawZoneTimeTeamRow, _, _>("pwhl_zone_time", &zt_teams_params);
            let zt_players_fut = supabase.fetch_all::<RawZoneTimePlayerRow, _, _>(
                "pwhl_zone_time_players",
                &zt_players_params,
            );
            let tracked_fut =
                supabase.fetch_all::<TrackedGameRow, _, _>("pwhl_tracked_games", &tracked_params);

            let (raw_lineups, raw_players, raw_zt_teams, raw_zt_players, tracked_games_res) =
                tokio::join!(
                    lineups_fut,
                    players_fut,
                    zt_teams_fut,
                    zt_players_fut,
                    tracked_fut
                );

            (
                raw_lineups?,
                raw_players.unwrap_or_default(),
                raw_zt_teams.unwrap_or_default(),
                raw_zt_players.unwrap_or_default(),
                tracked_games_res.unwrap_or_default(),
            )
        };

    // 2. Process players directory
    let mut players = Vec::with_capacity(raw_players.len());
    let mut player_by_id = HashMap::with_capacity(raw_players.len());
    let mut player_by_norm = HashMap::with_capacity(raw_players.len());
    let mut pid_to_name: HashMap<i32, String> = HashMap::with_capacity(raw_players.len());
    let mut profiles: HashMap<String, PlayerProfile> = HashMap::with_capacity(raw_players.len());

    for rp in raw_players {
        let Some(pid) = rp.player_id else { continue };
        let name = rp.name.unwrap_or_default().trim().to_string();
        if name.is_empty() {
            continue;
        }
        let pos = rp.position.unwrap_or_default().trim().to_string();
        let team_meta = rp
            .team_id
            .and_then(|tid| teams.get_by_id(&tid.to_string()));
        let profile = PlayerProfile {
            player_id: Some(pid),
            name: name.clone(),
            team: team_meta.map(|t| t.name.clone()).unwrap_or_default(),
            team_code: team_meta.map(|t| t.team_code.clone()).unwrap_or_default(),
            team_color: team_meta
                .map(|t| t.color.clone())
                .filter(|c| !c.is_empty())
                .unwrap_or_else(|| "#8E7CD6".to_string()),
            position: pos.clone(),
            jersey: rp
                .jersey_number
                .map(|n| n.to_string())
                .unwrap_or_default(),
            headshot_url: format!("/api/pwhl/headshot/{pid}.jpg"),
        };
        profiles.insert(name.clone(), profile);
        pid_to_name.insert(pid, name.clone());

        let idx = players.len();
        player_by_id.insert(pid, idx);
        player_by_norm.insert(norm_name(&name), idx);
        players.push(PlayerRecord {
            player_id: pid,
            first_name: rp.first_name.unwrap_or_default().trim().to_string(),
            last_name: rp.last_name.unwrap_or_default().trim().to_string(),
            name,
            jersey_number: rp.jersey_number,
            position: pos,
            team_id: rp.team_id,
        });
    }

    // 3. Process lineups + TOI + team_jersey_latest + game_meta seeds
    let mut lineups = Vec::with_capacity(raw_lineups.len());
    let mut toi_lookup: HashMap<(i32, Sym), i32> = HashMap::with_capacity(raw_lineups.len());
    let mut lineup_detail: HashMap<(i32, Sym), LineupDetail> =
        HashMap::with_capacity(raw_lineups.len());
    let mut player_games: HashMap<Sym, Vec<(i32, i32)>> = HashMap::new();
    let mut team_jersey_latest: HashMap<(String, i32), String> = HashMap::new();
    let mut goalies_set: HashSet<String> = HashSet::new();
    let mut skaters_set: HashSet<String> = HashSet::new();
    let mut game_meta: HashMap<i32, GameMeta> = HashMap::new();

    for rl in raw_lineups {
        let Some(gid) = rl.game_id else { continue };
        let name_str = rl.name.unwrap_or_default().trim().to_string();
        if name_str.is_empty() {
            continue;
        }
        let team_str = rl.team.unwrap_or_default().trim().to_string();
        let venue_str = rl.venue.unwrap_or_default().trim().to_string();
        let pos_str = rl.position.unwrap_or_default().trim().to_string();
        let date_str = rl.game_date.unwrap_or_default().trim().to_string();
        let season_str = rl.season.unwrap_or_default().trim().to_string();
        let state_str = rl.state.unwrap_or_default().trim().to_string();
        let toi_sec = rl.toi.unwrap_or(0);

        let name_sym = strings.intern(&name_str);
        let team_sym = strings.intern(&team_str);
        let venue_sym = strings.intern(&venue_str);
        let pos_sym = strings.intern(&pos_str);
        let date_sym = strings.intern(&date_str);
        let season_sym = strings.intern(&season_str);
        let state_sym = strings.intern(&state_str);

        if pos_str.eq_ignore_ascii_case("G") {
            goalies_set.insert(name_str.clone());
        } else {
            skaters_set.insert(name_str.clone());
        }

        if let Some(num) = rl.number {
            if let Some(tm) = teams.resolve(&team_str) {
                team_jersey_latest.insert((tm.team_code.clone(), num), name_str.clone());
            }
        }

        // Backfill profile if missing or lacking team/position
        let entry = profiles.entry(name_str.clone()).or_insert_with(|| {
            let tm = teams.resolve(&team_str);
            PlayerProfile {
                player_id: None,
                name: name_str.clone(),
                team: team_str.clone(),
                team_code: tm.map(|t| t.team_code.clone()).unwrap_or_default(),
                team_color: tm
                    .map(|t| t.color.clone())
                    .filter(|c| !c.is_empty())
                    .unwrap_or_else(|| "#8E7CD6".to_string()),
                position: pos_str.clone(),
                jersey: rl.number.map(|n| n.to_string()).unwrap_or_default(),
                headshot_url: String::new(),
            }
        });
        if !team_str.is_empty() {
            entry.team = team_str.clone();
            if let Some(tm) = teams.resolve(&team_str) {
                entry.team_code = tm.team_code.clone();
                if !tm.color.is_empty() {
                    entry.team_color = tm.color.clone();
                }
            }
        }
        if entry.position.is_empty() && !pos_str.is_empty() {
            entry.position = pos_str.clone();
        }
        if entry.jersey.is_empty() {
            if let Some(num) = rl.number {
                entry.jersey = num.to_string();
            }
        }

        toi_lookup.insert((gid, name_sym), toi_sec);
        lineup_detail.insert(
            (gid, name_sym),
            LineupDetail {
                team: team_sym,
                venue: venue_sym,
                position: pos_sym,
            },
        );
        player_games.entry(name_sym).or_default().push((gid, toi_sec));

        let gm = game_meta.entry(gid).or_insert_with(|| GameMeta {
            game_id: gid,
            ..Default::default()
        });
        if gm.date.is_empty() && !date_str.is_empty() {
            gm.date = date_str;
        }
        if gm.season.is_empty() && !season_str.is_empty() {
            gm.season = season_str;
        }
        if gm.state.is_empty() && !state_str.is_empty() {
            gm.state = state_str;
        }
        if venue_str.eq_ignore_ascii_case("Home") && gm.home_team.is_empty() {
            gm.home_team = team_str;
        } else if venue_str.eq_ignore_ascii_case("Away") && gm.away_team.is_empty() {
            gm.away_team = team_str;
        }

        lineups.push(CompactLineupRow {
            game_id: gid,
            game_date: date_sym,
            team: team_sym,
            venue: venue_sym,
            number: rl.number,
            name: name_sym,
            position: pos_sym,
            toi_sec,
            season: season_sym,
            state: state_sym,
        });
    }

    // 4. Process zone_time & zone_time_players
    let mut zone_time_teams = Vec::with_capacity(raw_zt_teams.len());
    for rz in raw_zt_teams {
        let Some(gid) = rz.game_id else { continue };
        zone_time_teams.push(ZoneTimeTeamRow {
            game_id: gid,
            season: strings.intern(rz.season.as_deref().unwrap_or("").trim()),
            state: strings.intern(rz.state.as_deref().unwrap_or("").trim()),
            team: strings.intern(rz.team.as_deref().unwrap_or("").trim()),
            team_name: strings.intern(rz.team_name.as_deref().unwrap_or("").trim()),
            strength: strings.intern(rz.strength.as_deref().unwrap_or("").trim()),
            live_s: rz.live_s.unwrap_or(0.0),
            oz_s: rz.oz_s.unwrap_or(0.0),
            nz_s: rz.nz_s.unwrap_or(0.0),
            dz_s: rz.dz_s.unwrap_or(0.0),
            oz_pct: rz.oz_pct,
            nz_pct: rz.nz_pct,
            dz_pct: rz.dz_pct,
        });
    }

    let mut zone_time_players = Vec::with_capacity(raw_zt_players.len());
    for rz in raw_zt_players {
        let Some(gid) = rz.game_id else { continue };
        let pid = rz.player_id.unwrap_or(0);
        let team_code = rz.team.as_deref().unwrap_or("").trim().to_uppercase();
        let canonical_name = pid_to_name
            .get(&pid)
            .cloned()
            .or_else(|| {
                rz.number
                    .and_then(|num| team_jersey_latest.get(&(team_code.clone(), num)).cloned())
            })
            .unwrap_or_else(|| rz.name.unwrap_or_default().trim().to_string());

        zone_time_players.push(ZoneTimePlayerRow {
            game_id: gid,
            season: strings.intern(rz.season.as_deref().unwrap_or("").trim()),
            state: strings.intern(rz.state.as_deref().unwrap_or("").trim()),
            team: strings.intern(&team_code),
            player_id: pid,
            number: rz.number,
            name: strings.intern(&canonical_name),
            position: strings.intern(rz.position.as_deref().unwrap_or("").trim()),
            unit: strings.intern(rz.unit.as_deref().unwrap_or("").trim()),
            live_on_ice_s: rz.live_on_ice_s.unwrap_or(0.0),
            oz_s: rz.oz_s.unwrap_or(0.0),
            nz_s: rz.nz_s.unwrap_or(0.0),
            dz_s: rz.dz_s.unwrap_or(0.0),
            oz_pct: rz.oz_pct,
            nz_pct: rz.nz_pct,
            dz_pct: rz.dz_pct,
            ev5v5_live_s: rz.ev5v5_live_s,
            ev5v5_oz_pct: rz.ev5v5_oz_pct,
            ev5v5_dz_pct: rz.ev5v5_dz_pct,
        });
    }

    let mut tracked_by_gid = HashMap::with_capacity(tracked_games.len());
    for (idx, tg) in tracked_games.iter().enumerate() {
        tracked_by_gid.insert(tg.game_id, idx);
    }

    // 5. Stream `pwhl_pbp` page-by-page (keeps peak RAM tiny; drops raw page immediately)
    let mut pbp: Vec<CompactPbpRow> = Vec::with_capacity(65_536);
    let mut by_shooter: HashMap<Sym, Vec<u32>> = HashMap::new();
    let mut by_goalie: HashMap<Sym, Vec<u32>> = HashMap::new();
    let mut video_exact: HashMap<(i32, Sym, Sym, Sym, Sym), (Sym, f64)> = HashMap::new();
    let mut video_fallback: HashMap<(i32, Sym, Sym, Sym), (Sym, f64)> = HashMap::new();
    let mut seasons_set: HashSet<String> = HashSet::new();
    let mut states_set: HashSet<String> = HashSet::new();
    let mut strengths_set: HashSet<String> = HashSet::new();

    let mut push_pbp_row = |r: RawPbpRow| {
        let Some(gid) = r.game_id else { return };
        let ev_str = r.event.as_deref().unwrap_or("").trim();
        let Some(kind) = EventKind::parse(ev_str) else {
            return;
        };

        let date_str = r.game_date.as_deref().unwrap_or("").trim();
        let season_str = r.season.as_deref().unwrap_or("").trim();
        let state_str = r.state.as_deref().unwrap_or("").trim();
        let period_str = json_val_to_string(r.period);
        let ts_str = r.timestamp.as_deref().unwrap_or("").trim();
        let strength_str = r.strength.as_deref().unwrap_or("").trim();
        let score_state_str = json_val_to_string(r.score_state);
        let team_for_str = r.team.as_deref().unwrap_or("").trim();
        let venue_str = r.venue.as_deref().unwrap_or("").trim();
        let home_str = r.team_home.as_deref().unwrap_or("").trim();
        let away_str = r.team_away.as_deref().unwrap_or("").trim();
        let team_against_str = if !team_for_str.is_empty() && team_for_str == home_str {
            away_str
        } else if !team_for_str.is_empty() && team_for_str == away_str {
            home_str
        } else if venue_str.eq_ignore_ascii_case("Home") {
            away_str
        } else {
            home_str
        };
        let is_home_for = venue_str.eq_ignore_ascii_case("Home")
            || (!team_for_str.is_empty() && team_for_str == home_str);

        let shooter_str = r.p1_name.as_deref().unwrap_or("").trim();
        let assist1_str = r.p2_name.as_deref().unwrap_or("").trim();
        let assist2_str = r.p3_name.as_deref().unwrap_or("").trim();
        let goalie_str = r.goalie_name.as_deref().unwrap_or("").trim();
        let box_id_str = r.box_id.as_deref().unwrap_or("").trim();

        if !season_str.is_empty() {
            seasons_set.insert(season_str.to_string());
        }
        if !state_str.is_empty() {
            states_set.insert(state_str.to_string());
        }
        if !strength_str.is_empty() {
            strengths_set.insert(strength_str.to_string());
        }
        if kind.is_shot_attempt() {
            if !shooter_str.is_empty() {
                skaters_set.insert(shooter_str.to_string());
            }
            if !goalie_str.is_empty() {
                goalies_set.insert(goalie_str.to_string());
            }
        }

        // Update game_meta
        let gm = game_meta.entry(gid).or_insert_with(|| GameMeta {
            game_id: gid,
            ..Default::default()
        });
        if gm.date.is_empty() && !date_str.is_empty() {
            gm.date = date_str.to_string();
        }
        if gm.season.is_empty() && !season_str.is_empty() {
            gm.season = season_str.to_string();
        }
        if gm.state.is_empty() && !state_str.is_empty() {
            gm.state = state_str.to_string();
        }
        if gm.home_team.is_empty() && !home_str.is_empty() {
            gm.home_team = home_str.to_string();
        }
        if gm.away_team.is_empty() && !away_str.is_empty() {
            gm.away_team = away_str.to_string();
        }

        let date_sym = strings.intern(date_str);
        let season_sym = strings.intern(season_str);
        let state_sym = strings.intern(state_str);
        let period_sym = strings.intern(&period_str);
        let ts_sym = strings.intern(ts_str);
        let strength_sym = strings.intern(strength_str);
        let score_state_sym = strings.intern(&score_state_str);
        let event_sym = strings.intern(ev_str);
        let team_for_sym = strings.intern(team_for_str);
        let team_against_sym = strings.intern(team_against_str);
        let team_home_sym = strings.intern(home_str);
        let team_away_sym = strings.intern(away_str);
        let shooter_sym = strings.intern(shooter_str);
        let assist1_sym = strings.intern(assist1_str);
        let assist2_sym = strings.intern(assist2_str);
        let goalie_sym = strings.intern(goalie_str);
        let box_id_sym = strings.intern(box_id_str);

        let mut on_ice_home: SmallVec<[Sym; 6]> = SmallVec::new();
        if let Some(raw_h) = r.home_players_names.as_deref() {
            for p in split_on_ice_names(raw_h) {
                on_ice_home.push(strings.intern(p));
            }
        }
        let mut on_ice_away: SmallVec<[Sym; 6]> = SmallVec::new();
        if let Some(raw_a) = r.away_players_names.as_deref() {
            for p in split_on_ice_names(raw_a) {
                on_ice_away.push(strings.intern(p));
            }
        }

        let x_f32 = r.x.filter(|v| v.is_finite()).map(|v| v as f32);
        let y_f32 = r.y.filter(|v| v.is_finite()).map(|v| v as f32);
        let shot_distance = match (r.x, r.y) {
            (Some(xv), Some(yv)) if xv.is_finite() && yv.is_finite() => {
                let d = ((89.0 - xv).hypot(yv) * 10.0).round() / 10.0;
                Some(d as f32)
            }
            _ => None,
        };

        let raw_vurl = r.video_url.as_deref().unwrap_or("").trim();
        let yt_id = if !raw_vurl.is_empty() && r.video_time.is_some() {
            extract_yt_id(raw_vurl)
        } else {
            String::new()
        };
        let (video_id_sym, video_url_sym, video_time_opt) = if !yt_id.is_empty() {
            let vt = r.video_time.map(|v| (v * 100.0).round() / 100.0);
            let vid_sym = strings.intern(&yt_id);
            if let Some(vtf) = vt {
                video_exact
                    .entry((gid, period_sym, ts_sym, event_sym, shooter_sym))
                    .or_insert((vid_sym, vtf));
                video_fallback
                    .entry((gid, period_sym, ts_sym, event_sym))
                    .or_insert((vid_sym, vtf));
            }
            (vid_sym, strings.intern(raw_vurl), vt)
        } else {
            (Sym::EMPTY, Sym::EMPTY, None)
        };

        let idx = pbp.len() as u32;
        if kind.is_shot_attempt() {
            if !shooter_sym.is_empty() {
                by_shooter.entry(shooter_sym).or_default().push(idx);
            }
            if !goalie_sym.is_empty() {
                by_goalie.entry(goalie_sym).or_default().push(idx);
            }
        }

        pbp.push(CompactPbpRow {
            game_id: gid,
            event_id: r.event_id.unwrap_or(0),
            kind,
            date: date_sym,
            season: season_sym,
            state: state_sym,
            period: period_sym,
            timestamp: ts_sym,
            strength: strength_sym,
            score_state: score_state_sym,
            event: event_sym,
            team_for: team_for_sym,
            team_against: team_against_sym,
            team_home: team_home_sym,
            team_away: team_away_sym,
            is_home_for,
            shooter: shooter_sym,
            assist1: assist1_sym,
            assist2: assist2_sym,
            goalie: goalie_sym,
            box_id: box_id_sym,
            x: x_f32,
            y: y_f32,
            adj_x: x_f32,
            adj_y: y_f32,
            xg: r.xg.filter(|v| v.is_finite()),
            shot_distance,
            on_ice_home,
            on_ice_away,
            video_id: video_id_sym,
            video_url: video_url_sym,
            video_time: video_time_opt,
            shift_index: r.shift_index,
        });
    };

    if let Some(db) = duckdb {
        let raw_pbp = load_pbp_from_duckdb(db).await?;
        for r in raw_pbp {
            push_pbp_row(r);
        }
    } else {
        let pbp_params = [
            ("select", PBP_SELECT.to_string()),
            (
                "event",
                "in.(Shot,Goal,Block,Miss,Penalty,Penaltyshot)".to_string(),
            ),
            ("order", "game_date.asc,game_id.asc,event_id.asc".to_string()),
        ];

        supabase
            .stream_pages::<RawPbpRow, _, _, _>(
                "pwhl_pbp",
                &pbp_params,
                DEFAULT_PAGE_SIZE,
                |page| {
                    for r in page {
                        push_pbp_row(r);
                    }
                },
            )
            .await?;
    }

    // 6. Compute per-(game_id, period, team_for) orientation sign for adj_x / adj_y
    //    matching `report_data._aggregate_and_normalize`.
    let mut sum_x: HashMap<(i32, Sym, Sym), f64> = HashMap::new();
    for row in &pbp {
        if let Some(xv) = row.x {
            *sum_x
                .entry((row.game_id, row.period, row.team_for))
                .or_insert(0.0) += xv as f64;
        }
    }
    for row in &mut pbp {
        if let (Some(xv), Some(yv)) = (row.x, row.y) {
            let total = sum_x
                .get(&(row.game_id, row.period, row.team_for))
                .copied()
                .unwrap_or(0.0);
            let sign: f32 = if total >= 0.0 { 1.0 } else { -1.0 };
            row.adj_x = Some(xv * sign);
            row.adj_y = Some(yv * sign);
        } else {
            row.adj_x = None;
            row.adj_y = None;
        }
    }

    // 7. Build sorted skater/goalie lists (case-insensitive, skaters exclude goalies)
    let mut goalies: Vec<String> = goalies_set.iter().cloned().collect();
    goalies.sort_by(|a, b| a.to_lowercase().cmp(&b.to_lowercase()).then_with(|| a.cmp(b)));

    let mut skaters: Vec<String> = skaters_set
        .into_iter()
        .filter(|n| !goalies_set.contains(n))
        .collect();
    skaters.sort_by(|a, b| a.to_lowercase().cmp(&b.to_lowercase()).then_with(|| a.cmp(b)));

    let norm_skater_map: HashMap<String, String> = skaters
        .iter()
        .map(|n| (norm_name(n), n.clone()))
        .collect();
    let norm_goalie_map: HashMap<String, String> = goalies
        .iter()
        .map(|n| (norm_name(n), n.clone()))
        .collect();

    let mut seasons: Vec<String> = seasons_set.into_iter().collect();
    seasons.sort_by(|a, b| b.cmp(a));
    let mut season_states: Vec<String> = states_set.into_iter().collect();
    season_states.sort();
    let mut strengths: Vec<String> = strengths_set.into_iter().collect();
    strengths.sort();

    Ok(AnalyticsSnapshot {
        strings,
        pbp,
        lineups,
        toi_lookup,
        lineup_detail,
        player_games,
        players,
        player_by_id,
        player_by_norm,
        zone_time_teams,
        zone_time_players,
        tracked_games,
        tracked_by_gid,
        game_meta,
        by_shooter,
        by_goalie,
        video_exact,
        video_fallback,
        profiles,
        skaters,
        goalies,
        norm_skater_map,
        norm_goalie_map,
        seasons,
        season_states,
        strengths,
    })
}

async fn load_metadata_from_duckdb(
    db: &DuckDbStore,
) -> Result<(
    Vec<RawLineupRow>,
    Vec<RawPlayerRow>,
    Vec<RawZoneTimeTeamRow>,
    Vec<RawZoneTimePlayerRow>,
    Vec<TrackedGameRow>,
)> {
    db.with_conn(|conn| {
        let mut raw_lineups = Vec::with_capacity(16_384);
        {
            let mut stmt = conn.prepare(
                "SELECT game_id, game_date, team, venue, number, name, position, toi, season, state \
                 FROM pwhl_lineups ORDER BY game_date ASC NULLS LAST, game_id ASC",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                raw_lineups.push(RawLineupRow {
                    game_id: row.get::<_, Option<i64>>(0)?.map(|v| v as i32),
                    game_date: row.get(1)?,
                    team: row.get(2)?,
                    venue: row.get(3)?,
                    number: row.get::<_, Option<i64>>(4)?.map(|v| v as i32),
                    name: row.get(5)?,
                    position: row.get(6)?,
                    toi: row.get::<_, Option<i64>>(7)?.map(|v| v as i32),
                    season: row.get(8)?,
                    state: row.get(9)?,
                });
            }
        }

        let mut raw_players = Vec::with_capacity(512);
        {
            let mut stmt = conn.prepare(
                "SELECT player_id, first_name, last_name, name, jersey_number, position, team_id \
                 FROM pwhl_players ORDER BY player_id ASC",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                raw_players.push(RawPlayerRow {
                    player_id: row.get::<_, Option<i64>>(0)?.map(|v| v as i32),
                    first_name: row.get(1)?,
                    last_name: row.get(2)?,
                    name: row.get(3)?,
                    jersey_number: row.get::<_, Option<i64>>(4)?.map(|v| v as i32),
                    position: row.get(5)?,
                    team_id: row.get::<_, Option<i64>>(6)?.map(|v| v as i32),
                });
            }
        }

        let mut raw_zt_teams = Vec::with_capacity(6_000);
        {
            let mut stmt = conn.prepare(
                "SELECT game_id, season, state, team, team_name, strength, live_s, oz_s, nz_s, dz_s, oz_pct, nz_pct, dz_pct \
                 FROM pwhl_zone_time WHERE period = 'ALL'",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                raw_zt_teams.push(RawZoneTimeTeamRow {
                    game_id: row.get::<_, Option<i64>>(0)?.map(|v| v as i32),
                    season: row.get(1)?,
                    state: row.get(2)?,
                    team: row.get(3)?,
                    team_name: row.get(4)?,
                    strength: row.get(5)?,
                    live_s: row.get(6)?,
                    oz_s: row.get(7)?,
                    nz_s: row.get(8)?,
                    dz_s: row.get(9)?,
                    oz_pct: row.get(10)?,
                    nz_pct: row.get(11)?,
                    dz_pct: row.get(12)?,
                });
            }
        }

        let mut raw_zt_players = Vec::with_capacity(7_000);
        {
            let mut stmt = conn.prepare(
                "SELECT game_id, season, state, team, player_id, number, name, position, unit, \
                        live_on_ice_s, oz_s, nz_s, dz_s, oz_pct, nz_pct, dz_pct, \
                        ev5v5_live_s, ev5v5_oz_pct, ev5v5_dz_pct \
                 FROM pwhl_zone_time_players",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                raw_zt_players.push(RawZoneTimePlayerRow {
                    game_id: row.get::<_, Option<i64>>(0)?.map(|v| v as i32),
                    season: row.get(1)?,
                    state: row.get(2)?,
                    team: row.get(3)?,
                    player_id: row.get::<_, Option<i64>>(4)?.map(|v| v as i32),
                    number: row.get::<_, Option<i64>>(5)?.map(|v| v as i32),
                    name: row.get(6)?,
                    position: row.get(7)?,
                    unit: row.get(8)?,
                    live_on_ice_s: row.get(9)?,
                    oz_s: row.get(10)?,
                    nz_s: row.get(11)?,
                    dz_s: row.get(12)?,
                    oz_pct: row.get(13)?,
                    nz_pct: row.get(14)?,
                    dz_pct: row.get(15)?,
                    ev5v5_live_s: row.get(16)?,
                    ev5v5_oz_pct: row.get(17)?,
                    ev5v5_dz_pct: row.get(18)?,
                });
            }
        }

        let mut tracked_games = Vec::with_capacity(512);
        {
            let mut stmt = conn.prepare(
                "SELECT game_id, season, state, game_date, home_team, away_team, home_code, away_code, \
                        periods_tracked, pbp_video_url, pbp_events_total, pbp_events_with_video_time, \
                        shifts_count, official_game_sec, tracked_game_sec, video_coverage_ratio \
                 FROM pwhl_tracked_games",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let Some(gid) = row.get::<_, Option<i64>>(0)? else {
                    continue;
                };
                tracked_games.push(TrackedGameRow {
                    game_id: gid as i32,
                    season: row.get::<_, Option<String>>(1)?.unwrap_or_default(),
                    state: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                    game_date: row.get(3)?,
                    home_team: row.get(4)?,
                    away_team: row.get(5)?,
                    home_code: row.get(6)?,
                    away_code: row.get(7)?,
                    periods_tracked: row.get(8)?,
                    pbp_video_url: row.get(9)?,
                    pbp_events_total: row.get::<_, Option<i64>>(10)?.map(|v| v as i32),
                    pbp_events_with_video_time: row.get::<_, Option<i64>>(11)?.map(|v| v as i32),
                    shifts_count: row.get::<_, Option<i64>>(12)?.map(|v| v as i32),
                    official_game_sec: row.get::<_, Option<i64>>(13)?.map(|v| v as i32),
                    tracked_game_sec: row.get::<_, Option<i64>>(14)?.map(|v| v as i32),
                    video_coverage_ratio: row.get(15)?,
                });
            }
        }

        Ok((
            raw_lineups,
            raw_players,
            raw_zt_teams,
            raw_zt_players,
            tracked_games,
        ))
    })
    .await
}

async fn load_pbp_from_duckdb(db: &DuckDbStore) -> Result<Vec<RawPbpRow>> {
    db.with_conn(|conn| {
        let mut out = Vec::with_capacity(32_768);
        let mut stmt = conn.prepare(
            "SELECT game_id, event_id, game_date, timestamp, event, team, venue, team_home, team_away, \
                    period, strength, score_state, p1_name, p2_name, p3_name, goalie_name, \
                    home_players_names, away_players_names, x, y, xg, box_id, season, state, \
                    video_time, video_url, shift_index \
             FROM pwhl_pbp \
             WHERE event IN ('Shot', 'Goal', 'Block', 'Miss', 'Penalty', 'Penaltyshot') \
             ORDER BY game_date ASC NULLS LAST, game_id ASC, event_id ASC",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let period_opt: Option<String> = row.get(9)?;
            let score_state_opt: Option<String> = row.get(11)?;
            out.push(RawPbpRow {
                game_id: row.get::<_, Option<i64>>(0)?.map(|v| v as i32),
                event_id: row.get::<_, Option<i64>>(1)?.map(|v| v as i32),
                game_date: row.get(2)?,
                timestamp: row.get(3)?,
                event: row.get(4)?,
                team: row.get(5)?,
                venue: row.get(6)?,
                team_home: row.get(7)?,
                team_away: row.get(8)?,
                period: period_opt.map(serde_json::Value::String),
                strength: row.get(10)?,
                score_state: score_state_opt.map(serde_json::Value::String),
                p1_name: row.get(12)?,
                p2_name: row.get(13)?,
                p3_name: row.get(14)?,
                goalie_name: row.get(15)?,
                home_players_names: row.get(16)?,
                away_players_names: row.get(17)?,
                x: row.get(18)?,
                y: row.get(19)?,
                xg: row.get(20)?,
                box_id: row.get(21)?,
                season: row.get(22)?,
                state: row.get(23)?,
                video_time: row.get(24)?,
                video_url: row.get(25)?,
                shift_index: row.get::<_, Option<i64>>(26)?.map(|v| v as i32),
            });
        }
        Ok(out)
    })
    .await
}

async fn build_shifts_toi_snapshot(
    duckdb: Option<&DuckDbStore>,
    supabase: &SupabaseClient,
) -> Result<ShiftsToiSnapshot> {
    if let Some(db) = duckdb {
        return db
            .with_conn(|conn| {
                let mut skater_sec: HashMap<(String, String, i32, u8, i32), f64> = HashMap::new();
                let mut goalie_sec: HashMap<(String, String, i32, u8, i32), f64> = HashMap::new();
                let mut tracked_game_ids: HashSet<i32> = HashSet::new();

                let mut stmt = conn.prepare(
                    "SELECT season, state, game_id, player_id, goalie_id, duration, strength_state \
                     FROM pwhl_shifts",
                )?;
                let mut rows = stmt.query([])?;
                while let Some(row) = rows.next()? {
                    let Some(gid_i64) = row.get::<_, Option<i64>>(2)? else {
                        continue;
                    };
                    let gid = gid_i64 as i32;
                    let dur: f64 = row.get::<_, Option<f64>>(5)?.unwrap_or(0.0);
                    if dur <= 0.0 || !dur.is_finite() {
                        continue;
                    }
                    tracked_game_ids.insert(gid);
                    let season = row
                        .get::<_, Option<String>>(0)?
                        .unwrap_or_default()
                        .trim()
                        .to_string();
                    let state = row
                        .get::<_, Option<String>>(1)?
                        .unwrap_or_default()
                        .trim()
                        .to_string();
                    let strength_raw = row.get::<_, Option<String>>(6)?.unwrap_or_default();
                    let bucket = shift_bucket_code(&strength_raw);

                    if let Some(pids_str) = row.get::<_, Option<String>>(3)? {
                        for tok in pids_str.split_whitespace() {
                            if let Ok(pid) = tok.parse::<i32>() {
                                *skater_sec
                                    .entry((season.clone(), state.clone(), gid, bucket, pid))
                                    .or_insert(0.0) += dur;
                            }
                        }
                    }
                    if let Some(g_pid) = row.get::<_, Option<i64>>(4)? {
                        if g_pid > 0 {
                            *goalie_sec
                                .entry((season, state, gid, bucket, g_pid as i32))
                                .or_insert(0.0) += dur;
                        }
                    }
                }

                Ok(ShiftsToiSnapshot {
                    skater_sec,
                    goalie_sec,
                    tracked_game_ids,
                })
            })
            .await;
    }

    let mut skater_sec: HashMap<(String, String, i32, u8, i32), f64> = HashMap::new();
    let mut goalie_sec: HashMap<(String, String, i32, u8, i32), f64> = HashMap::new();
    let mut tracked_game_ids: HashSet<i32> = HashSet::new();

    let params = [("select", SHIFTS_TOI_SELECT.to_string())];
    supabase
        .stream_pages::<RawShiftToiRow, _, _, _>("pwhl_shifts", &params, DEFAULT_PAGE_SIZE, |page| {
            for r in page {
                let Some(gid) = r.game_id else { continue };
                let dur = r.duration.unwrap_or(0.0);
                if dur <= 0.0 || !dur.is_finite() {
                    continue;
                }
                tracked_game_ids.insert(gid);
                let season = r.season.unwrap_or_default().trim().to_string();
                let state = r.state.unwrap_or_default().trim().to_string();
                let bucket = shift_bucket_code(r.strength_state.as_deref().unwrap_or(""));

                if let Some(pids_str) = r.player_id.as_deref() {
                    for tok in pids_str.split_whitespace() {
                        if let Ok(pid) = tok.parse::<i32>() {
                            *skater_sec
                                .entry((season.clone(), state.clone(), gid, bucket, pid))
                                .or_insert(0.0) += dur;
                        }
                    }
                }
                if let Some(g_pid) = r.goalie_id {
                    if g_pid > 0 {
                        *goalie_sec
                            .entry((season, state, gid, bucket, g_pid))
                            .or_insert(0.0) += dur;
                    }
                }
            }
        })
        .await?;

    Ok(ShiftsToiSnapshot {
        skater_sec,
        goalie_sec,
        tracked_game_ids,
    })
}
