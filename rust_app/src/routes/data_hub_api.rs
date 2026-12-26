use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{RawQuery, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use bytes::Bytes;
use futures::{stream, StreamExt};
use moka::future::Cache;
use serde::Serialize;
use serde_json::{json, Map, Value};
use tokio::sync::{mpsc, RwLock};

use crate::clients::duckdb_store::{DuckDbStore, SqlParam};
use crate::clients::supabase::SupabaseClient;
use crate::state::AppState;
use crate::store::intern::norm_name;

const HUB_TTL: Duration = Duration::from_secs(900);
const PLAYERS_CACHE_TTL: Duration = Duration::from_secs(300);

const TRACKING_DRIVE_URL: &str =
    "https://drive.google.com/drive/folders/1T8yxdY2glMcuR4FleUIAdXyjhSKpxypm";

const PP_STRENGTHS: &[&str] = &["5v4", "5v3", "4v3"];
const SH_STRENGTHS: &[&str] = &["4v5", "3v5", "3v4"];
const CORE_STRENGTHS: &[&str] = &["5v5", "5v4", "5v3", "4v3", "4v5", "3v5", "3v4"];

const PBP_SELECT_COLS: &str = "game_id,event_id,game_date,timestamp,event,team,venue,team_home,team_away,\
period,strength,p1_name,p2_name,p3_name,goalie_name,\
home_players_names,away_players_names,x,y,xg,score_state,box_id,season,state,\
video_time,video_url";

const SHIFTS_SELECT_COLS: &str = "game_id,season,state,team,period,shift_index,strength_state,\
duration,player_id,players_numbers,goalie_id,video_start,video_end";

const TRACKED_SELECT_COLS: &str = "game_id,season,state,game_date,home_team,away_team,home_code,away_code,\
periods_tracked,pbp_video_url,pbp_events_total,pbp_events_with_video_time,\
shifts_count,official_game_sec,tracked_game_sec,video_coverage_ratio";

#[derive(Debug, Clone, Serialize)]
struct ColumnDef {
    key: &'static str,
    label: &'static str,
    align: &'static str,
}

const PBP_COLUMNS: &[ColumnDef] = &[
    ColumnDef { key: "date", label: "Date", align: "left" },
    ColumnDef { key: "game_id", label: "GameID", align: "center" },
    ColumnDef { key: "season", label: "Season", align: "center" },
    ColumnDef { key: "state", label: "State", align: "center" },
    ColumnDef { key: "period", label: "Per", align: "center" },
    ColumnDef { key: "timestamp", label: "Time", align: "center" },
    ColumnDef { key: "strength", label: "Strength", align: "center" },
    ColumnDef { key: "score_state", label: "Score State", align: "center" },
    ColumnDef { key: "event", label: "Event", align: "center" },
    ColumnDef { key: "team_for", label: "Team For", align: "left" },
    ColumnDef { key: "team_against", label: "Against", align: "left" },
    ColumnDef { key: "shooter", label: "Player 1", align: "left" },
    ColumnDef { key: "assist1", label: "Player 2", align: "left" },
    ColumnDef { key: "assist2", label: "Player 3", align: "left" },
    ColumnDef { key: "goalie", label: "Goalie", align: "left" },
    ColumnDef { key: "x", label: "x", align: "center" },
    ColumnDef { key: "y", label: "y", align: "center" },
    ColumnDef { key: "xG", label: "xG", align: "center" },
    ColumnDef { key: "on_ice_home", label: "Home On-Ice", align: "left" },
    ColumnDef { key: "on_ice_away", label: "Away On-Ice", align: "left" },
    ColumnDef { key: "video_url", label: "Video", align: "center" },
];

const SHIFTS_COLUMNS: &[ColumnDef] = &[
    ColumnDef { key: "game_id", label: "GameID", align: "center" },
    ColumnDef { key: "date", label: "Date", align: "center" },
    ColumnDef { key: "season", label: "Season", align: "center" },
    ColumnDef { key: "state", label: "State", align: "center" },
    ColumnDef { key: "team", label: "Team", align: "left" },
    ColumnDef { key: "opponent", label: "Opponent", align: "left" },
    ColumnDef { key: "period", label: "Per", align: "center" },
    ColumnDef { key: "shift_index", label: "Shift #", align: "center" },
    ColumnDef { key: "strength_state", label: "Strength", align: "center" },
    ColumnDef { key: "duration", label: "Duration (s)", align: "center" },
    ColumnDef { key: "players", label: "On-Ice Skaters", align: "left" },
    ColumnDef { key: "players_numbers", label: "Numbers", align: "center" },
    ColumnDef { key: "goalie", label: "Goalie", align: "left" },
    ColumnDef { key: "video_start", label: "Video Start (s)", align: "center" },
    ColumnDef { key: "video_end", label: "Video End (s)", align: "center" },
];

const PLAYERS_COLUMNS: &[ColumnDef] = &[
    ColumnDef { key: "player_id", label: "ID", align: "center" },
    ColumnDef { key: "name", label: "Player", align: "left" },
    ColumnDef { key: "team", label: "Team", align: "left" },
    ColumnDef { key: "jersey", label: "#", align: "center" },
    ColumnDef { key: "position", label: "Pos", align: "center" },
    ColumnDef { key: "season", label: "Season", align: "center" },
    ColumnDef { key: "gp", label: "GP", align: "center" },
    ColumnDef { key: "toi_min", label: "TOI (min)", align: "center" },
];

const SCHEDULE_COLUMNS: &[ColumnDef] = &[
    ColumnDef { key: "game_id", label: "GameID", align: "center" },
    ColumnDef { key: "date", label: "Date", align: "center" },
    ColumnDef { key: "season", label: "Season", align: "center" },
    ColumnDef { key: "state", label: "State", align: "center" },
    ColumnDef { key: "status", label: "Status", align: "center" },
    ColumnDef { key: "away_team", label: "Away", align: "left" },
    ColumnDef { key: "away_score", label: "A", align: "center" },
    ColumnDef { key: "home_team", label: "Home", align: "left" },
    ColumnDef { key: "home_score", label: "H", align: "center" },
    ColumnDef { key: "venue", label: "Venue", align: "left" },
    ColumnDef { key: "tracked", label: "Tracked", align: "center" },
    ColumnDef { key: "shifts_count", label: "Shifts", align: "center" },
    ColumnDef { key: "video_url", label: "Video", align: "center" },
];

const TRACKING_COLUMNS: &[ColumnDef] = &[
    ColumnDef { key: "game_id", label: "GameID", align: "center" },
    ColumnDef { key: "game_date", label: "Date", align: "center" },
    ColumnDef { key: "season", label: "Season", align: "center" },
    ColumnDef { key: "state", label: "State", align: "center" },
    ColumnDef { key: "away_team", label: "Away", align: "left" },
    ColumnDef { key: "home_team", label: "Home", align: "left" },
    ColumnDef { key: "periods_tracked", label: "Periods", align: "center" },
    ColumnDef { key: "shifts_count", label: "Shifts", align: "center" },
    ColumnDef { key: "pbp_events_total", label: "PBP Events", align: "center" },
    ColumnDef { key: "video_coverage_pct", label: "Video %", align: "center" },
    ColumnDef { key: "pbp_video_url", label: "Game Video", align: "center" },
];

fn dataset_columns(ds: &str) -> &'static [ColumnDef] {
    match ds {
        "pbp" => PBP_COLUMNS,
        "shifts" => SHIFTS_COLUMNS,
        "players" => PLAYERS_COLUMNS,
        "schedule" => SCHEDULE_COLUMNS,
        "tracking" => TRACKING_COLUMNS,
        _ => PBP_COLUMNS,
    }
}

fn normalize_dataset(ds: &str) -> &'static str {
    match ds {
        "pbp" => "pbp",
        "shifts" => "shifts",
        "players" => "players",
        "schedule" => "schedule",
        "tracking" => "tracking",
        _ => "pbp",
    }
}

fn pbp_sort_col(sort_by: &str) -> Option<&'static str> {
    match sort_by {
        "date" => Some("game_date"),
        "game_id" => Some("game_id"),
        "season" => Some("season"),
        "state" => Some("state"),
        "period" => Some("period"),
        "timestamp" => Some("timestamp"),
        "strength" => Some("strength"),
        "score_state" => Some("score_state"),
        "event" => Some("event"),
        "team_for" => Some("team"),
        "team_against" => Some("team_away"),
        "shooter" => Some("p1_name"),
        "assist1" => Some("p2_name"),
        "assist2" => Some("p3_name"),
        "goalie" => Some("goalie_name"),
        "x" => Some("x"),
        "y" => Some("y"),
        "xG" => Some("xg"),
        "on_ice_home" => Some("home_players_names"),
        "on_ice_away" => Some("away_players_names"),
        "video_url" => Some("video_url"),
        _ => None,
    }
}

fn shifts_sort_col(sort_by: &str) -> Option<&'static str> {
    match sort_by {
        "game_id" => Some("game_id"),
        "date" => Some("game_id"),
        "season" => Some("season"),
        "state" => Some("state"),
        "team" => Some("team"),
        "period" => Some("period"),
        "shift_index" => Some("shift_index"),
        "strength_state" => Some("strength_state"),
        "duration" => Some("duration"),
        "players" => Some("player_id"),
        "players_numbers" => Some("players_numbers"),
        "goalie" => Some("goalie_id"),
        "video_start" => Some("video_start"),
        "video_end" => Some("video_end"),
        _ => None,
    }
}

fn tracking_meta_json() -> Value {
    json!({
        "drive_url": TRACKING_DRIVE_URL,
        "games_count": 133,
        "season": "2025/2026",
        "folders": [
            {
                "name": "player_positions/",
                "count": "133 CSVs",
                "size": "7.51 GB",
                "desc": "Player rink coordinates, velocity, speed, team, and player ID at 30 fps (34\u{2013}81 MB/game).",
                "url": "https://drive.google.com/drive/folders/1QaztNIhlg0-qIH1upCyT9M34htoFzCCt",
            },
            {
                "name": "puck_30fps/",
                "count": "133 CSVs",
                "size": "0.61 GB",
                "desc": "Puck pixel/rink coordinates, confidence, tracklet ID, carrier, and speed at 30 fps (3.5\u{2013}5.9 MB/game).",
                "url": "https://drive.google.com/drive/folders/1cddhPHd28QKyhfTkwVurvnUp7tLesEmF",
            },
        ],
        "files": [
            {
                "name": "games_index.csv",
                "size": "11.9 KB",
                "url": "https://drive.google.com/file/d/15x1rieV4ZFdpuTvijg0uuN9usLzHjKYZ/view",
            },
            {
                "name": "README.md",
                "size": "3.7 KB",
                "url": "https://drive.google.com/file/d/1YUzqClAZu5kBQ6doyygIIecCILvSgckf/view",
            },
        ],
        "schemas": {
            "player_positions": [
                "game_id", "t", "period", "strength_state", "puck_zone", "track_id",
                "team", "player_name", "jersey_number", "id_source", "id_conf",
                "x", "y", "vx", "vy", "speed_ft_s", "zone",
            ],
            "puck_30fps": [
                "game_id", "t", "period", "state", "u", "v", "x", "y",
                "prob", "tracklet_id", "tracklet_len", "carrier", "vx", "vy", "speed_ft_s",
            ],
        },
    })
}

/// `/api/data/{filters,games,query,export,pbp}`.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/api/data/filters", get(data_filters))
        .route("/api/data/games", get(data_games))
        .route("/api/data/query", get(data_query))
        .route("/api/data/export", get(data_export))
        .route("/api/data/pbp", get(data_pbp))
}

// ============================================================================
// Lightweight TTL caches (tiny tables only; PBP & Shifts never cached in RAM)
// ============================================================================

#[derive(Debug, Clone)]
struct TrackedCacheData {
    rows: Vec<Value>,
    by_gid: HashMap<String, Value>,
}

#[derive(Debug, Clone)]
struct PlayerDirData {
    skaters: Vec<String>,
    goalies: Vec<String>,
    pid_to_name: HashMap<i32, String>,
}

static TRACKED_CACHE: OnceLock<RwLock<Option<(Instant, Arc<TrackedCacheData>)>>> = OnceLock::new();
static PLAYER_DIR_CACHE: OnceLock<RwLock<Option<(Instant, Arc<PlayerDirData>)>>> = OnceLock::new();
static SCHED_ROWS_CACHE: OnceLock<RwLock<Option<(Instant, Arc<Vec<Value>>)>>> = OnceLock::new();
static PLAYERS_ROWS_CACHE: OnceLock<Cache<(Vec<String>, Vec<String>), Arc<Vec<Value>>>> =
    OnceLock::new();

fn tracked_lock() -> &'static RwLock<Option<(Instant, Arc<TrackedCacheData>)>> {
    TRACKED_CACHE.get_or_init(|| RwLock::new(None))
}

fn player_dir_lock() -> &'static RwLock<Option<(Instant, Arc<PlayerDirData>)>> {
    PLAYER_DIR_CACHE.get_or_init(|| RwLock::new(None))
}

fn sched_rows_lock() -> &'static RwLock<Option<(Instant, Arc<Vec<Value>>)>> {
    SCHED_ROWS_CACHE.get_or_init(|| RwLock::new(None))
}

fn players_rows_cache() -> &'static Cache<(Vec<String>, Vec<String>), Arc<Vec<Value>>> {
    PLAYERS_ROWS_CACHE.get_or_init(|| {
        Cache::builder()
            .max_capacity(4)
            .time_to_live(PLAYERS_CACHE_TTL)
            .build()
    })
}

async fn load_tracked_games_cache(
    duckdb: Option<&DuckDbStore>,
    supabase: &SupabaseClient,
) -> Arc<TrackedCacheData> {
    {
        let guard = tracked_lock().read().await;
        if let Some((ts, data)) = guard.as_ref() {
            if ts.elapsed() < HUB_TTL {
                return Arc::clone(data);
            }
        }
    }

    let raw: Vec<Value> = if let Some(db) = duckdb {
        let sql = format!(
            "SELECT {TRACKED_SELECT_COLS} FROM pwhl_tracked_games ORDER BY game_date DESC, game_id DESC"
        );
        db.query_json_rows(&sql, vec![]).await.unwrap_or_else(|e| {
            tracing::warn!(error = %e, "Data hub: DuckDB failed to fetch pwhl_tracked_games");
            Vec::new()
        })
    } else if supabase.is_configured() {
        supabase
            .fetch_all(
                "pwhl_tracked_games",
                &[
                    ("select", TRACKED_SELECT_COLS),
                    ("order", "game_date.desc,game_id.desc"),
                ],
            )
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(error = %e, "Data hub: failed to fetch pwhl_tracked_games");
                Vec::new()
            })
    } else {
        return Arc::new(TrackedCacheData {
            rows: Vec::new(),
            by_gid: HashMap::new(),
        });
    };

    let mut rows: Vec<Value> = Vec::with_capacity(raw.len());
    let mut by_gid: HashMap<String, Value> = HashMap::with_capacity(raw.len());

    for r in raw {
        let gid = val_str(r.get("game_id")).trim().to_string();
        if gid.is_empty() {
            continue;
        }
        let cov = val_f64(r.get("video_coverage_ratio"));
        let off_s = val_f64(r.get("official_game_sec"));
        let trk_s = val_f64(r.get("tracked_game_sec"));

        let item = json!({
            "game_id": gid,
            "game_date": val_str(r.get("game_date")),
            "season": val_str(r.get("season")),
            "state": val_str(r.get("state")),
            "away_team": val_str(r.get("away_team")),
            "home_team": val_str(r.get("home_team")),
            "away_code": val_str(r.get("away_code")),
            "home_code": val_str(r.get("home_code")),
            "periods_tracked": val_str(r.get("periods_tracked")),
            "shifts_count": val_i64(r.get("shifts_count")).unwrap_or(0),
            "pbp_events_total": val_i64(r.get("pbp_events_total")).unwrap_or(0),
            "pbp_events_with_video_time": val_i64(r.get("pbp_events_with_video_time")).unwrap_or(0),
            "official_min": off_s.map(|v| round_n(v / 60.0, 1)),
            "tracked_min": trk_s.map(|v| round_n(v / 60.0, 1)),
            "video_coverage_pct": cov.map(|v| round_n(v * 100.0, 1)),
            "pbp_video_url": val_str(r.get("pbp_video_url")),
        });
        by_gid.insert(gid, item.clone());
        rows.push(item);
    }

    rows.sort_by(|a, b| {
        let da = a.get("game_date").and_then(Value::as_str).unwrap_or("");
        let db = b.get("game_date").and_then(Value::as_str).unwrap_or("");
        let da_k = if da.is_empty() { "0000-00-00" } else { da };
        let db_k = if db.is_empty() { "0000-00-00" } else { db };
        let ga = a
            .get("game_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let gb = b
            .get("game_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        (db_k, gb).cmp(&(da_k, ga))
    });

    let arc = Arc::new(TrackedCacheData { rows, by_gid });
    {
        let mut guard = tracked_lock().write().await;
        *guard = Some((Instant::now(), Arc::clone(&arc)));
    }
    arc
}

async fn load_player_directory(
    duckdb: Option<&DuckDbStore>,
    supabase: &SupabaseClient,
) -> Arc<PlayerDirData> {
    {
        let guard = player_dir_lock().read().await;
        if let Some((ts, data)) = guard.as_ref() {
            if ts.elapsed() < HUB_TTL {
                return Arc::clone(data);
            }
        }
    }

    let rows: Vec<Value> = if let Some(db) = duckdb {
        match db
            .query_json_rows("SELECT player_id, name, position FROM pwhl_players", vec![])
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "Data hub: DuckDB could not load pwhl_players");
                return Arc::new(PlayerDirData {
                    skaters: Vec::new(),
                    goalies: Vec::new(),
                    pid_to_name: HashMap::new(),
                });
            }
        }
    } else if supabase.is_configured() {
        match supabase
            .fetch_all("pwhl_players", &[("select", "player_id,name,position")])
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "Data hub: could not load pwhl_players");
                return Arc::new(PlayerDirData {
                    skaters: Vec::new(),
                    goalies: Vec::new(),
                    pid_to_name: HashMap::new(),
                });
            }
        }
    } else {
        return Arc::new(PlayerDirData {
            skaters: Vec::new(),
            goalies: Vec::new(),
            pid_to_name: HashMap::new(),
        });
    };

    let mut skaters_set: HashSet<String> = HashSet::new();
    let mut goalies_set: HashSet<String> = HashSet::new();
    let mut pid_to_name: HashMap<i32, String> = HashMap::with_capacity(rows.len());

    for r in rows {
        let nm = val_str(r.get("name")).trim().to_string();
        if nm.is_empty() {
            continue;
        }
        if let Some(pid) = val_i64(r.get("player_id")).and_then(|v| i32::try_from(v).ok()) {
            pid_to_name.insert(pid, nm.clone());
        }
        let pos = val_str(r.get("position")).trim().to_uppercase();
        if pos == "G" || pos == "GOALIE" {
            goalies_set.insert(nm);
        } else {
            skaters_set.insert(nm);
        }
    }

    let mut skaters: Vec<String> = skaters_set.into_iter().collect();
    skaters.sort_by(|a, b| a.to_lowercase().cmp(&b.to_lowercase()));
    let mut goalies: Vec<String> = goalies_set.into_iter().collect();
    goalies.sort_by(|a, b| a.to_lowercase().cmp(&b.to_lowercase()));

    let arc = Arc::new(PlayerDirData {
        skaters,
        goalies,
        pid_to_name,
    });
    {
        let mut guard = player_dir_lock().write().await;
        *guard = Some((Instant::now(), Arc::clone(&arc)));
    }
    arc
}

async fn load_schedule_rows(state: &AppState) -> Arc<Vec<Value>> {
    {
        let guard = sched_rows_lock().read().await;
        if let Some((ts, data)) = guard.as_ref() {
            if ts.elapsed() < HUB_TTL {
                return Arc::clone(data);
            }
        }
    }

    let (tracked, games) = tokio::join!(
        load_tracked_games_cache(state.duckdb.as_deref(), &state.supabase),
        state.schedule.get_seasons_games(&state.config.all_seasons)
    );

    let mut seen: HashMap<String, Value> = HashMap::new();
    for g in games {
        let gid = g.game_id.trim().to_string();
        if gid.is_empty() || seen.contains_key(&gid) {
            continue;
        }
        let trk = tracked.by_gid.get(&gid);
        let date_str = if !g.full_date.is_empty() {
            g.full_date
        } else {
            g.date
        };
        seen.insert(
            gid.clone(),
            json!({
                "game_id": gid,
                "date": date_str,
                "season": g.season_year,
                "state": g.season_state,
                "status": g.status,
                "away_team": g.away_team,
                "away_score": g.away_score,
                "home_team": g.home_team,
                "home_score": g.home_score,
                "venue": g.venue,
                "tracked": if trk.is_some() { "Yes" } else { "No" },
                "periods_tracked": trk.and_then(|t| t.get("periods_tracked")).and_then(Value::as_str).unwrap_or(""),
                "shifts_count": trk.and_then(|t| t.get("shifts_count")).and_then(Value::as_i64).unwrap_or(0),
                "video_url": trk.and_then(|t| t.get("pbp_video_url")).and_then(Value::as_str).unwrap_or(""),
            }),
        );
    }

    if seen.is_empty() {
        for (gid, trk) in &tracked.by_gid {
            seen.insert(
                gid.clone(),
                json!({
                    "game_id": gid,
                    "date": val_str(trk.get("game_date")),
                    "season": val_str(trk.get("season")),
                    "state": val_str(trk.get("state")),
                    "status": "Final",
                    "away_team": val_str(trk.get("away_team")),
                    "away_score": "",
                    "home_team": val_str(trk.get("home_team")),
                    "home_score": "",
                    "venue": "",
                    "tracked": "Yes",
                    "periods_tracked": val_str(trk.get("periods_tracked")),
                    "shifts_count": val_i64(trk.get("shifts_count")).unwrap_or(0),
                    "video_url": val_str(trk.get("pbp_video_url")),
                }),
            );
        }
    }

    let mut rows: Vec<Value> = seen.into_values().collect();
    rows.sort_by(|a, b| {
        let da = a.get("date").and_then(Value::as_str).unwrap_or("");
        let db = b.get("date").and_then(Value::as_str).unwrap_or("");
        let ga = a
            .get("game_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let gb = b
            .get("game_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        (db, gb).cmp(&(da, ga))
    });

    let arc = Arc::new(rows);
    {
        let mut guard = sched_rows_lock().write().await;
        *guard = Some((Instant::now(), Arc::clone(&arc)));
    }
    arc
}

async fn load_players_rows(
    duckdb: Option<&DuckDbStore>,
    supabase: &SupabaseClient,
    seasons: &[String],
    states: &[String],
) -> Arc<Vec<Value>> {
    let mut s_key = seasons.to_vec();
    s_key.sort();
    let mut st_key = states.to_vec();
    st_key.sort();
    let cache_key = (s_key, st_key);

    if let Some(hit) = players_rows_cache().get(&cache_key).await {
        return hit;
    }

    let (lineup_rows, player_rows): (Vec<Value>, Vec<Value>) = if let Some(db) = duckdb {
        let mut conds = vec!["toi > 0".to_string()];
        let mut params: Vec<SqlParam> = Vec::new();
        if !seasons.is_empty() {
            push_in_clause_str(&mut conds, &mut params, "season", seasons);
        }
        if !states.is_empty() {
            push_in_clause_str(&mut conds, &mut params, "state", states);
        }
        let lu_sql = format!(
            "SELECT game_id, game_date, season, state, team, name, position, toi, number \
             FROM pwhl_lineups WHERE {}",
            conds.join(" AND ")
        );
        let pl_sql = "SELECT player_id, name, jersey_number, position FROM pwhl_players";
        let (lu_res, pl_res) = tokio::join!(
            db.query_json_rows(&lu_sql, params),
            db.query_json_rows(pl_sql, vec![])
        );
        let lu = match lu_res {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "Data hub: DuckDB could not load pwhl_lineups");
                return Arc::new(Vec::new());
            }
        };
        (lu, pl_res.unwrap_or_default())
    } else if supabase.is_configured() {
        let mut lu_params: Vec<(String, String)> = vec![
            (
                "select".to_string(),
                "game_id,game_date,season,state,team,name,position,toi,number".to_string(),
            ),
            ("toi".to_string(), "gt.0".to_string()),
        ];
        if !seasons.is_empty() {
            lu_params.push(("season".to_string(), pg_in(seasons)));
        }
        if !states.is_empty() {
            lu_params.push(("state".to_string(), pg_in(states)));
        }

        let lu_fut = supabase.fetch_all::<Value, _, _>("pwhl_lineups", &lu_params);
        let pl_fut = supabase.fetch_all::<Value, _, _>(
            "pwhl_players",
            &[("select", "player_id,name,jersey_number,position")],
        );

        let (lu_res, pl_res) = tokio::join!(lu_fut, pl_fut);
        let lu = match lu_res {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "Data hub: could not load pwhl_lineups");
                return Arc::new(Vec::new());
            }
        };
        (lu, pl_res.unwrap_or_default())
    } else {
        return Arc::new(Vec::new());
    };

    let mut by_norm: HashMap<String, Value> = HashMap::with_capacity(player_rows.len());
    for pr in player_rows {
        let nm = val_str(pr.get("name")).trim().to_string();
        if !nm.is_empty() {
            by_norm.insert(norm_name(&nm), pr);
        }
    }

    let s_set: HashSet<&str> = seasons.iter().map(String::as_str).collect();
    let st_set: HashSet<&str> = states.iter().map(String::as_str).collect();

    struct PlayerAgg {
        player_id: Value,
        name: String,
        team: String,
        jersey: String,
        position: String,
        season: String,
        games: HashSet<String>,
        toi_sec: f64,
    }

    let mut agg: HashMap<(String, String, String), PlayerAgg> = HashMap::new();
    for lr in lineup_rows {
        let toi = val_f64(lr.get("toi")).unwrap_or(0.0);
        if toi <= 0.0 {
            continue;
        }
        let season = val_str(lr.get("season"));
        let state_s = val_str(lr.get("state"));
        if !s_set.is_empty() && !s_set.contains(season.as_str()) {
            continue;
        }
        if !st_set.is_empty() && !st_set.contains(state_s.as_str()) {
            continue;
        }
        let nm = val_str(lr.get("name"));
        let tm = val_str(lr.get("team"));
        let key3 = (nm.clone(), tm.clone(), season.clone());

        let rec = agg.entry(key3).or_insert_with(|| {
            let prof = by_norm.get(&norm_name(&nm));
            let pid_val = prof
                .and_then(|p| p.get("player_id"))
                .filter(|v| !v.is_null() && v.as_str() != Some(""))
                .cloned()
                .unwrap_or_else(|| Value::String(String::new()));
            let jersey = prof
                .and_then(|p| p.get("jersey_number"))
                .map(|v| val_str(Some(v)))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| val_str(lr.get("number")));
            let pos = {
                let p1 = val_str(lr.get("position"));
                if !p1.is_empty() {
                    p1
                } else {
                    prof.map(|p| val_str(p.get("position"))).unwrap_or_default()
                }
            };
            PlayerAgg {
                player_id: pid_val,
                name: nm.clone(),
                team: tm.clone(),
                jersey,
                position: pos,
                season: season.clone(),
                games: HashSet::new(),
                toi_sec: 0.0,
            }
        });

        let gid = val_str(lr.get("game_id"));
        if !gid.is_empty() {
            rec.games.insert(gid);
        }
        rec.toi_sec += toi;
    }

    let mut out: Vec<Value> = agg
        .into_values()
        .map(|rec| {
            json!({
                "player_id": rec.player_id,
                "name": rec.name,
                "team": rec.team,
                "jersey": rec.jersey,
                "position": rec.position,
                "season": rec.season,
                "gp": rec.games.len(),
                "toi_min": round_n(rec.toi_sec / 60.0, 1),
            })
        })
        .collect();

    out.sort_by(|a, b| {
        let ta = a.get("toi_min").and_then(Value::as_f64).unwrap_or(0.0);
        let tb = b.get("toi_min").and_then(Value::as_f64).unwrap_or(0.0);
        tb.total_cmp(&ta)
            .then_with(|| {
                let ga = a.get("gp").and_then(Value::as_u64).unwrap_or(0);
                let gb = b.get("gp").and_then(Value::as_u64).unwrap_or(0);
                gb.cmp(&ga)
            })
            .then_with(|| {
                let na = a.get("name").and_then(Value::as_str).unwrap_or("");
                let nb = b.get("name").and_then(Value::as_str).unwrap_or("");
                na.cmp(nb)
            })
    });

    let arc = Arc::new(out);
    players_rows_cache().insert(cache_key, Arc::clone(&arc)).await;
    arc
}

// ============================================================================
// Query argument parsing (supports repeated keys + comma-separated values)
// ============================================================================

#[derive(Debug, Clone)]
struct QueryArgs {
    dataset: String,
    team: String,
    seasons: Vec<String>,
    states: Vec<String>,
    strengths: Vec<String>,
    games: Vec<String>,
    opponents: Vec<String>,
    players: Vec<String>,
    goalies: Vec<String>,
    onice: Vec<String>,
    periods: Vec<String>,
    events: Vec<String>,
    position: String,
    status: String,
    tracked: String,
    search: String,
    date_from: String,
    date_to: String,
    sort_by: String,
    sort_dir: String,
    page: usize,
    page_size: usize,
}

fn decode_query_component(raw: &str) -> String {
    let plus_as_space = raw.replace('+', " ");
    urlencoding::decode(&plus_as_space)
        .map(|cow| cow.into_owned())
        .unwrap_or(plus_as_space)
}

fn parse_raw_query_map(raw: Option<&str>) -> HashMap<String, Vec<String>> {
    let mut map: HashMap<String, Vec<String>> = HashMap::new();
    let Some(qs) = raw else {
        return map;
    };
    for pair in qs.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k_raw, v_raw) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        let k = decode_query_component(k_raw);
        let v = decode_query_component(v_raw);
        map.entry(k).or_default().push(v);
    }
    map
}

fn split_multi(map: &HashMap<String, Vec<String>>, key: &str) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(vals) = map.get(key) {
        for v in vals {
            if v.contains(',') {
                for part in v.split(',') {
                    let t = part.trim();
                    if !t.is_empty() {
                        out.push(t.to_string());
                    }
                }
            } else {
                let t = v.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
            }
        }
    }
    out
}

fn get_single(map: &HashMap<String, Vec<String>>, key: &str) -> String {
    map.get(key)
        .and_then(|v| v.first())
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

fn effective_single_or_multi(
    map: &HashMap<String, Vec<String>>,
    single_key: &str,
    multi_key: &str,
) -> Vec<String> {
    let multi: Vec<String> = split_multi(map, multi_key)
        .into_iter()
        .filter(|v| !v.eq_ignore_ascii_case("all"))
        .collect();
    if !multi.is_empty() {
        return multi;
    }
    let s = get_single(map, single_key);
    if !s.is_empty() && !s.eq_ignore_ascii_case("all") {
        return vec![s];
    }
    Vec::new()
}

fn parse_query_args(raw: Option<&str>) -> QueryArgs {
    let map = parse_raw_query_map(raw);
    let dataset_raw = get_single(&map, "dataset").to_lowercase();
    let dataset = if dataset_raw.is_empty() {
        "pbp".to_string()
    } else {
        dataset_raw
    };
    let team_raw = get_single(&map, "team");
    let team = if team_raw.is_empty() {
        "All".to_string()
    } else {
        team_raw
    };
    let position_raw = get_single(&map, "position");
    let position = if position_raw.is_empty() {
        "All".to_string()
    } else {
        position_raw
    };
    let status_raw = get_single(&map, "status");
    let status = if status_raw.is_empty() {
        "All".to_string()
    } else {
        status_raw
    };
    let tracked_raw = get_single(&map, "tracked");
    let tracked = if tracked_raw.is_empty() {
        "All".to_string()
    } else {
        tracked_raw
    };
    let sort_dir_raw = get_single(&map, "sort_dir").to_lowercase();
    let sort_dir = if sort_dir_raw.is_empty() {
        "desc".to_string()
    } else {
        sort_dir_raw
    };
    let page = get_single(&map, "page")
        .parse::<isize>()
        .map(|n| n.max(1) as usize)
        .unwrap_or(1);
    let page_size = get_single(&map, "page_size")
        .parse::<isize>()
        .map(|n| n.clamp(1, 500) as usize)
        .unwrap_or(100);

    QueryArgs {
        dataset,
        team,
        seasons: effective_single_or_multi(&map, "season", "seasons"),
        states: effective_single_or_multi(&map, "season_state", "season_states"),
        strengths: effective_single_or_multi(&map, "strength", "strengths"),
        games: split_multi(&map, "games"),
        opponents: split_multi(&map, "opponents"),
        players: split_multi(&map, "players"),
        goalies: split_multi(&map, "goalies"),
        onice: split_multi(&map, "onice"),
        periods: split_multi(&map, "periods"),
        events: split_multi(&map, "events"),
        position,
        status,
        tracked,
        search: get_single(&map, "search"),
        date_from: get_single(&map, "date_from"),
        date_to: get_single(&map, "date_to"),
        sort_by: get_single(&map, "sort_by"),
        sort_dir,
        page,
        page_size,
    }
}

// ============================================================================
// Parameterized DuckDB SQL filter builders (`pwhl_pbp` & `pwhl_shifts`)
// ============================================================================

fn placeholders(n: usize) -> String {
    vec!["?"; n].join(",")
}

fn push_in_clause_str(
    conds: &mut Vec<String>,
    params: &mut Vec<SqlParam>,
    col: &str,
    vals: &[String],
) {
    if vals.is_empty() {
        return;
    }
    conds.push(format!("{col} IN ({})", placeholders(vals.len())));
    for v in vals {
        params.push(SqlParam::Text(v.clone()));
    }
}

fn push_in_clause_i64(
    conds: &mut Vec<String>,
    params: &mut Vec<SqlParam>,
    col: &str,
    vals: &[i64],
) {
    if vals.is_empty() {
        return;
    }
    conds.push(format!("{col} IN ({})", placeholders(vals.len())));
    for &v in vals {
        params.push(SqlParam::Int(v));
    }
}

fn add_strength_sql_filter(
    conds: &mut Vec<String>,
    params: &mut Vec<SqlParam>,
    col: &str,
    strengths: &[String],
) {
    if strengths.is_empty() {
        return;
    }
    let mut include_other = false;
    let mut explicit: BTreeSet<String> = BTreeSet::new();
    for s in strengths {
        let trimmed = s.trim();
        let su = trimmed.to_uppercase();
        if su == "5V5" {
            explicit.insert("5v5".to_string());
        } else if su == "PP" {
            for p in PP_STRENGTHS {
                explicit.insert((*p).to_string());
            }
        } else if su == "SH" {
            for sh in SH_STRENGTHS {
                explicit.insert((*sh).to_string());
            }
        } else if su == "OTHER" {
            include_other = true;
        } else if !trimmed.is_empty() {
            explicit.insert(trimmed.to_string());
        }
    }
    if include_other {
        let mut excluded: Vec<String> = CORE_STRENGTHS
            .iter()
            .filter(|&&c| !explicit.contains(c))
            .map(|&c| c.to_string())
            .collect();
        excluded.sort();
        if !excluded.is_empty() {
            conds.push(format!("{col} NOT IN ({})", placeholders(excluded.len())));
            for v in excluded {
                params.push(SqlParam::Text(v));
            }
        }
    } else if !explicit.is_empty() {
        let list: Vec<String> = explicit.into_iter().collect();
        push_in_clause_str(conds, params, col, &list);
    }
}

/// Returns `(base_select_sql, count_sql, params)` for DuckDB `pwhl_pbp`,
/// or `None` if filters are guaranteed to match 0 rows.
fn build_pbp_duckdb_sql(args: &QueryArgs) -> Option<(String, String, Vec<SqlParam>)> {
    let mut conds: Vec<String> = Vec::new();
    let mut params: Vec<SqlParam> = Vec::new();

    push_in_clause_str(&mut conds, &mut params, "season", &args.seasons);
    push_in_clause_str(&mut conds, &mut params, "state", &args.states);

    if !args.games.is_empty() {
        let gids: Vec<i64> = args
            .games
            .iter()
            .filter_map(|g| g.trim().parse::<i64>().ok())
            .collect();
        if gids.is_empty() {
            return None;
        }
        push_in_clause_i64(&mut conds, &mut params, "game_id", &gids);
    }

    if !args.date_from.is_empty() {
        conds.push("game_date >= ?".to_string());
        params.push(SqlParam::Text(args.date_from.clone()));
    }
    if !args.date_to.is_empty() {
        conds.push("game_date <= ?".to_string());
        params.push(SqlParam::Text(args.date_to.clone()));
    }

    push_in_clause_str(&mut conds, &mut params, "period", &args.periods);
    push_in_clause_str(&mut conds, &mut params, "event", &args.events);
    push_in_clause_str(&mut conds, &mut params, "p1_name", &args.players);
    push_in_clause_str(&mut conds, &mut params, "goalie_name", &args.goalies);

    let team = if args.team != "All" {
        args.team.as_str()
    } else {
        ""
    };
    if !team.is_empty() && !args.opponents.is_empty() {
        let ph = placeholders(args.opponents.len());
        conds.push(format!(
            "((team_home = ? AND team_away IN ({ph})) OR (team_away = ? AND team_home IN ({ph})))"
        ));
        params.push(SqlParam::Text(team.to_string()));
        for o in &args.opponents {
            params.push(SqlParam::Text(o.clone()));
        }
        params.push(SqlParam::Text(team.to_string()));
        for o in &args.opponents {
            params.push(SqlParam::Text(o.clone()));
        }
    } else if !team.is_empty() {
        conds.push("(team_home = ? OR team_away = ?)".to_string());
        params.push(SqlParam::Text(team.to_string()));
        params.push(SqlParam::Text(team.to_string()));
    } else if !args.opponents.is_empty() {
        let ph = placeholders(args.opponents.len());
        conds.push(format!("(team_home IN ({ph}) OR team_away IN ({ph}))"));
        for o in &args.opponents {
            params.push(SqlParam::Text(o.clone()));
        }
        for o in &args.opponents {
            params.push(SqlParam::Text(o.clone()));
        }
    }

    add_strength_sql_filter(&mut conds, &mut params, "strength", &args.strengths);

    for oi in &args.onice {
        let clean = pg_sanitize_ilike(oi).to_lowercase();
        if !clean.is_empty() {
            conds.push(
                "(CONTAINS(LOWER(COALESCE(home_players_names, '')), ?) \
                 OR CONTAINS(LOWER(COALESCE(away_players_names, '')), ?))"
                    .to_string(),
            );
            params.push(SqlParam::Text(clean.clone()));
            params.push(SqlParam::Text(clean));
        }
    }

    let search = pg_sanitize_ilike(&args.search);
    if !search.is_empty() {
        let s_low = search.to_lowercase();
        let cols = [
            "event",
            "team",
            "team_home",
            "team_away",
            "p1_name",
            "p2_name",
            "p3_name",
            "goalie_name",
        ];
        let mut s_parts: Vec<String> = Vec::with_capacity(cols.len() + 1);
        for col in cols {
            s_parts.push(format!("CONTAINS(LOWER(COALESCE({col}, '')), ?)"));
            params.push(SqlParam::Text(s_low.clone()));
        }
        if let Ok(gid_num) = search.parse::<i64>() {
            if search.chars().all(|c| c.is_ascii_digit()) {
                s_parts.push("game_id = ?".to_string());
                params.push(SqlParam::Int(gid_num));
            }
        }
        conds.push(format!("({})", s_parts.join(" OR ")));
    }

    let where_sql = if conds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conds.join(" AND "))
    };

    let order_sql = if let Some(sort_col) = pbp_sort_col(&args.sort_by) {
        let direction = if args.sort_dir == "asc" { "ASC" } else { "DESC" };
        format!(" ORDER BY {sort_col} {direction} NULLS LAST, game_id DESC, event_id ASC")
    } else {
        " ORDER BY game_date DESC, game_id DESC, event_id ASC".to_string()
    };

    let base_select = format!("SELECT {PBP_SELECT_COLS} FROM pwhl_pbp{where_sql}{order_sql}");
    let count_sql = format!("SELECT COUNT(*) FROM pwhl_pbp{where_sql}");
    Some((base_select, count_sql, params))
}

/// Returns `(base_select_sql, count_sql, params)` for DuckDB `pwhl_shifts`,
/// or `None` if filters are guaranteed to match 0 rows.
fn build_shifts_duckdb_sql(
    args: &QueryArgs,
    state: &AppState,
    tracked: &TrackedCacheData,
    pdir: &PlayerDirData,
) -> Option<(String, String, Vec<SqlParam>)> {
    let mut conds: Vec<String> = Vec::new();
    let mut params: Vec<SqlParam> = Vec::new();

    push_in_clause_str(&mut conds, &mut params, "season", &args.seasons);
    push_in_clause_str(&mut conds, &mut params, "state", &args.states);

    let mut name_to_code: HashMap<String, String> = HashMap::new();
    for t in &state.teams.teams {
        name_to_code.insert(norm_name(&t.name), t.team_code.to_uppercase());
    }

    let team_name = if args.team != "All" {
        args.team.as_str()
    } else {
        ""
    };
    let team_norm = if !team_name.is_empty() {
        norm_name(team_name)
    } else {
        String::new()
    };
    if !team_norm.is_empty() {
        let t_code = name_to_code.get(&team_norm)?;
        conds.push("team = ?".to_string());
        params.push(SqlParam::Text(t_code.clone()));
    }

    let mut g_filter: Option<BTreeSet<String>> = if !args.games.is_empty() {
        Some(args.games.iter().cloned().collect())
    } else {
        None
    };

    let opp_set: HashSet<String> = args.opponents.iter().map(|x| norm_name(x)).collect();
    if !args.date_from.is_empty() || !args.date_to.is_empty() || !opp_set.is_empty() {
        let mut matched_gids: BTreeSet<String> = BTreeSet::new();
        for gm in &tracked.rows {
            let gd = gm.get("game_date").and_then(Value::as_str).unwrap_or("");
            if !args.date_from.is_empty() && !gd.is_empty() && gd < args.date_from.as_str() {
                continue;
            }
            if !args.date_to.is_empty() && !gd.is_empty() && gd > args.date_to.as_str() {
                continue;
            }
            if !opp_set.is_empty() {
                let hn = norm_name(gm.get("home_team").and_then(Value::as_str).unwrap_or(""));
                let an = norm_name(gm.get("away_team").and_then(Value::as_str).unwrap_or(""));
                if !team_norm.is_empty() {
                    if hn == team_norm && !opp_set.contains(&an) {
                        continue;
                    }
                    if an == team_norm && !opp_set.contains(&hn) {
                        continue;
                    }
                    if hn != team_norm && an != team_norm {
                        continue;
                    }
                } else if !opp_set.contains(&hn) && !opp_set.contains(&an) {
                    continue;
                }
            }
            if let Some(gid) = gm.get("game_id").and_then(Value::as_str) {
                matched_gids.insert(gid.to_string());
            }
        }
        g_filter = Some(match g_filter {
            None => matched_gids,
            Some(prev) => prev.intersection(&matched_gids).cloned().collect(),
        });
        if g_filter.as_ref().is_none_or(BTreeSet::is_empty) {
            return None;
        }
    }

    if let Some(gset) = g_filter {
        let gids: Vec<i64> = gset
            .into_iter()
            .filter_map(|s| s.trim().parse::<i64>().ok())
            .collect();
        if gids.is_empty() {
            return None;
        }
        push_in_clause_i64(&mut conds, &mut params, "game_id", &gids);
    }

    if !args.periods.is_empty() {
        push_in_clause_str(
            &mut conds,
            &mut params,
            "CAST(period AS VARCHAR)",
            &args.periods,
        );
    }

    add_strength_sql_filter(&mut conds, &mut params, "strength_state", &args.strengths);

    let mut norm_to_pids: HashMap<String, Vec<i32>> = HashMap::new();
    for (&pid, nm) in &pdir.pid_to_name {
        norm_to_pids.entry(norm_name(nm)).or_default().push(pid);
    }

    if !args.goalies.is_empty() {
        let mut g_pids: BTreeSet<i64> = BTreeSet::new();
        for gnm in &args.goalies {
            if let Some(pids) = norm_to_pids.get(&norm_name(gnm)) {
                for &pid in pids {
                    g_pids.insert(pid as i64);
                }
            }
        }
        if g_pids.is_empty() {
            return None;
        }
        let list: Vec<i64> = g_pids.into_iter().collect();
        push_in_clause_i64(&mut conds, &mut params, "goalie_id", &list);
    }

    let req_players: Vec<&String> = args.players.iter().chain(args.onice.iter()).collect();
    if !req_players.is_empty() {
        let mut p_pids: BTreeSet<i32> = BTreeSet::new();
        for pnm in req_players {
            if let Some(pids) = norm_to_pids.get(&norm_name(pnm)) {
                for &pid in pids {
                    p_pids.insert(pid);
                }
            }
        }
        if p_pids.is_empty() {
            return None;
        }
        // Space-delimited token boundary match matching PostgREST `eq` + 3 `ilike` patterns
        let mut tok_clauses: Vec<String> = Vec::with_capacity(p_pids.len());
        for pid in p_pids {
            tok_clauses.push("CONTAINS(' ' || COALESCE(player_id, '') || ' ', ?)".to_string());
            params.push(SqlParam::Text(format!(" {pid} ")));
        }
        conds.push(format!("({})", tok_clauses.join(" OR ")));
    }

    let search = pg_sanitize_ilike(&args.search);
    if !search.is_empty() {
        let s_low = search.to_lowercase();
        let mut s_parts: Vec<String> =
            vec!["CONTAINS(LOWER(COALESCE(strength_state, '')), ?)".to_string()];
        params.push(SqlParam::Text(s_low.clone()));

        if let Ok(gid_num) = search.parse::<i64>() {
            if search.chars().all(|c| c.is_ascii_digit()) {
                s_parts.push("game_id = ?".to_string());
                params.push(SqlParam::Int(gid_num));
            }
        }
        let mut matched_codes: BTreeSet<String> = BTreeSet::new();
        for t in &state.teams.teams {
            if t.name.to_lowercase().contains(&s_low) || t.team_code.to_lowercase() == s_low {
                matched_codes.insert(t.team_code.to_uppercase());
            }
        }
        if !matched_codes.is_empty() {
            let list: Vec<String> = matched_codes.into_iter().collect();
            s_parts.push(format!("team IN ({})", placeholders(list.len())));
            for c in list {
                params.push(SqlParam::Text(c));
            }
        }
        let mut matched_pids: Vec<i32> = pdir
            .pid_to_name
            .iter()
            .filter(|(_, nm)| nm.to_lowercase().contains(&s_low))
            .map(|(&pid, _)| pid)
            .collect();
        matched_pids.sort_unstable();
        for pid in matched_pids.into_iter().take(20) {
            s_parts.push("goalie_id = ?".to_string());
            params.push(SqlParam::Int(pid as i64));
            s_parts.push("CONTAINS(COALESCE(player_id, ''), ?)".to_string());
            params.push(SqlParam::Text(pid.to_string()));
        }
        let matched_date_gids: Vec<i64> = tracked
            .rows
            .iter()
            .filter(|gm| {
                let gd = gm
                    .get("game_date")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_lowercase();
                let ht = gm
                    .get("home_team")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_lowercase();
                let at = gm
                    .get("away_team")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_lowercase();
                gd.contains(&s_low) || ht.contains(&s_low) || at.contains(&s_low)
            })
            .filter_map(|gm| {
                gm.get("game_id")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<i64>().ok())
            })
            .take(40)
            .collect();
        if !matched_date_gids.is_empty() {
            s_parts.push(format!(
                "game_id IN ({})",
                placeholders(matched_date_gids.len())
            ));
            for g in matched_date_gids {
                params.push(SqlParam::Int(g));
            }
        }
        conds.push(format!("({})", s_parts.join(" OR ")));
    }

    let where_sql = if conds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conds.join(" AND "))
    };

    let order_sql = if let Some(sort_col) = shifts_sort_col(&args.sort_by) {
        let direction = if args.sort_dir == "asc" { "ASC" } else { "DESC" };
        format!(" ORDER BY {sort_col} {direction} NULLS LAST, game_id DESC, period ASC, shift_index ASC")
    } else {
        " ORDER BY game_id DESC, period ASC, shift_index ASC".to_string()
    };

    let base_select = format!("SELECT {SHIFTS_SELECT_COLS} FROM pwhl_shifts{where_sql}{order_sql}");
    let count_sql = format!("SELECT COUNT(*) FROM pwhl_shifts{where_sql}");
    Some((base_select, count_sql, params))
}

// ============================================================================
// PostgREST filter builders & row formatters (Supabase fallback)
// ============================================================================

fn pg_quote(val: &str) -> String {
    let escaped = val.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

fn pg_in(vals: &[String]) -> String {
    let inner: Vec<String> = vals.iter().map(|v| pg_quote(v)).collect();
    format!("in.({})", inner.join(","))
}

fn pg_sanitize_ilike(val: &str) -> String {
    val.replace('*', "")
        .replace([',', '(', ')'], " ")
        .trim()
        .to_string()
}

fn add_strength_pg_filter(params: &mut Vec<(String, String)>, col: &str, strengths: &[String]) {
    if strengths.is_empty() {
        return;
    }
    let mut include_other = false;
    let mut explicit: BTreeSet<String> = BTreeSet::new();
    for s in strengths {
        let trimmed = s.trim();
        let su = trimmed.to_uppercase();
        if su == "5V5" {
            explicit.insert("5v5".to_string());
        } else if su == "PP" {
            for p in PP_STRENGTHS {
                explicit.insert((*p).to_string());
            }
        } else if su == "SH" {
            for sh in SH_STRENGTHS {
                explicit.insert((*sh).to_string());
            }
        } else if su == "OTHER" {
            include_other = true;
        } else if !trimmed.is_empty() {
            explicit.insert(trimmed.to_string());
        }
    }
    if include_other {
        let mut excluded: Vec<String> = CORE_STRENGTHS
            .iter()
            .filter(|&&c| !explicit.contains(c))
            .map(|&c| c.to_string())
            .collect();
        excluded.sort();
        if !excluded.is_empty() {
            params.push((col.to_string(), format!("not.{}", pg_in(&excluded))));
        }
    } else if !explicit.is_empty() {
        let list: Vec<String> = explicit.into_iter().collect();
        params.push((col.to_string(), pg_in(&list)));
    }
}

fn build_pbp_pg_params(args: &QueryArgs) -> Vec<(String, String)> {
    let mut params: Vec<(String, String)> = vec![("select".to_string(), PBP_SELECT_COLS.to_string())];
    if !args.seasons.is_empty() {
        params.push(("season".to_string(), pg_in(&args.seasons)));
    }
    if !args.states.is_empty() {
        params.push(("state".to_string(), pg_in(&args.states)));
    }
    if !args.games.is_empty() {
        params.push(("game_id".to_string(), pg_in(&args.games)));
    }
    if !args.date_from.is_empty() {
        params.push(("game_date".to_string(), format!("gte.{}", args.date_from)));
    }
    if !args.date_to.is_empty() {
        params.push(("game_date".to_string(), format!("lte.{}", args.date_to)));
    }
    if !args.periods.is_empty() {
        params.push(("period".to_string(), pg_in(&args.periods)));
    }
    if !args.events.is_empty() {
        params.push(("event".to_string(), pg_in(&args.events)));
    }
    if !args.players.is_empty() {
        params.push(("p1_name".to_string(), pg_in(&args.players)));
    }
    if !args.goalies.is_empty() {
        params.push(("goalie_name".to_string(), pg_in(&args.goalies)));
    }

    let mut and_clauses: Vec<String> = Vec::new();
    let team = if args.team != "All" {
        args.team.as_str()
    } else {
        ""
    };
    if !team.is_empty() && !args.opponents.is_empty() {
        let tq = pg_quote(team);
        let oq = format!(
            "({})",
            args.opponents
                .iter()
                .map(|o| pg_quote(o))
                .collect::<Vec<_>>()
                .join(",")
        );
        and_clauses.push(format!(
            "or(and(team_home.eq.{tq},team_away.in.{oq}),and(team_away.eq.{tq},team_home.in.{oq}))"
        ));
    } else if !team.is_empty() {
        let tq = pg_quote(team);
        and_clauses.push(format!("or(team_home.eq.{tq},team_away.eq.{tq})"));
    } else if !args.opponents.is_empty() {
        let oq = format!(
            "({})",
            args.opponents
                .iter()
                .map(|o| pg_quote(o))
                .collect::<Vec<_>>()
                .join(",")
        );
        and_clauses.push(format!("or(team_home.in.{oq},team_away.in.{oq})"));
    }

    add_strength_pg_filter(&mut params, "strength", &args.strengths);

    for oi in &args.onice {
        let clean = pg_sanitize_ilike(oi);
        if !clean.is_empty() {
            let pat = pg_quote(&format!("*{clean}*"));
            and_clauses.push(format!(
                "or(home_players_names.ilike.{pat},away_players_names.ilike.{pat})"
            ));
        }
    }

    let search = pg_sanitize_ilike(&args.search);
    if !search.is_empty() {
        let pat = pg_quote(&format!("*{search}*"));
        let mut s_parts = vec![
            format!("event.ilike.{pat}"),
            format!("team.ilike.{pat}"),
            format!("team_home.ilike.{pat}"),
            format!("team_away.ilike.{pat}"),
            format!("p1_name.ilike.{pat}"),
            format!("p2_name.ilike.{pat}"),
            format!("p3_name.ilike.{pat}"),
            format!("goalie_name.ilike.{pat}"),
        ];
        if search.chars().all(|c| c.is_ascii_digit()) {
            s_parts.push(format!("game_id.eq.{search}"));
        }
        and_clauses.push(format!("or({})", s_parts.join(",")));
    }

    if !and_clauses.is_empty() {
        params.push(("and".to_string(), format!("({})", and_clauses.join(","))));
    }

    if let Some(sort_col) = pbp_sort_col(&args.sort_by) {
        let direction = if args.sort_dir == "asc" { "asc" } else { "desc" };
        params.push((
            "order".to_string(),
            format!("{sort_col}.{direction}.nullslast,game_id.desc,event_id.asc"),
        ));
    } else {
        params.push((
            "order".to_string(),
            "game_date.desc,game_id.desc,event_id.asc".to_string(),
        ));
    }

    params
}

fn build_shifts_pg_params(
    args: &QueryArgs,
    state: &AppState,
    tracked: &TrackedCacheData,
    pdir: &PlayerDirData,
) -> Option<Vec<(String, String)>> {
    let mut params: Vec<(String, String)> =
        vec![("select".to_string(), SHIFTS_SELECT_COLS.to_string())];

    if !args.seasons.is_empty() {
        params.push(("season".to_string(), pg_in(&args.seasons)));
    }
    if !args.states.is_empty() {
        params.push(("state".to_string(), pg_in(&args.states)));
    }

    let mut name_to_code: HashMap<String, String> = HashMap::new();
    for t in &state.teams.teams {
        name_to_code.insert(norm_name(&t.name), t.team_code.to_uppercase());
    }

    let team_name = if args.team != "All" {
        args.team.as_str()
    } else {
        ""
    };
    let team_norm = if !team_name.is_empty() {
        norm_name(team_name)
    } else {
        String::new()
    };
    if !team_norm.is_empty() {
        let t_code = name_to_code.get(&team_norm)?;
        params.push(("team".to_string(), format!("eq.{t_code}")));
    }

    let mut g_filter: Option<BTreeSet<String>> = if !args.games.is_empty() {
        Some(args.games.iter().cloned().collect())
    } else {
        None
    };

    let opp_set: HashSet<String> = args.opponents.iter().map(|x| norm_name(x)).collect();
    if !args.date_from.is_empty() || !args.date_to.is_empty() || !opp_set.is_empty() {
        let mut matched_gids: BTreeSet<String> = BTreeSet::new();
        for gm in &tracked.rows {
            let gd = gm.get("game_date").and_then(Value::as_str).unwrap_or("");
            if !args.date_from.is_empty() && !gd.is_empty() && gd < args.date_from.as_str() {
                continue;
            }
            if !args.date_to.is_empty() && !gd.is_empty() && gd > args.date_to.as_str() {
                continue;
            }
            if !opp_set.is_empty() {
                let hn = norm_name(gm.get("home_team").and_then(Value::as_str).unwrap_or(""));
                let an = norm_name(gm.get("away_team").and_then(Value::as_str).unwrap_or(""));
                if !team_norm.is_empty() {
                    if hn == team_norm && !opp_set.contains(&an) {
                        continue;
                    }
                    if an == team_norm && !opp_set.contains(&hn) {
                        continue;
                    }
                    if hn != team_norm && an != team_norm {
                        continue;
                    }
                } else if !opp_set.contains(&hn) && !opp_set.contains(&an) {
                    continue;
                }
            }
            if let Some(gid) = gm.get("game_id").and_then(Value::as_str) {
                matched_gids.insert(gid.to_string());
            }
        }
        g_filter = Some(match g_filter {
            None => matched_gids,
            Some(prev) => prev.intersection(&matched_gids).cloned().collect(),
        });
        if g_filter.as_ref().is_none_or(BTreeSet::is_empty) {
            return None;
        }
    }

    if let Some(gset) = g_filter {
        let list: Vec<String> = gset.into_iter().collect();
        params.push(("game_id".to_string(), pg_in(&list)));
    }

    if !args.periods.is_empty() {
        params.push(("period".to_string(), pg_in(&args.periods)));
    }

    add_strength_pg_filter(&mut params, "strength_state", &args.strengths);

    let mut norm_to_pids: HashMap<String, Vec<i32>> = HashMap::new();
    for (&pid, nm) in &pdir.pid_to_name {
        norm_to_pids.entry(norm_name(nm)).or_default().push(pid);
    }

    if !args.goalies.is_empty() {
        let mut g_pids: BTreeSet<String> = BTreeSet::new();
        for gnm in &args.goalies {
            if let Some(pids) = norm_to_pids.get(&norm_name(gnm)) {
                for pid in pids {
                    g_pids.insert(pid.to_string());
                }
            }
        }
        if g_pids.is_empty() {
            return None;
        }
        let list: Vec<String> = g_pids.into_iter().collect();
        params.push(("goalie_id".to_string(), pg_in(&list)));
    }

    let mut and_clauses: Vec<String> = Vec::new();
    let req_players: Vec<&String> = args.players.iter().chain(args.onice.iter()).collect();
    if !req_players.is_empty() {
        let mut p_pids: BTreeSet<i32> = BTreeSet::new();
        for pnm in req_players {
            if let Some(pids) = norm_to_pids.get(&norm_name(pnm)) {
                for &pid in pids {
                    p_pids.insert(pid);
                }
            }
        }
        if p_pids.is_empty() {
            return None;
        }
        let mut tok_clauses: Vec<String> = Vec::new();
        for pid in p_pids {
            let s = pid.to_string();
            tok_clauses.push(format!("player_id.eq.{s}"));
            tok_clauses.push(format!("player_id.ilike.{}", pg_quote(&format!("{s} *"))));
            tok_clauses.push(format!("player_id.ilike.{}", pg_quote(&format!("* {s}"))));
            tok_clauses.push(format!("player_id.ilike.{}", pg_quote(&format!("* {s} *"))));
        }
        and_clauses.push(format!("or({})", tok_clauses.join(",")));
    }

    let search = pg_sanitize_ilike(&args.search);
    if !search.is_empty() {
        let s_low = search.to_lowercase();
        let mut s_parts: Vec<String> = vec![format!(
            "strength_state.ilike.{}",
            pg_quote(&format!("*{search}*"))
        )];
        if search.chars().all(|c| c.is_ascii_digit()) {
            s_parts.push(format!("game_id.eq.{search}"));
        }
        let mut matched_codes: BTreeSet<String> = BTreeSet::new();
        for t in &state.teams.teams {
            if t.name.to_lowercase().contains(&s_low)
                || t.team_code.to_lowercase() == s_low
            {
                matched_codes.insert(t.team_code.to_uppercase());
            }
        }
        if !matched_codes.is_empty() {
            let list: Vec<String> = matched_codes.into_iter().collect();
            s_parts.push(format!("team.{}", pg_in(&list)));
        }
        let mut matched_pids: Vec<i32> = pdir
            .pid_to_name
            .iter()
            .filter(|(_, nm)| nm.to_lowercase().contains(&s_low))
            .map(|(&pid, _)| pid)
            .collect();
        matched_pids.sort_unstable();
        for pid in matched_pids.into_iter().take(20) {
            let s_pid = pid.to_string();
            s_parts.push(format!("goalie_id.eq.{s_pid}"));
            s_parts.push(format!(
                "player_id.ilike.{}",
                pg_quote(&format!("*{s_pid}*"))
            ));
        }
        let matched_date_gids: Vec<String> = tracked
            .rows
            .iter()
            .filter(|gm| {
                let gd = gm
                    .get("game_date")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_lowercase();
                let ht = gm
                    .get("home_team")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_lowercase();
                let at = gm
                    .get("away_team")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_lowercase();
                gd.contains(&s_low) || ht.contains(&s_low) || at.contains(&s_low)
            })
            .filter_map(|gm| gm.get("game_id").and_then(Value::as_str).map(String::from))
            .take(40)
            .collect();
        if !matched_date_gids.is_empty() {
            s_parts.push(format!("game_id.{}", pg_in(&matched_date_gids)));
        }
        and_clauses.push(format!("or({})", s_parts.join(",")));
    }

    if !and_clauses.is_empty() {
        params.push(("and".to_string(), format!("({})", and_clauses.join(","))));
    }

    if let Some(sort_col) = shifts_sort_col(&args.sort_by) {
        let direction = if args.sort_dir == "asc" { "asc" } else { "desc" };
        params.push((
            "order".to_string(),
            format!("{sort_col}.{direction}.nullslast,game_id.desc,period.asc,shift_index.asc"),
        ));
    } else {
        params.push((
            "order".to_string(),
            "game_id.desc,period.asc,shift_index.asc".to_string(),
        ));
    }

    Some(params)
}

fn format_pbp_row(r: &Value) -> Value {
    let tf = val_str(r.get("team")).trim().to_string();
    let home = val_str(r.get("team_home")).trim().to_string();
    let away = val_str(r.get("team_away")).trim().to_string();
    let venue = val_str(r.get("venue")).trim().to_string();
    let is_home = venue.eq_ignore_ascii_case("home") || (!tf.is_empty() && tf == home);
    let opp = if is_home { away.clone() } else { home.clone() };
    let xv = val_f64(r.get("x"));
    let yv = val_f64(r.get("y"));
    let xgv = val_f64(r.get("xg"));
    let vt = val_f64(r.get("video_time"));
    let v_url = val_str(r.get("video_url")).trim().to_string();
    let v_play = if !v_url.is_empty() && vt.is_some() && !v_url.contains("t=") {
        let sep = if v_url.contains('?') { '&' } else { '?' };
        let lead_s = ((vt.unwrap_or(0.0) as i64) - 7).max(0);
        format!("{v_url}{sep}t={lead_s}s")
    } else {
        v_url
    };

    let event_id = r.get("event_id").cloned().unwrap_or(Value::Null);

    json!({
        "game_id": val_str(r.get("game_id")),
        "event_id": event_id,
        "date": val_str(r.get("game_date")),
        "season": val_str(r.get("season")).trim(),
        "state": val_str(r.get("state")).trim(),
        "period": val_str(r.get("period")).trim(),
        "timestamp": val_str(r.get("timestamp")).trim(),
        "strength": val_str(r.get("strength")).trim(),
        "score_state": val_str(r.get("score_state")).trim(),
        "event": val_str(r.get("event")).trim(),
        "team_for": tf,
        "team_against": opp,
        "venue": venue,
        "home_team": home,
        "away_team": away,
        "shooter": val_str(r.get("p1_name")).trim(),
        "assist1": val_str(r.get("p2_name")).trim(),
        "assist2": val_str(r.get("p3_name")).trim(),
        "goalie": val_str(r.get("goalie_name")).trim(),
        "x": xv.map(|v| round_n(v, 2)),
        "y": yv.map(|v| round_n(v, 2)),
        "xG": xgv.map(|v| round_n(v, 3)),
        "box_id": val_str(r.get("box_id")).trim(),
        "on_ice_home": val_str(r.get("home_players_names")).trim(),
        "on_ice_away": val_str(r.get("away_players_names")).trim(),
        "video_time": vt.map(|v| v as i64),
        "video_url": v_play,
    })
}

fn format_shift_row(
    r: &Value,
    pid_to_name: &HashMap<i32, String>,
    code_to_name: &HashMap<String, String>,
    tracked_by_gid: &HashMap<String, Value>,
) -> Value {
    let gid_s = val_str(r.get("game_id")).trim().to_string();
    let t_code = val_str(r.get("team")).trim().to_uppercase();
    let t_full = code_to_name
        .get(&t_code)
        .cloned()
        .unwrap_or_else(|| t_code.clone());

    let (date_s, opp_t) = if let Some(gm) = tracked_by_gid.get(&gid_s) {
        let d = val_str(gm.get("game_date"));
        let home_t = val_str(gm.get("home_team"));
        let away_t = val_str(gm.get("away_team"));
        let opp = if !home_t.is_empty() && !away_t.is_empty() {
            if norm_name(&home_t) == norm_name(&t_full) {
                away_t
            } else {
                home_t
            }
        } else {
            String::new()
        };
        (d, opp)
    } else {
        (String::new(), String::new())
    };

    let mut pnames: Vec<&str> = Vec::new();
    let pid_raw = val_str(r.get("player_id"));
    for tok in pid_raw.split_whitespace() {
        if let Ok(pid) = tok.parse::<i32>() {
            if let Some(nm) = pid_to_name.get(&pid) {
                pnames.push(nm.as_str());
            }
        }
    }

    let gnm = match r.get("goalie_id") {
        None | Some(Value::Null) => String::new(),
        Some(v) => {
            let s = val_str(Some(v)).trim().to_string();
            if s.is_empty() {
                String::new()
            } else if let Ok(pid) = s.parse::<i32>() {
                pid_to_name.get(&pid).cloned().unwrap_or(s)
            } else {
                s
            }
        }
    };

    let dur = val_f64(r.get("duration"));
    let vs = val_f64(r.get("video_start"));
    let ve = val_f64(r.get("video_end"));

    json!({
        "game_id": gid_s,
        "date": date_s,
        "season": val_str(r.get("season")).trim(),
        "state": val_str(r.get("state")).trim(),
        "team": t_full,
        "opponent": opp_t,
        "period": val_str(r.get("period")).trim(),
        "shift_index": val_i64(r.get("shift_index")).unwrap_or(0),
        "strength_state": val_str(r.get("strength_state")).trim(),
        "duration": dur.map(|v| round_n(v, 1)),
        "players": pnames.join(", "),
        "players_numbers": val_str(r.get("players_numbers")).trim(),
        "goalie": gnm,
        "video_start": vs.map(|v| round_n(v, 1)),
        "video_end": ve.map(|v| round_n(v, 1)),
    })
}

async fn query_pbp_page(
    state: &AppState,
    args: &QueryArgs,
    mut page: usize,
    page_size: usize,
) -> (Vec<Value>, usize, usize) {
    if let Some(db) = state.duckdb.as_deref() {
        let Some((base_sql, count_sql, params)) = build_pbp_duckdb_sql(args) else {
            return (Vec::new(), 0, 1);
        };
        let total = match db.query_count(&count_sql, params.clone()).await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(error = %e, "Data hub DuckDB pbp count failed");
                return (Vec::new(), 0, 1);
            }
        };
        let total_pages = total.div_ceil(page_size).max(1);
        if page > total_pages && total > 0 {
            page = total_pages;
        }
        if total == 0 {
            return (Vec::new(), 0, 1);
        }
        let offset = (page - 1) * page_size;
        let raw = match db.query_page_json(&base_sql, params, page_size, offset).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "Data hub DuckDB pbp page failed");
                return (Vec::new(), 0, 1);
            }
        };
        let rows = raw.iter().map(format_pbp_row).collect();
        return (rows, total, page);
    }

    if !state.supabase.is_configured() {
        return (Vec::new(), 0, 1);
    }
    let params = build_pbp_pg_params(args);
    let offset = (page - 1) * page_size;
    let Ok((mut raw, total_opt)) = state
        .supabase
        .query_raw_page("pwhl_pbp", &params, offset, page_size, true)
        .await
    else {
        return (Vec::new(), 0, 1);
    };
    let mut total = total_opt.unwrap_or(raw.len());
    let total_pages = total.div_ceil(page_size).max(1);
    if page > total_pages && total > 0 {
        page = total_pages;
        let offset2 = (page - 1) * page_size;
        if let Ok((raw2, total_opt2)) = state
            .supabase
            .query_raw_page("pwhl_pbp", &params, offset2, page_size, true)
            .await
        {
            raw = raw2;
            total = total_opt2.unwrap_or(total);
        }
    }
    let rows = raw.iter().map(format_pbp_row).collect();
    (rows, total, page)
}

async fn query_shifts_page(
    state: &AppState,
    args: &QueryArgs,
    mut page: usize,
    page_size: usize,
) -> (Vec<Value>, usize, usize) {
    let (tracked, pdir) = tokio::join!(
        load_tracked_games_cache(state.duckdb.as_deref(), &state.supabase),
        load_player_directory(state.duckdb.as_deref(), &state.supabase)
    );
    let code_to_name: HashMap<String, String> = state
        .teams
        .teams
        .iter()
        .map(|t| (t.team_code.to_uppercase(), t.name.clone()))
        .collect();

    if let Some(db) = state.duckdb.as_deref() {
        let Some((base_sql, count_sql, params)) =
            build_shifts_duckdb_sql(args, state, &tracked, &pdir)
        else {
            return (Vec::new(), 0, 1);
        };
        let total = match db.query_count(&count_sql, params.clone()).await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(error = %e, "Data hub DuckDB shifts count failed");
                return (Vec::new(), 0, 1);
            }
        };
        let total_pages = total.div_ceil(page_size).max(1);
        if page > total_pages && total > 0 {
            page = total_pages;
        }
        if total == 0 {
            return (Vec::new(), 0, 1);
        }
        let offset = (page - 1) * page_size;
        let raw = match db.query_page_json(&base_sql, params, page_size, offset).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "Data hub DuckDB shifts page failed");
                return (Vec::new(), 0, 1);
            }
        };
        let rows = raw
            .iter()
            .map(|r| format_shift_row(r, &pdir.pid_to_name, &code_to_name, &tracked.by_gid))
            .collect();
        return (rows, total, page);
    }

    if !state.supabase.is_configured() {
        return (Vec::new(), 0, 1);
    }
    let Some(params) = build_shifts_pg_params(args, state, &tracked, &pdir) else {
        return (Vec::new(), 0, 1);
    };

    let offset = (page - 1) * page_size;
    let Ok((mut raw, total_opt)) = state
        .supabase
        .query_raw_page("pwhl_shifts", &params, offset, page_size, true)
        .await
    else {
        return (Vec::new(), 0, 1);
    };
    let mut total = total_opt.unwrap_or(raw.len());
    let total_pages = total.div_ceil(page_size).max(1);
    if page > total_pages && total > 0 {
        page = total_pages;
        let offset2 = (page - 1) * page_size;
        if let Ok((raw2, total_opt2)) = state
            .supabase
            .query_raw_page("pwhl_shifts", &params, offset2, page_size, true)
            .await
        {
            raw = raw2;
            total = total_opt2.unwrap_or(total);
        }
    }

    let rows = raw
        .iter()
        .map(|r| format_shift_row(r, &pdir.pid_to_name, &code_to_name, &tracked.by_gid))
        .collect();
    (rows, total, page)
}

// ============================================================================
// In-memory dataset filtering & sorting (`players`, `schedule`, `tracking`)
// ============================================================================

fn match_position(pos_val: &str, pos_filter: &str) -> bool {
    let pf = pos_filter.trim().to_uppercase();
    if pf.is_empty() || pf == "ALL" {
        return true;
    }
    let p = pos_val.trim().to_uppercase();
    match pf.as_str() {
        "F" | "FORWARDS" => matches!(p.as_str(), "F" | "C" | "LW" | "RW" | "L" | "R"),
        "D" | "DEFENSE" => matches!(p.as_str(), "D" | "LD" | "RD"),
        "G" | "GOALIE" | "GOALIES" => matches!(p.as_str(), "G" | "GOALIE"),
        _ => p == pf,
    }
}

fn is_empty_sort_val(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => true,
        Some(Value::String(s)) => s.is_empty(),
        _ => false,
    }
}

fn sort_key_num_or_str(v: Option<&Value>) -> (Option<f64>, String) {
    match v {
        Some(Value::Number(n)) => (n.as_f64(), String::new()),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if let Ok(f) = trimmed.parse::<f64>() {
                if f.is_finite() {
                    return (Some(f), String::new());
                }
            }
            (None, trimmed.to_lowercase())
        }
        Some(Value::Bool(b)) => (None, b.to_string()),
        _ => (None, String::new()),
    }
}

fn sort_rows(rows: Vec<Value>, sort_by: &str, sort_dir: &str) -> Vec<Value> {
    if sort_by.is_empty() {
        return rows;
    }
    let rev = !sort_dir.eq_ignore_ascii_case("asc");
    let mut non_empty: Vec<Value> = Vec::with_capacity(rows.len());
    let mut empty: Vec<Value> = Vec::new();
    for r in rows {
        if is_empty_sort_val(r.get(sort_by)) {
            empty.push(r);
        } else {
            non_empty.push(r);
        }
    }
    non_empty.sort_by(|a, b| {
        let ka = sort_key_num_or_str(a.get(sort_by));
        let kb = sort_key_num_or_str(b.get(sort_by));
        let ord = match (ka.0, kb.0) {
            (Some(fa), Some(fb)) => fa.total_cmp(&fb),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => ka.1.cmp(&kb.1),
        };
        if rev {
            ord.reverse()
        } else {
            ord
        }
    });
    non_empty.extend(empty);
    non_empty
}

async fn filter_players_rows(state: &AppState, args: &QueryArgs) -> Vec<Value> {
    let rows = load_players_rows(
        state.duckdb.as_deref(),
        &state.supabase,
        &args.seasons,
        &args.states,
    )
    .await;
    let team_norm = if args.team != "All" {
        norm_name(&args.team)
    } else {
        String::new()
    };
    let pos_f = args.position.as_str();
    let search = args.search.to_lowercase();

    let mut out = Vec::new();
    for r in rows.iter() {
        if !team_norm.is_empty() && norm_name(&val_str(r.get("team"))) != team_norm {
            continue;
        }
        if !pos_f.is_empty()
            && !pos_f.eq_ignore_ascii_case("all")
            && !match_position(&val_str(r.get("position")), pos_f)
        {
            continue;
        }
        if !search.is_empty() {
            let hay = format!(
                "{} {} {} {} {}",
                val_str(r.get("name")),
                val_str(r.get("team")),
                val_str(r.get("jersey")),
                val_str(r.get("position")),
                val_str(r.get("season")),
            )
            .to_lowercase();
            if !hay.contains(&search) {
                continue;
            }
        }
        out.push(r.clone());
    }
    out
}

async fn filter_schedule_rows(state: &AppState, args: &QueryArgs) -> Vec<Value> {
    let rows = load_schedule_rows(state).await;
    let team_norm = if args.team != "All" {
        norm_name(&args.team)
    } else {
        String::new()
    };
    let s_set: HashSet<&str> = args.seasons.iter().map(String::as_str).collect();
    let st_set: HashSet<&str> = args.states.iter().map(String::as_str).collect();
    let opp_set: HashSet<String> = args.opponents.iter().map(|x| norm_name(x)).collect();
    let status_f = args.status.trim().to_lowercase();
    let tracked_f = args.tracked.trim().to_lowercase();
    let df = args.date_from.as_str();
    let dt = args.date_to.as_str();
    let search = args.search.to_lowercase();

    let mut out = Vec::new();
    for r in rows.iter() {
        if !s_set.is_empty() && !s_set.contains(r.get("season").and_then(Value::as_str).unwrap_or(""))
        {
            continue;
        }
        if !st_set.is_empty()
            && !st_set.contains(r.get("state").and_then(Value::as_str).unwrap_or(""))
        {
            continue;
        }
        let home_t = r.get("home_team").and_then(Value::as_str).unwrap_or("");
        let away_t = r.get("away_team").and_then(Value::as_str).unwrap_or("");
        let hn = norm_name(home_t);
        let an = norm_name(away_t);
        if !team_norm.is_empty() && hn != team_norm && an != team_norm {
            continue;
        }
        if !opp_set.is_empty() {
            if !team_norm.is_empty() {
                let other = if hn == team_norm { &an } else { &hn };
                if !opp_set.contains(other) {
                    continue;
                }
            } else if !opp_set.contains(&hn) && !opp_set.contains(&an) {
                continue;
            }
        }
        let r_status = r.get("status").and_then(Value::as_str).unwrap_or("");
        if !status_f.is_empty() && status_f != "all" && r_status.to_lowercase() != status_f {
            continue;
        }
        let r_tracked = r.get("tracked").and_then(Value::as_str).unwrap_or("");
        if matches!(tracked_f.as_str(), "yes" | "tracked" | "true") && r_tracked != "Yes" {
            continue;
        }
        if matches!(tracked_f.as_str(), "no" | "untracked" | "false") && r_tracked != "No" {
            continue;
        }
        let r_date = r.get("date").and_then(Value::as_str).unwrap_or("");
        if !df.is_empty() && !r_date.is_empty() && r_date < df {
            continue;
        }
        if !dt.is_empty() && !r_date.is_empty() && r_date > dt {
            continue;
        }
        if !search.is_empty() {
            let hay = format!(
                "{} {} {} {} {} {}",
                val_str(r.get("game_id")),
                r_date,
                away_t,
                home_t,
                val_str(r.get("venue")),
                r_status
            )
            .to_lowercase();
            if !hay.contains(&search) {
                continue;
            }
        }
        out.push(r.clone());
    }
    out
}

async fn filter_tracking_rows(state: &AppState, args: &QueryArgs) -> Vec<Value> {
    let tracked = load_tracked_games_cache(state.duckdb.as_deref(), &state.supabase).await;
    let team_norm = if args.team != "All" {
        norm_name(&args.team)
    } else {
        String::new()
    };
    let s_set: HashSet<&str> = args.seasons.iter().map(String::as_str).collect();
    let st_set: HashSet<&str> = args.states.iter().map(String::as_str).collect();
    let g_set: HashSet<&str> = args.games.iter().map(String::as_str).collect();
    let opp_set: HashSet<String> = args.opponents.iter().map(|x| norm_name(x)).collect();
    let df = args.date_from.as_str();
    let dt = args.date_to.as_str();
    let search = args.search.to_lowercase();

    let mut out = Vec::new();
    for r in &tracked.rows {
        if !s_set.is_empty() && !s_set.contains(r.get("season").and_then(Value::as_str).unwrap_or(""))
        {
            continue;
        }
        if !st_set.is_empty()
            && !st_set.contains(r.get("state").and_then(Value::as_str).unwrap_or(""))
        {
            continue;
        }
        if !g_set.is_empty()
            && !g_set.contains(r.get("game_id").and_then(Value::as_str).unwrap_or(""))
        {
            continue;
        }
        let home_t = r.get("home_team").and_then(Value::as_str).unwrap_or("");
        let away_t = r.get("away_team").and_then(Value::as_str).unwrap_or("");
        let hn = norm_name(home_t);
        let an = norm_name(away_t);
        if !team_norm.is_empty() && hn != team_norm && an != team_norm {
            continue;
        }
        if !opp_set.is_empty() {
            if !team_norm.is_empty() {
                let other = if hn == team_norm { &an } else { &hn };
                if !opp_set.contains(other) {
                    continue;
                }
            } else if !opp_set.contains(&hn) && !opp_set.contains(&an) {
                continue;
            }
        }
        let gd = r.get("game_date").and_then(Value::as_str).unwrap_or("");
        if !df.is_empty() && !gd.is_empty() && gd < df {
            continue;
        }
        if !dt.is_empty() && !gd.is_empty() && gd > dt {
            continue;
        }
        if !search.is_empty() {
            let hay = format!(
                "{} {} {} {} {}",
                val_str(r.get("game_id")),
                gd,
                away_t,
                home_t,
                val_str(r.get("periods_tracked")),
            )
            .to_lowercase();
            if !hay.contains(&search) {
                continue;
            }
        }
        out.push(r.clone());
    }
    out
}

async fn query_small_dataset(
    state: &AppState,
    args: &QueryArgs,
) -> (&'static str, Vec<Value>, &'static [ColumnDef]) {
    let (ds, rows) = if args.dataset == "players" {
        ("players", filter_players_rows(state, args).await)
    } else if args.dataset == "schedule" {
        ("schedule", filter_schedule_rows(state, args).await)
    } else {
        ("tracking", filter_tracking_rows(state, args).await)
    };
    let rows = if !args.sort_by.is_empty() {
        sort_rows(rows, &args.sort_by, &args.sort_dir)
    } else {
        rows
    };
    (ds, rows, dataset_columns(ds))
}

fn strip_private_keys(row: Value) -> Value {
    let Value::Object(map) = row else {
        return row;
    };
    if !map.keys().any(|k| k.starts_with('_')) {
        return Value::Object(map);
    }
    let clean: Map<String, Value> = map
        .into_iter()
        .filter(|(k, _)| !k.starts_with('_'))
        .collect();
    Value::Object(clean)
}

// ============================================================================
// Route Handlers
// ============================================================================

async fn data_filters(State(state): State<Arc<AppState>>) -> Json<Value> {
    let (sched, pdir) = tokio::join!(
        load_schedule_rows(&state),
        load_player_directory(state.duckdb.as_deref(), &state.supabase)
    );

    let mut teams: Vec<String> = state
        .teams
        .teams
        .iter()
        .map(|t| t.name.trim().to_string())
        .filter(|n| !n.is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    teams.sort();

    let mut seasons: Vec<String> = state.config.season_mapping.keys().cloned().collect();
    if seasons.is_empty() {
        let s_set: BTreeSet<String> = sched
            .iter()
            .filter_map(|g| g.get("season").and_then(Value::as_str))
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect();
        seasons = s_set.into_iter().collect();
    }
    seasons.sort_by(|a, b| b.cmp(a));

    let mut onice_set: BTreeSet<&str> = BTreeSet::new();
    for p in &pdir.skaters {
        onice_set.insert(p.as_str());
    }
    for g in &pdir.goalies {
        onice_set.insert(g.as_str());
    }
    let onice: Vec<&str> = onice_set.into_iter().collect();

    let statuses: Vec<String> = sched
        .iter()
        .filter_map(|r| r.get("status").and_then(Value::as_str))
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    Json(json!({
        "teams": teams,
        "opponents": teams,
        "seasons": seasons,
        "season_states": ["Regular Season", "Playoffs"],
        "strengths": [
            {"value": "5v5", "label": "5v5"},
            {"value": "PP", "label": "PP (5v4 / 5v3 / 4v3)"},
            {"value": "SH", "label": "SH (4v5 / 3v5 / 3v4)"},
            {"value": "Other", "label": "Other (4v4 / 3v3 / EN)"},
        ],
        "periods": ["1", "2", "3", "OT"],
        "events": ["Shot", "Goal", "Block", "Miss", "Penalty"],
        "players": pdir.skaters,
        "goalies": pdir.goalies,
        "onice": onice,
        "statuses": statuses,
        "positions": [
            {"value": "All", "label": "All Positions"},
            {"value": "F", "label": "Forwards (F/C/LW/RW)"},
            {"value": "D", "label": "Defense (D/LD/RD)"},
            {"value": "G", "label": "Goalies (G)"},
        ],
        "tracking_meta": tracking_meta_json(),
    }))
}

async fn data_games(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_query): RawQuery,
) -> Json<Value> {
    let args = parse_query_args(raw_query.as_deref());
    let ds = args.dataset.as_str();
    let team_norm = if args.team != "All" {
        norm_name(&args.team)
    } else {
        String::new()
    };
    let s_set: HashSet<&str> = args.seasons.iter().map(String::as_str).collect();
    let st_set: HashSet<&str> = args.states.iter().map(String::as_str).collect();
    let opp_set: HashSet<String> = args.opponents.iter().map(|x| norm_name(x)).collect();
    let df = args.date_from.as_str();
    let dt = args.date_to.as_str();

    let mut games_map: HashMap<String, (String, String)> = HashMap::new();

    if ds == "shifts" || ds == "tracking" {
        let tracked = load_tracked_games_cache(state.duckdb.as_deref(), &state.supabase).await;
        for r in &tracked.rows {
            if !s_set.is_empty()
                && !s_set.contains(r.get("season").and_then(Value::as_str).unwrap_or(""))
            {
                continue;
            }
            if !st_set.is_empty()
                && !st_set.contains(r.get("state").and_then(Value::as_str).unwrap_or(""))
            {
                continue;
            }
            let home_t = r.get("home_team").and_then(Value::as_str).unwrap_or("");
            let away_t = r.get("away_team").and_then(Value::as_str).unwrap_or("");
            let hn = norm_name(home_t);
            let an = norm_name(away_t);
            if !team_norm.is_empty() && hn != team_norm && an != team_norm {
                continue;
            }
            if !opp_set.is_empty() {
                if !team_norm.is_empty() {
                    let other = if hn == team_norm { &an } else { &hn };
                    if !opp_set.contains(other) {
                        continue;
                    }
                } else if !opp_set.contains(&hn) && !opp_set.contains(&an) {
                    continue;
                }
            }
            let gd = r.get("game_date").and_then(Value::as_str).unwrap_or("");
            if !df.is_empty() && !gd.is_empty() && gd < df {
                continue;
            }
            if !dt.is_empty() && !gd.is_empty() && gd > dt {
                continue;
            }
            let gid = val_str(r.get("game_id"));
            if !gid.is_empty() {
                let lbl = format!("{gd} {away_t} at {home_t}");
                games_map.insert(gid, (gd.to_string(), lbl));
            }
        }
    } else {
        let sched = load_schedule_rows(&state).await;
        for r in sched.iter() {
            let st_low = r
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_lowercase();
            let hs = r.get("home_score").and_then(Value::as_str).unwrap_or("");
            let as_ = r.get("away_score").and_then(Value::as_str).unwrap_or("");
            let has_score = (!hs.is_empty() && hs != "-") || (!as_.is_empty() && as_ != "-");
            if !st_low.is_empty() && !st_low.contains("final") && !has_score {
                continue;
            }
            if !s_set.is_empty()
                && !s_set.contains(r.get("season").and_then(Value::as_str).unwrap_or(""))
            {
                continue;
            }
            if !st_set.is_empty()
                && !st_set.contains(r.get("state").and_then(Value::as_str).unwrap_or(""))
            {
                continue;
            }
            let home_t = r.get("home_team").and_then(Value::as_str).unwrap_or("");
            let away_t = r.get("away_team").and_then(Value::as_str).unwrap_or("");
            let hn = norm_name(home_t);
            let an = norm_name(away_t);
            if !team_norm.is_empty() && hn != team_norm && an != team_norm {
                continue;
            }
            if !opp_set.is_empty() {
                if !team_norm.is_empty() {
                    let other = if hn == team_norm { &an } else { &hn };
                    if !opp_set.contains(other) {
                        continue;
                    }
                } else if !opp_set.contains(&hn) && !opp_set.contains(&an) {
                    continue;
                }
            }
            let r_date = r.get("date").and_then(Value::as_str).unwrap_or("");
            if !df.is_empty() && !r_date.is_empty() && r_date < df {
                continue;
            }
            if !dt.is_empty() && !r_date.is_empty() && r_date > dt {
                continue;
            }
            let gid = val_str(r.get("game_id"));
            if !gid.is_empty() && !games_map.contains_key(&gid) {
                let lbl = if !away_t.is_empty() && !home_t.is_empty() {
                    format!("{r_date} {away_t} at {home_t}")
                } else {
                    format!("{r_date} {gid}")
                };
                games_map.insert(gid, (r_date.to_string(), lbl));
            }
        }
    }

    let mut items: Vec<(String, String, String)> = games_map
        .into_iter()
        .map(|(gid, (d, lbl))| (gid, d, lbl))
        .collect();
    items.sort_by(|a, b| {
        let ga = a.0.parse::<i64>().unwrap_or(0);
        let gb = b.0.parse::<i64>().unwrap_or(0);
        (b.1.as_str(), gb).cmp(&(a.1.as_str(), ga))
    });

    let out: Vec<Value> = items
        .into_iter()
        .map(|(gid, _, lbl)| json!({"value": gid, "label": lbl}))
        .collect();

    Json(json!({"games": out}))
}

async fn data_query(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_query): RawQuery,
) -> Json<Value> {
    let args = parse_query_args(raw_query.as_deref());
    let ds = normalize_dataset(&args.dataset);
    let page_size = args.page_size;

    let (ds_out, columns, page_rows, total, page, total_pages) = if ds == "pbp" {
        let (rows, total, page) = query_pbp_page(&state, &args, args.page, page_size).await;
        let tp = total.div_ceil(page_size).max(1);
        (ds, dataset_columns(ds), rows, total, page, tp)
    } else if ds == "shifts" {
        let (rows, total, page) = query_shifts_page(&state, &args, args.page, page_size).await;
        let tp = total.div_ceil(page_size).max(1);
        (ds, dataset_columns(ds), rows, total, page, tp)
    } else {
        let (small_ds, rows, cols) = query_small_dataset(&state, &args).await;
        let total = rows.len();
        let tp = total.div_ceil(page_size).max(1);
        let page = args.page.min(tp);
        let start = (page - 1) * page_size;
        let end = (start + page_size).min(total);
        let slice = rows[start..end]
            .iter()
            .cloned()
            .map(strip_private_keys)
            .collect();
        (small_ds, cols, slice, total, page, tp)
    };

    Json(json!({
        "dataset": ds_out,
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "columns": columns,
        "rows": page_rows,
    }))
}

async fn data_export(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    let args = parse_query_args(raw_query.as_deref());
    let ds = normalize_dataset(&args.dataset);
    let columns = dataset_columns(ds);
    let team_slug = if args.team != "All" {
        args.team
            .to_lowercase()
            .replace(' ', "_")
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
            .collect::<String>()
    } else {
        "all".to_string()
    };
    let filename = format!("pwhl_{ds}_{team_slug}.csv");

    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(4);
    let state_clone = Arc::clone(&state);

    tokio::spawn(async move {
        let Ok(_permit) = Arc::clone(&state_clone.data_hub_heavy_sem)
            .acquire_owned()
            .await
        else {
            return;
        };

        // Write UTF-8 BOM + header row first
        let mut header_buf: Vec<u8> = Vec::with_capacity(512);
        header_buf.extend_from_slice("\u{feff}".as_bytes());
        {
            let mut wtr = csv::Writer::from_writer(&mut header_buf);
            let labels: Vec<&str> = columns.iter().map(|c| c.label).collect();
            let _ = wtr.write_record(labels);
            let _ = wtr.flush();
        }
        if tx.send(Ok(Bytes::from(header_buf))).await.is_err() {
            return;
        }

        let keys: Vec<&'static str> = columns.iter().map(|c| c.key).collect();

        if ds == "pbp" {
            let chunk_size = 1000usize;
            if let Some(db) = state_clone.duckdb.as_deref() {
                let Some((base_sql, _, params)) = build_pbp_duckdb_sql(&args) else {
                    return;
                };
                let mut offset = 0usize;
                loop {
                    let raw = match db
                        .query_page_json(&base_sql, params.clone(), chunk_size, offset)
                        .await
                    {
                        Ok(r) => r,
                        Err(e) => {
                            tracing::warn!(error = %e, "Data hub DuckDB CSV export pbp page failed");
                            break;
                        }
                    };
                    let count = raw.len();
                    if count == 0 {
                        break;
                    }
                    for batch in raw.chunks(250) {
                        let mut out_buf: Vec<u8> = Vec::with_capacity(32 * 1024);
                        {
                            let mut wtr = csv::Writer::from_writer(&mut out_buf);
                            for item in batch {
                                let formatted = format_pbp_row(item);
                                let fields: Vec<String> =
                                    keys.iter().map(|k| csv_cell(formatted.get(*k))).collect();
                                let _ = wtr.write_record(fields);
                            }
                            let _ = wtr.flush();
                        }
                        if tx.send(Ok(Bytes::from(out_buf))).await.is_err() {
                            return;
                        }
                    }
                    if count < chunk_size {
                        break;
                    }
                    offset += chunk_size;
                }
            } else if state_clone.supabase.is_configured() {
                let params = build_pbp_pg_params(&args);
                let mut offset = 0usize;
                loop {
                    let raw = match state_clone
                        .supabase
                        .query_raw_page("pwhl_pbp", &params, offset, chunk_size, false)
                        .await
                    {
                        Ok((r, _)) => r,
                        Err(e) => {
                            tracing::warn!(error = %e, "Data hub CSV export pbp page failed");
                            break;
                        }
                    };
                    let count = raw.len();
                    if count == 0 {
                        break;
                    }
                    for batch in raw.chunks(250) {
                        let mut out_buf: Vec<u8> = Vec::with_capacity(32 * 1024);
                        {
                            let mut wtr = csv::Writer::from_writer(&mut out_buf);
                            for item in batch {
                                let formatted = format_pbp_row(item);
                                let fields: Vec<String> =
                                    keys.iter().map(|k| csv_cell(formatted.get(*k))).collect();
                                let _ = wtr.write_record(fields);
                            }
                            let _ = wtr.flush();
                        }
                        if tx.send(Ok(Bytes::from(out_buf))).await.is_err() {
                            return;
                        }
                    }
                    if count < chunk_size {
                        break;
                    }
                    offset += chunk_size;
                }
            }
        } else if ds == "shifts" {
            let (tracked, pdir) = tokio::join!(
                load_tracked_games_cache(state_clone.duckdb.as_deref(), &state_clone.supabase),
                load_player_directory(state_clone.duckdb.as_deref(), &state_clone.supabase)
            );
            let code_to_name: HashMap<String, String> = state_clone
                .teams
                .teams
                .iter()
                .map(|t| (t.team_code.to_uppercase(), t.name.clone()))
                .collect();
            let chunk_size = 1000usize;
            if let Some(db) = state_clone.duckdb.as_deref() {
                let Some((base_sql, _, params)) =
                    build_shifts_duckdb_sql(&args, &state_clone, &tracked, &pdir)
                else {
                    return;
                };
                let mut offset = 0usize;
                loop {
                    let raw = match db
                        .query_page_json(&base_sql, params.clone(), chunk_size, offset)
                        .await
                    {
                        Ok(r) => r,
                        Err(e) => {
                            tracing::warn!(error = %e, "Data hub DuckDB CSV export shifts page failed");
                            break;
                        }
                    };
                    let count = raw.len();
                    if count == 0 {
                        break;
                    }
                    for batch in raw.chunks(250) {
                        let mut out_buf: Vec<u8> = Vec::with_capacity(32 * 1024);
                        {
                            let mut wtr = csv::Writer::from_writer(&mut out_buf);
                            for item in batch {
                                let formatted = format_shift_row(
                                    item,
                                    &pdir.pid_to_name,
                                    &code_to_name,
                                    &tracked.by_gid,
                                );
                                let fields: Vec<String> =
                                    keys.iter().map(|k| csv_cell(formatted.get(*k))).collect();
                                let _ = wtr.write_record(fields);
                            }
                            let _ = wtr.flush();
                        }
                        if tx.send(Ok(Bytes::from(out_buf))).await.is_err() {
                            return;
                        }
                    }
                    if count < chunk_size {
                        break;
                    }
                    offset += chunk_size;
                }
            } else if state_clone.supabase.is_configured() {
                let Some(params) = build_shifts_pg_params(&args, &state_clone, &tracked, &pdir)
                else {
                    return;
                };
                let mut offset = 0usize;
                loop {
                    let raw = match state_clone
                        .supabase
                        .query_raw_page("pwhl_shifts", &params, offset, chunk_size, false)
                        .await
                    {
                        Ok((r, _)) => r,
                        Err(e) => {
                            tracing::warn!(error = %e, "Data hub CSV export shifts page failed");
                            break;
                        }
                    };
                    let count = raw.len();
                    if count == 0 {
                        break;
                    }
                    for batch in raw.chunks(250) {
                        let mut out_buf: Vec<u8> = Vec::with_capacity(32 * 1024);
                        {
                            let mut wtr = csv::Writer::from_writer(&mut out_buf);
                            for item in batch {
                                let formatted = format_shift_row(
                                    item,
                                    &pdir.pid_to_name,
                                    &code_to_name,
                                    &tracked.by_gid,
                                );
                                let fields: Vec<String> =
                                    keys.iter().map(|k| csv_cell(formatted.get(*k))).collect();
                                let _ = wtr.write_record(fields);
                            }
                            let _ = wtr.flush();
                        }
                        if tx.send(Ok(Bytes::from(out_buf))).await.is_err() {
                            return;
                        }
                    }
                    if count < chunk_size {
                        break;
                    }
                    offset += chunk_size;
                }
            }
        } else {
            let (_, small_rows, _) = query_small_dataset(&state_clone, &args).await;
            for batch in small_rows.chunks(250) {
                let mut out_buf: Vec<u8> = Vec::with_capacity(16 * 1024);
                {
                    let mut wtr = csv::Writer::from_writer(&mut out_buf);
                    for row in batch {
                        let fields: Vec<String> =
                            keys.iter().map(|k| csv_cell(row.get(*k))).collect();
                        let _ = wtr.write_record(fields);
                    }
                    let _ = wtr.flush();
                }
                if tx.send(Ok(Bytes::from(out_buf))).await.is_err() {
                    return;
                }
            }
        }
    });

    let body_stream = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    })
    .fuse();

    let mut resp = Response::new(Body::from_stream(body_stream));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/csv; charset=utf-8"),
    );
    if let Ok(cd) = HeaderValue::from_str(&format!("attachment; filename=\"{filename}\"")) {
        resp.headers_mut().insert(header::CONTENT_DISPOSITION, cd);
    }
    resp
}

async fn data_pbp(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    let mut args = parse_query_args(raw_query.as_deref());
    args.dataset = "pbp".to_string();

    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(4);
    let state_clone = Arc::clone(&state);

    tokio::spawn(async move {
        let Ok(_permit) = Arc::clone(&state_clone.data_hub_heavy_sem)
            .acquire_owned()
            .await
        else {
            return;
        };

        if tx.send(Ok(Bytes::from_static(b"{\"rows\":["))).await.is_err() {
            return;
        }

        let mut total_count = 0usize;
        let mut first = true;
        let chunk_size = 1000usize;

        if let Some(db) = state_clone.duckdb.as_deref() {
            if let Some((base_sql, _, params)) = build_pbp_duckdb_sql(&args) {
                let mut offset = 0usize;
                loop {
                    let raw = match db
                        .query_page_json(&base_sql, params.clone(), chunk_size, offset)
                        .await
                    {
                        Ok(r) => r,
                        Err(e) => {
                            tracing::warn!(error = %e, "Data hub DuckDB /api/data/pbp page failed");
                            break;
                        }
                    };
                    let count = raw.len();
                    if count == 0 {
                        break;
                    }
                    for batch in raw.chunks(200) {
                        let mut buf: Vec<u8> = Vec::with_capacity(32 * 1024);
                        for item in batch {
                            if first {
                                first = false;
                            } else {
                                buf.push(b',');
                            }
                            let formatted = format_pbp_row(item);
                            let _ = serde_json::to_writer(&mut buf, &formatted);
                            total_count += 1;
                        }
                        if tx.send(Ok(Bytes::from(buf))).await.is_err() {
                            return;
                        }
                    }
                    if count < chunk_size {
                        break;
                    }
                    offset += chunk_size;
                }
            }
        } else if state_clone.supabase.is_configured() {
            let params = build_pbp_pg_params(&args);
            let mut offset = 0usize;

            loop {
                let raw = match state_clone
                    .supabase
                    .query_raw_page("pwhl_pbp", &params, offset, chunk_size, false)
                    .await
                {
                    Ok((r, _)) => r,
                    Err(e) => {
                        tracing::warn!(error = %e, "Data hub /api/data/pbp page failed");
                        break;
                    }
                };
                let count = raw.len();
                if count == 0 {
                    break;
                }
                for batch in raw.chunks(200) {
                    let mut buf: Vec<u8> = Vec::with_capacity(32 * 1024);
                    for item in batch {
                        if first {
                            first = false;
                        } else {
                            buf.push(b',');
                        }
                        let formatted = format_pbp_row(item);
                        let _ = serde_json::to_writer(&mut buf, &formatted);
                        total_count += 1;
                    }
                    if tx.send(Ok(Bytes::from(buf))).await.is_err() {
                        return;
                    }
                }
                if count < chunk_size {
                    break;
                }
                offset += chunk_size;
            }
        }

        let tail = format!("],\"count\":{total_count}}}");
        let _ = tx.send(Ok(Bytes::from(tail))).await;
    });

    let body_stream = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    })
    .fuse();

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        Body::from_stream(body_stream),
    )
        .into_response()
}

// ============================================================================
// Value conversion helpers
// ============================================================================

fn val_str(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

fn val_f64(v: Option<&Value>) -> Option<f64> {
    match v {
        Some(Value::Number(n)) => n.as_f64().filter(|f| f.is_finite()),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()),
        _ => None,
    }
}

fn val_i64(v: Option<&Value>) -> Option<i64> {
    match v {
        Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Some(Value::String(s)) => s
            .trim()
            .parse::<i64>()
            .ok()
            .or_else(|| s.trim().parse::<f64>().ok().map(|f| f as i64)),
        _ => None,
    }
}

fn csv_cell(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(other) => other.to_string(),
    }
}

/// Match Python 3's exact IEEE-754 decimal `round(v, decimals)` (banker's rounding
/// on the exact binary float value, avoiding multiply-by-10^n intermediate rounding drift).
fn round_n(v: f64, decimals: i32) -> f64 {
    if !v.is_finite() {
        return v;
    }
    let prec = decimals.max(0) as usize;
    let rounded = format!("{v:.prec$}").parse::<f64>().unwrap_or(v);
    if rounded == 0.0 {
        0.0
    } else {
        rounded
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_query_args_repeated_and_csv() {
        let args = parse_query_args(Some(
            "dataset=SHIFTS&seasons=2024/2025&seasons=2025/2026&events=Shot,Goal&strength=PP&page=3&page_size=999",
        ));
        assert_eq!(args.dataset, "shifts");
        assert_eq!(args.seasons, vec!["2024/2025", "2025/2026"]);
        assert_eq!(args.events, vec!["Shot", "Goal"]);
        assert_eq!(args.strengths, vec!["PP"]);
        assert_eq!(args.page, 3);
        assert_eq!(args.page_size, 500);
    }

    #[test]
    fn test_strength_pg_filter_other_and_pp() {
        let mut params = Vec::new();
        add_strength_pg_filter(
            &mut params,
            "strength",
            &["PP".to_string(), "Other".to_string()],
        );
        assert_eq!(params.len(), 1);
        assert_eq!(params[0].0, "strength");
        // Excludes 5v5 and SH (3v4, 3v5, 4v5)
        assert_eq!(
            params[0].1,
            r#"not.in.("3v4","3v5","4v5","5v5")"#
        );

        let mut params2 = Vec::new();
        add_strength_pg_filter(&mut params2, "strength", &["SH".to_string()]);
        assert_eq!(params2[0].1, r#"in.("3v4","3v5","4v5")"#);
    }

    #[test]
    fn test_format_pbp_row_video_lead_in() {
        let raw = json!({
            "game_id": 210,
            "event_id": 15,
            "game_date": "2025-11-21",
            "season": "2025/2026",
            "state": "Regular Season",
            "period": "1",
            "timestamp": "4:00",
            "strength": "5v5",
            "score_state": 0,
            "event": "Shot",
            "team": "Montréal Victoire",
            "venue": "Home",
            "team_home": "Montréal Victoire",
            "team_away": "Boston Fleet",
            "p1_name": "Marie-Philip Poulin",
            "goalie_name": "Aerin Frankel",
            "x": 75.126,
            "y": -10.554,
            "xg": 0.1236,
            "video_time": 100.8,
            "video_url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
        });
        let row = format_pbp_row(&raw);
        assert_eq!(row["game_id"], "210");
        assert_eq!(row["team_for"], "Montréal Victoire");
        assert_eq!(row["team_against"], "Boston Fleet");
        assert_eq!(row["x"], 75.13);
        assert_eq!(row["y"], -10.55);
        assert_eq!(row["xG"], 0.124);
        assert_eq!(row["video_time"], 100);
        assert_eq!(
            row["video_url"],
            "https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=93s"
        );
    }

    #[test]
    fn test_sort_rows_empty_always_last() {
        let rows = vec![
            json!({"name": "B", "val": 10}),
            json!({"name": "C", "val": null}),
            json!({"name": "A", "val": 2}),
            json!({"name": "D", "val": ""}),
        ];
        let asc = sort_rows(rows.clone(), "val", "asc");
        assert_eq!(asc[0]["name"], "A");
        assert_eq!(asc[1]["name"], "B");
        assert!(is_empty_sort_val(asc[2].get("val")));
        assert!(is_empty_sort_val(asc[3].get("val")));

        let desc = sort_rows(rows, "val", "desc");
        assert_eq!(desc[0]["name"], "B");
        assert_eq!(desc[1]["name"], "A");
        assert!(is_empty_sort_val(desc[2].get("val")));
        assert!(is_empty_sort_val(desc[3].get("val")));
    }

    #[test]
    fn test_match_position() {
        assert!(match_position("LW", "F"));
        assert!(match_position("LD", "D"));
        assert!(match_position("G", "G"));
        assert!(!match_position("G", "F"));
        assert!(match_position("C", "All"));
    }

    #[test]
    fn test_round_n_matches_python3_dtoa() {
        // Exact IEEE-754 edge cases where (v * 10^n).round_ties_even() drifts from Python round()
        assert_eq!(round_n(1323.0 / 60.0, 1), 22.1);
        assert_eq!(round_n(561.0 / 60.0, 1), 9.3);
        assert_eq!(round_n(639.0 / 60.0, 1), 10.7);
        assert_eq!(round_n(897.0 / 60.0, 1), 14.9);
        assert_eq!(round_n(483.0 / 60.0, 1), 8.1);
        assert_eq!(round_n(-9.0 / 150.0 * 42.5, 1), -2.5);
        assert_eq!(round_n(2.5, 0), 2.0);
        assert_eq!(round_n(3.5, 0), 4.0);
        assert_eq!(round_n(-0.0001, 1), 0.0);
    }

    #[tokio::test]
    async fn test_fused_unfold_stream_safe_after_completion() {
        let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(4);
        tx.send(Ok(Bytes::from_static(b"chunk1"))).await.unwrap();
        drop(tx);

        let mut s = Box::pin(
            stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            })
            .fuse(),
        );

        let first = s.next().await.unwrap().unwrap();
        assert_eq!(first, Bytes::from_static(b"chunk1"));
        // Poll multiple times after completion — must cleanly return None without panicking
        assert!(s.next().await.is_none());
        assert!(s.next().await.is_none());
        assert!(s.next().await.is_none());
    }

    #[test]
    fn test_build_pbp_duckdb_sql_parameterized() {
        let args = parse_query_args(Some(
            "seasons=2025/2026&games=326&strengths=PP,Other&team=Seattle+Torrent&opponents=Boston+Fleet&onice=Poulin&search=326&sort_by=xG&sort_dir=asc",
        ));
        let (base_sql, count_sql, params) = build_pbp_duckdb_sql(&args).expect("valid sql");
        assert!(base_sql.contains("season IN (?)"));
        assert!(base_sql.contains("game_id IN (?)"));
        assert!(base_sql.contains("strength NOT IN (?,?,?,?)"));
        assert!(base_sql.contains("ORDER BY xg ASC NULLS LAST, game_id DESC, event_id ASC"));
        assert!(count_sql.starts_with("SELECT COUNT(*) FROM pwhl_pbp WHERE "));
        // Ensure raw user strings are NOT interpolated into SQL
        assert!(!base_sql.contains("Seattle Torrent"));
        assert!(!base_sql.contains("Poulin"));
        assert!(params.len() >= 10);
    }

    #[tokio::test]
    async fn test_duckdb_local_parquet_data_hub_queries_if_present() {
        let parquet_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("data_parquet");
        if !parquet_dir.join("pwhl_pbp.parquet").is_file() {
            return;
        }
        let db = DuckDbStore::open_for_local_dir(&parquet_dir, "150MB", 2)
            .expect("open local parquet DuckDbStore");

        let args = parse_query_args(Some("seasons=2025/2026&games=326"));
        let (base_sql, count_sql, params) = build_pbp_duckdb_sql(&args).unwrap();
        let total = db.query_count(&count_sql, params.clone()).await.unwrap();
        assert!(total > 0, "expected pbp rows for game 326");
        let page = db.query_page_json(&base_sql, params, 25, 0).await.unwrap();
        assert_eq!(page.len(), 25.min(total));
        let formatted = format_pbp_row(&page[0]);
        assert_eq!(formatted["game_id"], "326");
    }
}
