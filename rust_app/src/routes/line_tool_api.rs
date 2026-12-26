use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::Result;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use smallvec::SmallVec;
use tokio::sync::{Mutex, RwLock};

use crate::clients::supabase::DEFAULT_PAGE_SIZE;
use crate::state::{AppState, CachedImage, LeagueShiftSummary, LineToolPbp, LineToolShift};
use crate::store::intern::{extract_yt_id, norm_name};
use crate::store::teams::TeamDirectory;

const SEASONS_TTL: Duration = Duration::from_secs(600);
const PLAYERS_TTL: Duration = Duration::from_secs(1800);

const DEFAULT_AVATAR_SVG: &str = concat!(
    r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 120 120">"##,
    r##"<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">"##,
    r##"<stop offset="0%" stop-color="#22115C"/><stop offset="100%" stop-color="#120934"/>"##,
    r##"</linearGradient></defs>"##,
    r##"<rect width="120" height="120" fill="url(#g)"/>"##,
    r##"<circle cx="60" cy="46" r="21" fill="#8E7CD6" fill-opacity="0.38"/>"##,
    r##"<path d="M24 114c4-24 19-36 36-36s32 12 36 36" fill="#8E7CD6" fill-opacity="0.32"/>"##,
    r##"</svg>"##,
);

const SHIFTS_SELECT: &str =
    "shift_index,game_id,state,team,player_id,goalie_id,period,duration,strength_state";
const LEAGUE_SHIFTS_SELECT: &str = "game_id,shift_index,state,duration,strength_state";
const PBP_SELECT: &str = "id,game_id,game_date,period,timestamp,event,team,team_home,team_away,\
    p1_name,p2_name,p3_name,goalie_name,xg,box_id,video_time,video_url,shift_index";
const PLAYERS_SELECT: &str = "player_id,first_name,last_name,name,jersey_number,position,team_id";

/// `/api/line-tool/*` and `/api/pwhl/{headshot,team-logo}/*`.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/api/line-tool/meta", get(api_line_tool_meta))
        .route("/api/line-tool/players", get(api_line_tool_players))
        .route("/api/line-tool/data", get(api_line_tool_data))
        .route("/api/line-tool/wowy", get(api_line_tool_wowy))
        .route("/api/line-tool/versus", get(api_line_tool_versus))
        .route("/api/line-tool/lines", get(api_line_tool_lines))
        .route("/api/pwhl/headshot/{filename}", get(pwhl_headshot_proxy))
        .route("/api/pwhl/team-logo/{filename}", get(pwhl_team_logo_proxy))
}

// ============================================================================
// Lightweight module-local TTL caches for small metadata (seasons & players)
// Avoids triggering a full multi-season AnalyticsSnapshot load for Line Tool.
// ============================================================================

#[derive(Debug, Clone)]
struct LtPlayerInfo {
    name: String,
    norm_name: String,
    jersey: String,
    position: String,
}

type LtPlayersMap = HashMap<i32, LtPlayerInfo>;

struct SeasonsCacheCell {
    data: RwLock<Option<(Instant, Vec<String>)>>,
    flight: Mutex<()>,
}

struct PlayersCacheCell {
    data: RwLock<Option<(Instant, Arc<LtPlayersMap>)>>,
    flight: Mutex<()>,
}

fn seasons_cache() -> &'static SeasonsCacheCell {
    static CELL: OnceLock<SeasonsCacheCell> = OnceLock::new();
    CELL.get_or_init(|| SeasonsCacheCell {
        data: RwLock::new(None),
        flight: Mutex::new(()),
    })
}

fn players_cache() -> &'static PlayersCacheCell {
    static CELL: OnceLock<PlayersCacheCell> = OnceLock::new();
    CELL.get_or_init(|| PlayersCacheCell {
        data: RwLock::new(None),
        flight: Mutex::new(()),
    })
}

fn fallback_seasons() -> Vec<String> {
    vec!["2026/2027".to_string(), "2025/2026".to_string()]
}

async fn get_seasons(state: &AppState) -> Vec<String> {
    if state.duckdb.is_none() && !state.supabase.is_configured() {
        return fallback_seasons();
    }

    let cell = seasons_cache();
    {
        let guard = cell.data.read().await;
        if let Some((ts, list)) = guard.as_ref() {
            if ts.elapsed() < SEASONS_TTL {
                return list.clone();
            }
        }
    }

    let _flight = cell.flight.lock().await;
    {
        let guard = cell.data.read().await;
        if let Some((ts, list)) = guard.as_ref() {
            if ts.elapsed() < SEASONS_TTL {
                return list.clone();
            }
        }
    }

    let seasons_res: Result<Vec<String>> = if let Some(db) = state.duckdb.as_ref() {
        db.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT DISTINCT TRIM(season) FROM pwhl_tracked_games \
                 WHERE season IS NOT NULL AND TRIM(season) <> '' ORDER BY 1 DESC",
            )?;
            let mut rows = stmt.query([])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let s: String = row.get(0)?;
                if !s.is_empty() {
                    out.push(s);
                }
            }
            Ok(out)
        })
        .await
    } else {
        #[derive(Deserialize)]
        struct RawSeasonRow {
            season: Option<String>,
        }

        let mut seen = HashSet::new();
        state
            .supabase
            .stream_pages::<RawSeasonRow, _, _, _>(
                "pwhl_tracked_games",
                &[("select", "season")],
                DEFAULT_PAGE_SIZE,
                |page| {
                    for r in page {
                        if let Some(s) = r.season {
                            let trimmed = s.trim();
                            if !trimmed.is_empty() {
                                seen.insert(trimmed.to_string());
                            }
                        }
                    }
                },
            )
            .await
            .map(|_| {
                let mut seasons: Vec<String> = seen.into_iter().collect();
                seasons.sort_by(|a, b| b.cmp(a));
                seasons
            })
    };

    match seasons_res {
        Ok(seasons) if !seasons.is_empty() => {
            let mut guard = cell.data.write().await;
            *guard = Some((Instant::now(), seasons.clone()));
            seasons
        }
        Ok(_) => fallback_seasons(),
        Err(err) => {
            tracing::warn!(error = %err, "Failed to load tracked seasons; using fallback");
            fallback_seasons()
        }
    }
}

async fn get_players_map(state: &AppState) -> Result<Arc<LtPlayersMap>> {
    let cell = players_cache();
    {
        let guard = cell.data.read().await;
        if let Some((ts, map)) = guard.as_ref() {
            if ts.elapsed() < PLAYERS_TTL {
                return Ok(Arc::clone(map));
            }
        }
    }

    let _flight = cell.flight.lock().await;
    {
        let guard = cell.data.read().await;
        if let Some((ts, map)) = guard.as_ref() {
            if ts.elapsed() < PLAYERS_TTL {
                return Ok(Arc::clone(map));
            }
        }
    }

    let _permit = state.cold_load_gate.acquire().await?;

    let pmap: LtPlayersMap = if let Some(db) = state.duckdb.as_ref() {
        db.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT player_id, name, jersey_number, position \
                 FROM pwhl_players ORDER BY player_id ASC",
            )?;
            let mut rows = stmt.query([])?;
            let mut map: LtPlayersMap = HashMap::new();
            while let Some(row) = rows.next()? {
                let Some(pid_i64) = row.get::<_, Option<i64>>(0)? else {
                    continue;
                };
                let Ok(pid) = i32::try_from(pid_i64) else {
                    continue;
                };
                let raw_name = row.get::<_, Option<String>>(1)?.unwrap_or_default();
                let trimmed_name = raw_name.trim();
                let name = if trimmed_name.is_empty() {
                    format!("#{pid}")
                } else {
                    trimmed_name.to_string()
                };
                let nn = norm_name(&raw_name);
                let jersey = row
                    .get::<_, Option<i64>>(2)?
                    .map(|n| n.to_string())
                    .unwrap_or_default();
                let position = row
                    .get::<_, Option<String>>(3)?
                    .unwrap_or_default()
                    .trim()
                    .to_ascii_uppercase();
                map.insert(
                    pid,
                    LtPlayerInfo {
                        name,
                        norm_name: nn,
                        jersey,
                        position,
                    },
                );
            }
            Ok(map)
        })
        .await?
    } else {
        #[derive(Deserialize)]
        struct RawPlayerRow {
            player_id: Option<Value>,
            name: Option<String>,
            jersey_number: Option<Value>,
            position: Option<String>,
        }

        let mut map: LtPlayersMap = HashMap::new();
        state
            .supabase
            .stream_pages::<RawPlayerRow, _, _, _>(
                "pwhl_players",
                &[("select", PLAYERS_SELECT), ("order", "player_id.asc")],
                DEFAULT_PAGE_SIZE,
                |page| {
                    for r in page {
                        let Some(pid) = json_val_to_i32(r.player_id) else {
                            continue;
                        };
                        let raw_name = r.name.unwrap_or_default();
                        let trimmed_name = raw_name.trim();
                        let name = if trimmed_name.is_empty() {
                            format!("#{pid}")
                        } else {
                            trimmed_name.to_string()
                        };
                        let nn = norm_name(&raw_name);
                        let jersey = json_val_to_string(r.jersey_number);
                        let position = r
                            .position
                            .unwrap_or_default()
                            .trim()
                            .to_ascii_uppercase();
                        map.insert(
                            pid,
                            LtPlayerInfo {
                                name,
                                norm_name: nn,
                                jersey,
                                position,
                            },
                        );
                    }
                },
            )
            .await?;
        map
    };

    let arc = Arc::new(pmap);
    {
        let mut guard = cell.data.write().await;
        *guard = Some((Instant::now(), Arc::clone(&arc)));
    }
    Ok(arc)
}

// ============================================================================
// Bounded Supabase Loaders (shifts, pbp, league baseline) using AppState caches
// ============================================================================

#[derive(Deserialize)]
struct RawShiftRow {
    game_id: Option<i32>,
    shift_index: Option<i32>,
    state: Option<String>,
    player_id: Option<String>,
    goalie_id: Option<Value>,
    period: Option<Value>,
    duration: Option<f64>,
    strength_state: Option<String>,
}

async fn fetch_team_shifts_uncached(
    state: &AppState,
    tc: &str,
    season: &str,
) -> Result<Vec<LineToolShift>> {
    if let Some(db) = state.duckdb.as_ref() {
        let tc_owned = tc.to_string();
        let season_owned = season.to_string();
        return db
            .with_conn(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT game_id, shift_index, state, player_id, goalie_id, period, duration, strength_state \
                     FROM pwhl_shifts \
                     WHERE team = ? AND season = ? \
                     ORDER BY game_id ASC, shift_index ASC",
                )?;
                let mut rows = stmt.query([tc_owned.as_str(), season_owned.as_str()])?;
                let mut parsed = Vec::new();
                while let Some(row) = rows.next()? {
                    let (Some(gid_i64), Some(si_i64)) = (
                        row.get::<_, Option<i64>>(0)?,
                        row.get::<_, Option<i64>>(1)?,
                    ) else {
                        continue;
                    };
                    let row_state = row
                        .get::<_, Option<String>>(2)?
                        .unwrap_or_default()
                        .trim()
                        .to_ascii_lowercase();
                    let mut skater_pids: SmallVec<[i32; 6]> = SmallVec::new();
                    if let Some(raw_pids) = row.get::<_, Option<String>>(3)? {
                        for tok in raw_pids.split_whitespace() {
                            if let Ok(pid) = tok.parse::<i32>() {
                                if !skater_pids.contains(&pid) {
                                    skater_pids.push(pid);
                                }
                            }
                        }
                    }
                    let goalie_pid = row
                        .get::<_, Option<i64>>(4)?
                        .and_then(|v| i32::try_from(v).ok());
                    let period = row.get::<_, Option<i64>>(5)?.unwrap_or(0) as i16;
                    let duration = row.get::<_, Option<f64>>(6)?.unwrap_or(0.0).max(0.0);
                    let strength_state = row
                        .get::<_, Option<String>>(7)?
                        .unwrap_or_default()
                        .trim()
                        .to_string();

                    parsed.push(LineToolShift {
                        game_id: gid_i64 as i32,
                        shift_index: si_i64 as i32,
                        period,
                        season: season_owned.clone(),
                        state: row_state,
                        team: tc_owned.clone(),
                        strength_state,
                        duration,
                        skater_pids,
                        goalie_pid,
                    });
                }
                Ok(parsed)
            })
            .await;
    }

    let team_eq = format!("eq.{tc}");
    let season_eq = format!("eq.{season}");
    let params = [
        ("select", SHIFTS_SELECT),
        ("team", team_eq.as_str()),
        ("season", season_eq.as_str()),
        ("order", "game_id.asc,shift_index.asc"),
    ];

    let mut parsed = Vec::new();
    state
        .supabase
        .stream_pages::<RawShiftRow, _, _, _>("pwhl_shifts", &params, DEFAULT_PAGE_SIZE, |page| {
            for r in page {
                let (Some(game_id), Some(shift_index)) = (r.game_id, r.shift_index) else {
                    continue;
                };
                let mut skater_pids: SmallVec<[i32; 6]> = SmallVec::new();
                if let Some(raw_pids) = r.player_id.as_deref() {
                    for tok in raw_pids.split_whitespace() {
                        if let Ok(pid) = tok.parse::<i32>() {
                            if !skater_pids.contains(&pid) {
                                skater_pids.push(pid);
                            }
                        }
                    }
                }
                let goalie_pid = json_val_to_i32(r.goalie_id);
                let period = json_val_to_i32(r.period).unwrap_or(0) as i16;
                let duration = r.duration.unwrap_or(0.0).max(0.0);
                let row_state = r.state.unwrap_or_default().trim().to_ascii_lowercase();
                let strength_state = r.strength_state.unwrap_or_default().trim().to_string();

                parsed.push(LineToolShift {
                    game_id,
                    shift_index,
                    period,
                    season: season.to_string(),
                    state: row_state,
                    team: tc.to_string(),
                    strength_state,
                    duration,
                    skater_pids,
                    goalie_pid,
                });
            }
        })
        .await?;
    Ok(parsed)
}

async fn get_team_shifts(
    state: &AppState,
    team_code: &str,
    season: &str,
    use_cache: bool,
) -> Result<Arc<Vec<LineToolShift>>> {
    let tc = team_code.trim().to_ascii_uppercase();
    let key = (tc.clone(), season.to_string());

    if let Some(hit) = state.lt_shifts_cache.get(&key).await {
        return Ok(hit);
    }

    if !use_cache {
        let rows = fetch_team_shifts_uncached(state, &tc, season).await?;
        return Ok(Arc::new(rows));
    }

    let result = state
        .lt_shifts_cache
        .try_get_with(key, async {
            let _permit = state.cold_load_gate.acquire().await?;
            let rows = fetch_team_shifts_uncached(state, &tc, season).await?;
            Ok::<Arc<Vec<LineToolShift>>, anyhow::Error>(Arc::new(rows))
        })
        .await;

    result.map_err(|e| anyhow::anyhow!("{e}"))
}

#[derive(Deserialize)]
struct RawLtPbpRow {
    game_id: Option<i32>,
    shift_index: Option<i32>,
    game_date: Option<String>,
    period: Option<Value>,
    timestamp: Option<String>,
    event: Option<String>,
    team: Option<String>,
    team_home: Option<String>,
    team_away: Option<String>,
    p1_name: Option<String>,
    p2_name: Option<String>,
    p3_name: Option<String>,
    goalie_name: Option<String>,
    xg: Option<f64>,
    box_id: Option<String>,
    video_time: Option<f64>,
    video_url: Option<String>,
}

async fn get_season_pbp(state: &AppState, season: &str) -> Result<Arc<Vec<LineToolPbp>>> {
    let key = season.to_string();
    let result = state
        .lt_pbp_cache
        .try_get_with(key, async {
            let _permit = state.cold_load_gate.acquire().await?;

            if let Some(db) = state.duckdb.as_ref() {
                let season_owned = season.to_string();
                let teams = Arc::clone(&state.teams);
                let parsed = db
                    .with_conn(move |conn| {
                        let mut stmt = conn.prepare(
                            "SELECT game_id, shift_index, game_date, period, timestamp, event, \
                                    team, team_home, team_away, p1_name, p2_name, p3_name, \
                                    goalie_name, xg, box_id, video_time, video_url \
                             FROM pwhl_pbp \
                             WHERE season = ? AND event IN ('Shot', 'Goal', 'Block') \
                               AND shift_index IS NOT NULL \
                             ORDER BY game_id ASC, id ASC",
                        )?;
                        let mut rows = stmt.query([season_owned.as_str()])?;
                        let mut out = Vec::new();
                        while let Some(row) = rows.next()? {
                            let period = row
                                .get::<_, Option<String>>(3)?
                                .unwrap_or_default()
                                .trim()
                                .to_ascii_uppercase();
                            if period == "SO" {
                                continue;
                            }
                            let (Some(gid_i64), Some(si_i64)) = (
                                row.get::<_, Option<i64>>(0)?,
                                row.get::<_, Option<i64>>(1)?,
                            ) else {
                                continue;
                            };
                            let game_date = row.get::<_, Option<String>>(2)?.unwrap_or_default();
                            let timestamp = row.get::<_, Option<String>>(4)?.unwrap_or_default();
                            let event = row
                                .get::<_, Option<String>>(5)?
                                .unwrap_or_default()
                                .trim()
                                .to_string();
                            let raw_team = row.get::<_, Option<String>>(6)?.unwrap_or_default();
                            let raw_home = row.get::<_, Option<String>>(7)?.unwrap_or_default();
                            let raw_away = row.get::<_, Option<String>>(8)?.unwrap_or_default();

                            let team_code = resolve_team_code(&teams, &raw_team);
                            let hc = resolve_team_code(&teams, &raw_home);
                            let ac = resolve_team_code(&teams, &raw_away);
                            let opponent_code = if !team_code.is_empty() && team_code == hc {
                                ac
                            } else if !team_code.is_empty() && team_code == ac {
                                hc
                            } else {
                                String::new()
                            };

                            let p1_name = row
                                .get::<_, Option<String>>(9)?
                                .unwrap_or_default()
                                .trim()
                                .to_string();
                            let p1_norm = norm_name(&p1_name);
                            let p2_norm =
                                norm_name(&row.get::<_, Option<String>>(10)?.unwrap_or_default());
                            let p3_norm =
                                norm_name(&row.get::<_, Option<String>>(11)?.unwrap_or_default());
                            let goalie_norm =
                                norm_name(&row.get::<_, Option<String>>(12)?.unwrap_or_default());
                            let xg = row.get::<_, Option<f64>>(13)?.unwrap_or(0.0);
                            let box_id = row
                                .get::<_, Option<String>>(14)?
                                .unwrap_or_default()
                                .trim()
                                .to_string();
                            let video_time = row.get::<_, Option<f64>>(15)?;
                            let video_url = row.get::<_, Option<String>>(16)?.unwrap_or_default();
                            let video_id = extract_yt_id(&video_url);

                            out.push(LineToolPbp {
                                game_id: gid_i64 as i32,
                                shift_index: si_i64 as i32,
                                game_date,
                                period,
                                timestamp,
                                event,
                                team_code,
                                opponent_code,
                                box_id,
                                xg,
                                p1_name,
                                p1_norm,
                                p2_norm,
                                p3_norm,
                                goalie_norm,
                                video_id,
                                video_time,
                            });
                        }
                        Ok(out)
                    })
                    .await?;
                return Ok::<Arc<Vec<LineToolPbp>>, anyhow::Error>(Arc::new(parsed));
            }

            let season_eq = format!("eq.{season}");
            let params = [
                ("select", PBP_SELECT),
                ("season", season_eq.as_str()),
                ("event", "in.(Shot,Goal,Block)"),
                ("shift_index", "not.is.null"),
                ("order", "game_id.asc,id.asc"),
            ];

            let mut parsed = Vec::new();
            state
                .supabase
                .stream_pages::<RawLtPbpRow, _, _, _>(
                    "pwhl_pbp",
                    &params,
                    DEFAULT_PAGE_SIZE,
                    |page| {
                        for r in page {
                            let period = json_val_to_string(r.period).to_ascii_uppercase();
                            if period == "SO" {
                                continue;
                            }
                            let (Some(game_id), Some(shift_index)) = (r.game_id, r.shift_index)
                            else {
                                continue;
                            };
                            let event = r.event.unwrap_or_default().trim().to_string();
                            let team_code = resolve_team_code(
                                &state.teams,
                                r.team.as_deref().unwrap_or(""),
                            );
                            let hc = resolve_team_code(
                                &state.teams,
                                r.team_home.as_deref().unwrap_or(""),
                            );
                            let ac = resolve_team_code(
                                &state.teams,
                                r.team_away.as_deref().unwrap_or(""),
                            );
                            let opponent_code = if !team_code.is_empty() && team_code == hc {
                                ac
                            } else if !team_code.is_empty() && team_code == ac {
                                hc
                            } else {
                                String::new()
                            };

                            let p1_name = r.p1_name.unwrap_or_default().trim().to_string();
                            let p1_norm = norm_name(&p1_name);
                            let p2_norm = norm_name(r.p2_name.as_deref().unwrap_or(""));
                            let p3_norm = norm_name(r.p3_name.as_deref().unwrap_or(""));
                            let goalie_norm = norm_name(r.goalie_name.as_deref().unwrap_or(""));
                            let video_id = extract_yt_id(r.video_url.as_deref().unwrap_or(""));

                            parsed.push(LineToolPbp {
                                game_id,
                                shift_index,
                                game_date: r.game_date.unwrap_or_default(),
                                period,
                                timestamp: r.timestamp.unwrap_or_default(),
                                event,
                                team_code,
                                opponent_code,
                                box_id: r.box_id.unwrap_or_default().trim().to_string(),
                                xg: r.xg.unwrap_or(0.0),
                                p1_name,
                                p1_norm,
                                p2_norm,
                                p3_norm,
                                goalie_norm,
                                video_id,
                                video_time: r.video_time,
                            });
                        }
                    },
                )
                .await?;
            Ok::<Arc<Vec<LineToolPbp>>, anyhow::Error>(Arc::new(parsed))
        })
        .await;

    result.map_err(|e| anyhow::anyhow!("{e}"))
}

#[derive(Deserialize)]
struct RawLeagueShiftRow {
    game_id: Option<i32>,
    shift_index: Option<i32>,
    state: Option<String>,
    duration: Option<f64>,
    strength_state: Option<String>,
}

async fn get_league_shift_index(
    state: &AppState,
    season: &str,
    ss: &str,
    strength: &str,
) -> Result<Arc<LeagueShiftSummary>> {
    let ss_norm = {
        let s = ss.trim().to_ascii_lowercase();
        if s.is_empty() {
            "all".to_string()
        } else {
            s
        }
    };
    let st_norm = {
        let s = strength.trim();
        if s.is_empty() {
            "all".to_string()
        } else {
            s.to_string()
        }
    };
    let key = (season.to_string(), ss_norm.clone(), st_norm.clone());

    let result = state
        .lt_league_cache
        .try_get_with(key, async {
            let _permit = state.cold_load_gate.acquire().await?;

            if let Some(db) = state.duckdb.as_ref() {
                let season_owned = season.to_string();
                let ss_owned = ss_norm.clone();
                let st_owned = st_norm.clone();
                let summary = db
                    .with_conn(move |conn| {
                        let mut stmt = conn.prepare(
                            "SELECT game_id, shift_index, state, duration, strength_state \
                             FROM pwhl_shifts WHERE season = ?",
                        )?;
                        let mut rows = stmt.query([season_owned.as_str()])?;
                        let mut packed_keys = HashSet::new();
                        let mut total_duration = 0.0_f64;
                        while let Some(row) = rows.next()? {
                            let (Some(gid_i64), Some(si_i64)) = (
                                row.get::<_, Option<i64>>(0)?,
                                row.get::<_, Option<i64>>(1)?,
                            ) else {
                                continue;
                            };
                            let row_state = row
                                .get::<_, Option<String>>(2)?
                                .unwrap_or_default()
                                .trim()
                                .to_ascii_lowercase();
                            if !match_season_state(&row_state, &ss_owned) {
                                continue;
                            }
                            let row_strength = row.get::<_, Option<String>>(4)?.unwrap_or_default();
                            if !match_strength(row_strength.trim(), &st_owned) {
                                continue;
                            }
                            packed_keys.insert(pack_shift_key(gid_i64 as i32, si_i64 as i32));
                            total_duration += row.get::<_, Option<f64>>(3)?.unwrap_or(0.0).max(0.0);
                        }
                        Ok(LeagueShiftSummary {
                            packed_keys,
                            total_duration,
                        })
                    })
                    .await?;
                return Ok::<Arc<LeagueShiftSummary>, anyhow::Error>(Arc::new(summary));
            }

            let season_eq = format!("eq.{season}");
            let params = [
                ("select", LEAGUE_SHIFTS_SELECT),
                ("season", season_eq.as_str()),
            ];

            let mut packed_keys = HashSet::new();
            let mut total_duration = 0.0_f64;

            state
                .supabase
                .stream_pages::<RawLeagueShiftRow, _, _, _>(
                    "pwhl_shifts",
                    &params,
                    DEFAULT_PAGE_SIZE,
                    |page| {
                        for r in page {
                            let (Some(game_id), Some(shift_index)) = (r.game_id, r.shift_index)
                            else {
                                continue;
                            };
                            let row_state =
                                r.state.unwrap_or_default().trim().to_ascii_lowercase();
                            if !match_season_state(&row_state, &ss_norm) {
                                continue;
                            }
                            let row_strength = r.strength_state.unwrap_or_default();
                            if !match_strength(row_strength.trim(), &st_norm) {
                                continue;
                            }
                            packed_keys.insert(pack_shift_key(game_id, shift_index));
                            total_duration += r.duration.unwrap_or(0.0).max(0.0);
                        }
                    },
                )
                .await?;

            Ok::<Arc<LeagueShiftSummary>, anyhow::Error>(Arc::new(LeagueShiftSummary {
                packed_keys,
                total_duration,
            }))
        })
        .await;

    result.map_err(|e| anyhow::anyhow!("{e}"))
}

// ============================================================================
// Pure Helpers (stats, filtering, parsing, rounding, zone details)
// ============================================================================

#[inline]
fn pack_shift_key(game_id: i32, shift_index: i32) -> u64 {
    ((game_id as u32 as u64) << 32) | (shift_index as u32 as u64)
}

#[inline]
fn clean_zero(v: f64) -> f64 {
    if v == 0.0 { 0.0 } else { v }
}

/// Exact Python 3 `round(x, decimals)` parity (IEEE 754 binary-to-decimal
/// round-half-to-even without double-rounding from `x * 10^n`).
/// Stack-buffered (zero heap allocation).
#[inline]
fn py_round(x: f64, decimals: usize) -> f64 {
    use std::io::{Cursor, Write};
    if !x.is_finite() {
        return x;
    }
    let mut buf = [0u8; 64];
    let mut cur = Cursor::new(&mut buf[..]);
    if write!(cur, "{x:.decimals$}").is_ok() {
        let len = cur.position() as usize;
        if let Ok(s) = std::str::from_utf8(&buf[..len]) {
            if let Ok(v) = s.parse::<f64>() {
                return clean_zero(v);
            }
        }
    }
    let scale = 10_f64.powi(decimals as i32);
    clean_zero((x * scale).round_ties_even() / scale)
}

#[inline]
fn r1(x: f64) -> f64 {
    py_round(x, 1)
}

#[inline]
fn r2(x: f64) -> f64 {
    py_round(x, 2)
}

#[inline]
fn r4(x: f64) -> f64 {
    py_round(x, 4)
}

fn json_val_to_string(v: Option<Value>) -> String {
    match v {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

fn json_val_to_i32(v: Option<Value>) -> Option<i32> {
    match v {
        Some(Value::Number(n)) => n.as_i64().and_then(|x| i32::try_from(x).ok()),
        Some(Value::String(s)) => s.trim().parse::<i32>().ok(),
        _ => None,
    }
}

/// Strictly resolves a team code or name via `TeamDirectory`, returning `""` on unknown values
/// (matching `line_tool_api.py::resolve_team_code`).
fn resolve_team_code(teams: &TeamDirectory, raw: &str) -> String {
    let s = raw.trim();
    if s.is_empty() {
        return String::new();
    }
    if let Some(t) = teams.get_by_code(s) {
        return t.team_code.to_uppercase();
    }
    if let Some(t) = teams.get_by_name(s) {
        return t.team_code.to_uppercase();
    }
    String::new()
}

fn match_season_state(row_state: &str, ss_param: &str) -> bool {
    let ss = ss_param.trim().to_ascii_lowercase();
    if ss.is_empty() || ss == "all" {
        return true;
    }
    if ss == "regular" || ss == "regular season" {
        return row_state.contains("regular");
    }
    if ss == "playoffs" {
        return row_state.contains("playoff");
    }
    true
}

fn match_strength(row_strength: &str, strength_param: &str) -> bool {
    let raw = if strength_param.is_empty() {
        "5v5"
    } else {
        strength_param
    };
    let st = raw.trim();
    if st.is_empty() || st.eq_ignore_ascii_case("all") {
        return true;
    }
    match st {
        "5v5" => row_strength == "5v5",
        "PP" => matches!(row_strength, "5v4" | "5v3" | "4v3"),
        "SH" => matches!(row_strength, "4v5" | "3v5" | "3v4"),
        "Other" => !matches!(
            row_strength,
            "5v5" | "5v4" | "5v3" | "4v3" | "4v5" | "3v5" | "3v4"
        ),
        other => row_strength == other,
    }
}

fn parse_pid_list(raw: Option<&str>, max_len: usize) -> Vec<i32> {
    let mut out = Vec::new();
    let Some(s) = raw else {
        return out;
    };
    for part in s.split(',') {
        let p = part.trim();
        if !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()) {
            if let Ok(pid) = p.parse::<i32>() {
                if !out.contains(&pid) {
                    out.push(pid);
                    if out.len() >= max_len {
                        break;
                    }
                }
            }
        }
    }
    out
}

#[inline]
fn is_fwd_pos(pos: &str) -> bool {
    matches!(pos, "C" | "F" | "LW" | "RW" | "L" | "R")
}

#[inline]
fn is_def_pos(pos: &str) -> bool {
    matches!(pos, "D" | "LD" | "RD")
}

fn pos_rank(pos: &str) -> u8 {
    let up = pos.to_ascii_uppercase();
    if is_fwd_pos(&up) {
        0
    } else if is_def_pos(&up) {
        1
    } else if up == "G" {
        2
    } else {
        3
    }
}

#[inline]
fn shift_has_pid(s: &LineToolShift, pid: i32) -> bool {
    s.skater_pids.contains(&pid) || s.goalie_pid == Some(pid)
}

#[inline]
fn shift_has_all_pids(s: &LineToolShift, pids: &[i32]) -> bool {
    pids.iter().all(|&pid| shift_has_pid(s, pid))
}

#[inline]
fn pbp_is_goal(ev: &LineToolPbp) -> bool {
    ev.event == "Goal"
}

#[inline]
fn pbp_is_shot(ev: &LineToolPbp) -> bool {
    ev.event == "Shot" || ev.event == "Goal"
}

#[inline]
fn pbp_is_fenwick(ev: &LineToolPbp) -> bool {
    // Matches line_tool_api.py where pwhl_pbp is filtered to Shot/Goal/Block.
    ev.event == "Shot" || ev.event == "Goal"
}

fn dz_box_id(oz_bid: &str) -> String {
    let mut s = String::with_capacity(oz_bid.len());
    s.push('D');
    s.push_str(&oz_bid[1..]);
    s
}

#[derive(Debug, Default, Clone)]
struct OnIceAcc {
    cf: u32,
    ca: u32,
    ff: u32,
    fa: u32,
    sf: u32,
    sa: u32,
    gf: u32,
    ga: u32,
    xgf: f64,
    xga: f64,
}

impl OnIceAcc {
    #[inline]
    fn add_for(&mut self, ev: &LineToolPbp) {
        self.cf += 1;
        if pbp_is_fenwick(ev) {
            self.ff += 1;
        }
        if pbp_is_shot(ev) {
            self.sf += 1;
        }
        if pbp_is_goal(ev) {
            self.gf += 1;
        }
        self.xgf += ev.xg;
    }

    #[inline]
    fn add_against(&mut self, ev: &LineToolPbp) {
        self.ca += 1;
        if pbp_is_fenwick(ev) {
            self.fa += 1;
        }
        if pbp_is_shot(ev) {
            self.sa += 1;
        }
        if pbp_is_goal(ev) {
            self.ga += 1;
        }
        self.xga += ev.xg;
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct BaseStats {
    gp: usize,
    toi: f64,
    cf: u32,
    ca: u32,
    cf_pct: f64,
    ff: u32,
    fa: u32,
    ff_pct: f64,
    sf: u32,
    sa: u32,
    sf_pct: f64,
    gf: u32,
    ga: u32,
    gf_pct: f64,
    xgf: f64,
    xga: f64,
    xgf_pct: f64,
    sh_pct: f64,
    sv_pct: f64,
    pdo: f64,
}

fn finalize_stats(gp: usize, toi_sec: f64, oi: &OnIceAcc) -> BaseStats {
    let toi_min = toi_sec / 60.0;
    let xgf = r2(oi.xgf);
    let xga = r2(oi.xga);

    let sh_pct = if oi.sf > 0 {
        r1(100.0 * oi.gf as f64 / oi.sf as f64)
    } else {
        0.0
    };
    let mut sv_pct = if oi.sa > 0 {
        r1(100.0 * (1.0 - oi.ga as f64 / oi.sa as f64))
    } else if oi.sa == 0 && oi.ga == 0 {
        100.0
    } else {
        0.0
    };
    if oi.sf == 0 && oi.sa == 0 {
        sv_pct = 0.0;
    }
    let pdo = if oi.sf > 0 || oi.sa > 0 {
        r1(sh_pct + sv_pct)
    } else {
        0.0
    };

    let cf_tot = oi.cf + oi.ca;
    let ff_tot = oi.ff + oi.fa;
    let sf_tot = oi.sf + oi.sa;
    let gf_tot = oi.gf + oi.ga;
    let xg_tot = xgf + xga;

    BaseStats {
        gp,
        toi: r1(toi_min),
        cf: oi.cf,
        ca: oi.ca,
        cf_pct: if cf_tot > 0 {
            r1(100.0 * oi.cf as f64 / cf_tot as f64)
        } else {
            0.0
        },
        ff: oi.ff,
        fa: oi.fa,
        ff_pct: if ff_tot > 0 {
            r1(100.0 * oi.ff as f64 / ff_tot as f64)
        } else {
            0.0
        },
        sf: oi.sf,
        sa: oi.sa,
        sf_pct: if sf_tot > 0 {
            r1(100.0 * oi.sf as f64 / sf_tot as f64)
        } else {
            0.0
        },
        gf: oi.gf,
        ga: oi.ga,
        gf_pct: if gf_tot > 0 {
            r1(100.0 * oi.gf as f64 / gf_tot as f64)
        } else {
            0.0
        },
        xgf,
        xga,
        xgf_pct: if xg_tot > 0.0 {
            r1(100.0 * xgf / xg_tot.max(0.001))
        } else {
            0.0
        },
        sh_pct,
        sv_pct,
        pdo,
    }
}

#[derive(Debug, Default, Clone, Serialize)]
struct ZoneDetail {
    count: u32,
    fenwick: u32,
    shots: u32,
    goals: u32,
    xg: f64,
}

fn zone_detail_add(bucket: &mut HashMap<String, ZoneDetail>, zone_id: &str, ev: &LineToolPbp) {
    let d = if let Some(existing) = bucket.get_mut(zone_id) {
        existing
    } else {
        bucket.entry(zone_id.to_string()).or_default()
    };
    d.count += 1;
    if pbp_is_fenwick(ev) {
        d.fenwick += 1;
    }
    if pbp_is_shot(ev) {
        d.shots += 1;
    }
    if pbp_is_goal(ev) {
        d.goals += 1;
    }
    d.xg += ev.xg;
}

fn round_zone_detail(mut bucket: HashMap<String, ZoneDetail>) -> HashMap<String, ZoneDetail> {
    for v in bucket.values_mut() {
        v.xg = r2(v.xg);
    }
    bucket
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct VideoClip {
    game_id: i32,
    game_date: String,
    period: String,
    timestamp: String,
    event: String,
    shooter: String,
    team: String,
    opponent: String,
    direction: &'static str,
    box_id: String,
    #[serde(rename = "xG")]
    xg: f64,
    video_id: String,
    video_time: i64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DataResponse {
    #[serde(flatten)]
    stats: BaseStats,
    oz_zones: HashMap<String, u32>,
    dz_zones: HashMap<String, u32>,
    oz_detail: HashMap<String, ZoneDetail>,
    dz_detail: HashMap<String, ZoneDetail>,
    team_toi: f64,
    team_oz_detail: HashMap<String, ZoneDetail>,
    team_dz_detail: HashMap<String, ZoneDetail>,
    league_toi: f64,
    league_zone_detail: HashMap<String, ZoneDetail>,
    video_clips: Vec<VideoClip>,
}

fn empty_data_response() -> DataResponse {
    DataResponse {
        stats: finalize_stats(0, 0.0, &OnIceAcc::default()),
        oz_zones: HashMap::new(),
        dz_zones: HashMap::new(),
        oz_detail: HashMap::new(),
        dz_detail: HashMap::new(),
        team_toi: 0.0,
        team_oz_detail: HashMap::new(),
        team_dz_detail: HashMap::new(),
        league_toi: 0.0,
        league_zone_detail: HashMap::new(),
        video_clips: Vec::new(),
    }
}

fn filter_shifts<'a>(
    rows: &'a [LineToolShift],
    ss: &str,
    strength: &str,
) -> Vec<&'a LineToolShift> {
    rows.iter()
        .filter(|s| match_season_state(&s.state, ss) && match_strength(&s.strength_state, strength))
        .collect()
}

fn apply_versus_filter<'a>(
    shifts: Vec<&'a LineToolShift>,
    opp_shifts: &[LineToolShift],
    ss: &str,
    vs_pids: &[i32],
) -> Vec<&'a LineToolShift> {
    if !vs_pids.is_empty() {
        let opp_valid_keys: HashSet<u64> = opp_shifts
            .iter()
            .filter(|s| match_season_state(&s.state, ss) && shift_has_all_pids(s, vs_pids))
            .map(|s| pack_shift_key(s.game_id, s.shift_index))
            .collect();
        shifts
            .into_iter()
            .filter(|s| opp_valid_keys.contains(&pack_shift_key(s.game_id, s.shift_index)))
            .collect()
    } else {
        let opp_gids: HashSet<i32> = opp_shifts
            .iter()
            .filter(|s| match_season_state(&s.state, ss))
            .map(|s| s.game_id)
            .collect();
        shifts
            .into_iter()
            .filter(|s| opp_gids.contains(&s.game_id))
            .collect()
    }
}

fn compute_data_response(
    team: &str,
    shift_rows: &[&LineToolShift],
    common_shifts: &[&LineToolShift],
    all_pbp: &[LineToolPbp],
    league: &LeagueShiftSummary,
) -> DataResponse {
    if common_shifts.is_empty() {
        return empty_data_response();
    }

    let mut game_ids = HashSet::new();
    let mut shift_keys = HashSet::with_capacity(common_shifts.len());
    let mut total_dur = 0.0_f64;
    for s in common_shifts {
        game_ids.insert(s.game_id);
        shift_keys.insert(pack_shift_key(s.game_id, s.shift_index));
        total_dur += s.duration;
    }

    let mut team_shift_keys = HashSet::new();
    let mut team_dur = 0.0_f64;
    for s in shift_rows {
        if game_ids.contains(&s.game_id) {
            team_shift_keys.insert(pack_shift_key(s.game_id, s.shift_index));
            team_dur += s.duration;
        }
    }

    let mut oi = OnIceAcc::default();
    let mut oz_counts: HashMap<String, u32> = HashMap::new();
    let mut dz_counts: HashMap<String, u32> = HashMap::new();
    let mut oz_detail: HashMap<String, ZoneDetail> = HashMap::new();
    let mut dz_detail: HashMap<String, ZoneDetail> = HashMap::new();
    let mut team_oz_detail: HashMap<String, ZoneDetail> = HashMap::new();
    let mut team_dz_detail: HashMap<String, ZoneDetail> = HashMap::new();
    let mut league_zone_detail: HashMap<String, ZoneDetail> = HashMap::new();
    let mut video_clips: Vec<VideoClip> = Vec::new();

    for ev in all_pbp {
        let key = pack_shift_key(ev.game_id, ev.shift_index);
        let bid = ev.box_id.as_str();
        let bid_is_oz = bid.starts_with('O');

        if bid_is_oz && league.packed_keys.contains(&key) {
            zone_detail_add(&mut league_zone_detail, bid, ev);
        }

        if bid_is_oz && team_shift_keys.contains(&key) {
            if ev.team_code == team {
                zone_detail_add(&mut team_oz_detail, bid, ev);
            } else if ev.opponent_code == team {
                let dz_bid = dz_box_id(bid);
                zone_detail_add(&mut team_dz_detail, &dz_bid, ev);
            }
        }

        if !shift_keys.contains(&key) {
            continue;
        }

        let direction = if ev.team_code == team {
            oi.add_for(ev);
            if bid_is_oz {
                *oz_counts.entry(bid.to_string()).or_insert(0) += 1;
                zone_detail_add(&mut oz_detail, bid, ev);
            }
            "for"
        } else if ev.opponent_code == team {
            oi.add_against(ev);
            if bid_is_oz {
                let dz_bid = dz_box_id(bid);
                *dz_counts.entry(dz_bid.clone()).or_insert(0) += 1;
                zone_detail_add(&mut dz_detail, &dz_bid, ev);
            }
            "against"
        } else {
            continue;
        };

        if !ev.video_id.is_empty() {
            if let Some(vt) = ev.video_time {
                let clip_box_id = if direction == "for" {
                    bid.to_string()
                } else if bid_is_oz {
                    dz_box_id(bid)
                } else {
                    String::new()
                };
                video_clips.push(VideoClip {
                    game_id: ev.game_id,
                    game_date: ev.game_date.clone(),
                    period: ev.period.clone(),
                    timestamp: ev.timestamp.clone(),
                    event: ev.event.clone(),
                    shooter: ev.p1_name.clone(),
                    team: ev.team_code.clone(),
                    opponent: ev.opponent_code.clone(),
                    direction,
                    box_id: clip_box_id,
                    xg: r4(ev.xg),
                    video_id: ev.video_id.clone(),
                    video_time: (vt.round_ties_even() as i64).max(0),
                });
            }
        }
    }

    DataResponse {
        stats: finalize_stats(game_ids.len(), total_dur, &oi),
        oz_zones: oz_counts,
        dz_zones: dz_counts,
        oz_detail: round_zone_detail(oz_detail),
        dz_detail: round_zone_detail(dz_detail),
        team_toi: r1(team_dur / 60.0),
        team_oz_detail: round_zone_detail(team_oz_detail),
        team_dz_detail: round_zone_detail(team_dz_detail),
        league_toi: r1(league.total_duration / 60.0),
        league_zone_detail: round_zone_detail(league_zone_detail),
        video_clips,
    }
}

#[derive(Debug, Default, Clone)]
struct IndivAcc {
    goals: u32,
    a1: u32,
    a2: u32,
    shots: u32,
    ixg: f64,
    fa: u32,
    sa: u32,
    ga: u32,
    xga: f64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct IndivStatsOut {
    goals: u32,
    a1: u32,
    a2: u32,
    points: u32,
    shots: u32,
    ixg: f64,
    gax: f64,
    sh_pct: f64,
    fa: u32,
    sa: u32,
    ga: u32,
    xga: f64,
    gsax: f64,
    sv_pct: f64,
    xsv_pct: f64,
    dsv_pct: f64,
}

#[derive(Debug, Serialize)]
struct WowyComboRow {
    #[serde(flatten)]
    stats: BaseStats,
    mask: Vec<bool>,
    individual: HashMap<String, IndivStatsOut>,
}

#[derive(Debug, Serialize)]
struct PlayerSummary {
    id: String,
    name: String,
    position: String,
}

#[derive(Debug, Serialize)]
struct WowyResponse {
    combos: Vec<WowyComboRow>,
    players: Vec<PlayerSummary>,
}

fn compute_wowy_response(
    team: &str,
    pids: &[i32],
    shift_rows: &[&LineToolShift],
    all_pbp: &[LineToolPbp],
    pmap: &LtPlayersMap,
) -> WowyResponse {
    if shift_rows.is_empty() || pids.is_empty() {
        return WowyResponse {
            combos: Vec::new(),
            players: Vec::new(),
        };
    }

    struct MaskBucket {
        first_seen: usize,
        dur: f64,
        gids: HashSet<i32>,
        onice: OnIceAcc,
        indiv: Vec<IndivAcc>,
    }

    let n = pids.len();
    let mut buckets: HashMap<u8, MaskBucket> = HashMap::new();
    let mut sk_to_mask: HashMap<u64, u8> = HashMap::with_capacity(shift_rows.len());

    for (shift_idx, s) in shift_rows.iter().enumerate() {
        let mut mask = 0u8;
        for (i, &pid) in pids.iter().enumerate() {
            if shift_has_pid(s, pid) {
                mask |= 1u8 << i;
            }
        }
        let b = buckets.entry(mask).or_insert_with(|| MaskBucket {
            first_seen: shift_idx,
            dur: 0.0,
            gids: HashSet::new(),
            onice: OnIceAcc::default(),
            indiv: vec![IndivAcc::default(); n],
        });
        b.dur += s.duration;
        b.gids.insert(s.game_id);
        sk_to_mask.insert(pack_shift_key(s.game_id, s.shift_index), mask);
    }

    let pid_norms: Vec<&str> = pids
        .iter()
        .map(|pid| pmap.get(pid).map(|p| p.norm_name.as_str()).unwrap_or(""))
        .collect();

    for ev in all_pbp {
        let Some(&mask) = sk_to_mask.get(&pack_shift_key(ev.game_id, ev.shift_index)) else {
            continue;
        };
        let Some(b) = buckets.get_mut(&mask) else {
            continue;
        };
        if ev.team_code == team {
            b.onice.add_for(ev);
            let is_shot = pbp_is_shot(ev);
            let is_goal = pbp_is_goal(ev);
            for (idx, &pn) in pid_norms.iter().enumerate() {
                if pn.is_empty() {
                    continue;
                }
                let iv = &mut b.indiv[idx];
                if ev.p1_norm == pn {
                    if is_shot {
                        iv.shots += 1;
                    }
                    iv.ixg += ev.xg;
                    if is_goal {
                        iv.goals += 1;
                    }
                }
                if is_goal && ev.p2_norm == pn {
                    iv.a1 += 1;
                }
                if is_goal && ev.p3_norm == pn {
                    iv.a2 += 1;
                }
            }
        } else if ev.opponent_code == team {
            b.onice.add_against(ev);
            let is_fenwick = pbp_is_fenwick(ev);
            let is_shot = pbp_is_shot(ev);
            let is_goal = pbp_is_goal(ev);
            for (idx, &pn) in pid_norms.iter().enumerate() {
                if !pn.is_empty() && ev.goalie_norm == pn {
                    let iv = &mut b.indiv[idx];
                    if is_fenwick {
                        iv.fa += 1;
                    }
                    if is_shot {
                        iv.sa += 1;
                    }
                    if is_goal {
                        iv.ga += 1;
                    }
                    iv.xga += ev.xg;
                }
            }
        }
    }

    let mut combos_with_order: Vec<(usize, WowyComboRow)> = Vec::new();
    for (mask, b) in buckets {
        if b.dur / 60.0 < 0.1 {
            continue;
        }
        let stats = finalize_stats(b.gids.len(), b.dur, &b.onice);
        let mut individual = HashMap::with_capacity(n);
        for (idx, &pid) in pids.iter().enumerate() {
            let iv = &b.indiv[idx];
            let sh_pct = if iv.shots > 0 {
                r1(100.0 * iv.goals as f64 / iv.shots as f64)
            } else {
                0.0
            };
            let sv_pct = if iv.sa > 0 {
                r1(100.0 * (1.0 - iv.ga as f64 / iv.sa as f64))
            } else {
                0.0
            };
            let xsv_pct = if iv.sa > 0 {
                r1(100.0 * (1.0 - iv.xga / iv.sa as f64))
            } else {
                0.0
            };
            let dsv_pct = if iv.sa > 0 { r1(sv_pct - xsv_pct) } else { 0.0 };
            individual.insert(
                pid.to_string(),
                IndivStatsOut {
                    goals: iv.goals,
                    a1: iv.a1,
                    a2: iv.a2,
                    points: iv.goals + iv.a1 + iv.a2,
                    shots: iv.shots,
                    ixg: r2(iv.ixg),
                    gax: r2(iv.goals as f64 - iv.ixg),
                    sh_pct,
                    fa: iv.fa,
                    sa: iv.sa,
                    ga: iv.ga,
                    xga: r2(iv.xga),
                    gsax: r2(iv.xga - iv.ga as f64),
                    sv_pct,
                    xsv_pct,
                    dsv_pct,
                },
            );
        }
        let mask_vec: Vec<bool> = (0..n).map(|i| (mask & (1u8 << i)) != 0).collect();
        combos_with_order.push((
            b.first_seen,
            WowyComboRow {
                stats,
                mask: mask_vec,
                individual,
            },
        ));
    }

    combos_with_order.sort_by(|(ord_a, a), (ord_b, b)| {
        b.stats
            .toi
            .total_cmp(&a.stats.toi)
            .then_with(|| ord_a.cmp(ord_b))
    });
    let combos: Vec<WowyComboRow> = combos_with_order.into_iter().map(|(_, r)| r).collect();

    let players = pids
        .iter()
        .map(|&pid| {
            let info = pmap.get(&pid);
            PlayerSummary {
                id: pid.to_string(),
                name: info
                    .map(|p| p.name.clone())
                    .unwrap_or_else(|| format!("#{pid}")),
                position: info.map(|p| p.position.clone()).unwrap_or_default(),
            }
        })
        .collect();

    WowyResponse { combos, players }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum VersusGroup {
    NotVs,
    Vs(u8),
}

#[derive(Debug, Serialize)]
struct VersusRow {
    #[serde(flatten)]
    stats: BaseStats,
    context: &'static str,
    mask: Vec<bool>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct VersusResponse {
    rows: Vec<VersusRow>,
    vs_team: String,
    vs_players: Vec<PlayerSummary>,
}

fn compute_versus_response(
    team: &str,
    vs_team: &str,
    vs_pids: &[i32],
    base_shifts: &[&LineToolShift],
    opp_shifts: &[LineToolShift],
    ss: &str,
    all_pbp: &[LineToolPbp],
    pmap: &LtPlayersMap,
) -> VersusResponse {
    if base_shifts.is_empty() {
        return VersusResponse {
            rows: Vec::new(),
            vs_team: vs_team.to_string(),
            vs_players: Vec::new(),
        };
    }

    let mut opp_gids = HashSet::new();
    let mut opp_key_to_mask: HashMap<u64, u8> = HashMap::new();

    for s in opp_shifts {
        if !match_season_state(&s.state, ss) {
            continue;
        }
        opp_gids.insert(s.game_id);
        if !vs_pids.is_empty() {
            let mut m = 0u8;
            for (i, &vp) in vs_pids.iter().enumerate() {
                if shift_has_pid(s, vp) {
                    m |= 1u8 << i;
                }
            }
            let entry = opp_key_to_mask
                .entry(pack_shift_key(s.game_id, s.shift_index))
                .or_insert(0);
            *entry |= m;
        }
    }

    struct VersusBucket {
        dur: f64,
        gids: HashSet<i32>,
        onice: OnIceAcc,
    }

    let mut groups: HashMap<VersusGroup, VersusBucket> = HashMap::new();
    groups.insert(
        VersusGroup::NotVs,
        VersusBucket {
            dur: 0.0,
            gids: HashSet::new(),
            onice: OnIceAcc::default(),
        },
    );
    if vs_pids.is_empty() {
        groups.insert(
            VersusGroup::Vs(0),
            VersusBucket {
                dur: 0.0,
                gids: HashSet::new(),
                onice: OnIceAcc::default(),
            },
        );
    } else {
        for m in 0..(1u8 << vs_pids.len()) {
            groups.insert(
                VersusGroup::Vs(m),
                VersusBucket {
                    dur: 0.0,
                    gids: HashSet::new(),
                    onice: OnIceAcc::default(),
                },
            );
        }
    }

    let mut sk_to_grp: HashMap<u64, VersusGroup> = HashMap::with_capacity(base_shifts.len());
    for s in base_shifts {
        let key = pack_shift_key(s.game_id, s.shift_index);
        let grp = if vs_pids.is_empty() {
            if opp_gids.contains(&s.game_id) {
                VersusGroup::Vs(0)
            } else {
                VersusGroup::NotVs
            }
        } else if let Some(&m) = opp_key_to_mask.get(&key) {
            VersusGroup::Vs(m)
        } else {
            VersusGroup::NotVs
        };
        if let Some(b) = groups.get_mut(&grp) {
            b.dur += s.duration;
            b.gids.insert(s.game_id);
        }
        sk_to_grp.insert(key, grp);
    }

    for ev in all_pbp {
        let Some(&grp) = sk_to_grp.get(&pack_shift_key(ev.game_id, ev.shift_index)) else {
            continue;
        };
        let Some(b) = groups.get_mut(&grp) else {
            continue;
        };
        if ev.team_code == team {
            b.onice.add_for(ev);
        } else if ev.opponent_code == team {
            b.onice.add_against(ev);
        }
    }

    let mut rows_with_key: Vec<(u8, VersusRow)> = groups
        .into_iter()
        .map(|(grp, b)| {
            let stats = finalize_stats(b.gids.len(), b.dur, &b.onice);
            let (order_key, context, mask) = match grp {
                VersusGroup::NotVs => (0u8, "not_vs", Vec::new()),
                VersusGroup::Vs(m) => {
                    let mask_vec = if vs_pids.is_empty() {
                        Vec::new()
                    } else {
                        (0..vs_pids.len()).map(|i| (m & (1u8 << i)) != 0).collect()
                    };
                    (m, "vs", mask_vec)
                }
            };
            (
                order_key,
                VersusRow {
                    stats,
                    context,
                    mask,
                },
            )
        })
        .collect();

    rows_with_key.sort_by(|(ka, a), (kb, b)| {
        let ctx_a = if a.context == "vs" { 0u8 } else { 1u8 };
        let ctx_b = if b.context == "vs" { 0u8 } else { 1u8 };
        let pop_a = a.mask.iter().filter(|&&x| x).count();
        let pop_b = b.mask.iter().filter(|&&x| x).count();
        ctx_a
            .cmp(&ctx_b)
            .then_with(|| pop_b.cmp(&pop_a))
            .then_with(|| b.stats.toi.total_cmp(&a.stats.toi))
            .then_with(|| ka.cmp(kb))
    });
    let rows: Vec<VersusRow> = rows_with_key.into_iter().map(|(_, r)| r).collect();

    let vs_players = vs_pids
        .iter()
        .map(|&pid| {
            let info = pmap.get(&pid);
            PlayerSummary {
                id: pid.to_string(),
                name: info
                    .map(|p| p.name.clone())
                    .unwrap_or_else(|| format!("#{pid}")),
                position: info.map(|p| p.position.clone()).unwrap_or_default(),
            }
        })
        .collect();

    VersusResponse {
        rows,
        vs_team: vs_team.to_string(),
        vs_players,
    }
}

#[derive(Debug, Serialize)]
struct LineComboRow {
    #[serde(flatten)]
    stats: BaseStats,
    team: String,
    players: Vec<String>,
}

#[derive(Debug, Serialize)]
struct LinePlayerMeta {
    name: String,
    position: String,
}

#[derive(Debug, Serialize)]
struct LinesResponse {
    combos: Vec<LineComboRow>,
    players: HashMap<String, LinePlayerMeta>,
}

fn compute_team_combos(
    team_code: &str,
    shifts: &[&LineToolShift],
    pbp_rows: &[LineToolPbp],
    pmap: &LtPlayersMap,
    line_type: &str,
) -> Vec<LineComboRow> {
    let is_def = line_type == "def";
    let combo_size = if is_def { 2 } else { 3 };

    struct ComboBucket {
        first_seen: usize,
        dur: f64,
        gids: HashSet<i32>,
        onice: OnIceAcc,
    }

    type ComboKey = SmallVec<[i32; 3]>;
    let mut buckets: HashMap<ComboKey, ComboBucket> = HashMap::new();
    let mut sk_to_combo: HashMap<u64, ComboKey> = HashMap::new();

    for (shift_idx, s) in shifts.iter().enumerate() {
        let mut matched: ComboKey = SmallVec::new();
        for &pid in &s.skater_pids {
            let pos = pmap.get(&pid).map(|p| p.position.as_str()).unwrap_or("");
            let ok = if is_def {
                is_def_pos(pos)
            } else {
                is_fwd_pos(pos)
            };
            if ok {
                matched.push(pid);
            }
        }
        if matched.len() != combo_size {
            continue;
        }
        // Match Python's lexicographical string-sorted player ID key ordering.
        matched.sort_by(|a, b| a.to_string().cmp(&b.to_string()));
        let b = buckets.entry(matched.clone()).or_insert_with(|| ComboBucket {
            first_seen: shift_idx,
            dur: 0.0,
            gids: HashSet::new(),
            onice: OnIceAcc::default(),
        });
        b.dur += s.duration;
        b.gids.insert(s.game_id);
        sk_to_combo.insert(pack_shift_key(s.game_id, s.shift_index), matched);
    }

    if buckets.is_empty() {
        return Vec::new();
    }

    for ev in pbp_rows {
        let Some(ck) = sk_to_combo.get(&pack_shift_key(ev.game_id, ev.shift_index)) else {
            continue;
        };
        let Some(b) = buckets.get_mut(ck) else {
            continue;
        };
        if ev.team_code == team_code {
            b.onice.add_for(ev);
        } else if ev.opponent_code == team_code {
            b.onice.add_against(ev);
        }
    }

    let mut out_with_order: Vec<(usize, LineComboRow)> = Vec::new();
    for (ck, b) in buckets {
        if b.dur / 60.0 < 0.1 {
            continue;
        }
        out_with_order.push((
            b.first_seen,
            LineComboRow {
                stats: finalize_stats(b.gids.len(), b.dur, &b.onice),
                team: team_code.to_string(),
                players: ck.into_iter().map(|pid| pid.to_string()).collect(),
            },
        ));
    }
    out_with_order.sort_by_key(|(ord, _)| *ord);
    out_with_order.into_iter().map(|(_, r)| r).collect()
}

// ============================================================================
// Image Proxy Helper & Routes
// ============================================================================

async fn fetch_image_cached(state: &AppState, cache_key: &str, url: &str) -> Option<CachedImage> {
    if let Some(hit) = state.image_proxy_cache.get(cache_key).await {
        return Some(hit);
    }
    let resp = state
        .http
        .get(url)
        .header(header::USER_AGENT, "Mozilla/5.0")
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or("image/jpeg")
        .to_string();
    let data = resp.bytes().await.ok()?;
    let cached = CachedImage { data, content_type };
    state
        .image_proxy_cache
        .insert(cache_key.to_string(), cached.clone())
        .await;
    Some(cached)
}

fn image_response(img: CachedImage) -> Response {
    let mut resp = (StatusCode::OK, img.data).into_response();
    let headers = resp.headers_mut();
    if let Ok(ct) = HeaderValue::from_str(&img.content_type) {
        headers.insert(header::CONTENT_TYPE, ct);
    }
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=86400"),
    );
    resp
}

fn fallback_avatar_response() -> Response {
    let mut resp = (StatusCode::OK, DEFAULT_AVATAR_SVG).into_response();
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("image/svg+xml"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=3600"),
    );
    resp
}

async fn pwhl_headshot_proxy(
    State(state): State<Arc<AppState>>,
    Path(filename): Path<String>,
) -> Response {
    let Some(id_str) = filename.strip_suffix(".jpg") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if id_str.is_empty() || !id_str.chars().all(|c| c.is_ascii_digit()) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Ok(player_id) = id_str.parse::<i64>() else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let url = format!("https://assets.leaguestat.com/pwhl/240x240/{player_id}.jpg");
    let cache_key = format!("hs:{player_id}");
    match fetch_image_cached(&state, &cache_key, &url).await {
        Some(img) => image_response(img),
        None => fallback_avatar_response(),
    }
}

async fn pwhl_team_logo_proxy(
    State(state): State<Arc<AppState>>,
    Path(filename): Path<String>,
) -> Response {
    let Some(raw_code) = filename.strip_suffix(".png") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if raw_code.is_empty() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let upper = raw_code.trim().to_ascii_uppercase();
    if let Some(team) = state.teams.get_by_code(&upper) {
        if !team.logo.is_empty() {
            let cache_key = format!("logo:{}", team.team_code.to_uppercase());
            if let Some(img) = fetch_image_cached(&state, &cache_key, &team.logo).await {
                return image_response(img);
            }
        }
    }
    fallback_avatar_response()
}

// ============================================================================
// HTTP Route Handlers for `/api/line-tool/*`
// ============================================================================

fn internal_error(err: anyhow::Error) -> Response {
    tracing::error!(error = %err, "Line Tool API error");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": err.to_string() })),
    )
        .into_response()
}

async fn api_line_tool_meta(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let seasons = get_seasons(&state).await;
    let teams = state.teams.line_tool_teams();
    Json(json!({
        "teams": teams,
        "seasons": seasons,
    }))
}

#[derive(Debug, Deserialize)]
struct PlayersQuery {
    team: Option<String>,
    season: Option<String>,
}

#[derive(Debug, Serialize)]
struct TeamPlayerRow {
    id: String,
    name: String,
    jersey: String,
    position: String,
    toi: f64,
}

async fn api_line_tool_players(
    State(state): State<Arc<AppState>>,
    Query(q): Query<PlayersQuery>,
) -> Response {
    let team = resolve_team_code(&state.teams, q.team.as_deref().unwrap_or(""));
    let seasons = get_seasons(&state).await;
    let default_season = seasons
        .first()
        .cloned()
        .unwrap_or_else(|| "2025/2026".to_string());
    let season = q
        .season
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or(default_season);

    if team.is_empty() {
        return Json(json!({ "players": [] })).into_response();
    }

    let (shifts_res, pmap_res) = tokio::join!(
        get_team_shifts(&state, &team, &season, true),
        get_players_map(&state),
    );
    let shifts = match shifts_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let pmap = match pmap_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };

    let mut toi_by_pid: HashMap<i32, f64> = HashMap::new();
    for s in shifts.iter() {
        let dur = s.duration;
        for &pid in &s.skater_pids {
            *toi_by_pid.entry(pid).or_insert(0.0) += dur;
        }
        if let Some(gpid) = s.goalie_pid {
            if !s.skater_pids.contains(&gpid) {
                *toi_by_pid.entry(gpid).or_insert(0.0) += dur;
            }
        }
    }

    let mut players: Vec<TeamPlayerRow> = toi_by_pid
        .into_iter()
        .map(|(pid, toi_s)| {
            let info = pmap.get(&pid);
            TeamPlayerRow {
                id: pid.to_string(),
                name: info
                    .map(|p| p.name.clone())
                    .unwrap_or_else(|| format!("#{pid}")),
                jersey: info.map(|p| p.jersey.clone()).unwrap_or_default(),
                position: info.map(|p| p.position.clone()).unwrap_or_default(),
                toi: r1(toi_s / 60.0),
            }
        })
        .collect();

    players.sort_by(|a, b| {
        pos_rank(&a.position)
            .cmp(&pos_rank(&b.position))
            .then_with(|| a.name.cmp(&b.name))
            .then_with(|| a.id.cmp(&b.id))
    });

    Json(json!({ "players": players })).into_response()
}

#[derive(Debug, Deserialize)]
struct LineToolFilterQuery {
    team: Option<String>,
    season: Option<String>,
    players: Option<String>,
    #[serde(rename = "seasonState")]
    season_state: Option<String>,
    #[serde(rename = "strengthState")]
    strength_state: Option<String>,
    vs_team: Option<String>,
    vs_players: Option<String>,
}

async fn api_line_tool_data(
    State(state): State<Arc<AppState>>,
    Query(q): Query<LineToolFilterQuery>,
) -> Response {
    let team = resolve_team_code(&state.teams, q.team.as_deref().unwrap_or(""));
    let seasons = get_seasons(&state).await;
    let default_season = seasons
        .first()
        .cloned()
        .unwrap_or_else(|| "2025/2026".to_string());
    let season = q
        .season
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or(default_season);

    if team.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "team required" }))).into_response();
    }

    let pids = parse_pid_list(q.players.as_deref(), 5);
    let ss = q
        .season_state
        .as_deref()
        .unwrap_or("regular")
        .trim()
        .to_ascii_lowercase();
    let strength = q.strength_state.as_deref().unwrap_or("5v5").trim().to_string();
    let vs_team = resolve_team_code(&state.teams, q.vs_team.as_deref().unwrap_or(""));
    let vs_pids = parse_pid_list(q.vs_players.as_deref(), 3);

    let team_shifts = match get_team_shifts(&state, &team, &season, true).await {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let shift_rows = filter_shifts(&team_shifts, &ss, &strength);
    if shift_rows.is_empty() {
        return Json(empty_data_response()).into_response();
    }

    let mut common_shifts: Vec<&LineToolShift> = if pids.is_empty() {
        shift_rows.clone()
    } else {
        shift_rows
            .iter()
            .copied()
            .filter(|s| shift_has_all_pids(s, &pids))
            .collect()
    };
    if common_shifts.is_empty() {
        return Json(empty_data_response()).into_response();
    }

    let opp_shifts_arc = if !vs_team.is_empty() {
        match get_team_shifts(&state, &vs_team, &season, true).await {
            Ok(v) => Some(v),
            Err(e) => return internal_error(e),
        }
    } else {
        None
    };

    if let Some(opp_shifts) = opp_shifts_arc.as_deref() {
        common_shifts = apply_versus_filter(common_shifts, opp_shifts, &ss, &vs_pids);
        if common_shifts.is_empty() {
            return Json(empty_data_response()).into_response();
        }
    }

    let (pbp_res, league_res) = tokio::join!(
        get_season_pbp(&state, &season),
        get_league_shift_index(&state, &season, &ss, &strength),
    );
    let all_pbp = match pbp_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let league = match league_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };

    let resp = compute_data_response(&team, &shift_rows, &common_shifts, &all_pbp, &league);
    Json(resp).into_response()
}

async fn api_line_tool_wowy(
    State(state): State<Arc<AppState>>,
    Query(q): Query<LineToolFilterQuery>,
) -> Response {
    let team = resolve_team_code(&state.teams, q.team.as_deref().unwrap_or(""));
    let seasons = get_seasons(&state).await;
    let default_season = seasons
        .first()
        .cloned()
        .unwrap_or_else(|| "2025/2026".to_string());
    let season = q
        .season
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or(default_season);
    let pids = parse_pid_list(q.players.as_deref(), 5);

    if team.is_empty() || pids.is_empty() {
        return Json(json!({ "combos": [], "players": [] })).into_response();
    }

    let ss = q
        .season_state
        .as_deref()
        .unwrap_or("regular")
        .trim()
        .to_ascii_lowercase();
    let strength = q.strength_state.as_deref().unwrap_or("5v5").trim().to_string();
    let vs_team = resolve_team_code(&state.teams, q.vs_team.as_deref().unwrap_or(""));
    let vs_pids = parse_pid_list(q.vs_players.as_deref(), 3);

    let team_shifts = match get_team_shifts(&state, &team, &season, true).await {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let mut shift_rows = filter_shifts(&team_shifts, &ss, &strength);
    if shift_rows.is_empty() {
        return Json(json!({ "combos": [], "players": [] })).into_response();
    }

    if !vs_team.is_empty() {
        let opp_shifts = match get_team_shifts(&state, &vs_team, &season, true).await {
            Ok(v) => v,
            Err(e) => return internal_error(e),
        };
        shift_rows = apply_versus_filter(shift_rows, &opp_shifts, &ss, &vs_pids);
        if shift_rows.is_empty() {
            return Json(json!({ "combos": [], "players": [] })).into_response();
        }
    }

    let (pmap_res, pbp_res) =
        tokio::join!(get_players_map(&state), get_season_pbp(&state, &season));
    let pmap = match pmap_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let all_pbp = match pbp_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };

    let resp = compute_wowy_response(&team, &pids, &shift_rows, &all_pbp, &pmap);
    Json(resp).into_response()
}

async fn api_line_tool_versus(
    State(state): State<Arc<AppState>>,
    Query(q): Query<LineToolFilterQuery>,
) -> Response {
    let team = resolve_team_code(&state.teams, q.team.as_deref().unwrap_or(""));
    let vs_team = resolve_team_code(&state.teams, q.vs_team.as_deref().unwrap_or(""));
    let seasons = get_seasons(&state).await;
    let default_season = seasons
        .first()
        .cloned()
        .unwrap_or_else(|| "2025/2026".to_string());
    let season = q
        .season
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or(default_season);

    if team.is_empty() || vs_team.is_empty() {
        return Json(json!({ "rows": [], "vsTeam": vs_team, "vsPlayers": [] })).into_response();
    }

    let pids = parse_pid_list(q.players.as_deref(), 5);
    let vs_pids = parse_pid_list(q.vs_players.as_deref(), 3);
    let ss = q
        .season_state
        .as_deref()
        .unwrap_or("regular")
        .trim()
        .to_ascii_lowercase();
    let strength = q.strength_state.as_deref().unwrap_or("5v5").trim().to_string();

    let team_shifts = match get_team_shifts(&state, &team, &season, true).await {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let shift_rows = filter_shifts(&team_shifts, &ss, &strength);
    let base_shifts: Vec<&LineToolShift> = if pids.is_empty() {
        shift_rows
    } else {
        shift_rows
            .into_iter()
            .filter(|s| shift_has_all_pids(s, &pids))
            .collect()
    };
    if base_shifts.is_empty() {
        return Json(json!({ "rows": [], "vsTeam": vs_team, "vsPlayers": [] })).into_response();
    }

    let (opp_res, pbp_res, pmap_res) = tokio::join!(
        get_team_shifts(&state, &vs_team, &season, true),
        get_season_pbp(&state, &season),
        get_players_map(&state),
    );
    let opp_shifts = match opp_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let all_pbp = match pbp_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let pmap = match pmap_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };

    let resp = compute_versus_response(
        &team,
        &vs_team,
        &vs_pids,
        &base_shifts,
        &opp_shifts,
        &ss,
        &all_pbp,
        &pmap,
    );
    Json(resp).into_response()
}

#[derive(Debug, Deserialize)]
struct LinesQuery {
    team: Option<String>,
    season: Option<String>,
    #[serde(rename = "seasonState")]
    season_state: Option<String>,
    #[serde(rename = "strengthState")]
    strength_state: Option<String>,
    #[serde(rename = "type")]
    line_type: Option<String>,
    scope: Option<String>,
}

async fn api_line_tool_lines(
    State(state): State<Arc<AppState>>,
    Query(q): Query<LinesQuery>,
) -> Response {
    let team = resolve_team_code(&state.teams, q.team.as_deref().unwrap_or(""));
    let seasons = get_seasons(&state).await;
    let default_season = seasons
        .first()
        .cloned()
        .unwrap_or_else(|| "2025/2026".to_string());
    let season = q
        .season
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or(default_season);
    let ss = q
        .season_state
        .as_deref()
        .unwrap_or("regular")
        .trim()
        .to_ascii_lowercase();
    let strength = q.strength_state.as_deref().unwrap_or("5v5").trim().to_string();
    let line_type = q
        .line_type
        .as_deref()
        .unwrap_or("fwd")
        .trim()
        .to_ascii_lowercase();
    let scope = q
        .scope
        .as_deref()
        .unwrap_or("team")
        .trim()
        .to_ascii_lowercase();

    if scope != "league" && team.is_empty() {
        return Json(json!({ "combos": [], "players": {} })).into_response();
    }

    let (pmap_res, pbp_res) =
        tokio::join!(get_players_map(&state), get_season_pbp(&state, &season));
    let pmap = match pmap_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };
    let pbp_rows = match pbp_res {
        Ok(v) => v,
        Err(e) => return internal_error(e),
    };

    let mut combos = Vec::new();
    if scope == "league" {
        // Stream one team at a time without polluting lt_shifts_cache (low peak RAM).
        for t in &state.teams.teams {
            let tc = t.team_code.to_uppercase();
            if tc.is_empty() {
                continue;
            }
            let rows = match get_team_shifts(&state, &tc, &season, false).await {
                Ok(v) => v,
                Err(e) => return internal_error(e),
            };
            let f_rows = filter_shifts(&rows, &ss, &strength);
            if !f_rows.is_empty() {
                combos.extend(compute_team_combos(&tc, &f_rows, &pbp_rows, &pmap, &line_type));
            }
        }
    } else {
        let rows = match get_team_shifts(&state, &team, &season, true).await {
            Ok(v) => v,
            Err(e) => return internal_error(e),
        };
        let f_rows = filter_shifts(&rows, &ss, &strength);
        if !f_rows.is_empty() {
            combos.extend(compute_team_combos(
                &team, &f_rows, &pbp_rows, &pmap, &line_type,
            ));
        }
    }

    combos.sort_by(|a, b| b.stats.toi.total_cmp(&a.stats.toi));

    let mut players_out: HashMap<String, LinePlayerMeta> = HashMap::new();
    for c in &combos {
        for pid_str in &c.players {
            if players_out.contains_key(pid_str) {
                continue;
            }
            let info = pid_str.parse::<i32>().ok().and_then(|pid| pmap.get(&pid));
            players_out.insert(
                pid_str.clone(),
                LinePlayerMeta {
                    name: info
                        .map(|p| p.name.clone())
                        .unwrap_or_else(|| format!("#{pid_str}")),
                    position: info.map(|p| p.position.clone()).unwrap_or_default(),
                },
            );
        }
    }

    Json(LinesResponse {
        combos,
        players: players_out,
    })
    .into_response()
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use bytes::Bytes;
    use smallvec::smallvec;
    use tower::ServiceExt;

    use crate::config::AppConfig;
    use crate::store::teams::TeamMeta;

    fn sample_teams() -> TeamDirectory {
        TeamDirectory::from_vec(vec![
            TeamMeta {
                id: "1".into(),
                name: "Boston Fleet".into(),
                nickname: "Fleet".into(),
                team_code: "BOS".into(),
                logo: "https://assets.leaguestat.com/pwhl/logos/1.png".into(),
                color: "#1B4D3E".into(),
            },
            TeamMeta {
                id: "3".into(),
                name: "Montréal Victoire".into(),
                nickname: "Victoire".into(),
                team_code: "MTL".into(),
                logo: "https://assets.leaguestat.com/pwhl/logos/3.png".into(),
                color: "#7A1D32".into(),
            },
        ])
    }

    fn mk_shift(
        game_id: i32,
        shift_index: i32,
        team: &str,
        state: &str,
        strength: &str,
        duration: f64,
        skaters: SmallVec<[i32; 6]>,
        goalie: Option<i32>,
    ) -> LineToolShift {
        LineToolShift {
            game_id,
            shift_index,
            period: 1,
            season: "2025/2026".into(),
            state: state.into(),
            team: team.into(),
            strength_state: strength.into(),
            duration,
            skater_pids: skaters,
            goalie_pid: goalie,
        }
    }

    fn mk_pbp(
        game_id: i32,
        shift_index: i32,
        event: &str,
        team_code: &str,
        opponent_code: &str,
        box_id: &str,
        xg: f64,
        p1: &str,
        p2: &str,
        p3: &str,
        goalie: &str,
        video_id: &str,
        video_time: Option<f64>,
    ) -> LineToolPbp {
        LineToolPbp {
            game_id,
            shift_index,
            game_date: "2025-11-21".into(),
            period: "1".into(),
            timestamp: "04:00".into(),
            event: event.into(),
            team_code: team_code.into(),
            opponent_code: opponent_code.into(),
            box_id: box_id.into(),
            xg,
            p1_name: p1.into(),
            p1_norm: norm_name(p1),
            p2_norm: norm_name(p2),
            p3_norm: norm_name(p3),
            goalie_norm: norm_name(goalie),
            video_id: video_id.into(),
            video_time,
        }
    }

    fn sample_pmap() -> LtPlayersMap {
        let mut m = HashMap::new();
        m.insert(
            29,
            LtPlayerInfo {
                name: "Marie-Philip Poulin".into(),
                norm_name: norm_name("Marie-Philip Poulin"),
                jersey: "29".into(),
                position: "C".into(),
            },
        );
        m.insert(
            10,
            LtPlayerInfo {
                name: "Laura Stacey".into(),
                norm_name: norm_name("Laura Stacey"),
                jersey: "7".into(),
                position: "RW".into(),
            },
        );
        m.insert(
            15,
            LtPlayerInfo {
                name: "Maureen Murphy".into(),
                norm_name: norm_name("Maureen Murphy"),
                jersey: "15".into(),
                position: "LW".into(),
            },
        );
        m.insert(
            2,
            LtPlayerInfo {
                name: "Erin Ambrose".into(),
                norm_name: norm_name("Erin Ambrose"),
                jersey: "23".into(),
                position: "RD".into(),
            },
        );
        m.insert(
            4,
            LtPlayerInfo {
                name: "Kati Tabin".into(),
                norm_name: norm_name("Kati Tabin"),
                jersey: "9".into(),
                position: "LD".into(),
            },
        );
        m.insert(
            35,
            LtPlayerInfo {
                name: "Ann-Renée Desbiens".into(),
                norm_name: norm_name("Ann-Renée Desbiens"),
                jersey: "35".into(),
                position: "G".into(),
            },
        );
        m.insert(
            99,
            LtPlayerInfo {
                name: "Hilary Knight".into(),
                norm_name: norm_name("Hilary Knight"),
                jersey: "21".into(),
                position: "RW".into(),
            },
        );
        m
    }

    #[test]
    fn test_helpers_and_filters() {
        let td = sample_teams();
        assert_eq!(resolve_team_code(&td, "mtl"), "MTL");
        assert_eq!(resolve_team_code(&td, "Montréal Victoire"), "MTL");
        assert_eq!(resolve_team_code(&td, "Montreal Victoire"), "MTL");
        assert_eq!(resolve_team_code(&td, "INVALID"), "");
        assert_eq!(resolve_team_code(&td, ""), "");

        assert_eq!(parse_pid_list(Some("29, 10, 29, abc, -5, 15, 2, 4, 35"), 5), vec![29, 10, 15, 2, 4]);
        assert_eq!(parse_pid_list(None, 5), Vec::<i32>::new());

        assert!(match_season_state("regular season", "regular"));
        assert!(!match_season_state("playoffs", "regular"));
        assert!(match_season_state("playoffs", "playoffs"));
        assert!(match_season_state("playoffs", "all"));
        assert!(match_season_state("playoffs", ""));

        assert!(match_strength("5v5", "5v5"));
        assert!(match_strength("5v5", ""));
        assert!(match_strength("5v4", "PP"));
        assert!(match_strength("4v5", "SH"));
        assert!(match_strength("3v3", "Other"));
        assert!(!match_strength("5v5", "Other"));
        assert!(match_strength("3v3", "all"));
        assert!(match_strength("4v4", "4v4"));

        assert_eq!(pos_rank("C"), 0);
        assert_eq!(pos_rank("LD"), 1);
        assert_eq!(pos_rank("G"), 2);
        assert_eq!(pos_rank(""), 3);

        // Exact Python 3 round(x, n) decimal round-half-to-even parity
        assert_eq!(r1(1.25), 1.2);
        assert_eq!(r1(1.75), 1.8);
        assert_eq!(r1(63.0 / 60.0), 1.1); // 1.0500000000000000444... > 1.05
        assert_eq!(r2(2.685), 2.69); // 2.6850000000000000533... > 2.685
        assert_eq!(r2(-0.001), 0.0);
        assert!(!r2(-0.001).is_sign_negative());
    }

    #[test]
    fn test_finalize_stats_edge_cases() {
        // All zeroes -> svPct and pdo must be 0.0
        let empty = finalize_stats(0, 0.0, &OnIceAcc::default());
        assert_eq!(empty.sv_pct, 0.0);
        assert_eq!(empty.sh_pct, 0.0);
        assert_eq!(empty.pdo, 0.0);

        // SF > 0, SA == 0, GA == 0 -> svPct == 100.0
        let mut oi = OnIceAcc::default();
        oi.cf = 5;
        oi.ff = 4;
        oi.sf = 4;
        oi.gf = 1;
        oi.xgf = 0.456;
        let st = finalize_stats(2, 120.0, &oi);
        assert_eq!(st.toi, 2.0);
        assert_eq!(st.sh_pct, 25.0);
        assert_eq!(st.sv_pct, 100.0);
        assert_eq!(st.pdo, 125.0);
        assert_eq!(st.xgf, 0.46);
        assert_eq!(st.xgf_pct, 100.0);
    }

    #[test]
    fn test_compute_data_wowy_versus_lines() {
        let pmap = sample_pmap();
        let mtl_shifts = vec![
            mk_shift(100, 1, "MTL", "regular season", "5v5", 60.0, smallvec![29, 10, 15, 2, 4], Some(35)),
            mk_shift(100, 2, "MTL", "regular season", "5v5", 30.0, smallvec![29, 2, 4], Some(35)),
            mk_shift(101, 1, "MTL", "regular season", "5v5", 45.0, smallvec![29, 10, 15, 2, 4], Some(35)),
        ];
        let bos_shifts = vec![
            mk_shift(100, 1, "BOS", "regular season", "5v5", 60.0, smallvec![99], None),
            mk_shift(100, 2, "BOS", "regular season", "5v5", 30.0, smallvec![], None),
        ];
        let pbp = vec![
            mk_pbp(100, 1, "Goal", "MTL", "BOS", "O07", 0.25, "Marie-Philip Poulin", "Laura Stacey", "", "Aerin Frankel", "dQw4w9WgXcQ", Some(42.4)),
            mk_pbp(100, 1, "Shot", "BOS", "MTL", "O11", 0.12, "Hilary Knight", "", "", "Ann-Renée Desbiens", "dQw4w9WgXcQ", Some(50.6)),
            mk_pbp(100, 2, "Block", "MTL", "BOS", "O06", 0.0, "Erin Ambrose", "", "", "", "", None),
        ];

        // 1. /data
        let refs: Vec<&LineToolShift> = mtl_shifts.iter().collect();
        let common: Vec<&LineToolShift> = refs.iter().copied().filter(|s| shift_has_all_pids(s, &[29, 10])).collect();
        let mut league_keys = HashSet::new();
        league_keys.insert(pack_shift_key(100, 1));
        let league = LeagueShiftSummary {
            packed_keys: league_keys,
            total_duration: 600.0,
        };
        let data = compute_data_response("MTL", &refs, &common, &pbp, &league);
        assert_eq!(data.stats.gp, 2);
        assert_eq!(data.stats.toi, 1.8); // (60+45)/60 = 1.75 -> 1.8
        assert_eq!(data.stats.gf, 1);
        assert_eq!(data.stats.sf, 1);
        assert_eq!(data.stats.sa, 1);
        assert_eq!(data.oz_zones.get("O07"), Some(&1));
        assert_eq!(data.dz_zones.get("D11"), Some(&1));
        assert_eq!(data.video_clips.len(), 2);
        assert_eq!(data.video_clips[0].box_id, "O07");
        assert_eq!(data.video_clips[0].video_time, 42);
        assert_eq!(data.video_clips[1].box_id, "D11");
        assert_eq!(data.video_clips[1].video_time, 51);
        assert_eq!(data.league_toi, 10.0);
        assert_eq!(data.league_zone_detail.get("O07").map(|z| z.goals), Some(1));

        // 2. /wowy
        let wowy = compute_wowy_response("MTL", &[29, 10, 35], &refs, &pbp, &pmap);
        assert_eq!(wowy.combos.len(), 2); // [T,T,T] (105s) and [T,F,T] (30s)
        assert_eq!(wowy.combos[0].mask, vec![true, true, true]);
        assert_eq!(wowy.combos[0].individual["29"].goals, 1);
        assert_eq!(wowy.combos[0].individual["10"].a1, 1);
        assert_eq!(wowy.combos[0].individual["35"].sa, 1);
        assert_eq!(wowy.combos[0].individual["35"].sv_pct, 100.0);

        // 3. /versus with vs_players=[99]
        let versus = compute_versus_response("MTL", "BOS", &[99], &refs, &bos_shifts, "regular", &pbp, &pmap);
        assert_eq!(versus.rows.len(), 3); // vs[T], vs[F], not_vs[]
        assert_eq!(versus.rows[0].context, "vs");
        assert_eq!(versus.rows[0].mask, vec![true]);
        assert_eq!(versus.rows[0].stats.gf, 1);
        assert_eq!(versus.rows[1].context, "vs");
        assert_eq!(versus.rows[1].mask, vec![false]);
        assert_eq!(versus.rows[1].stats.cf, 1); // blocked shot on shift 2
        assert_eq!(versus.rows[2].context, "not_vs");
        assert_eq!(versus.rows[2].stats.toi, 0.8); // game 101: 45s -> 0.8 min

        // 4. /lines (fwd vs def)
        let fwd_combos = compute_team_combos("MTL", &refs, &pbp, &pmap, "fwd");
        assert_eq!(fwd_combos.len(), 1);
        assert_eq!(fwd_combos[0].players, vec!["10", "15", "29"]); // lexicographical!
        assert_eq!(fwd_combos[0].stats.gf, 1);

        let def_combos = compute_team_combos("MTL", &refs, &pbp, &pmap, "def");
        assert_eq!(def_combos.len(), 1);
        assert_eq!(def_combos[0].players, vec!["2", "4"]);
        assert_eq!(def_combos[0].stats.cf, 2); // goal on shift 1 + block on shift 2
    }

    #[tokio::test]
    async fn test_router_endpoints_and_proxies() {
        let mut cfg = AppConfig::from_env();
        cfg.data_backend = crate::config::DataBackend::Supabase;
        cfg.supabase_url = None;
        cfg.supabase_key = None;
        let state = AppState::init(cfg).await.expect("init AppState");

        // Pre-populate image proxy cache to verify 200 + max-age=86400 without network
        state
            .image_proxy_cache
            .insert(
                "hs:75".to_string(),
                CachedImage {
                    data: Bytes::from_static(b"\xff\xd8\xff\xe0test"),
                    content_type: "image/jpeg".to_string(),
                },
            )
            .await;

        let app = router().with_state(Arc::clone(&state));

        // 1. /api/line-tool/meta
        let res = app
            .clone()
            .oneshot(Request::builder().uri("/api/line-tool/meta").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let val: Value = serde_json::from_slice(&body).unwrap();
        assert!(val["teams"].is_array());
        assert!(val["seasons"].is_array());

        // 2. /api/line-tool/data missing team -> 400
        let res = app
            .clone()
            .oneshot(Request::builder().uri("/api/line-tool/data").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        // 3. /api/line-tool/players invalid team -> 200 {"players": []}
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/line-tool/players?team=INVALID")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // 4. /api/line-tool/wowy missing players -> 200 {"combos": [], "players": []}
        let res = app
            .clone()
            .oneshot(Request::builder().uri("/api/line-tool/wowy").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // 5. /api/line-tool/versus missing vs_team -> 200
        let res = app
            .clone()
            .oneshot(Request::builder().uri("/api/line-tool/versus").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // 6. /api/line-tool/lines missing team in team scope -> 200
        let res = app
            .clone()
            .oneshot(Request::builder().uri("/api/line-tool/lines").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // 7. /api/pwhl/headshot/75.jpg -> 200 cached jpeg with max-age=86400
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/pwhl/headshot/75.jpg")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers().get(header::CONTENT_TYPE).unwrap(), "image/jpeg");
        assert_eq!(
            res.headers().get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=86400"
        );

        // 8. /api/pwhl/headshot/abc.jpg -> 404 (non-integer)
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/pwhl/headshot/abc.jpg")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        // 9. /api/pwhl/team-logo/UNKNOWN.png -> 200 fallback SVG with max-age=3600
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/pwhl/team-logo/UNKNOWN.png")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers().get(header::CONTENT_TYPE).unwrap(), "image/svg+xml");
        assert_eq!(
            res.headers().get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=3600"
        );

        // 10. /api/pwhl/team-logo/MTL.jpg -> 404 (wrong extension)
        let res = app
            .oneshot(
                Request::builder()
                    .uri("/api/pwhl/team-logo/MTL.jpg")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_line_tool_duckdb_endpoints_if_parquet_present() {
        let mut cfg = AppConfig::from_env();
        if !cfg.parquet_dir.join("pwhl_pbp.parquet").is_file() {
            return;
        }
        cfg.data_backend = crate::config::DataBackend::DuckDb;
        cfg.supabase_url = None;
        cfg.supabase_key = None;
        let state = AppState::init(cfg).await.expect("init DuckDB AppState");
        assert!(state.duckdb.is_some());
        assert!(!state.supabase.is_configured());

        let app = router().with_state(state);

        // 1. /api/line-tool/meta
        let res = app
            .clone()
            .oneshot(Request::builder().uri("/api/line-tool/meta").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let meta: Value =
            serde_json::from_slice(&axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert!(meta["seasons"].as_array().unwrap().iter().any(|s| s == "2025/2026"));

        // 2. /api/line-tool/players
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/line-tool/players?team=MTL&season=2025/2026")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let players: Value =
            serde_json::from_slice(&axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert!(players["players"].as_array().unwrap().len() >= 15);

        // 3. /api/line-tool/data
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/line-tool/data?team=MTL&season=2025/2026&seasonState=regular&strengthState=5v5&players=42,32")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let data: Value =
            serde_json::from_slice(&axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert!(data["toi"].as_f64().unwrap() > 0.0);
        assert!(data["leagueToi"].as_f64().unwrap() > 0.0);

        // 4. /api/line-tool/wowy
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/line-tool/wowy?team=MTL&season=2025/2026&seasonState=regular&strengthState=5v5&players=42,32")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let wowy: Value =
            serde_json::from_slice(&axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert!(!wowy["combos"].as_array().unwrap().is_empty());

        // 5. /api/line-tool/versus
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/line-tool/versus?team=MTL&season=2025/2026&seasonState=regular&strengthState=5v5&players=42&vs_team=BOS")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let versus: Value =
            serde_json::from_slice(&axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(versus["rows"].as_array().unwrap().len(), 2);

        // 6. /api/line-tool/lines
        let res = app
            .oneshot(
                Request::builder()
                    .uri("/api/line-tool/lines?team=MTL&season=2025/2026&seasonState=regular&strengthState=5v5&type=fwd&scope=team")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let lines: Value =
            serde_json::from_slice(&axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert!(lines["combos"].as_array().unwrap().len() >= 100);
    }
}
