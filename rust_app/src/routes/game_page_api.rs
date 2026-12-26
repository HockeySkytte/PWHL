use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use regex::Regex;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::RwLock;

use crate::clients::duckdb_store::{DuckDbStore, SqlParam};
use crate::clients::hockeytech::{abs_asset_url, ScheduleGame};
use crate::clients::supabase::SupabaseClient;
use crate::state::{AppState, CachedGameBundle};
use crate::store::analytics::shift_bucket_str;
use crate::store::intern::{extract_yt_id, norm_name};
use crate::store::teams::TeamDirectory;

const PLAYERS_TTL: Duration = Duration::from_secs(600);
const BUNDLE_TTL_FINAL: Duration = Duration::from_secs(600);
const BUNDLE_TTL_LIVE: Duration = Duration::from_secs(20);

/// `/api/game/{game_id}/bundle`.
pub fn router() -> Router<Arc<AppState>> {
    Router::new().route("/api/game/{game_id}/bundle", get(get_game_bundle))
}

#[derive(Debug, Default, Deserialize)]
struct BundleQuery {
    #[serde(default)]
    force_live: Option<String>,
    #[serde(default)]
    nocache: Option<String>,
}

fn is_truthy_param(val: Option<&str>) -> bool {
    matches!(
        val.unwrap_or("").trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes"
    )
}

// ============================================================================
// Lightweight cached players directory & zone classifier
// ============================================================================

#[derive(Debug, Clone)]
struct PlayerDirEntry {
    player_id: String,
    name: String,
    jersey: String,
    position: String,
    headshot: String,
}

#[derive(Debug, Clone, Default)]
struct PlayersDir {
    by_id: HashMap<String, PlayerDirEntry>,
    by_norm: HashMap<String, PlayerDirEntry>,
}

static PLAYERS_DIR_CACHE: OnceLock<RwLock<Option<(Instant, Arc<PlayersDir>)>>> = OnceLock::new();

fn players_dir_lock() -> &'static RwLock<Option<(Instant, Arc<PlayersDir>)>> {
    PLAYERS_DIR_CACHE.get_or_init(|| RwLock::new(None))
}

async fn load_players_dir(
    duckdb: Option<&DuckDbStore>,
    supabase: &SupabaseClient,
) -> Arc<PlayersDir> {
    {
        let guard = players_dir_lock().read().await;
        if let Some((ts, data)) = guard.as_ref() {
            if ts.elapsed() < PLAYERS_TTL {
                return Arc::clone(data);
            }
        }
    }

    let mut by_id: HashMap<String, PlayerDirEntry> = HashMap::new();
    let mut by_norm: HashMap<String, PlayerDirEntry> = HashMap::new();

    let rows_opt: Option<Vec<Value>> = if let Some(db) = duckdb {
        db.query_json_rows(
            "SELECT player_id, name, jersey_number, position, team_id FROM pwhl_players",
            vec![],
        )
        .await
        .ok()
    } else if supabase.is_configured() {
        supabase
            .fetch_all::<Value, _, _>(
                "pwhl_players",
                &[("select", "player_id,name,jersey_number,position,team_id")],
            )
            .await
            .ok()
    } else {
        None
    };

    if let Some(rows) = rows_opt {
        for r in rows {
            let pid_s = val_str(r.get("player_id")).trim().to_string();
            let name = val_str(r.get("name")).trim().to_string();
            if pid_s.is_empty() && name.is_empty() {
                continue;
            }
            let headshot = if !pid_s.is_empty() && pid_s.chars().all(|c| c.is_ascii_digit()) {
                format!("https://assets.leaguestat.com/pwhl/120x160/{pid_s}.jpg")
            } else {
                String::new()
            };
            let rec = PlayerDirEntry {
                player_id: pid_s.clone(),
                name: name.clone(),
                jersey: val_str(r.get("jersey_number")).trim().to_string(),
                position: val_str(r.get("position")).trim().to_uppercase(),
                headshot,
            };
            if !pid_s.is_empty() {
                by_id.insert(pid_s, rec.clone());
            }
            if !name.is_empty() {
                by_norm.insert(norm_name(&name), rec);
            }
        }
    }

    let arc = Arc::new(PlayersDir { by_id, by_norm });
    {
        let mut guard = players_dir_lock().write().await;
        *guard = Some((Instant::now(), Arc::clone(&arc)));
    }
    arc
}

fn assign_box_id(state: &AppState, x: Option<f64>, y: Option<f64>) -> String {
    let (Some(xv), Some(yv)) = (x, y) else {
        return String::new();
    };
    state.zones.classify(xv, yv).unwrap_or("").to_string()
}

// ============================================================================
// Route Handler
// ============================================================================

async fn get_game_bundle(
    State(state): State<Arc<AppState>>,
    Path(game_id): Path<i32>,
    Query(query): Query<BundleQuery>,
) -> Response {
    let force_live = is_truthy_param(query.force_live.as_deref());
    let nocache = is_truthy_param(query.nocache.as_deref());
    let cache_key = (game_id, force_live);

    if !nocache {
        if let Some(hit) = state.game_bundle_cache.get(&cache_key).await {
            let ttl = if hit.is_final_supabase {
                BUNDLE_TTL_FINAL
            } else {
                BUNDLE_TTL_LIVE
            };
            if hit.fetched_at.elapsed() < ttl {
                return json_arc_response(&hit.payload);
            }
        }
    }

    let (players_dir, sched_game) = tokio::join!(
        load_players_dir(state.duckdb.as_deref(), &state.supabase),
        state.schedule.find_game(game_id)
    );

    let (pbp_rows, lineup_rows, tg_rows, zt_rows, shift_rows) = if !force_live {
        if let Some(db) = state.duckdb.as_deref() {
            let gid_param = SqlParam::Int(game_id as i64);
            let (pbp, lu, tg, zt, sh) = tokio::join!(
                db.query_json_rows(
                    "SELECT * FROM pwhl_pbp WHERE game_id = ? ORDER BY event_id ASC",
                    vec![gid_param.clone()],
                ),
                db.query_json_rows(
                    "SELECT * FROM pwhl_lineups WHERE game_id = ?",
                    vec![gid_param.clone()],
                ),
                db.query_json_rows(
                    "SELECT * FROM pwhl_tracked_games WHERE game_id = ?",
                    vec![gid_param.clone()],
                ),
                db.query_json_rows(
                    "SELECT * FROM pwhl_zone_time_players WHERE game_id = ?",
                    vec![gid_param.clone()],
                ),
                db.query_json_rows(
                    "SELECT * FROM pwhl_shifts WHERE game_id = ? ORDER BY period ASC, shift_index ASC",
                    vec![gid_param],
                ),
            );
            (
                pbp.unwrap_or_default(),
                lu.unwrap_or_default(),
                tg.unwrap_or_default(),
                zt.unwrap_or_default(),
                sh.unwrap_or_default(),
            )
        } else if state.supabase.is_configured() {
            let gid_eq = format!("eq.{game_id}");
            let pbp_params = [
                ("game_id", gid_eq.as_str()),
                ("select", "*"),
                ("order", "event_id.asc"),
            ];
            let lu_params = [("game_id", gid_eq.as_str()), ("select", "*")];
            let tg_params = [("game_id", gid_eq.as_str()), ("select", "*")];
            let zt_params = [("game_id", gid_eq.as_str()), ("select", "*")];
            let sh_params = [
                ("game_id", gid_eq.as_str()),
                ("select", "*"),
                ("order", "period.asc,shift_index.asc"),
            ];

            let (pbp, lu, tg, zt, sh) = tokio::join!(
                state
                    .supabase
                    .fetch_all::<Value, _, _>("pwhl_pbp", &pbp_params),
                state
                    .supabase
                    .fetch_all::<Value, _, _>("pwhl_lineups", &lu_params),
                state
                    .supabase
                    .fetch_all::<Value, _, _>("pwhl_tracked_games", &tg_params),
                state
                    .supabase
                    .fetch_all::<Value, _, _>("pwhl_zone_time_players", &zt_params),
                state
                    .supabase
                    .fetch_all::<Value, _, _>("pwhl_shifts", &sh_params),
            );
            (
                pbp.unwrap_or_default(),
                lu.unwrap_or_default(),
                tg.unwrap_or_default(),
                zt.unwrap_or_default(),
                sh.unwrap_or_default(),
            )
        } else {
            (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new())
        }
    } else {
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new())
    };

    let bundle = if !pbp_rows.is_empty() || !lineup_rows.is_empty() {
        build_supabase_bundle(
            &state,
            game_id,
            &pbp_rows,
            &lineup_rows,
            &tg_rows,
            &zt_rows,
            &shift_rows,
            sched_game.as_ref(),
            &players_dir,
        )
    } else {
        build_live_api_bundle(&state, game_id, sched_game.as_ref(), &players_dir).await
    };

    let meta = bundle.get("meta");
    let is_final_supabase = meta
        .and_then(|m| m.get("source"))
        .and_then(Value::as_str)
        == Some("supabase")
        && meta
            .and_then(|m| m.get("status"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .starts_with("Final");

    let payload = Arc::new(bundle);
    state
        .game_bundle_cache
        .insert(
            cache_key,
            CachedGameBundle {
                fetched_at: Instant::now(),
                is_final_supabase,
                payload: Arc::clone(&payload),
            },
        )
        .await;

    json_arc_response(&payload)
}

fn json_arc_response(payload: &Arc<Value>) -> Response {
    match serde_json::to_vec(payload.as_ref()) {
        Ok(bytes) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            bytes,
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(header::CONTENT_TYPE, "application/json")],
            format!(r#"{{"error":"{err}"}}"#),
        )
            .into_response(),
    }
}

// ============================================================================
// Normalization & Stats Helpers
// ============================================================================

fn resolve_team(raw: &str, teams: &TeamDirectory) -> (String, String, String) {
    let s = raw.trim();
    if s.is_empty() {
        return (String::new(), String::new(), String::new());
    }
    if let Some(t) = teams.resolve(s) {
        return (t.name.clone(), t.team_code.clone(), t.logo.clone());
    }
    let code: String = s.chars().take(3).collect::<String>().to_uppercase();
    (s.to_string(), code, String::new())
}

fn parse_clock_seconds(ts: &str) -> i32 {
    let s = ts.trim();
    let Some((mm, ss)) = s.split_once(':') else {
        return 0;
    };
    let Ok(m) = mm.trim().parse::<i32>() else {
        return 0;
    };
    let Ok(sec) = ss.trim().parse::<i32>() else {
        return 0;
    };
    (m * 60 + sec).max(0)
}

fn period_num(period: &str) -> Option<i32> {
    let s = period.trim().to_uppercase();
    if s.is_empty() {
        return Some(1);
    }
    if s == "SO" || s == "SHOOTOUT" {
        return None;
    }
    if let Some(suffix) = s.strip_prefix("OT") {
        let suf = suffix.trim();
        let n = suf.parse::<i32>().unwrap_or(1);
        return Some(3 + n);
    }
    if let Ok(n) = s.parse::<i32>() {
        return Some(n);
    }
    static DIGITS_RE: OnceLock<Regex> = OnceLock::new();
    let re = DIGITS_RE.get_or_init(|| Regex::new(r"(\d+)").expect("valid regex"));
    re.captures(&s)
        .and_then(|c| c.get(1))
        .and_then(|m| m.as_str().parse::<i32>().ok())
        .or(Some(1))
}

fn compute_game_sec(period: &str, timestamp: &str) -> Option<i32> {
    let pnum = period_num(period)?;
    let sec = parse_clock_seconds(timestamp);
    if pnum <= 3 {
        Some((pnum - 1) * 1200 + sec.min(1200))
    } else {
        Some(3600 + (pnum - 4) * 1200 + sec)
    }
}

fn split_names_list(val: Option<&Value>) -> Vec<String> {
    match val {
        Some(Value::Array(arr)) => arr
            .iter()
            .map(|x| val_str(Some(x)).trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        Some(v) => {
            let s = val_str(Some(v)).trim().to_string();
            if s.is_empty() {
                Vec::new()
            } else {
                s.split(" - ")
                    .map(str::trim)
                    .filter(|p| !p.is_empty())
                    .map(String::from)
                    .collect()
            }
        }
        None => Vec::new(),
    }
}

fn parse_int_score(val: Option<&str>) -> Option<i32> {
    let s = val?.trim();
    if s.is_empty() || matches!(s, "-" | "\u{2014}" | "N/A") {
        return None;
    }
    s.parse::<i32>().ok()
}

fn normalize_date(raw_date: &str, season: &str) -> String {
    let s = raw_date.trim();
    if s.is_empty() {
        return String::new();
    }
    static ISO_RE: OnceLock<Regex> = OnceLock::new();
    let iso_re =
        ISO_RE.get_or_init(|| Regex::new(r"^(\d{4})-(\d{2})-(\d{2})").expect("valid iso regex"));
    if let Some(cap) = iso_re.captures(s) {
        return format!("{}-{}-{}", &cap[1], &cap[2], &cap[3]);
    }

    static MON_RE: OnceLock<Regex> = OnceLock::new();
    let mon_re =
        MON_RE.get_or_init(|| Regex::new(r"([A-Za-z]+)\s+(\d{1,2})").expect("valid month regex"));
    if let Some(cap) = mon_re.captures(s) {
        let mo = match cap[1].to_ascii_lowercase().as_str() {
            "jan" | "january" => Some(1),
            "feb" | "february" => Some(2),
            "mar" | "march" => Some(3),
            "apr" | "april" => Some(4),
            "may" => Some(5),
            "jun" | "june" => Some(6),
            "jul" | "july" => Some(7),
            "aug" | "august" => Some(8),
            "sep" | "sept" | "september" => Some(9),
            "oct" | "october" => Some(10),
            "nov" | "november" => Some(11),
            "dec" | "december" => Some(12),
            _ => None,
        };
        if let Some(month) = mo {
            let day: u32 = cap[2].parse().unwrap_or(1);
            let yrs: Vec<i32> = season
                .split('/')
                .filter_map(|p| p.trim().parse::<i32>().ok())
                .collect();
            let yr = if yrs.len() == 2 {
                if month >= 8 {
                    yrs[0]
                } else {
                    yrs[1]
                }
            } else {
                *yrs.first().unwrap_or(&2025)
            };
            return format!("{yr:04}-{month:02}-{day:02}");
        }
    }
    s.to_string()
}

fn toi_to_sec(val: Option<&Value>) -> i32 {
    let Some(v) = val else {
        return 0;
    };
    if let Some(n) = v.as_f64() {
        return (n.round() as i32).max(0);
    }
    let s = val_str(Some(v)).trim().to_string();
    if s.is_empty() {
        return 0;
    }
    if s.contains(':') {
        let parts: Vec<&str> = s.split(':').collect();
        if parts.len() == 2 {
            if let (Ok(m), Ok(sec)) = (parts[0].parse::<i32>(), parts[1].parse::<i32>()) {
                return (m * 60 + sec).max(0);
            }
            return 0;
        }
        if parts.len() == 3 {
            if let (Ok(h), Ok(m), Ok(sec)) = (
                parts[0].parse::<i32>(),
                parts[1].parse::<i32>(),
                parts[2].parse::<i32>(),
            ) {
                return (h * 3600 + m * 60 + sec).max(0);
            }
            return 0;
        }
    }
    s.parse::<f64>().map(|f| (f as i32).max(0)).unwrap_or(0)
}

#[derive(Debug, Default, Clone)]
struct SkaterEvStats {
    g: i32,
    a: i32,
    p: i32,
    shots: i32,
    misses: i32,
    blocks: i32,
    ixg: f64,
    pim: i32,
}

#[derive(Debug, Default, Clone)]
struct GoalieEvStats {
    sa: i32,
    ga: i32,
    sv: i32,
    xga: f64,
    gsax: f64,
    sv_pct: Option<f64>,
}

fn compute_player_event_stats(
    events: &[Value],
) -> (
    HashMap<(String, String), SkaterEvStats>,
    HashMap<(String, String), GoalieEvStats>,
) {
    let mut sk: HashMap<(String, String), SkaterEvStats> = HashMap::new();
    let mut gl: HashMap<(String, String), GoalieEvStats> = HashMap::new();

    for ev in events {
        let etype = ev.get("event").and_then(Value::as_str).unwrap_or("");
        let team = ev.get("team").and_then(Value::as_str).unwrap_or("");
        let opp = ev.get("opponent").and_then(Value::as_str).unwrap_or("");
        let p1 = ev.get("p1_name").and_then(Value::as_str).unwrap_or("");
        let p2 = ev.get("p2_name").and_then(Value::as_str).unwrap_or("");
        let p3 = ev.get("p3_name").and_then(Value::as_str).unwrap_or("");
        let goalie = ev.get("goalie_name").and_then(Value::as_str).unwrap_or("");
        let xg = ev.get("xg").and_then(Value::as_f64);

        if matches!(etype, "Goal" | "Shot" | "Miss" | "Block" | "Penaltyshot") {
            if !p1.is_empty() && !team.is_empty() {
                let r = sk
                    .entry((norm_name(team), norm_name(p1)))
                    .or_default();
                match etype {
                    "Goal" => {
                        r.g += 1;
                        r.p += 1;
                        r.shots += 1;
                    }
                    "Shot" | "Penaltyshot" => {
                        r.shots += 1;
                    }
                    "Miss" => {
                        r.misses += 1;
                    }
                    "Block" => {
                        r.blocks += 1;
                    }
                    _ => {}
                }
                if matches!(etype, "Goal" | "Shot" | "Miss" | "Penaltyshot") {
                    if let Some(xv) = xg {
                        r.ixg += xv;
                    }
                }
            }
            if etype == "Goal" && !team.is_empty() {
                if !p2.is_empty() {
                    let r2 = sk
                        .entry((norm_name(team), norm_name(p2)))
                        .or_default();
                    r2.a += 1;
                    r2.p += 1;
                }
                if !p3.is_empty() {
                    let r3 = sk
                        .entry((norm_name(team), norm_name(p3)))
                        .or_default();
                    r3.a += 1;
                    r3.p += 1;
                }
            }

            // Goalie stats strictly exclude Block (and Miss) events!
            if matches!(etype, "Goal" | "Shot" | "Penaltyshot")
                && !goalie.is_empty()
                && !opp.is_empty()
            {
                let gr = gl
                    .entry((norm_name(opp), norm_name(goalie)))
                    .or_default();
                gr.sa += 1;
                if etype == "Goal" {
                    gr.ga += 1;
                } else {
                    gr.sv += 1;
                }
                if let Some(xv) = xg {
                    gr.xga += xv;
                }
            }
        } else if etype == "Penalty" && !p1.is_empty() && !team.is_empty() {
            sk.entry((norm_name(team), norm_name(p1)))
                .or_default()
                .pim += 2;
        }
    }

    for r in sk.values_mut() {
        r.ixg = round_n(r.ixg, 2);
    }
    for gr in gl.values_mut() {
        gr.xga = round_n(gr.xga, 2);
        gr.gsax = round_n(gr.xga - (gr.ga as f64), 2);
        gr.sv_pct = if gr.sa > 0 {
            Some(round_n((gr.sv as f64) / (gr.sa as f64) * 100.0, 1))
        } else {
            None
        };
    }

    (sk, gl)
}

fn is_def_pos(pos: &str) -> bool {
    matches!(pos, "LD" | "RD" | "D")
}

fn pos_order_fwd(pos: &str) -> i32 {
    match pos {
        "LW" | "L" => 0,
        "C" => 1,
        "F" => 2,
        "RW" | "R" => 3,
        _ => 9,
    }
}

fn pos_order_def(pos: &str) -> i32 {
    match pos {
        "LD" => 0,
        "D" => 1,
        "RD" => 2,
        _ => 9,
    }
}

fn unit_num(unit: &str, prefix: char) -> Option<i32> {
    let mut chars = unit.chars();
    let first = chars.next()?;
    if !first.eq_ignore_ascii_case(&prefix) {
        return None;
    }
    let rest: &str = chars.as_str();
    if rest.is_empty() || !rest.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    rest.parse::<i32>().ok()
}

fn jersey_int(p: &Value) -> i32 {
    p.get("jersey")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<i32>().ok())
        .unwrap_or(999)
}

fn card_toi_sec(p: &Value) -> i64 {
    p.get("toi_sec").and_then(Value::as_i64).unwrap_or(0)
}

fn card_sa(p: &Value) -> i64 {
    p.get("sa").and_then(Value::as_i64).unwrap_or(0)
}

fn card_unit(p: &Value) -> String {
    p.get("unit")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_uppercase()
}

fn card_pos(p: &Value) -> &str {
    p.get("position").and_then(Value::as_str).unwrap_or("")
}

fn card_name(p: &Value) -> &str {
    p.get("name").and_then(Value::as_str).unwrap_or("")
}

fn organize_team_lineup(
    players: Vec<Value>,
    has_combos: bool,
    team: &str,
    code: &str,
    logo: &str,
) -> Value {
    let mut goalies: Vec<Value> = Vec::new();
    let mut skaters: Vec<Value> = Vec::new();

    for p in players {
        if card_pos(&p) == "G" || card_unit(&p).starts_with('G') {
            goalies.push(p);
        } else {
            skaters.push(p);
        }
    }

    goalies.sort_by(|a, b| {
        let ua = card_unit(a);
        let ub = card_unit(b);
        let ra = if ua == "G1" {
            0
        } else if ua == "G2" {
            1
        } else {
            2
        };
        let rb = if ub == "G1" {
            0
        } else if ub == "G2" {
            1
        } else {
            2
        };
        (ra, -card_toi_sec(a), -card_sa(a), jersey_int(a)).cmp(&(
            rb,
            -card_toi_sec(b),
            -card_sa(b),
            jersey_int(b),
        ))
    });

    let mut defense_all: Vec<Value> = Vec::new();
    let mut forwards_all: Vec<Value> = Vec::new();
    for p in &skaters {
        if is_def_pos(card_pos(p)) || card_unit(p).starts_with('D') {
            defense_all.push(p.clone());
        } else {
            forwards_all.push(p.clone());
        }
    }
    defense_all.sort_by(|a, b| {
        (-card_toi_sec(a), jersey_int(a), card_name(a)).cmp(&(
            -card_toi_sec(b),
            jersey_int(b),
            card_name(b),
        ))
    });
    forwards_all.sort_by(|a, b| {
        (-card_toi_sec(a), jersey_int(a), card_name(a)).cmp(&(
            -card_toi_sec(b),
            jersey_int(b),
            card_name(b),
        ))
    });

    let mut forward_lines: Vec<Value> = Vec::new();
    let mut defense_pairs: Vec<Value> = Vec::new();
    let mut extras: Vec<Value> = Vec::new();

    if has_combos {
        let mut fwd_groups: HashMap<String, Vec<Value>> = HashMap::new();
        let mut def_groups: HashMap<String, Vec<Value>> = HashMap::new();

        for p in skaters {
            let u = card_unit(&p);
            if unit_num(&u, 'F').is_some() {
                fwd_groups.entry(u).or_default().push(p);
            } else if unit_num(&u, 'D').is_some() {
                def_groups.entry(u).or_default().push(p);
            } else {
                extras.push(p);
            }
        }

        let mut f_keys: Vec<String> = fwd_groups.keys().cloned().collect();
        f_keys.sort_by(|a, b| {
            (unit_num(a, 'F').unwrap_or(99), a.as_str())
                .cmp(&(unit_num(b, 'F').unwrap_or(99), b.as_str()))
        });
        for u in f_keys {
            if let Some(mut members) = fwd_groups.remove(&u) {
                members.sort_by(|a, b| {
                    (pos_order_fwd(card_pos(a)), -card_toi_sec(a))
                        .cmp(&(pos_order_fwd(card_pos(b)), -card_toi_sec(b)))
                });
                let suffix = u.strip_prefix('F').unwrap_or("");
                forward_lines.push(json!({
                    "unit": u,
                    "label": format!("Line {suffix}"),
                    "players": members,
                }));
            }
        }

        let mut d_keys: Vec<String> = def_groups.keys().cloned().collect();
        d_keys.sort_by(|a, b| {
            (unit_num(a, 'D').unwrap_or(99), a.as_str())
                .cmp(&(unit_num(b, 'D').unwrap_or(99), b.as_str()))
        });
        for u in d_keys {
            if let Some(mut members) = def_groups.remove(&u) {
                members.sort_by(|a, b| {
                    (pos_order_def(card_pos(a)), -card_toi_sec(a))
                        .cmp(&(pos_order_def(card_pos(b)), -card_toi_sec(b)))
                });
                let suffix = u.strip_prefix('D').unwrap_or("");
                defense_pairs.push(json!({
                    "unit": u,
                    "label": format!("Pair {suffix}"),
                    "players": members,
                }));
            }
        }

        extras.sort_by(|a, b| {
            (-card_toi_sec(a), jersey_int(a)).cmp(&(-card_toi_sec(b), jersey_int(b)))
        });
    }

    let eff_has_combos = has_combos && (!forward_lines.is_empty() || !defense_pairs.is_empty());

    json!({
        "team": team,
        "code": code,
        "logo": logo,
        "has_combos": eff_has_combos,
        "forward_lines": forward_lines,
        "defense_pairs": defense_pairs,
        "goalies": goalies,
        "extras": extras,
        "defense": defense_all,
        "forwards": forwards_all,
    })
}

// ============================================================================
// Primary Path: Supabase Bundle Builder
// ============================================================================

#[allow(clippy::too_many_arguments)]
fn build_supabase_bundle(
    state: &AppState,
    game_id: i32,
    pbp_rows: &[Value],
    lineup_rows: &[Value],
    tg_rows: &[Value],
    zt_rows: &[Value],
    shift_rows: &[Value],
    sched_game: Option<&ScheduleGame>,
    players_dir: &PlayersDir,
) -> Value {
    let tg = tg_rows.first();
    let first_pbp = pbp_rows.first();
    let first_lu = lineup_rows.first();

    let raw_home = first_non_empty(&[
        sched_game.map(|g| g.home_team.as_str()),
        tg.and_then(|r| r.get("home_team")).and_then(Value::as_str),
        first_pbp
            .and_then(|r| r.get("team_home"))
            .and_then(Value::as_str),
        lineup_rows
            .iter()
            .find(|r| {
                r.get("venue")
                    .and_then(Value::as_str)
                    .is_some_and(|v| v.eq_ignore_ascii_case("home"))
            })
            .and_then(|r| r.get("team"))
            .and_then(Value::as_str),
    ]);
    let raw_away = first_non_empty(&[
        sched_game.map(|g| g.away_team.as_str()),
        tg.and_then(|r| r.get("away_team")).and_then(Value::as_str),
        first_pbp
            .and_then(|r| r.get("team_away"))
            .and_then(Value::as_str),
        lineup_rows
            .iter()
            .find(|r| {
                r.get("venue")
                    .and_then(Value::as_str)
                    .is_some_and(|v| v.eq_ignore_ascii_case("away"))
            })
            .and_then(|r| r.get("team"))
            .and_then(Value::as_str),
    ]);

    let (home_team, home_code, mut home_logo) = resolve_team(&raw_home, &state.teams);
    let (away_team, away_code, mut away_logo) = resolve_team(&raw_away, &state.teams);

    if let Some(sg) = sched_game {
        if !sg.home_team_logo.is_empty() {
            home_logo = abs_asset_url(&sg.home_team_logo);
        }
        if !sg.away_team_logo.is_empty() {
            away_logo = abs_asset_url(&sg.away_team_logo);
        }
    }

    let season = first_non_empty(&[
        sched_game.map(|g| g.season_year.as_str()),
        tg.and_then(|r| r.get("season")).and_then(Value::as_str),
        first_pbp
            .and_then(|r| r.get("season"))
            .and_then(Value::as_str),
        first_lu
            .and_then(|r| r.get("season"))
            .and_then(Value::as_str),
    ]);
    let state_str = first_non_empty(&[
        sched_game.map(|g| g.season_state.as_str()),
        tg.and_then(|r| r.get("state")).and_then(Value::as_str),
        first_pbp
            .and_then(|r| r.get("state"))
            .and_then(Value::as_str),
        first_lu
            .and_then(|r| r.get("state"))
            .and_then(Value::as_str),
    ]);
    let raw_date = first_non_empty(&[
        sched_game.map(|g| {
            if !g.full_date.is_empty() {
                g.full_date.as_str()
            } else {
                g.date.as_str()
            }
        }),
        tg.and_then(|r| r.get("game_date")).and_then(Value::as_str),
        first_pbp
            .and_then(|r| r.get("game_date"))
            .and_then(Value::as_str),
        first_lu
            .and_then(|r| r.get("game_date"))
            .and_then(Value::as_str),
    ]);
    let date_str = normalize_date(&raw_date, &season);

    // Goalie lookup by (venue, jersey)
    let mut goalie_by_venue_num: HashMap<(&'static str, String), String> = HashMap::new();
    for lr in lineup_rows {
        let pos = val_str(lr.get("position")).trim().to_uppercase();
        if pos == "G" {
            let ven = if val_str(lr.get("venue")).eq_ignore_ascii_case("home") {
                "Home"
            } else {
                "Away"
            };
            let num = val_str(lr.get("number")).trim().to_string();
            let nm = val_str(lr.get("name")).trim().to_string();
            if !num.is_empty() && !nm.is_empty() {
                goalie_by_venue_num.insert((ven, num), nm);
            }
        }
    }

    // Normalize events
    let mut events: Vec<Value> = Vec::with_capacity(pbp_rows.len());
    let mut has_video = false;
    let mut has_on_ice = false;
    let mut has_xg = false;
    let mut default_vid_url = tg
        .map(|r| val_str(r.get("pbp_video_url")))
        .unwrap_or_default();

    let home_norm = norm_name(&home_team);

    for (idx, r) in pbp_rows.iter().enumerate() {
        let ev_type = val_str(r.get("event")).trim().to_string();
        let ev_team_raw = val_str(r.get("team"));
        let (ev_team, _, _) = resolve_team(&ev_team_raw, &state.teams);
        let mut venue = val_str(r.get("venue")).trim().to_string();
        if venue.is_empty() && !ev_team.is_empty() {
            venue = if norm_name(&ev_team) == home_norm {
                "Home".to_string()
            } else {
                "Away".to_string()
            };
        }
        let opp_team = if venue == "Home" {
            away_team.clone()
        } else {
            home_team.clone()
        };

        let home_pl = split_names_list(r.get("home_players_names"));
        let away_pl = split_names_list(r.get("away_players_names"));
        if !home_pl.is_empty() || !away_pl.is_empty() {
            has_on_ice = true;
        }

        let hg_num = val_str(r.get("home_goalie")).trim().to_string();
        let ag_num = val_str(r.get("away_goalie")).trim().to_string();
        let mut hg_name = if !hg_num.is_empty() {
            goalie_by_venue_num
                .get(&("Home", hg_num))
                .cloned()
                .unwrap_or_default()
        } else {
            String::new()
        };
        let mut ag_name = if !ag_num.is_empty() {
            goalie_by_venue_num
                .get(&("Away", ag_num))
                .cloned()
                .unwrap_or_default()
        } else {
            String::new()
        };
        let r_goalie_name = val_str(r.get("goalie_name")).trim().to_string();
        if hg_name.is_empty() && venue == "Away" && !r_goalie_name.is_empty() {
            hg_name = r_goalie_name.clone();
        }
        if ag_name.is_empty() && venue == "Home" && !r_goalie_name.is_empty() {
            ag_name = r_goalie_name.clone();
        }

        let xg_val = val_f64(r.get("xg"));
        if xg_val.is_some() {
            has_xg = true;
        }

        let r_vid_url = val_str(r.get("video_url")).trim().to_string();
        let vid_url = if !r_vid_url.is_empty() {
            r_vid_url
        } else {
            default_vid_url.clone()
        };
        let vid_time = val_f64(r.get("video_time"));
        let vid_id = extract_yt_id(&vid_url);
        if !vid_id.is_empty() && vid_time.is_some() {
            has_video = true;
        }
        if default_vid_url.is_empty() && !vid_url.is_empty() {
            default_vid_url = vid_url.clone();
        }

        let period_raw = val_str(r.get("period")).trim().to_string();
        let period = if period_raw.is_empty() {
            "1".to_string()
        } else {
            period_raw
        };
        let ts_raw = val_str(r.get("timestamp")).trim().to_string();
        let ts = if ts_raw.is_empty() {
            "0:00".to_string()
        } else {
            ts_raw
        };
        let x_val = val_f64(r.get("x"));
        let y_val = val_f64(r.get("y"));
        let mut box_id = val_str(r.get("box_id")).trim().to_string();
        if box_id.is_empty() && x_val.is_some() && y_val.is_some() {
            box_id = assign_box_id(state, x_val, y_val);
        }

        let event_id = match r.get("event_id") {
            Some(v) if !v.is_null() && v.as_i64() != Some(0) && v.as_str() != Some("") => {
                v.clone()
            }
            _ => Value::from((idx + 1) as i64),
        };
        let strength_raw = val_str(r.get("strength")).trim().to_string();
        let strength = if strength_raw.is_empty() {
            "5v5".to_string()
        } else {
            strength_raw
        };
        let score_state_raw = val_str(r.get("score_state")).trim().to_string();
        let score_state = if score_state_raw.is_empty() {
            "0".to_string()
        } else {
            score_state_raw
        };

        events.push(json!({
            "event_id": event_id,
            "period": period,
            "timestamp": ts,
            "game_sec": compute_game_sec(&period, &ts),
            "event": ev_type,
            "team": ev_team,
            "opponent": opp_team,
            "venue": venue,
            "strength": strength,
            "score_state": score_state,
            "p1_no": val_str(r.get("p1_no")).trim(),
            "p1_name": val_str(r.get("p1_name")).trim(),
            "p2_no": val_str(r.get("p2_no")).trim(),
            "p2_name": val_str(r.get("p2_name")).trim(),
            "p3_no": val_str(r.get("p3_no")).trim(),
            "p3_name": val_str(r.get("p3_name")).trim(),
            "g_no": val_str(r.get("g_no")).trim(),
            "goalie_name": r_goalie_name,
            "home_players": home_pl,
            "away_players": away_pl,
            "home_goalie": hg_name,
            "away_goalie": ag_name,
            "x": x_val,
            "y": y_val,
            "xg": xg_val,
            "box_id": box_id,
            "video_time": vid_time,
            "video_url": vid_url,
            "video_id": vid_id,
        }));
    }

    // Score & status
    let mut home_score = parse_int_score(sched_game.map(|g| g.home_score.as_str()));
    let mut away_score = parse_int_score(sched_game.map(|g| g.away_score.as_str()));
    if (home_score.is_none() || away_score.is_none()) && !events.is_empty() {
        let mut hs = events
            .iter()
            .filter(|e| {
                e.get("event").and_then(Value::as_str) == Some("Goal")
                    && e.get("venue").and_then(Value::as_str) == Some("Home")
            })
            .count() as i32;
        let mut aws = events
            .iter()
            .filter(|e| {
                e.get("event").and_then(Value::as_str) == Some("Goal")
                    && e.get("venue").and_then(Value::as_str) == Some("Away")
            })
            .count() as i32;
        let so_h = events
            .iter()
            .filter(|e| {
                e.get("event").and_then(Value::as_str) == Some("SO_goal")
                    && e.get("venue").and_then(Value::as_str) == Some("Home")
            })
            .count();
        let so_a = events
            .iter()
            .filter(|e| {
                e.get("event").and_then(Value::as_str) == Some("SO_goal")
                    && e.get("venue").and_then(Value::as_str) == Some("Away")
            })
            .count();
        if hs == aws && (so_h > 0 || so_a > 0) {
            if so_h > so_a {
                hs += 1;
            } else if so_a > so_h {
                aws += 1;
            }
        }
        home_score = Some(hs);
        away_score = Some(aws);
    }

    let mut status = sched_game
        .map(|g| g.status.trim().to_string())
        .unwrap_or_default();
    if status.is_empty() {
        if events.iter().any(|e| {
            matches!(
                e.get("event").and_then(Value::as_str),
                Some("SO_goal" | "SO_miss")
            ) || e.get("period").and_then(Value::as_str) == Some("SO")
        }) {
            status = "Final SO".to_string();
        } else if events
            .iter()
            .any(|e| period_num(e.get("period").and_then(Value::as_str).unwrap_or("")) == Some(4))
        {
            status = "Final OT".to_string();
        } else if !events.is_empty() {
            status = "Final".to_string();
        }
    }

    // Zone-time lookups
    let mut zt_by_key: HashMap<(String, String), &Value> = HashMap::new();
    let mut zt_by_pid: HashMap<String, &Value> = HashMap::new();
    for z in zt_rows {
        let (tname, _, _) = resolve_team(&val_str(z.get("team")), &state.teams);
        let nm = val_str(z.get("name")).trim().to_string();
        let pid_s = val_str(z.get("player_id")).trim().to_string();
        if !tname.is_empty() && !nm.is_empty() {
            zt_by_key.insert((norm_name(&tname), norm_name(&nm)), z);
        }
        if !pid_s.is_empty() {
            zt_by_pid.insert(pid_s, z);
        }
    }

    let (sk_stats, gl_stats) = compute_player_event_stats(&events);

    let mut home_cards: Vec<Value> = Vec::new();
    let mut away_cards: Vec<Value> = Vec::new();
    let mut seen_home: HashSet<String> = HashSet::new();
    let mut seen_away: HashSet<String> = HashSet::new();

    for lr in lineup_rows {
        let is_home = val_str(lr.get("venue")).eq_ignore_ascii_case("home");
        let ven = if is_home { "Home" } else { "Away" };
        let tname = if is_home { &home_team } else { &away_team };
        let nm = val_str(lr.get("name")).trim().to_string();
        if nm.is_empty() {
            continue;
        }
        let nn = norm_name(&nm);
        if is_home {
            seen_home.insert(nn.clone());
        } else {
            seen_away.insert(nn.clone());
        }

        let z = zt_by_key.get(&(norm_name(tname), nn.clone())).copied();
        let pr = players_dir.by_norm.get(&nn);
        let pid_s = first_non_empty(&[
            z.map(|zv| val_str(zv.get("player_id"))).as_deref(),
            pr.map(|p| p.player_id.as_str()),
        ]);
        let headshot = if !pid_s.is_empty() && pid_s.chars().all(|c| c.is_ascii_digit()) {
            format!("https://assets.leaguestat.com/pwhl/120x160/{pid_s}.jpg")
        } else {
            pr.map(|p| p.headshot.clone()).unwrap_or_default()
        };
        let pos = first_non_empty(&[
            z.map(|zv| val_str(zv.get("position"))).as_deref(),
            Some(val_str(lr.get("position")).as_str()),
            pr.map(|p| p.position.as_str()),
        ])
        .to_uppercase();
        let jersey = first_non_empty(&[
            Some(val_str(lr.get("number")).as_str()),
            z.map(|zv| val_str(zv.get("number"))).as_deref(),
            pr.map(|p| p.jersey.as_str()),
        ]);
        let unit = z
            .map(|zv| val_str(zv.get("unit")).trim().to_uppercase())
            .unwrap_or_default();
        let toi_sec = toi_to_sec(lr.get("toi"));
        let toi_min = if toi_sec > 0 {
            round_n((toi_sec as f64) / 60.0, 1)
        } else {
            0.0
        };

        let sstat = sk_stats.get(&(norm_name(tname), nn.clone()));
        let gstat = gl_stats.get(&(norm_name(tname), nn));

        let card = json!({
            "player_id": pid_s,
            "name": nm,
            "team": tname,
            "venue": ven,
            "jersey": jersey,
            "position": pos,
            "unit": unit,
            "toi_sec": toi_sec,
            "toi_min": toi_min,
            "headshot": headshot,
            "oz_s": z.and_then(|zv| val_f64(zv.get("oz_s"))),
            "nz_s": z.and_then(|zv| val_f64(zv.get("nz_s"))),
            "dz_s": z.and_then(|zv| val_f64(zv.get("dz_s"))),
            "oz_pct": z.and_then(|zv| val_f64(zv.get("oz_pct"))),
            "nz_pct": z.and_then(|zv| val_f64(zv.get("nz_pct"))),
            "dz_pct": z.and_then(|zv| val_f64(zv.get("dz_pct"))),
            "ev5v5_live_s": z.and_then(|zv| val_f64(zv.get("ev5v5_live_s"))),
            "ev5v5_oz_pct": z.and_then(|zv| val_f64(zv.get("ev5v5_oz_pct"))),
            "ev5v5_dz_pct": z.and_then(|zv| val_f64(zv.get("ev5v5_dz_pct"))),
            "g": sstat.map(|s| s.g).unwrap_or(0),
            "a": sstat.map(|s| s.a).unwrap_or(0),
            "p": sstat.map(|s| s.p).unwrap_or(0),
            "shots": sstat.map(|s| s.shots).unwrap_or(0),
            "ixg": sstat.map(|s| s.ixg).unwrap_or(0.0),
            "blocks": sstat.map(|s| s.blocks).unwrap_or(0),
            "pim": sstat.map(|s| s.pim).unwrap_or(0),
            "sa": gstat.map(|g| g.sa).unwrap_or(0),
            "ga": gstat.map(|g| g.ga).unwrap_or(0),
            "sv": gstat.map(|g| g.sv).unwrap_or(0),
            "sv_pct": gstat.and_then(|g| g.sv_pct),
            "xga": gstat.map(|g| g.xga).unwrap_or(0.0),
            "gsax": gstat.map(|g| g.gsax).unwrap_or(0.0),
        });
        if is_home {
            home_cards.push(card);
        } else {
            away_cards.push(card);
        }
    }

    // Players present in zone_time_players but missing from pwhl_lineups
    for z in zt_rows {
        let (tname, _, _) = resolve_team(&val_str(z.get("team")), &state.teams);
        let is_home = norm_name(&tname) == home_norm;
        let ven = if is_home { "Home" } else { "Away" };
        let nm = val_str(z.get("name")).trim().to_string();
        if nm.is_empty() {
            continue;
        }
        let nn = norm_name(&nm);
        let already = if is_home {
            seen_home.contains(&nn)
        } else {
            seen_away.contains(&nn)
        };
        if already {
            continue;
        }
        if is_home {
            seen_home.insert(nn.clone());
        } else {
            seen_away.insert(nn.clone());
        }

        let pr = players_dir.by_norm.get(&nn);
        let pid_s = first_non_empty(&[
            Some(val_str(z.get("player_id")).as_str()),
            pr.map(|p| p.player_id.as_str()),
        ]);
        let headshot = if !pid_s.is_empty() && pid_s.chars().all(|c| c.is_ascii_digit()) {
            format!("https://assets.leaguestat.com/pwhl/120x160/{pid_s}.jpg")
        } else {
            pr.map(|p| p.headshot.clone()).unwrap_or_default()
        };
        let live_s = val_f64(z.get("live_on_ice_s")).unwrap_or(0.0);
        let toi_sec = live_s.round() as i32;
        let toi_min = if live_s != 0.0 {
            round_n(live_s / 60.0, 1)
        } else {
            0.0
        };
        let sstat = sk_stats.get(&(norm_name(&tname), nn.clone()));
        let gstat = gl_stats.get(&(norm_name(&tname), nn));

        let card = json!({
            "player_id": pid_s,
            "name": nm,
            "team": tname,
            "venue": ven,
            "jersey": first_non_empty(&[
                Some(val_str(z.get("number")).as_str()),
                pr.map(|p| p.jersey.as_str()),
            ]),
            "position": first_non_empty(&[
                Some(val_str(z.get("position")).as_str()),
                pr.map(|p| p.position.as_str()),
            ]).to_uppercase(),
            "unit": val_str(z.get("unit")).trim().to_uppercase(),
            "toi_sec": toi_sec,
            "toi_min": toi_min,
            "headshot": headshot,
            "oz_s": val_f64(z.get("oz_s")),
            "nz_s": val_f64(z.get("nz_s")),
            "dz_s": val_f64(z.get("dz_s")),
            "oz_pct": val_f64(z.get("oz_pct")),
            "nz_pct": val_f64(z.get("nz_pct")),
            "dz_pct": val_f64(z.get("dz_pct")),
            "ev5v5_live_s": val_f64(z.get("ev5v5_live_s")),
            "ev5v5_oz_pct": val_f64(z.get("ev5v5_oz_pct")),
            "ev5v5_dz_pct": val_f64(z.get("ev5v5_dz_pct")),
            "g": sstat.map(|s| s.g).unwrap_or(0),
            "a": sstat.map(|s| s.a).unwrap_or(0),
            "p": sstat.map(|s| s.p).unwrap_or(0),
            "shots": sstat.map(|s| s.shots).unwrap_or(0),
            "ixg": sstat.map(|s| s.ixg).unwrap_or(0.0),
            "blocks": sstat.map(|s| s.blocks).unwrap_or(0),
            "pim": sstat.map(|s| s.pim).unwrap_or(0),
            "sa": gstat.map(|g| g.sa).unwrap_or(0),
            "ga": gstat.map(|g| g.ga).unwrap_or(0),
            "sv": gstat.map(|g| g.sv).unwrap_or(0),
            "sv_pct": gstat.and_then(|g| g.sv_pct),
            "xga": gstat.map(|g| g.xga).unwrap_or(0.0),
            "gsax": gstat.map(|g| g.gsax).unwrap_or(0.0),
        });
        if is_home {
            home_cards.push(card);
        } else {
            away_cards.push(card);
        }
    }

    let has_combos = zt_rows
        .iter()
        .any(|z| !val_str(z.get("unit")).trim().is_empty());
    let tracked = !tg_rows.is_empty() || !shift_rows.is_empty() || has_combos;

    let home_lu = organize_team_lineup(home_cards, has_combos, &home_team, &home_code, &home_logo);
    let away_lu = organize_team_lineup(away_cards, has_combos, &away_team, &away_code, &away_logo);

    // Shifts + shift_toi
    let mut shifts: Vec<Value> = Vec::with_capacity(shift_rows.len());
    let mut shift_toi: BTreeMap<String, BTreeMap<String, BTreeMap<String, f64>>> = BTreeMap::new();

    let mut add_shift_toi = |name: &str, bucket: &str, per_str: &str, dur: f64| {
        if name.is_empty() || dur <= 0.0 {
            return;
        }
        let d = shift_toi.entry(name.to_string()).or_default();
        for b_key in ["all", bucket] {
            let bm = d.entry(b_key.to_string()).or_insert_with(|| {
                let mut m = BTreeMap::new();
                m.insert("all".to_string(), 0.0);
                m
            });
            let cur_all = *bm.get("all").unwrap_or(&0.0);
            bm.insert("all".to_string(), round_n(cur_all + dur, 2));
            let cur_p = *bm.get(per_str).unwrap_or(&0.0);
            bm.insert(per_str.to_string(), round_n(cur_p + dur, 2));
        }
    };

    let default_yt_id = extract_yt_id(&default_vid_url);
    for sr in shift_rows {
        let (stname, _, _) = resolve_team(&val_str(sr.get("team")), &state.teams);
        let s_per_raw = val_str(sr.get("period")).trim().to_string();
        let s_per = if s_per_raw.is_empty() {
            "1".to_string()
        } else {
            s_per_raw
        };
        let s_str_raw = val_str(sr.get("strength_state")).trim().to_string();
        let s_str = if s_str_raw.is_empty() {
            "5v5".to_string()
        } else {
            s_str_raw
        };
        let dur = val_f64(sr.get("duration")).unwrap_or(0.0);
        let bucket = shift_bucket_str(&s_str);

        let mut pnames: Vec<String> = Vec::new();
        let pid_raw = val_str(sr.get("player_id"));
        for pid in pid_raw.split_whitespace() {
            let nm = zt_by_pid
                .get(pid)
                .map(|z| val_str(z.get("name")))
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    players_dir
                        .by_id
                        .get(pid)
                        .map(|p| p.name.clone())
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or_else(|| format!("#{pid}"));
            add_shift_toi(&nm, bucket, &s_per, dur);
            pnames.push(nm);
        }

        let gid_s = val_str(sr.get("goalie_id")).trim().to_string();
        let gname = if !gid_s.is_empty() {
            let nm = zt_by_pid
                .get(&gid_s)
                .map(|z| val_str(z.get("name")))
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    players_dir
                        .by_id
                        .get(&gid_s)
                        .map(|p| p.name.clone())
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or_else(|| format!("#{gid_s}"));
            add_shift_toi(&nm, bucket, &s_per, dur);
            nm
        } else {
            String::new()
        };

        let vs = val_f64(sr.get("video_start"));
        let ve = val_f64(sr.get("video_end"));
        if vs.is_some() && !default_yt_id.is_empty() {
            has_video = true;
        }

        shifts.push(json!({
            "shift_index": sr.get("shift_index").cloned().unwrap_or(Value::Null),
            "team": stname,
            "period": s_per,
            "strength_state": s_str,
            "duration": round_n(dur, 1),
            "players": pnames,
            "players_numbers": val_str(sr.get("players_numbers")).trim(),
            "goalie": gname,
            "video_start": vs,
            "video_end": ve,
            "video_id": if vs.is_some() { default_yt_id.as_str() } else { "" },
            "video_url": if vs.is_some() { default_vid_url.as_str() } else { "" },
        }));
    }

    let meta_has_combos = home_lu
        .get("has_combos")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || away_lu
            .get("has_combos")
            .and_then(Value::as_bool)
            .unwrap_or(false);

    json!({
        "meta": {
            "game_id": game_id,
            "date": date_str,
            "season": season,
            "state": state_str,
            "status": if status.is_empty() { "Final" } else { status.as_str() },
            "home_team": home_team,
            "away_team": away_team,
            "home_code": home_code,
            "away_code": away_code,
            "home_logo": home_logo,
            "away_logo": away_logo,
            "home_score": home_score,
            "away_score": away_score,
            "source": "supabase",
            "tracked": tracked,
            "has_combos": meta_has_combos,
            "has_video": has_video,
            "has_on_ice": has_on_ice,
            "has_xg": has_xg,
            "video_url": default_vid_url,
        },
        "lineups": {"away": away_lu, "home": home_lu},
        "events": events,
        "shifts": shifts,
        "shift_toi": shift_toi,
    })
}

// ============================================================================
// Fallback Path: HockeyTech Live API Bundle Builder
// ============================================================================

fn boolish(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().is_some_and(|f| f != 0.0),
        Some(Value::String(s)) => {
            matches!(
                s.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "y" | "t"
            )
        }
        _ => false,
    }
}

fn live_player_name(obj: Option<&Value>) -> String {
    let Some(m) = obj.and_then(Value::as_object) else {
        return String::new();
    };
    if let Some(n) = m.get("name").and_then(Value::as_str) {
        let t = n.trim();
        if !t.is_empty() {
            return t.to_string();
        }
    }
    let first = val_str(m.get("firstName"));
    let last = val_str(m.get("lastName"));
    format!("{first} {last}").trim().to_string()
}

fn live_player_no(obj: Option<&Value>) -> String {
    let Some(m) = obj.and_then(Value::as_object) else {
        return String::new();
    };
    for key in ["jerseyNumber", "jersey"] {
        if let Some(v) = m.get(key) {
            if v.is_null()
                || v.as_bool() == Some(false)
                || v.as_i64() == Some(0)
                || v.as_f64() == Some(0.0)
            {
                continue;
            }
            let s = val_str(Some(v)).trim().to_string();
            if !s.is_empty() && s != "0" {
                return s;
            }
        }
    }
    String::new()
}

async fn build_live_api_bundle(
    state: &AppState,
    game_id: i32,
    sched_game: Option<&ScheduleGame>,
    players_dir: &PlayersDir,
) -> Value {
    let (summary_opt, pbp_res) = tokio::join!(
        state.get_game_summary_cached(game_id),
        state.hockeytech.fetch_play_by_play(game_id)
    );

    let summary_val = summary_opt
        .as_deref()
        .cloned()
        .unwrap_or_else(|| json!({}));
    let raw_pbp: Vec<Value> = pbp_res
        .ok()
        .flatten()
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();

    let details = summary_val.get("details");
    let ht_sum = summary_val.get("homeTeam");
    let at_sum = summary_val.get("visitingTeam");

    let raw_home = first_non_empty(&[
        sched_game.map(|g| g.home_team.as_str()),
        ht_sum.and_then(|t| t.get("name")).and_then(Value::as_str),
    ]);
    let raw_away = first_non_empty(&[
        sched_game.map(|g| g.away_team.as_str()),
        at_sum.and_then(|t| t.get("name")).and_then(Value::as_str),
    ]);

    let (home_team, home_code, mut home_logo) = resolve_team(&raw_home, &state.teams);
    let (away_team, away_code, mut away_logo) = resolve_team(&raw_away, &state.teams);
    if let Some(sg) = sched_game {
        if !sg.home_team_logo.is_empty() {
            home_logo = abs_asset_url(&sg.home_team_logo);
        }
        if !sg.away_team_logo.is_empty() {
            away_logo = abs_asset_url(&sg.away_team_logo);
        }
    }

    let season = sched_game
        .map(|g| g.season_year.clone())
        .unwrap_or_default();
    let state_str = sched_game
        .map(|g| g.season_state.clone())
        .unwrap_or_default();
    let raw_date = first_non_empty(&[
        sched_game.map(|g| {
            if !g.full_date.is_empty() {
                g.full_date.as_str()
            } else {
                g.date.as_str()
            }
        }),
        details
            .and_then(|d| d.get("GameDateISO8601"))
            .and_then(Value::as_str),
        details.and_then(|d| d.get("date")).and_then(Value::as_str),
    ]);
    let date_str = normalize_date(&raw_date, &season);

    // Index player name -> team from live summary
    let mut player_team_by_norm: HashMap<String, String> = HashMap::new();
    for (side_opt, tname) in [(ht_sum, &home_team), (at_sum, &away_team)] {
        if let Some(side) = side_opt {
            for grp in ["goalies", "skaters"] {
                if let Some(arr) = side.get(grp).and_then(Value::as_array) {
                    for p in arr {
                        let nm = val_str(p.get("name")).trim().to_string();
                        if !nm.is_empty() {
                            player_team_by_norm.insert(norm_name(&nm), tname.clone());
                        }
                    }
                }
            }
        }
    }

    // Index shots by (period, time, team_id) for goal+shot deduplication
    let mut by_pt_shots: HashMap<(String, String, String), Vec<usize>> = HashMap::new();
    for (i, ev) in raw_pbp.iter().enumerate() {
        if val_str(ev.get("event")).eq_ignore_ascii_case("shot") {
            let d = ev.get("details");
            let per_obj = d.and_then(|x| x.get("period"));
            let per = first_non_empty(&[
                per_obj.map(|p| val_str(p.get("shortName"))).as_deref(),
                per_obj.map(|p| val_str(p.get("id"))).as_deref(),
                Some("1"),
            ]);
            let tstr = d.map(|x| val_str(x.get("time"))).unwrap_or_default();
            let stid = first_non_empty(&[
                d.map(|x| val_str(x.get("shooterTeamId"))).as_deref(),
                d.map(|x| val_str(x.get("teamId"))).as_deref(),
            ]);
            by_pt_shots.entry((per, tstr, stid)).or_default().push(i);
        }
    }

    let resolve_ev_team = |d: Option<&Value>, raw_ev: &str| -> String {
        if matches!(raw_ev, "blocked-shot" | "blocked_shot" | "block") {
            let cand = first_non_empty(&[
                d.and_then(|x| x.get("againstTeam"))
                    .map(|t| val_str(t.get("id")))
                    .as_deref(),
                d.map(|x| val_str(x.get("shooterTeamId"))).as_deref(),
                d.and_then(|x| x.get("againstTeam"))
                    .map(|t| val_str(t.get("abbreviation")))
                    .as_deref(),
            ]);
            let (nm, _, _) = resolve_team(&cand, &state.teams);
            if !nm.is_empty() {
                return nm;
            }
            let gname = live_player_name(d.and_then(|x| x.get("goalie")));
            if let Some(gt) = player_team_by_norm.get(&norm_name(&gname)) {
                return if gt == &home_team {
                    away_team.clone()
                } else {
                    home_team.clone()
                };
            }
        }
        if raw_ev == "penalty" {
            let cand = first_non_empty(&[
                d.and_then(|x| x.get("againstTeam"))
                    .map(|t| val_str(t.get("id")))
                    .as_deref(),
                d.and_then(|x| x.get("team"))
                    .map(|t| val_str(t.get("id")))
                    .as_deref(),
                d.map(|x| val_str(x.get("teamId"))).as_deref(),
                d.and_then(|x| x.get("againstTeam"))
                    .map(|t| val_str(t.get("abbreviation")))
                    .as_deref(),
                d.and_then(|x| x.get("team"))
                    .map(|t| val_str(t.get("abbreviation")))
                    .as_deref(),
            ]);
            let (nm, _, _) = resolve_team(&cand, &state.teams);
            if !nm.is_empty() {
                return nm;
            }
        }
        let cand = first_non_empty(&[
            d.map(|x| val_str(x.get("shooterTeamId"))).as_deref(),
            d.and_then(|x| x.get("team"))
                .map(|t| val_str(t.get("id")))
                .as_deref(),
            d.map(|x| val_str(x.get("teamId"))).as_deref(),
            d.and_then(|x| x.get("team"))
                .map(|t| val_str(t.get("abbreviation")))
                .as_deref(),
            d.and_then(|x| x.get("team"))
                .map(|t| val_str(t.get("name")))
                .as_deref(),
        ]);
        let (nm, _, _) = resolve_team(&cand, &state.teams);
        if !nm.is_empty() {
            return nm;
        }
        let shooter_nm = live_player_name(
            d.and_then(|x| {
                x.get("scoredBy")
                    .or_else(|| x.get("shooter"))
                    .or_else(|| x.get("player"))
            }),
        );
        player_team_by_norm
            .get(&norm_name(&shooter_nm))
            .cloned()
            .unwrap_or_else(|| home_team.clone())
    };

    let mut consumed: HashSet<usize> = HashSet::new();
    let mut events: Vec<Value> = Vec::new();
    let mut has_on_ice = false;
    let mut ev_counter = 0i64;
    let home_norm = norm_name(&home_team);

    for (i, ev) in raw_pbp.iter().enumerate() {
        if consumed.contains(&i) {
            continue;
        }
        let raw_ev = val_str(ev.get("event")).trim().to_lowercase();
        if matches!(
            raw_ev.as_str(),
            "faceoff" | "hit" | "goalie_change" | "goalie-change"
        ) {
            continue;
        }
        let d = ev.get("details");
        let per_obj = d.and_then(|x| x.get("period"));
        let mut per = first_non_empty(&[
            per_obj.map(|p| val_str(p.get("shortName"))).as_deref(),
            per_obj.map(|p| val_str(p.get("id"))).as_deref(),
            Some("1"),
        ]);
        let ts = first_non_empty(&[d.map(|x| val_str(x.get("time"))).as_deref(), Some("0:00")]);

        let p1_no;
        let p1_name;
        let mut p2_no = String::new();
        let mut p2_name = String::new();
        let mut p3_no = String::new();
        let mut p3_name = String::new();
        let mut g_no = String::new();
        let mut g_name = String::new();
        let mut rx = d.and_then(|x| x.get("xLocation"));
        let mut ry = d.and_then(|x| x.get("yLocation"));
        let ev_team = resolve_ev_team(d, &raw_ev);

        let ev_label: &'static str = if raw_ev == "goal" {
            let goal_tid = d
                .and_then(|x| x.get("team"))
                .map(|t| val_str(t.get("id")))
                .unwrap_or_default();
            let mut shot_d: Option<&Value> = None;
            if let Some(indices) = by_pt_shots.get(&(per.clone(), ts.clone(), goal_tid)) {
                for &si in indices {
                    if !consumed.contains(&si) {
                        consumed.insert(si);
                        shot_d = raw_pbp.get(si).and_then(|v| v.get("details"));
                        break;
                    }
                }
            }
            let scorer = shot_d
                .and_then(|sd| sd.get("shooter"))
                .or_else(|| d.and_then(|x| x.get("scoredBy")))
                .or_else(|| d.and_then(|x| x.get("scorer")))
                .or_else(|| d.and_then(|x| x.get("player")));
            p1_no = live_player_no(scorer);
            p1_name = live_player_name(scorer);

            if let Some(assists) = d.and_then(|x| x.get("assists")).and_then(Value::as_array) {
                if let Some(a1) = assists.first() {
                    p2_no = live_player_no(Some(a1));
                    p2_name = live_player_name(Some(a1));
                }
                if let Some(a2) = assists.get(1) {
                    p3_no = live_player_no(Some(a2));
                    p3_name = live_player_name(Some(a2));
                }
            }
            let gobj = shot_d
                .and_then(|sd| sd.get("goalie"))
                .or_else(|| d.and_then(|x| x.get("goalie")));
            g_no = live_player_no(gobj);
            g_name = live_player_name(gobj);
            if rx.is_none() || rx == Some(&Value::Null) {
                rx = shot_d.and_then(|sd| sd.get("xLocation"));
            }
            if ry.is_none() || ry == Some(&Value::Null) {
                ry = shot_d.and_then(|sd| sd.get("yLocation"));
            }
            "Goal"
        } else if raw_ev == "shot" {
            let sh = d.and_then(|x| x.get("shooter").or_else(|| x.get("player")));
            p1_no = live_player_no(sh);
            p1_name = live_player_name(sh);
            let gobj = d.and_then(|x| x.get("goalie"));
            g_no = live_player_no(gobj);
            g_name = live_player_name(gobj);
            "Shot"
        } else if matches!(raw_ev.as_str(), "blocked-shot" | "blocked_shot" | "block") {
            let sh = d.and_then(|x| x.get("shooter").or_else(|| x.get("player")));
            p1_no = live_player_no(sh);
            p1_name = live_player_name(sh);
            let gobj = d.and_then(|x| x.get("goalie"));
            g_no = live_player_no(gobj);
            g_name = live_player_name(gobj);
            "Block"
        } else if raw_ev == "penalty" {
            let taker = d.and_then(|x| {
                x.get("takenBy")
                    .or_else(|| x.get("player"))
                    .or_else(|| x.get("servedBy"))
            });
            let drawer = d.and_then(|x| x.get("drawnBy"));
            p1_no = live_player_no(taker);
            p1_name = live_player_name(taker);
            p2_no = live_player_no(drawer);
            p2_name = live_player_name(drawer);
            "Penalty"
        } else if raw_ev == "shootout" {
            let is_g = boolish(d.and_then(|x| x.get("isGoal")))
                || boolish(
                    d.and_then(|x| x.get("properties"))
                        .and_then(|p| p.get("isGoal")),
                );
            per = "SO".to_string();
            let sh = d.and_then(|x| {
                x.get("scoredBy")
                    .or_else(|| x.get("shooter"))
                    .or_else(|| x.get("player"))
            });
            p1_no = live_player_no(sh);
            p1_name = live_player_name(sh);
            if is_g {
                "SO_goal"
            } else {
                "SO_miss"
            }
        } else {
            continue;
        };

        let venue = if norm_name(&ev_team) == home_norm {
            "Home"
        } else {
            "Away"
        };
        let opp_team = if venue == "Home" {
            &away_team
        } else {
            &home_team
        };

        let empty_vec = Vec::new();
        let plus_arr = d
            .and_then(|x| x.get("plus_players").or_else(|| x.get("plusPlayers")))
            .and_then(Value::as_array)
            .unwrap_or(&empty_vec);
        let minus_arr = d
            .and_then(|x| x.get("minus_players").or_else(|| x.get("minusPlayers")))
            .and_then(Value::as_array)
            .unwrap_or(&empty_vec);

        let home_pl: Vec<String> = (if venue == "Home" { plus_arr } else { minus_arr })
            .iter()
            .map(|p| live_player_name(Some(p)))
            .filter(|n| !n.is_empty())
            .collect();
        let away_pl: Vec<String> = (if venue == "Home" { minus_arr } else { plus_arr })
            .iter()
            .map(|p| live_player_name(Some(p)))
            .filter(|n| !n.is_empty())
            .collect();
        if !home_pl.is_empty() || !away_pl.is_empty() {
            has_on_ice = true;
        }

        let props = d.and_then(|x| x.get("properties"));
        let strength = if matches!(ev_label, "SO_goal" | "SO_miss") {
            "1v0".to_string()
        } else if boolish(props.and_then(|p| p.get("isPowerPlay")))
            || boolish(d.and_then(|x| x.get("isPowerPlay")))
        {
            let n_for = if !plus_arr.is_empty() {
                plus_arr.len()
            } else {
                5
            };
            let n_ag = if !minus_arr.is_empty() {
                minus_arr.len()
            } else {
                n_for.saturating_sub(1).max(3)
            };
            format!("{n_for}v{n_ag}")
        } else if boolish(props.and_then(|p| p.get("isShortHanded")))
            || boolish(d.and_then(|x| x.get("isShortHanded")))
        {
            let n_for = if !plus_arr.is_empty() {
                plus_arr.len()
            } else {
                4
            };
            let n_ag = if !minus_arr.is_empty() {
                minus_arr.len()
            } else {
                (n_for + 1).min(5)
            };
            format!("{n_for}v{n_ag}")
        } else if boolish(props.and_then(|p| p.get("isEmptyNet")))
            || boolish(d.and_then(|x| x.get("isEmptyNet")))
        {
            "ENA".to_string()
        } else if plus_arr.len() >= 3 && minus_arr.len() >= 3 {
            format!("{}v{}", plus_arr.len(), minus_arr.len())
        } else if period_num(&per) == Some(4) && state_str.to_lowercase().contains("regular") {
            "3v3".to_string()
        } else {
            "5v5".to_string()
        };

        let (cx, cy, box_id) = normalize_live_coords(state, rx, ry);
        ev_counter += 1;

        events.push(json!({
            "event_id": ev_counter,
            "period": per,
            "timestamp": ts,
            "game_sec": compute_game_sec(&per, &ts),
            "event": ev_label,
            "team": ev_team,
            "opponent": opp_team,
            "venue": venue,
            "strength": strength,
            "score_state": "0",
            "p1_no": p1_no,
            "p1_name": p1_name,
            "p2_no": p2_no,
            "p2_name": p2_name,
            "p3_no": p3_no,
            "p3_name": p3_name,
            "g_no": g_no,
            "goalie_name": g_name,
            "home_players": home_pl,
            "away_players": away_pl,
            "home_goalie": if venue == "Away" { g_name.as_str() } else { "" },
            "away_goalie": if venue == "Home" { g_name.as_str() } else { "" },
            "x": cx,
            "y": cy,
            "xg": Value::Null,
            "box_id": box_id,
            "video_time": Value::Null,
            "video_url": "",
            "video_id": "",
        }));
    }

    let (sk_stats, gl_stats) = compute_player_event_stats(&events);

    let mut home_cards: Vec<Value> = Vec::new();
    let mut away_cards: Vec<Value> = Vec::new();

    for (side_opt, ven, tname) in [
        (ht_sum, "Home", &home_team),
        (at_sum, "Away", &away_team),
    ] {
        let Some(side) = side_opt else { continue };
        for grp in ["goalies", "skaters"] {
            let Some(arr) = side.get(grp).and_then(Value::as_array) else {
                continue;
            };
            for p in arr {
                if !p.is_object() {
                    continue;
                }
                let nm = val_str(p.get("name")).trim().to_string();
                if nm.is_empty() {
                    continue;
                }
                let nn = norm_name(&nm);
                let st = p.get("stats");
                let toi_val = if grp == "goalies" {
                    st.and_then(|s| s.get("timeOnIce"))
                } else {
                    st.and_then(|s| s.get("toi").or_else(|| s.get("timeOnIce")))
                };
                let toi_sec = toi_to_sec(toi_val);
                let toi_min = if toi_sec > 0 {
                    round_n((toi_sec as f64) / 60.0, 1)
                } else {
                    0.0
                };
                let pos_raw = val_str(p.get("position")).trim().to_uppercase();
                let pos = if !pos_raw.is_empty() {
                    pos_raw
                } else if grp == "goalies" {
                    "G".to_string()
                } else {
                    String::new()
                };
                let pr = players_dir.by_norm.get(&nn);
                let img_raw = abs_asset_url(&val_str(p.get("playerImageURL")));
                let img = if !img_raw.is_empty() {
                    img_raw
                } else {
                    pr.map(|x| x.headshot.clone()).unwrap_or_default()
                };
                let ev_sk = sk_stats.get(&(norm_name(tname), nn.clone()));
                let ev_gl = gl_stats.get(&(norm_name(tname), nn));

                let (sa, ga, sv) = if grp == "goalies" {
                    let sa_v = st
                        .and_then(|s| val_i64(s.get("shotsAgainst")))
                        .filter(|&v| v != 0)
                        .map(|v| v as i32)
                        .or_else(|| ev_gl.map(|g| g.sa))
                        .unwrap_or(0);
                    let ga_v = st
                        .and_then(|s| val_i64(s.get("goalsAgainst")))
                        .filter(|&v| v != 0)
                        .map(|v| v as i32)
                        .or_else(|| ev_gl.map(|g| g.ga))
                        .unwrap_or(0);
                    let sv_v = st
                        .and_then(|s| val_i64(s.get("saves")))
                        .filter(|&v| v != 0)
                        .map(|v| v as i32)
                        .unwrap_or_else(|| (sa_v - ga_v).max(0));
                    (sa_v, ga_v, sv_v)
                } else {
                    (0, 0, 0)
                };
                let sv_pct = if sa > 0 {
                    Some(round_n((sv as f64) / (sa as f64) * 100.0, 1))
                } else {
                    None
                };

                let g_v = st
                    .and_then(|s| val_i64(s.get("goals")))
                    .map(|v| v as i32)
                    .unwrap_or_else(|| ev_sk.map(|e| e.g).unwrap_or(0));
                let a_v = st
                    .and_then(|s| val_i64(s.get("assists")))
                    .map(|v| v as i32)
                    .unwrap_or_else(|| ev_sk.map(|e| e.a).unwrap_or(0));
                let p_v = st
                    .and_then(|s| val_i64(s.get("points")))
                    .map(|v| v as i32)
                    .unwrap_or_else(|| ev_sk.map(|e| e.p).unwrap_or(0));
                let shots_v = st
                    .and_then(|s| val_i64(s.get("shots")))
                    .map(|v| v as i32)
                    .unwrap_or_else(|| ev_sk.map(|e| e.shots).unwrap_or(0));
                let pim_v = st
                    .and_then(|s| val_i64(s.get("penaltyMinutes")))
                    .map(|v| v as i32)
                    .unwrap_or_else(|| ev_sk.map(|e| e.pim).unwrap_or(0));

                let card = json!({
                    "player_id": pr.map(|x| x.player_id.as_str()).unwrap_or(""),
                    "name": nm,
                    "team": tname,
                    "venue": ven,
                    "jersey": first_non_empty(&[
                        Some(val_str(p.get("jersey")).as_str()),
                        pr.map(|x| x.jersey.as_str()),
                    ]),
                    "position": pos,
                    "unit": "",
                    "toi_sec": toi_sec,
                    "toi_min": toi_min,
                    "headshot": img,
                    "oz_s": Value::Null,
                    "nz_s": Value::Null,
                    "dz_s": Value::Null,
                    "oz_pct": Value::Null,
                    "nz_pct": Value::Null,
                    "dz_pct": Value::Null,
                    "ev5v5_live_s": Value::Null,
                    "ev5v5_oz_pct": Value::Null,
                    "ev5v5_dz_pct": Value::Null,
                    "g": g_v,
                    "a": a_v,
                    "p": p_v,
                    "shots": shots_v,
                    "ixg": Value::Null,
                    "blocks": ev_sk.map(|e| e.blocks).unwrap_or(0),
                    "pim": pim_v,
                    "sa": sa,
                    "ga": ga,
                    "sv": sv,
                    "sv_pct": sv_pct,
                    "xga": Value::Null,
                    "gsax": Value::Null,
                });
                if ven == "Home" {
                    home_cards.push(card);
                } else {
                    away_cards.push(card);
                }
            }
        }
    }

    let home_lu = organize_team_lineup(home_cards, false, &home_team, &home_code, &home_logo);
    let away_lu = organize_team_lineup(away_cards, false, &away_team, &away_code, &away_logo);

    let mut home_score = parse_int_score(sched_game.map(|g| g.home_score.as_str()));
    let mut away_score = parse_int_score(sched_game.map(|g| g.away_score.as_str()));
    if (home_score.is_none() || away_score.is_none()) && !events.is_empty() {
        home_score = Some(
            events
                .iter()
                .filter(|e| {
                    e.get("event").and_then(Value::as_str) == Some("Goal")
                        && e.get("venue").and_then(Value::as_str) == Some("Home")
                })
                .count() as i32,
        );
        away_score = Some(
            events
                .iter()
                .filter(|e| {
                    e.get("event").and_then(Value::as_str) == Some("Goal")
                        && e.get("venue").and_then(Value::as_str) == Some("Away")
                })
                .count() as i32,
        );
    }

    let status = first_non_empty(&[
        sched_game.map(|g| g.status.as_str()),
        details.and_then(|d| d.get("status")).and_then(Value::as_str),
        Some("Live / API"),
    ]);

    json!({
        "meta": {
            "game_id": game_id,
            "date": date_str,
            "season": season,
            "state": state_str,
            "status": status,
            "home_team": home_team,
            "away_team": away_team,
            "home_code": home_code,
            "away_code": away_code,
            "home_logo": home_logo,
            "away_logo": away_logo,
            "home_score": home_score,
            "away_score": away_score,
            "source": "live_api",
            "tracked": false,
            "has_combos": false,
            "has_video": false,
            "has_on_ice": has_on_ice,
            "has_xg": false,
            "video_url": "",
        },
        "lineups": {"away": away_lu, "home": home_lu},
        "events": events,
        "shifts": [],
        "shift_toi": {},
    })
}

fn normalize_live_coords(
    state: &AppState,
    rx: Option<&Value>,
    ry: Option<&Value>,
) -> (Option<f64>, Option<f64>, String) {
    let (Some(xf), Some(yf)) = (val_f64(rx), val_f64(ry)) else {
        return (None, None, String::new());
    };
    let mut cx = round_n((xf - 300.0) / 300.0 * 100.0, 1);
    let mut cy = round_n((yf - 150.0) / 150.0 * 42.5, 1);
    if cx < 0.0 {
        cx = round_n(-cx, 1);
        cy = round_n(-cy, 1);
    }
    let box_id = assign_box_id(state, Some(cx), Some(cy));
    (Some(cx), Some(cy), box_id)
}

// ============================================================================
// Primitive Helpers
// ============================================================================

fn first_non_empty(candidates: &[Option<&str>]) -> String {
    for c in candidates {
        if let Some(s) = c {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    String::new()
}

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
    fn test_compute_game_sec() {
        assert_eq!(compute_game_sec("1", "4:00"), Some(240));
        assert_eq!(compute_game_sec("2", "0:30"), Some(1230));
        assert_eq!(compute_game_sec("3", "20:00"), Some(3600));
        assert_eq!(compute_game_sec("OT", "2:15"), Some(3735));
        assert_eq!(compute_game_sec("SO", "0:00"), None);
    }

    #[test]
    fn test_normalize_date() {
        assert_eq!(normalize_date("2025-11-21T19:00:00Z", "2025/2026"), "2025-11-21");
        assert_eq!(normalize_date("Sat, Nov 22", "2025/2026"), "2025-11-22");
        assert_eq!(normalize_date("Sun, Jan 05", "2025/2026"), "2026-01-05");
    }

    #[test]
    fn test_toi_to_sec() {
        assert_eq!(toi_to_sec(Some(&json!(915))), 915);
        assert_eq!(toi_to_sec(Some(&json!("15:15"))), 915);
        assert_eq!(toi_to_sec(Some(&json!("1:00:05"))), 3605);
        assert_eq!(toi_to_sec(Some(&json!(""))), 0);
    }

    #[test]
    fn test_compute_player_event_stats_excludes_blocks_from_goalie() {
        let events = vec![
            json!({
                "event": "Shot",
                "team": "Montréal Victoire",
                "opponent": "Boston Fleet",
                "p1_name": "Marie-Philip Poulin",
                "goalie_name": "Aerin Frankel",
                "xg": 0.15
            }),
            json!({
                "event": "Block",
                "team": "Montréal Victoire",
                "opponent": "Boston Fleet",
                "p1_name": "Marie-Philip Poulin",
                "goalie_name": "Aerin Frankel",
                "xg": 0.05
            }),
            json!({
                "event": "Goal",
                "team": "Montréal Victoire",
                "opponent": "Boston Fleet",
                "p1_name": "Marie-Philip Poulin",
                "p2_name": "Laura Stacey",
                "goalie_name": "Aerin Frankel",
                "xg": 0.35
            }),
            json!({
                "event": "Penalty",
                "team": "Montréal Victoire",
                "opponent": "Boston Fleet",
                "p1_name": "Laura Stacey"
            }),
        ];

        let (sk, gl) = compute_player_event_stats(&events);
        let mpp = sk
            .get(&(norm_name("Montréal Victoire"), norm_name("Marie-Philip Poulin")))
            .unwrap();
        assert_eq!(mpp.g, 1);
        assert_eq!(mpp.shots, 2);
        assert_eq!(mpp.blocks, 1);
        assert_eq!(mpp.ixg, 0.5);

        let stacey = sk
            .get(&(norm_name("Montréal Victoire"), norm_name("Laura Stacey")))
            .unwrap();
        assert_eq!(stacey.a, 1);
        assert_eq!(stacey.p, 1);
        assert_eq!(stacey.pim, 2);

        let frankel = gl
            .get(&(norm_name("Boston Fleet"), norm_name("Aerin Frankel")))
            .unwrap();
        assert_eq!(frankel.sa, 2);
        assert_eq!(frankel.ga, 1);
        assert_eq!(frankel.sv, 1);
        assert_eq!(frankel.xga, 0.5);
        assert_eq!(frankel.gsax, -0.5);
        assert_eq!(frankel.sv_pct, Some(50.0));
    }

    #[test]
    fn test_organize_team_lineup_with_combos() {
        let cards = vec![
            json!({"name": "G2", "position": "G", "unit": "G2", "toi_sec": 0, "jersey": "35", "sa": 0}),
            json!({"name": "G1", "position": "G", "unit": "G1", "toi_sec": 3600, "jersey": "31", "sa": 25}),
            json!({"name": "RW1", "position": "RW", "unit": "F1", "toi_sec": 1200, "jersey": "7"}),
            json!({"name": "LW1", "position": "LW", "unit": "F1", "toi_sec": 1100, "jersey": "10"}),
            json!({"name": "C1", "position": "C", "unit": "F1", "toi_sec": 1300, "jersey": "29"}),
            json!({"name": "RD1", "position": "RD", "unit": "D1", "toi_sec": 1400, "jersey": "4"}),
            json!({"name": "LD1", "position": "LD", "unit": "D1", "toi_sec": 1500, "jersey": "2"}),
            json!({"name": "EX", "position": "F", "unit": "", "toi_sec": 200, "jersey": "88"}),
        ];
        let lu = organize_team_lineup(cards, true, "Boston Fleet", "BOS", "https://logo");
        assert_eq!(lu["has_combos"], true);
        assert_eq!(lu["goalies"][0]["name"], "G1");
        assert_eq!(lu["forward_lines"][0]["label"], "Line 1");
        assert_eq!(lu["forward_lines"][0]["players"][0]["name"], "LW1");
        assert_eq!(lu["forward_lines"][0]["players"][1]["name"], "C1");
        assert_eq!(lu["forward_lines"][0]["players"][2]["name"], "RW1");
        assert_eq!(lu["defense_pairs"][0]["label"], "Pair 1");
        assert_eq!(lu["defense_pairs"][0]["players"][0]["name"], "LD1");
        assert_eq!(lu["defense_pairs"][0]["players"][1]["name"], "RD1");
        assert_eq!(lu["extras"][0]["name"], "EX");
    }

    #[test]
    fn test_live_player_no_zero_is_empty() {
        assert_eq!(live_player_no(Some(&json!({"jerseyNumber": 0}))), "");
        assert_eq!(live_player_no(Some(&json!({"jerseyNumber": "0"}))), "");
        assert_eq!(live_player_no(Some(&json!({"jerseyNumber": 0, "jersey": 31}))), "31");
        assert_eq!(live_player_no(Some(&json!({"jerseyNumber": "31"}))), "31");
        assert_eq!(live_player_no(None), "");
    }

    #[test]
    fn test_round_n_python_parity() {
        assert_eq!(round_n(1323.0 / 60.0, 1), 22.1);
        assert_eq!(round_n(561.0 / 60.0, 1), 9.3);
        assert_eq!(round_n(-9.0 / 150.0 * 42.5, 1), -2.5);
    }

    #[tokio::test]
    async fn test_duckdb_local_parquet_game_bundle_5_tables_if_present() {
        let parquet_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("data_parquet");
        if !parquet_dir.join("pwhl_pbp.parquet").is_file() {
            return;
        }
        let db = DuckDbStore::open_for_local_dir(&parquet_dir, "150MB", 2)
            .expect("open local parquet DuckDbStore");

        let gid = SqlParam::Int(349);
        let (pbp, lu, tg, zt, sh) = tokio::join!(
            db.query_json_rows(
                "SELECT * FROM pwhl_pbp WHERE game_id = ? ORDER BY event_id ASC",
                vec![gid.clone()],
            ),
            db.query_json_rows(
                "SELECT * FROM pwhl_lineups WHERE game_id = ?",
                vec![gid.clone()],
            ),
            db.query_json_rows(
                "SELECT * FROM pwhl_tracked_games WHERE game_id = ?",
                vec![gid.clone()],
            ),
            db.query_json_rows(
                "SELECT * FROM pwhl_zone_time_players WHERE game_id = ?",
                vec![gid.clone()],
            ),
            db.query_json_rows(
                "SELECT * FROM pwhl_shifts WHERE game_id = ? ORDER BY period ASC, shift_index ASC",
                vec![gid],
            ),
        );
        assert!(!pbp.unwrap().is_empty());
        assert!(!lu.unwrap().is_empty());
        assert!(!tg.unwrap().is_empty());
        assert!(!zt.unwrap().is_empty());
        assert!(!sh.unwrap().is_empty());
    }
}
