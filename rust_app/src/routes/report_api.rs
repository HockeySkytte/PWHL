use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Map, Value};

use crate::state::AppState;
use crate::store::analytics::{
    shift_bucket_code, AnalyticsSnapshot, CompactPbpRow, ShiftsToiSnapshot, BUCKET_5V5,
    BUCKET_OTHER, BUCKET_PP, BUCKET_SH,
};
use crate::store::intern::{norm_name, Sym};

/// `/api/report/{filters,teams,strengths,games,kpis,shotmap,tables,video_events,reload}`.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/api/report/filters", get(report_filters))
        .route("/api/report/teams", get(report_teams))
        .route("/api/report/strengths", get(report_strengths))
        .route("/api/report/games", get(report_games))
        .route("/api/report/kpis", get(report_kpis))
        .route("/api/report/shotmap", get(report_shotmap))
        .route("/api/report/tables", get(report_tables))
        .route("/api/report/video_events", get(report_video_events))
        .route("/api/report/reload", post(report_reload))
}

// ============================================================================
// Query parsing & shared helpers
// ============================================================================

#[derive(Debug, Default)]
struct QueryParams {
    map: HashMap<String, Vec<String>>,
}

impl QueryParams {
    fn parse(raw: Option<&str>) -> Self {
        let mut map: HashMap<String, Vec<String>> = HashMap::new();
        let Some(q) = raw else { return Self { map } };
        for pair in q.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (k_raw, v_raw) = pair.split_once('=').unwrap_or((pair, ""));
            let k = decode_query_component(k_raw);
            let v = decode_query_component(v_raw);
            map.entry(k).or_default().push(v);
        }
        Self { map }
    }

    fn get_one(&self, key: &str) -> &str {
        self.map
            .get(key)
            .and_then(|v| v.first())
            .map(String::as_str)
            .unwrap_or("")
    }

    fn get_multi(&self, key: &str) -> Vec<String> {
        let Some(vals) = self.map.get(key) else {
            return Vec::new();
        };
        if vals.len() == 1 && vals[0].contains(',') {
            vals[0]
                .split(',')
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect()
        } else {
            vals.iter().filter(|s| !s.is_empty()).cloned().collect()
        }
    }
}

fn decode_query_component(s: &str) -> String {
    let plus_replaced = s.replace('+', " ");
    urlencoding::decode(&plus_replaced)
        .map(|c| c.into_owned())
        .unwrap_or(plus_replaced)
}

#[derive(Debug, Clone)]
struct ReportFilterArgs {
    team: String,
    team_norm: String,
    seasons: Vec<String>,
    states: Vec<String>,
    strengths: Vec<String>,
    games: HashSet<i32>,
    opponents_norm: HashSet<String>,
    players_norm: HashSet<String>,
    goalies_norm: HashSet<String>,
    onice_norm: HashSet<String>,
    periods: HashSet<String>,
    events: HashSet<String>,
    date_from: String,
    date_to: String,
}

impl ReportFilterArgs {
    fn from_query(q: &QueryParams) -> Self {
        let team_raw = q.get_one("team").trim();
        let team = if team_raw.is_empty() {
            "All".to_string()
        } else {
            team_raw.to_string()
        };
        let team_norm = if team != "All" {
            norm_name(&team)
        } else {
            String::new()
        };

        let season_s = q.get_one("season").trim();
        let state_s = q.get_one("season_state").trim();
        let strength_s = q.get_one("strength").trim();

        let seasons_multi: Vec<String> = q
            .get_multi("seasons")
            .into_iter()
            .filter(|v| !v.eq_ignore_ascii_case("all"))
            .collect();
        let states_multi: Vec<String> = q
            .get_multi("season_states")
            .into_iter()
            .filter(|v| !v.eq_ignore_ascii_case("all"))
            .collect();
        let strengths_multi: Vec<String> = q
            .get_multi("strengths")
            .into_iter()
            .filter(|v| !v.eq_ignore_ascii_case("all"))
            .collect();

        let seasons = if !seasons_multi.is_empty() {
            seasons_multi
        } else if !season_s.is_empty() && !season_s.eq_ignore_ascii_case("all") {
            vec![season_s.to_string()]
        } else {
            Vec::new()
        };

        let states = if !states_multi.is_empty() {
            states_multi
        } else if !state_s.is_empty() && !state_s.eq_ignore_ascii_case("all") {
            vec![state_s.to_string()]
        } else {
            Vec::new()
        };

        let strengths = if !strengths_multi.is_empty() {
            strengths_multi
        } else if !strength_s.is_empty() && !strength_s.eq_ignore_ascii_case("all") {
            vec![strength_s.to_string()]
        } else {
            Vec::new()
        };

        let games: HashSet<i32> = q
            .get_multi("games")
            .into_iter()
            .filter_map(|g| g.trim().parse::<i32>().ok())
            .collect();
        let opponents_norm: HashSet<String> = q
            .get_multi("opponents")
            .into_iter()
            .map(|o| norm_name(&o))
            .filter(|o| !o.is_empty())
            .collect();
        let players_norm: HashSet<String> = q
            .get_multi("players")
            .into_iter()
            .map(|p| norm_name(&p))
            .filter(|p| !p.is_empty())
            .collect();
        let goalies_norm: HashSet<String> = q
            .get_multi("goalies")
            .into_iter()
            .map(|g| norm_name(&g))
            .filter(|g| !g.is_empty())
            .collect();
        let onice_norm: HashSet<String> = q
            .get_multi("onice")
            .into_iter()
            .map(|o| norm_name(&o))
            .filter(|o| !o.is_empty())
            .collect();
        let periods: HashSet<String> = q
            .get_multi("periods")
            .into_iter()
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect();
        let events: HashSet<String> = q.get_multi("events").into_iter().collect();

        Self {
            team,
            team_norm,
            seasons,
            states,
            strengths,
            games,
            opponents_norm,
            players_norm,
            goalies_norm,
            onice_norm,
            periods,
            events,
            date_from: q.get_one("date_from").to_string(),
            date_to: q.get_one("date_to").to_string(),
        }
    }

    fn has_event_scope(&self) -> bool {
        !self.opponents_norm.is_empty()
            || !self.players_norm.is_empty()
            || !self.goalies_norm.is_empty()
            || !self.onice_norm.is_empty()
            || !self.date_from.is_empty()
            || !self.date_to.is_empty()
    }
}

/// Exact CPython `round(v, digits)` parity: fast-path multiply+`round_ties_even`,
/// falling back to exact binary-to-decimal formatting only near half-integers
/// (where `v * 10.0` introduces IEEE-754 drift, e.g. `681.0/60.0 = 11.349999...`).
#[inline]
fn py_round(v: f64, digits: usize) -> f64 {
    if !v.is_finite() {
        return v;
    }
    let scale = match digits {
        1 => 10.0,
        2 => 100.0,
        4 => 10_000.0,
        _ => 10_f64.powi(digits as i32),
    };
    let scaled = v * scale;
    let frac_dist = (scaled.abs().fract() - 0.5).abs();
    let r = if frac_dist > 1e-7 {
        scaled.round_ties_even() / scale
    } else {
        format!("{v:.digits$}")
            .parse::<f64>()
            .unwrap_or_else(|_| scaled.round_ties_even() / scale)
    };
    if r == 0.0 { 0.0 } else { r }
}

#[inline]
fn round1(v: f64) -> f64 {
    py_round(v, 1)
}

#[inline]
fn round2(v: f64) -> f64 {
    py_round(v, 2)
}

#[inline]
fn round4(v: f64) -> f64 {
    py_round(v, 4)
}

#[inline]
fn pct1(numer: f64, denom: f64) -> Option<f64> {
    if denom > 0.0 {
        Some(round1(numer / denom * 100.0))
    } else {
        None
    }
}

#[inline]
fn is_pp_strength(s: &str) -> bool {
    matches!(s, "5v4" | "5v3" | "4v3")
}

#[inline]
fn is_sh_strength(s: &str) -> bool {
    matches!(s, "4v5" | "3v5" | "3v4")
}

#[inline]
fn is_core_strength(s: &str) -> bool {
    s == "5v5" || is_pp_strength(s) || is_sh_strength(s)
}

/// Exact port of `player_pages_api._strength_matches`.
fn strength_matches(raw_strength: &str, strengths: &[String], is_goalie: bool) -> bool {
    if strengths.is_empty() {
        return true;
    }
    let s = raw_strength.trim();
    for tok in strengths {
        let tl = tok.trim().to_lowercase();
        if tl.is_empty() || tl == "all" {
            return true;
        }
        if tl == "5v5" {
            if s == "5v5" {
                return true;
            }
        } else if tl == "pp" {
            if (is_goalie && is_sh_strength(s)) || (!is_goalie && is_pp_strength(s)) {
                return true;
            }
        } else if tl == "sh" {
            if (is_goalie && is_pp_strength(s)) || (!is_goalie && is_sh_strength(s)) {
                return true;
            }
        } else if tl == "other" {
            if !is_core_strength(s) {
                return true;
            }
        } else if s == tok {
            return true;
        }
    }
    false
}

/// Exact port of `player_pages_api._resolve_strength_bucket`.
fn resolve_strength_bucket(strengths: &[String]) -> &'static str {
    let Some(first) = strengths.first() else {
        return "all";
    };
    match first.trim().to_lowercase().as_str() {
        "all" => "all",
        "5v5" => "5v5",
        "pp" => "pp",
        "sh" => "sh",
        "other" => "other",
        _ => "custom",
    }
}

/// Exact port of `player_pages_api._filter_report_base_events` (zero-copy iterator returning references).
fn filter_report_base_events<'a>(
    snap: &'a AnalyticsSnapshot,
    f: &ReportFilterArgs,
    include_games_filter: bool,
) -> Vec<&'a CompactPbpRow> {
    // Pre-resolve normalized Sym sets for zero-alloc per-row comparisons
    let season_syms: Option<HashSet<Sym>> = if f.seasons.is_empty() {
        None
    } else {
        Some(f.seasons.iter().filter_map(|s| snap.sym(s)).collect())
    };
    let state_syms: Option<HashSet<Sym>> = if f.states.is_empty() {
        None
    } else {
        Some(f.states.iter().filter_map(|s| snap.sym(s)).collect())
    };
    let period_syms: Option<HashSet<Sym>> = if f.periods.is_empty() {
        None
    } else {
        Some(f.periods.iter().filter_map(|s| snap.sym(s)).collect())
    };
    let event_syms: Option<HashSet<Sym>> = if f.events.is_empty() {
        None
    } else {
        Some(f.events.iter().filter_map(|s| snap.sym(s)).collect())
    };

    let mut out = Vec::new();
    for r in &snap.pbp {
        if !r.kind.is_shot_attempt() {
            continue;
        }
        if let Some(ref set) = season_syms {
            if !set.contains(&r.season) {
                continue;
            }
        }
        if let Some(ref set) = state_syms {
            if !set.contains(&r.state) {
                continue;
            }
        }
        if include_games_filter && !f.games.is_empty() && !f.games.contains(&r.game_id) {
            continue;
        }
        if !f.date_from.is_empty() && snap.s(r.date) < f.date_from.as_str() {
            continue;
        }
        if !f.date_to.is_empty() && snap.s(r.date) > f.date_to.as_str() {
            continue;
        }
        if let Some(ref set) = period_syms {
            if !set.contains(&r.period) {
                continue;
            }
        }
        if let Some(ref set) = event_syms {
            if !set.contains(&r.event) {
                continue;
            }
        }
        if !f.players_norm.is_empty() && !f.players_norm.contains(&norm_name(snap.s(r.shooter))) {
            continue;
        }
        if !f.goalies_norm.is_empty() && !f.goalies_norm.contains(&norm_name(snap.s(r.goalie))) {
            continue;
        }
        let ft = snap.s(r.team_for);
        let op = snap.s(r.team_against);
        let ft_norm = if !f.team_norm.is_empty() || !f.opponents_norm.is_empty() {
            norm_name(ft)
        } else {
            String::new()
        };
        let op_norm = if !f.team_norm.is_empty() || !f.opponents_norm.is_empty() {
            norm_name(op)
        } else {
            String::new()
        };
        if !f.team_norm.is_empty() && ft_norm != f.team_norm && op_norm != f.team_norm {
            continue;
        }
        if !f.opponents_norm.is_empty() {
            if !f.team_norm.is_empty() {
                let other = if ft_norm == f.team_norm {
                    &op_norm
                } else {
                    &ft_norm
                };
                if !f.opponents_norm.contains(other) {
                    continue;
                }
            } else if !f.opponents_norm.contains(&ft_norm) && !f.opponents_norm.contains(&op_norm)
            {
                continue;
            }
        }
        if !f.onice_norm.is_empty() {
            let mut matched = 0usize;
            for want in &f.onice_norm {
                let found = r
                    .on_ice_home
                    .iter()
                    .chain(r.on_ice_away.iter())
                    .any(|&sym| norm_name(snap.s(sym)) == *want);
                if found {
                    matched += 1;
                } else {
                    break;
                }
            }
            if matched < f.onice_norm.len() {
                continue;
            }
        }
        out.push(r);
    }
    out
}

fn internal_err(err: anyhow::Error) -> impl IntoResponse {
    tracing::error!(error = %err, "Report API error");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": err.to_string() })),
    )
}

// ============================================================================
// Shift TOI & Zone Time Helpers
// ============================================================================

fn compute_shifts_toi_by_player_game(
    snap: &AnalyticsSnapshot,
    shifts: &ShiftsToiSnapshot,
    seasons: &[String],
    states: &[String],
    strengths: &[String],
    is_goalie_role: bool,
    games: Option<&HashSet<i32>>,
) -> (HashMap<String, HashMap<i32, f64>>, HashSet<i32>) {
    let s_set: Option<HashSet<&str>> = if seasons.is_empty() {
        None
    } else {
        Some(seasons.iter().map(String::as_str).collect())
    };
    let st_set: Option<HashSet<&str>> = if states.is_empty() {
        None
    } else {
        Some(states.iter().map(String::as_str).collect())
    };

    let target_buckets: Option<HashSet<u8>> = if strengths.is_empty() {
        None
    } else {
        let mut bkts = HashSet::new();
        for tok in strengths {
            let tl = tok.trim().to_lowercase();
            if tl.is_empty() || tl == "all" {
                bkts.clear();
                break;
            }
            match tl.as_str() {
                "ev" | "5v5" => {
                    bkts.insert(BUCKET_5V5);
                }
                "pp" => {
                    bkts.insert(BUCKET_PP);
                }
                "sh" => {
                    bkts.insert(BUCKET_SH);
                }
                "other" => {
                    bkts.insert(BUCKET_OTHER);
                }
                _ => {
                    bkts.insert(shift_bucket_code(tok));
                }
            }
        }
        if bkts.is_empty() { None } else { Some(bkts) }
    };

    let sec_map = if is_goalie_role {
        &shifts.goalie_sec
    } else {
        &shifts.skater_sec
    };

    let mut tracked_gids: HashSet<i32> = HashSet::new();
    let mut by_pid_game: HashMap<i32, HashMap<i32, f64>> = HashMap::new();

    for ((season, state, gid, bkt, pid), &dur) in sec_map {
        if let Some(ref set) = s_set {
            if !set.contains(season.as_str()) {
                continue;
            }
        }
        if let Some(ref set) = st_set {
            if !set.contains(state.as_str()) {
                continue;
            }
        }
        if let Some(gset) = games {
            if !gset.contains(gid) {
                continue;
            }
        }
        tracked_gids.insert(*gid);
        if let Some(ref tb) = target_buckets {
            if !tb.contains(bkt) {
                continue;
            }
        }
        if dur <= 0.0 {
            continue;
        }
        *by_pid_game
            .entry(*pid)
            .or_default()
            .entry(*gid)
            .or_insert(0.0) += dur / 60.0;
    }

    let mut by_player_game: HashMap<String, HashMap<i32, f64>> = HashMap::new();
    for (pid, gm_map) in by_pid_game {
        let Some(&idx) = snap.player_by_id.get(&pid) else {
            continue;
        };
        let nn = norm_name(&snap.players[idx].name);
        let dest = by_player_game.entry(nn).or_default();
        for (gid, mins) in gm_map {
            *dest.entry(gid).or_insert(0.0) += mins;
        }
    }

    (by_player_game, tracked_gids)
}

fn resolve_player_strength_gp_toi(
    player_name: &str,
    lineup_gids: &HashSet<i32>,
    event_gids: &HashSet<i32>,
    lineup_toi_sec: f64,
    has_specific_strength: bool,
    shift_by_pg: &HashMap<String, HashMap<i32, f64>>,
    tracked_gids: &HashSet<i32>,
) -> (usize, Option<f64>) {
    if !has_specific_strength {
        let gp = if !lineup_gids.is_empty() {
            lineup_gids.len()
        } else {
            event_gids.len()
        };
        let toi = if lineup_toi_sec > 0.0 {
            Some(lineup_toi_sec / 60.0)
        } else {
            None
        };
        return (gp, toi);
    }

    let nn = norm_name(player_name);
    let p_shifts = shift_by_pg.get(&nn);
    let mut toi_min = 0.0f64;
    let mut effective_gp: HashSet<i32> = HashSet::new();

    if let Some(ps) = p_shifts {
        for (&gid, &mins) in ps {
            let in_scope = lineup_gids.is_empty()
                || lineup_gids.contains(&gid)
                || event_gids.contains(&gid);
            if in_scope {
                toi_min += mins;
                if mins > 0.0 && tracked_gids.contains(&gid) {
                    effective_gp.insert(gid);
                }
            }
        }
    }
    for &g in event_gids {
        if tracked_gids.contains(&g) {
            effective_gp.insert(g);
        }
    }
    for &g in lineup_gids.iter().chain(event_gids.iter()) {
        if !tracked_gids.contains(&g) {
            effective_gp.insert(g);
        }
    }

    (effective_gp.len(), if toi_min > 0.0 { Some(toi_min) } else { None })
}

fn compute_skaters_zone_rows(
    state: &AppState,
    snap: &AnalyticsSnapshot,
    seasons: &[String],
    states: &[String],
    team: &str,
    games: Option<&HashSet<i32>>,
    strength: &str,
) -> Vec<Value> {
    let s_set: Option<HashSet<&str>> = if seasons.is_empty() {
        None
    } else {
        Some(seasons.iter().map(String::as_str).collect())
    };
    let st_set: Option<HashSet<&str>> = if states.is_empty() {
        None
    } else {
        Some(states.iter().map(String::as_str).collect())
    };
    let team_norm = if !team.is_empty() && team != "All" {
        norm_name(team)
    } else {
        String::new()
    };

    struct ZAcc {
        player: String,
        team: String,
        games: HashSet<i32>,
        seasons: HashSet<String>,
        states: HashSet<String>,
        live_s: f64,
        oz_s: f64,
        nz_s: f64,
        dz_s: f64,
        ev_live: f64,
        ev_oz_w: f64,
        ev_dz_w: f64,
    }

    let mut agg: HashMap<(String, String), ZAcc> = HashMap::new();
    for zp in &snap.zone_time_players {
        if zp.live_on_ice_s <= 0.0 {
            continue;
        }
        let s_str = snap.s(zp.season);
        let st_str = snap.s(zp.state);
        if let Some(ref set) = s_set {
            if !set.contains(s_str) {
                continue;
            }
        }
        if let Some(ref set) = st_set {
            if !set.contains(st_str) {
                continue;
            }
        }
        if let Some(gset) = games {
            if !gset.contains(&zp.game_id) {
                continue;
            }
        }
        let t_code = snap.s(zp.team);
        let t_full = state
            .teams
            .get_by_code(t_code)
            .map(|t| t.name.as_str())
            .unwrap_or(t_code);
        if !team_norm.is_empty()
            && norm_name(t_full) != team_norm
            && !t_code.eq_ignore_ascii_case(team.trim())
        {
            continue;
        }

        let nm = snap.s(zp.name);
        let rec = agg
            .entry((nm.to_string(), t_full.to_string()))
            .or_insert_with(|| ZAcc {
                player: nm.to_string(),
                team: t_full.to_string(),
                games: HashSet::new(),
                seasons: HashSet::new(),
                states: HashSet::new(),
                live_s: 0.0,
                oz_s: 0.0,
                nz_s: 0.0,
                dz_s: 0.0,
                ev_live: 0.0,
                ev_oz_w: 0.0,
                ev_dz_w: 0.0,
            });
        rec.games.insert(zp.game_id);
        if !s_str.is_empty() {
            rec.seasons.insert(s_str.to_string());
        }
        if !st_str.is_empty() {
            rec.states.insert(st_str.to_string());
        }
        rec.live_s += zp.live_on_ice_s;
        rec.oz_s += zp.oz_s;
        rec.nz_s += zp.nz_s;
        rec.dz_s += zp.dz_s;
        if let (Some(ev_l), Some(ev_oz), Some(ev_dz)) =
            (zp.ev5v5_live_s, zp.ev5v5_oz_pct, zp.ev5v5_dz_pct)
        {
            if ev_l > 0.0 {
                rec.ev_live += ev_l;
                rec.ev_oz_w += ev_oz * ev_l;
                rec.ev_dz_w += ev_dz * ev_l;
            }
        }
    }

    let strength_lbl = if strength.is_empty() { "All" } else { strength };
    let mut rows: Vec<(Option<f64>, String, Value)> = Vec::with_capacity(agg.len());
    for rec in agg.into_values() {
        let oz_pct = pct1(rec.oz_s, rec.live_s);
        let nz_pct = pct1(rec.nz_s, rec.live_s);
        let dz_pct = pct1(rec.dz_s, rec.live_s);
        let ev_oz = if rec.ev_live > 0.0 {
            Some(round1(rec.ev_oz_w / rec.ev_live))
        } else {
            None
        };
        let ev_dz = if rec.ev_live > 0.0 {
            Some(round1(rec.ev_dz_w / rec.ev_live))
        } else {
            None
        };
        let s_lbl = if rec.seasons.len() == 1 {
            rec.seasons.iter().next().cloned().unwrap_or_else(|| "All".to_string())
        } else {
            "All".to_string()
        };
        let st_lbl = if rec.states.len() == 1 {
            rec.states.iter().next().cloned().unwrap_or_else(|| "All".to_string())
        } else {
            "All".to_string()
        };
        let p_sort = rec.player.clone();
        let val = json!({
            "player": rec.player,
            "Name": rec.player,
            "team": rec.team,
            "Team": rec.team,
            "Season": s_lbl,
            "Season_State": st_lbl,
            "Strength": strength_lbl,
            "GP": rec.games.len(),
            "Live TOI": round1(rec.live_s / 60.0),
            "OZ (min)": round1(rec.oz_s / 60.0),
            "NZ (min)": round1(rec.nz_s / 60.0),
            "DZ (min)": round1(rec.dz_s / 60.0),
            "OZ%": oz_pct,
            "NZ%": nz_pct,
            "DZ%": dz_pct,
            "5v5 OZ%": ev_oz,
            "5v5 DZ%": ev_dz,
        });
        rows.push((oz_pct, p_sort, val));
    }

    rows.sort_by(|a, b| {
        let oa = a.0.unwrap_or(-1.0);
        let ob = b.0.unwrap_or(-1.0);
        ob.total_cmp(&oa).then_with(|| a.1.cmp(&b.1))
    });
    rows.into_iter().map(|(_, _, v)| v).collect()
}

fn compute_skaters_zone_map(
    state: &AppState,
    snap: &AnalyticsSnapshot,
    seasons: &[String],
    states: &[String],
    games: Option<&HashSet<i32>>,
    strength: &str,
) -> HashMap<String, (f64, f64, f64)> {
    let str_l = if strength.trim().is_empty() {
        "all".to_string()
    } else {
        strength.trim().to_lowercase()
    };
    if !matches!(str_l.as_str(), "all" | "5v5" | "ev") {
        return HashMap::new();
    }
    let rows = compute_skaters_zone_rows(state, snap, seasons, states, "All", games, strength);
    let mut out = HashMap::new();
    for r in rows {
        let p = r.get("player").and_then(Value::as_str).unwrap_or("");
        let nn = norm_name(p);
        if matches!(str_l.as_str(), "5v5" | "ev") {
            if let (Some(oz), Some(dz)) = (
                r.get("5v5 OZ%").and_then(Value::as_f64),
                r.get("5v5 DZ%").and_then(Value::as_f64),
            ) {
                let nz = round1((100.0 - oz - dz).max(0.0));
                out.insert(nn, (oz, nz, dz));
            }
        } else if let (Some(oz), Some(nz), Some(dz)) = (
            r.get("OZ%").and_then(Value::as_f64),
            r.get("NZ%").and_then(Value::as_f64),
            r.get("DZ%").and_then(Value::as_f64),
        ) {
            out.insert(nn, (oz, nz, dz));
        }
    }
    out
}

fn compute_teams_zone_map(
    snap: &AnalyticsSnapshot,
    seasons: &[String],
    states: &[String],
    games: &HashSet<i32>,
    strength: &str,
) -> HashMap<String, (f64, f64, f64)> {
    let s_set: Option<HashSet<&str>> = if seasons.is_empty() {
        None
    } else {
        Some(seasons.iter().map(String::as_str).collect())
    };
    let st_set: Option<HashSet<&str>> = if states.is_empty() {
        None
    } else {
        Some(states.iter().map(String::as_str).collect())
    };
    let str_vec = if !strength.is_empty() && strength != "All" {
        vec![strength.to_string()]
    } else {
        Vec::new()
    };
    let sbucket = resolve_strength_bucket(&str_vec);

    let mut agg: HashMap<String, (f64, f64, f64, f64)> = HashMap::new();
    for zt in &snap.zone_time_teams {
        if let Some(ref set) = s_set {
            if !set.contains(snap.s(zt.season)) {
                continue;
            }
        }
        if let Some(ref set) = st_set {
            if !set.contains(snap.s(zt.state)) {
                continue;
            }
        }
        if !games.is_empty() && !games.contains(&zt.game_id) {
            continue;
        }
        let zstr = snap.s(zt.strength).to_uppercase();
        let ok = match sbucket {
            "all" => zstr == "ALL",
            "5v5" => zstr == "5V5",
            "pp" => matches!(zstr.as_str(), "PP" | "5V4" | "5V3" | "4V3"),
            "sh" => matches!(zstr.as_str(), "SH" | "4V5" | "3V5" | "3V4"),
            _ => false,
        };
        if !ok {
            continue;
        }
        let tname = snap.s(zt.team_name);
        if tname.is_empty() {
            continue;
        }
        let entry = agg.entry(norm_name(tname)).or_insert((0.0, 0.0, 0.0, 0.0));
        entry.0 += zt.live_s;
        entry.1 += zt.oz_s;
        entry.2 += zt.nz_s;
        entry.3 += zt.dz_s;
    }

    let mut out = HashMap::new();
    for (nn, (live, oz, nz, dz)) in agg {
        if live > 0.0 {
            out.insert(
                nn,
                (
                    round1(100.0 * oz / live),
                    round1(100.0 * nz / live),
                    round1(100.0 * dz / live),
                ),
            );
        }
    }
    out
}

// ============================================================================
// Route Handlers
// ============================================================================

/// `GET /api/report/filters`
async fn report_filters(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };

    let mut teams_set: BTreeSet<&str> = BTreeSet::new();
    let mut players_set: BTreeSet<&str> = BTreeSet::new();
    let mut goalies_set: BTreeSet<&str> = BTreeSet::new();
    let mut periods_set: BTreeSet<&str> = BTreeSet::new();
    let mut events_set: BTreeSet<&str> = BTreeSet::new();
    let mut onice_set: BTreeSet<&str> = BTreeSet::new();
    let mut games_map: HashMap<i32, (&str, &str, &str)> = HashMap::new();

    for r in &snap.pbp {
        if !r.kind.is_shot_attempt() {
            continue;
        }
        let ft = snap.s(r.team_for);
        if !ft.is_empty() {
            teams_set.insert(ft);
        }
        let sh = snap.s(r.shooter);
        if !sh.is_empty() {
            players_set.insert(sh);
        }
        let gl = snap.s(r.goalie);
        if !gl.is_empty() {
            goalies_set.insert(gl);
        }
        let per = snap.s(r.period);
        if !per.is_empty() {
            periods_set.insert(per);
        }
        let ev = snap.s(r.event);
        if !ev.is_empty() {
            events_set.insert(ev);
        }
        for &sym in r.on_ice_home.iter().chain(r.on_ice_away.iter()) {
            let p = snap.s(sym);
            if !p.is_empty() {
                onice_set.insert(p);
            }
        }
        games_map.entry(r.game_id).or_insert_with(|| {
            (snap.s(r.date), snap.s(r.team_away), snap.s(r.team_home))
        });
    }

    let mut game_items: Vec<(String, String, String)> = games_map
        .into_iter()
        .map(|(gid, (date, away, home))| {
            let gid_s = gid.to_string();
            let lbl = if !away.is_empty() && !home.is_empty() {
                format!("{date} {away} at {home}")
            } else {
                format!("{date} {gid_s}")
            };
            (date.to_string(), gid_s, lbl)
        })
        .collect();
    game_items.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    let game_labels: Vec<Value> = game_items
        .into_iter()
        .map(|(_, val, lbl)| json!({ "value": val, "label": lbl }))
        .collect();

    let teams: Vec<&str> = teams_set.into_iter().collect();

    Json(json!({
        "teams": teams,
        "games": game_labels,
        "players": players_set.into_iter().collect::<Vec<_>>(),
        "goalies": goalies_set.into_iter().collect::<Vec<_>>(),
        "periods": periods_set.into_iter().collect::<Vec<_>>(),
        "events": events_set.into_iter().collect::<Vec<_>>(),
        "strengths": [
            { "value": "5v5", "label": "5v5" },
            { "value": "PP", "label": "PP (5v4 / 5v3 / 4v3)" },
            { "value": "SH", "label": "SH (4v5 / 3v5 / 3v4)" },
            { "value": "Other", "label": "Other (4v4 / 3v3 / EN)" },
        ],
        "opponents": teams,
        "seasons": snap.seasons,
        "season_states": snap.season_states,
        "onice": onice_set.into_iter().collect::<Vec<_>>(),
    }))
    .into_response()
}

/// `GET /api/report/teams`
async fn report_teams(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };
    let mut teams_set: BTreeSet<String> = BTreeSet::new();
    for r in &snap.pbp {
        if !r.kind.is_shot_attempt() {
            continue;
        }
        let ft = snap.s(r.team_for);
        if !ft.is_empty() {
            teams_set.insert(ft.to_string());
        }
    }
    if teams_set.is_empty() {
        for t in &state.teams.teams {
            teams_set.insert(t.name.clone());
        }
    }
    Json(json!({ "teams": teams_set.into_iter().collect::<Vec<_>>() })).into_response()
}

/// `GET /api/report/strengths`
async fn report_strengths(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let q = QueryParams::parse(raw_q.as_deref());
    let team = q.get_one("team").trim();
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };
    let mut strengths_set: BTreeSet<&str> = BTreeSet::new();
    for r in &snap.pbp {
        if !r.kind.is_report_event() {
            continue;
        }
        if !team.is_empty() && snap.s(r.team_for) != team && snap.s(r.team_against) != team {
            continue;
        }
        let st = snap.s(r.strength);
        if !st.is_empty() {
            strengths_set.insert(st);
        }
    }
    Json(json!({ "strengths": strengths_set.into_iter().collect::<Vec<_>>() })).into_response()
}

/// `GET /api/report/games`
async fn report_games(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let q = QueryParams::parse(raw_q.as_deref());
    let f = ReportFilterArgs::from_query(&q);
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };

    let base = filter_report_base_events(&snap, &f, false);
    let mut games_map: HashMap<i32, (&str, &str, &str)> = HashMap::new();
    for r in base {
        if !f.strengths.is_empty() {
            let is_for = f.team_norm.is_empty() || norm_name(snap.s(r.team_for)) == f.team_norm;
            if !strength_matches(snap.s(r.strength), &f.strengths, !is_for) {
                continue;
            }
        }
        games_map.entry(r.game_id).or_insert_with(|| {
            (snap.s(r.date), snap.s(r.team_away), snap.s(r.team_home))
        });
    }

    let mut items: Vec<(String, String, String)> = games_map
        .into_iter()
        .map(|(gid, (date, away, home))| {
            let gid_s = gid.to_string();
            let lbl = if !away.is_empty() && !home.is_empty() {
                format!("{date} {away} at {home}")
            } else {
                format!("{date} {gid_s}")
            };
            (date.to_string(), gid_s, lbl)
        })
        .collect();
    items.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));

    let games: Vec<Value> = items
        .into_iter()
        .map(|(_, val, lbl)| json!({ "value": val, "label": lbl }))
        .collect();
    Json(json!({ "games": games })).into_response()
}

/// `GET /api/report/kpis`
async fn report_kpis(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let q = QueryParams::parse(raw_q.as_deref());
    let f = ReportFilterArgs::from_query(&q);
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };

    let base = filter_report_base_events(&snap, &f, true);
    let mut cf: i64 = 0;
    let mut ca: i64 = 0;
    let mut ff: i64 = 0;
    let mut fa: i64 = 0;
    let mut sf: i64 = 0;
    let mut sa: i64 = 0;
    let mut gf: i64 = 0;
    let mut ga: i64 = 0;
    let mut xgf: f64 = 0.0;
    let mut xga: f64 = 0.0;
    let mut gids: HashSet<i32> = HashSet::new();

    for r in base {
        let raw_str = snap.s(r.strength);
        let is_fen = r.kind.is_fenwick();
        let is_shot = r.kind.is_shot_on_net();
        let is_goal = r.kind.is_goal();
        let xg = r.xg.unwrap_or(0.0);

        if f.team_norm.is_empty() {
            if !f.strengths.is_empty() && !strength_matches(raw_str, &f.strengths, false) {
                continue;
            }
            gids.insert(r.game_id);
            cf += 1;
            if is_fen {
                ff += 1;
            }
            if is_shot {
                sf += 1;
            }
            if is_goal {
                gf += 1;
            }
            xgf += xg;
        } else {
            let is_for_side = norm_name(snap.s(r.team_for)) == f.team_norm;
            let is_ag_side = norm_name(snap.s(r.team_against)) == f.team_norm;
            if is_for_side && strength_matches(raw_str, &f.strengths, false) {
                gids.insert(r.game_id);
                cf += 1;
                if is_fen {
                    ff += 1;
                }
                if is_shot {
                    sf += 1;
                }
                if is_goal {
                    gf += 1;
                }
                xgf += xg;
            }
            if is_ag_side && strength_matches(raw_str, &f.strengths, true) {
                gids.insert(r.game_id);
                ca += 1;
                if is_fen {
                    fa += 1;
                }
                if is_shot {
                    sa += 1;
                }
                if is_goal {
                    ga += 1;
                }
                xga += xg;
            }
        }
    }

    let has_team = !f.team_norm.is_empty();
    let sh_pct = pct1(gf as f64, sf as f64);
    let sv_pct = if sa > 0 {
        Some(round1((1.0 - ga as f64 / sa as f64) * 100.0))
    } else {
        None
    };
    let pdo = match (sh_pct, sv_pct) {
        (Some(sh), Some(sv)) => Some(round1(sh + sv)),
        _ => None,
    };

    Json(json!({
        "metrics": {
            "CA": if has_team { Some(ca) } else { None },
            "CF": cf,
            "CF%": if has_team { pct1(cf as f64, (cf + ca) as f64) } else { None },
            "FA": if has_team { Some(fa) } else { None },
            "FF": ff,
            "FF%": if has_team { pct1(ff as f64, (ff + fa) as f64) } else { None },
            "SA": if has_team { Some(sa) } else { None },
            "SF": sf,
            "SF%": if has_team { pct1(sf as f64, (sf + sa) as f64) } else { None },
            "GA": if has_team { Some(ga) } else { None },
            "GF": gf,
            "GF%": if has_team { pct1(gf as f64, (gf + ga) as f64) } else { None },
            "xGF": round1(xgf),
            "xGA": if has_team { Some(round1(xga)) } else { None },
            "xGF%": if has_team { pct1(xgf, xgf + xga) } else { None },
            "Sh%": sh_pct,
            "Sv%": if has_team { sv_pct } else { None },
            "PDO": if has_team { pdo } else { None },
        },
        "sample": { "games": gids.len() },
    }))
    .into_response()
}

/// `GET /api/report/shotmap`
async fn report_shotmap(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let q = QueryParams::parse(raw_q.as_deref());
    let f = ReportFilterArgs::from_query(&q);
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };

    let base = filter_report_base_events(&snap, &f, true);
    let mut attempts: Vec<Value> = Vec::with_capacity(base.len());
    let mut gids: HashSet<i32> = HashSet::new();

    for r in base {
        let (Some(xv), Some(yv)) = (r.x, r.y) else {
            continue;
        };
        let raw_str = snap.s(r.strength);
        let is_for = f.team_norm.is_empty() || norm_name(snap.s(r.team_for)) == f.team_norm;
        if !f.strengths.is_empty() && !strength_matches(raw_str, &f.strengths, !is_for) {
            continue;
        }
        gids.insert(r.game_id);
        let ev_name = snap.s(r.event);
        let display_ev = if ev_name == "Penaltyshot" {
            "Shot"
        } else {
            ev_name
        };

        let mut obj = Map::with_capacity(20);
        obj.insert("game_id".to_string(), Value::String(r.game_id.to_string()));
        obj.insert("date".to_string(), Value::String(snap.s(r.date).to_string()));
        obj.insert(
            "timestamp".to_string(),
            Value::String(snap.s(r.timestamp).to_string()),
        );
        obj.insert("x".to_string(), json!(round1(xv as f64)));
        obj.insert("y".to_string(), json!(round1(yv as f64)));
        obj.insert("adj_x".to_string(), json!(round1(xv as f64)));
        obj.insert("adj_y".to_string(), json!(round1(yv as f64)));
        obj.insert("event".to_string(), Value::String(display_ev.to_string()));
        obj.insert("goal".to_string(), json!(if r.kind.is_goal() { 1 } else { 0 }));
        obj.insert("strength".to_string(), Value::String(raw_str.to_string()));
        obj.insert(
            "period".to_string(),
            Value::String(snap.s(r.period).to_string()),
        );
        obj.insert(
            "forTeam".to_string(),
            Value::String(snap.s(r.team_for).to_string()),
        );
        obj.insert(
            "againstTeam".to_string(),
            Value::String(snap.s(r.team_against).to_string()),
        );
        obj.insert(
            "shooter".to_string(),
            Value::String(snap.s(r.shooter).to_string()),
        );
        obj.insert(
            "goalie".to_string(),
            Value::String(snap.s(r.goalie).to_string()),
        );
        obj.insert(
            "season".to_string(),
            Value::String(snap.s(r.season).to_string()),
        );
        obj.insert("state".to_string(), Value::String(snap.s(r.state).to_string()));
        obj.insert("xG".to_string(), json!(round4(r.xg.unwrap_or(0.0))));

        let vid = snap.s(r.video_id);
        if !vid.is_empty() {
            if let Some(vt) = r.video_time {
                obj.insert("videoId".to_string(), Value::String(vid.to_string()));
                obj.insert("videoTime".to_string(), json!(vt));
            }
        }
        attempts.push(Value::Object(obj));
    }

    Json(json!({
        "count": attempts.len(),
        "games": gids.len(),
        "attempts": attempts,
    }))
    .into_response()
}

/// `GET /api/report/tables`
async fn report_tables(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let q = QueryParams::parse(raw_q.as_deref());
    let table_type = {
        let t = q.get_one("type").trim();
        if t.is_empty() { "skaters" } else { t }.to_string()
    };
    let by_game = q.get_one("by_game").eq_ignore_ascii_case("true");
    let f = ReportFilterArgs::from_query(&q);

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };

    let sbucket = resolve_strength_bucket(&f.strengths);
    let has_specific_strength = sbucket != "all";

    let rows: Vec<Value> = match table_type.as_str() {
        "skaters" | "skaters_individual" => {
            let shifts = if has_specific_strength {
                state.analytics.get_shifts_toi(false).await.ok()
            } else {
                None
            };
            build_skaters_individual_table(&snap, shifts.as_deref(), &f, by_game)
        }
        "skaters_onice" => {
            let shifts = if has_specific_strength {
                state.analytics.get_shifts_toi(false).await.ok()
            } else {
                None
            };
            build_skaters_onice_table(&state, &snap, shifts.as_deref(), &f, by_game)
        }
        "skaters_zone" => {
            let eff_strength = if f.strengths.len() == 1 {
                f.strengths[0].clone()
            } else if f.strengths.is_empty() {
                "All".to_string()
            } else {
                f.strengths.join(",")
            };
            let g_opt = if f.games.is_empty() {
                None
            } else {
                Some(&f.games)
            };
            compute_skaters_zone_rows(
                &state,
                &snap,
                &f.seasons,
                &f.states,
                &f.team,
                g_opt,
                &eff_strength,
            )
        }
        "goalies" => {
            let shifts = if has_specific_strength {
                state.analytics.get_shifts_toi(false).await.ok()
            } else {
                None
            };
            build_goalies_table(&snap, shifts.as_deref(), &f, by_game)
        }
        "teams" => build_teams_table(&snap, &f),
        _ => Vec::new(),
    };

    Json(json!({ "type": table_type, "rows": rows })).into_response()
}

fn build_skaters_individual_table(
    snap: &AnalyticsSnapshot,
    shifts: Option<&ShiftsToiSnapshot>,
    f: &ReportFilterArgs,
    by_game: bool,
) -> Vec<Value> {
    let goalie_names: HashSet<&str> = snap.goalies.iter().map(String::as_str).collect();
    let has_specific_strength = resolve_strength_bucket(&f.strengths) != "all";

    let base_evts = filter_report_base_events(snap, f, true);
    let has_event_scope = f.has_event_scope();
    let allowed_gids: Option<HashSet<i32>> = if has_event_scope {
        Some(base_evts.iter().map(|e| e.game_id).collect())
    } else {
        None
    };

    // Official lineup GP & TOI (skaters with toi > 0)
    let s_set: Option<HashSet<&str>> = if f.seasons.is_empty() {
        None
    } else {
        Some(f.seasons.iter().map(String::as_str).collect())
    };
    let st_set: Option<HashSet<&str>> = if f.states.is_empty() {
        None
    } else {
        Some(f.states.iter().map(String::as_str).collect())
    };

    let mut lineup_gp: HashMap<(String, String), HashSet<i32>> = HashMap::new();
    let mut lineup_toi_sec: HashMap<(String, String), f64> = HashMap::new();
    let mut lineup_game_toi_sec: HashMap<(String, String, i32), f64> = HashMap::new();

    for lr in &snap.lineups {
        let pos = snap.s(lr.position);
        if pos.eq_ignore_ascii_case("G") || pos.eq_ignore_ascii_case("GOALIE") || lr.toi_sec <= 0 {
            continue;
        }
        if let Some(ref set) = s_set {
            if !set.contains(snap.s(lr.season)) {
                continue;
            }
        }
        if let Some(ref set) = st_set {
            if !set.contains(snap.s(lr.state)) {
                continue;
            }
        }
        if !f.games.is_empty() && !f.games.contains(&lr.game_id) {
            continue;
        }
        if let Some(ref ag) = allowed_gids {
            if !ag.contains(&lr.game_id) {
                continue;
            }
        }
        let t_str = snap.s(lr.team);
        if !f.team_norm.is_empty() && norm_name(t_str) != f.team_norm {
            continue;
        }
        let nm = snap.s(lr.name);
        let k = (nm.to_string(), t_str.to_string());
        lineup_gp.entry(k.clone()).or_default().insert(lr.game_id);
        *lineup_toi_sec.entry(k).or_insert(0.0) += lr.toi_sec as f64;
        *lineup_game_toi_sec
            .entry((nm.to_string(), t_str.to_string(), lr.game_id))
            .or_insert(0.0) += lr.toi_sec as f64;
    }

    struct SkAcc {
        player: String,
        team: String,
        game_id: i32,
        date: String,
        opponent: String,
        season: String,
        state: String,
        gp_games: HashSet<i32>,
        g: i64,
        a1: i64,
        a2: i64,
        shots: i64,
        misses: i64,
        blocked: i64,
        ixg: f64,
    }

    let mut agg: HashMap<(String, String, i32), SkAcc> = HashMap::new();
    fn get_or_new_sk<'a>(
        agg: &'a mut HashMap<(String, String, i32), SkAcc>,
        snap: &AnalyticsSnapshot,
        by_game: bool,
        p_nm: &str,
        t_nm: &str,
        ev: Option<&CompactPbpRow>,
    ) -> &'a mut SkAcc {
        let gid = if by_game {
            ev.map(|e| e.game_id).unwrap_or(0)
        } else {
            0
        };
        agg.entry((p_nm.to_string(), t_nm.to_string(), gid))
            .or_insert_with(|| SkAcc {
                player: p_nm.to_string(),
                team: t_nm.to_string(),
                game_id: gid,
                date: ev.map(|e| snap.s(e.date).to_string()).unwrap_or_default(),
                opponent: ev
                    .map(|e| snap.s(e.team_against).to_string())
                    .unwrap_or_default(),
                season: ev.map(|e| snap.s(e.season).to_string()).unwrap_or_default(),
                state: ev.map(|e| snap.s(e.state).to_string()).unwrap_or_default(),
                gp_games: HashSet::new(),
                g: 0,
                a1: 0,
                a2: 0,
                shots: 0,
                misses: 0,
                blocked: 0,
                ixg: 0.0,
            })
    }

    if !has_event_scope && !by_game {
        for (p_nm, t_nm) in lineup_gp.keys() {
            get_or_new_sk(&mut agg, snap, by_game, p_nm, t_nm, None);
        }
    }

    for e in &base_evts {
        let ft = snap.s(e.team_for);
        if !f.team_norm.is_empty() && norm_name(ft) != f.team_norm {
            continue;
        }
        if !f.strengths.is_empty() && !strength_matches(snap.s(e.strength), &f.strengths, false) {
            continue;
        }
        let sh = snap.s(e.shooter);
        let a1 = snap.s(e.assist1);
        let a2 = snap.s(e.assist2);
        let is_goal = e.kind.is_goal();
        let is_shot = e.kind.is_shot_on_net();
        let xg = e.xg.unwrap_or(0.0);

        if !sh.is_empty() && !goalie_names.contains(sh) && !ft.is_empty() {
            let rec = get_or_new_sk(&mut agg, snap, by_game, sh, ft, Some(e));
            rec.gp_games.insert(e.game_id);
            if is_shot {
                rec.shots += 1;
            } else if e.kind.is_miss() {
                rec.misses += 1;
            } else if e.kind.is_block() {
                rec.blocked += 1;
            }
            if is_goal {
                rec.g += 1;
            }
            rec.ixg += xg;
        }

        if is_goal && !ft.is_empty() {
            if !a1.is_empty() && !goalie_names.contains(a1) {
                let rec = get_or_new_sk(&mut agg, snap, by_game, a1, ft, Some(e));
                rec.gp_games.insert(e.game_id);
                rec.a1 += 1;
            }
            if !a2.is_empty() && !goalie_names.contains(a2) {
                let rec = get_or_new_sk(&mut agg, snap, by_game, a2, ft, Some(e));
                rec.gp_games.insert(e.game_id);
                rec.a2 += 1;
            }
        }
    }

    let strength_lbl = if f.strengths.is_empty() {
        "All".to_string()
    } else {
        f.strengths.join(",")
    };
    let single_strength_lbl = if f.strengths.len() == 1 {
        f.strengths[0].clone()
    } else {
        "All".to_string()
    };
    let season_lbl = if f.seasons.is_empty() {
        "All".to_string()
    } else {
        f.seasons.join(",")
    };
    let state_lbl = if f.states.is_empty() {
        "All".to_string()
    } else {
        f.states.join(",")
    };

    let shift_games_opt = allowed_gids
        .as_ref()
        .or_else(|| if f.games.is_empty() { None } else { Some(&f.games) });
    let (shift_by_pg, tracked_gids) = match (has_specific_strength, shifts) {
        (true, Some(sh)) => compute_shifts_toi_by_player_game(
            snap,
            sh,
            &f.seasons,
            &f.states,
            &f.strengths,
            false,
            shift_games_opt,
        ),
        _ => (HashMap::new(), HashSet::new()),
    };

    let empty_set: HashSet<i32> = HashSet::new();
    let mut rows: Vec<(i64, i64, String, Value)> = Vec::with_capacity(agg.len());

    for r in agg.into_values() {
        let (gp, toi_opt) = if by_game {
            let toi = if has_specific_strength && tracked_gids.contains(&r.game_id) {
                let s_min = shift_by_pg
                    .get(&norm_name(&r.player))
                    .and_then(|m| m.get(&r.game_id))
                    .copied()
                    .unwrap_or(0.0);
                Some(round1(s_min))
            } else {
                let secs = lineup_game_toi_sec
                    .get(&(r.player.clone(), r.team.clone(), r.game_id))
                    .copied()
                    .unwrap_or(0.0);
                Some(if secs > 0.0 { round1(secs / 60.0) } else { 0.0 })
            };
            (1usize, toi)
        } else {
            let key = (r.player.clone(), r.team.clone());
            let lg = lineup_gp.get(&key).unwrap_or(&empty_set);
            let lsec = lineup_toi_sec.get(&key).copied().unwrap_or(0.0);
            let (gp_cnt, toi_m) = resolve_player_strength_gp_toi(
                &r.player,
                lg,
                &r.gp_games,
                lsec,
                has_specific_strength,
                &shift_by_pg,
                &tracked_gids,
            );
            if gp_cnt == 0 {
                continue;
            }
            (gp_cnt, toi_m.map(round1))
        };

        let a = r.a1 + r.a2;
        let p = r.g + a;
        let ixg = round2(r.ixg);
        let gax = round2(r.g as f64 - ixg);
        let sh_pct = if r.shots > 0 {
            round1(r.g as f64 / r.shots as f64 * 100.0)
        } else {
            0.0
        };

        let mut obj = Map::with_capacity(22);
        obj.insert("player".to_string(), json!(r.player));
        obj.insert("team".to_string(), json!(r.team));
        obj.insert("GP".to_string(), json!(gp));
        obj.insert("TOI".to_string(), json!(toi_opt));
        obj.insert("G".to_string(), json!(r.g));
        obj.insert("A1".to_string(), json!(r.a1));
        obj.insert("A2".to_string(), json!(r.a2));
        obj.insert("A".to_string(), json!(a));
        obj.insert("P".to_string(), json!(p));
        obj.insert("Shots".to_string(), json!(r.shots));
        obj.insert("Misses".to_string(), json!(r.misses));
        obj.insert("Blocked".to_string(), json!(r.blocked));
        obj.insert("Shots_in_block".to_string(), json!(r.blocked));
        obj.insert("ixG".to_string(), json!(ixg));
        obj.insert("GAx".to_string(), json!(gax));
        obj.insert("Sh%".to_string(), json!(sh_pct));

        if by_game {
            obj.insert("game_id".to_string(), json!(r.game_id.to_string()));
            obj.insert("date".to_string(), json!(r.date));
            obj.insert("opponent".to_string(), json!(r.opponent));
            obj.insert("season".to_string(), json!(r.season));
            obj.insert("state".to_string(), json!(r.state));
            obj.insert("strength".to_string(), json!(single_strength_lbl));
        } else {
            obj.insert("Season".to_string(), json!(season_lbl));
            obj.insert("Season_State".to_string(), json!(state_lbl));
            obj.insert("Strength".to_string(), json!(strength_lbl));
        }

        rows.push((p, r.g, r.player, Value::Object(obj)));
    }

    rows.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)).then_with(|| a.2.cmp(&b.2)));
    rows.into_iter().map(|(_, _, _, v)| v).collect()
}

fn build_skaters_onice_table(
    state: &AppState,
    snap: &AnalyticsSnapshot,
    shifts: Option<&ShiftsToiSnapshot>,
    f: &ReportFilterArgs,
    by_game: bool,
) -> Vec<Value> {
    let goalie_names: HashSet<&str> = snap.goalies.iter().map(String::as_str).collect();
    let has_specific_strength = resolve_strength_bucket(&f.strengths) != "all";

    let base_evts = filter_report_base_events(snap, f, true);
    let has_event_scope = f.has_event_scope();
    let allowed_gids: Option<HashSet<i32>> = if has_event_scope {
        Some(base_evts.iter().map(|e| e.game_id).collect())
    } else {
        None
    };

    let s_set: Option<HashSet<&str>> = if f.seasons.is_empty() {
        None
    } else {
        Some(f.seasons.iter().map(String::as_str).collect())
    };
    let st_set: Option<HashSet<&str>> = if f.states.is_empty() {
        None
    } else {
        Some(f.states.iter().map(String::as_str).collect())
    };

    let mut lineup_gp: HashMap<(String, String), HashSet<i32>> = HashMap::new();
    let mut lineup_toi_sec: HashMap<(String, String), f64> = HashMap::new();
    let mut lineup_game_toi_sec: HashMap<(String, String, i32), f64> = HashMap::new();

    for lr in &snap.lineups {
        let pos = snap.s(lr.position);
        if pos.eq_ignore_ascii_case("G") || pos.eq_ignore_ascii_case("GOALIE") || lr.toi_sec <= 0 {
            continue;
        }
        if let Some(ref set) = s_set {
            if !set.contains(snap.s(lr.season)) {
                continue;
            }
        }
        if let Some(ref set) = st_set {
            if !set.contains(snap.s(lr.state)) {
                continue;
            }
        }
        if !f.games.is_empty() && !f.games.contains(&lr.game_id) {
            continue;
        }
        if let Some(ref ag) = allowed_gids {
            if !ag.contains(&lr.game_id) {
                continue;
            }
        }
        let t_str = snap.s(lr.team);
        if !f.team_norm.is_empty() && norm_name(t_str) != f.team_norm {
            continue;
        }
        let nm = snap.s(lr.name);
        let k = (nm.to_string(), t_str.to_string());
        lineup_gp.entry(k.clone()).or_default().insert(lr.game_id);
        *lineup_toi_sec.entry(k).or_insert(0.0) += lr.toi_sec as f64;
        *lineup_game_toi_sec
            .entry((nm.to_string(), t_str.to_string(), lr.game_id))
            .or_insert(0.0) += lr.toi_sec as f64;
    }

    struct OnIceAcc {
        player: String,
        team: String,
        game_id: i32,
        date: String,
        opponent: String,
        season: String,
        state: String,
        gp_games: HashSet<i32>,
        cf: i64,
        ca: i64,
        ff: i64,
        fa: i64,
        sf: i64,
        sa: i64,
        gf: i64,
        ga: i64,
        xgf: f64,
        xga: f64,
    }

    let mut agg: HashMap<(String, String, i32), OnIceAcc> = HashMap::new();
    fn get_or_new_oi<'a>(
        agg: &'a mut HashMap<(String, String, i32), OnIceAcc>,
        snap: &AnalyticsSnapshot,
        by_game: bool,
        p_nm: &str,
        t_nm: &str,
        ev: &CompactPbpRow,
        opp_nm: &str,
    ) -> &'a mut OnIceAcc {
        let gid = if by_game { ev.game_id } else { 0 };
        agg.entry((p_nm.to_string(), t_nm.to_string(), gid))
            .or_insert_with(|| OnIceAcc {
                player: p_nm.to_string(),
                team: t_nm.to_string(),
                game_id: gid,
                date: snap.s(ev.date).to_string(),
                opponent: opp_nm.to_string(),
                season: snap.s(ev.season).to_string(),
                state: snap.s(ev.state).to_string(),
                gp_games: HashSet::new(),
                cf: 0,
                ca: 0,
                ff: 0,
                fa: 0,
                sf: 0,
                sa: 0,
                gf: 0,
                ga: 0,
                xgf: 0.0,
                xga: 0.0,
            })
    }

    for e in &base_evts {
        if e.on_ice_home.is_empty() && e.on_ice_away.is_empty() {
            continue;
        }
        let ft = snap.s(e.team_for);
        let op = snap.s(e.team_against);
        let (for_list, ag_list) = if e.is_home_for {
            (&e.on_ice_home, &e.on_ice_away)
        } else {
            (&e.on_ice_away, &e.on_ice_home)
        };
        let raw_str = snap.s(e.strength);
        let match_for = strength_matches(raw_str, &f.strengths, false);
        let match_ag = strength_matches(raw_str, &f.strengths, true);
        let is_fen = e.kind.is_fenwick();
        let is_shot = e.kind.is_shot_on_net();
        let is_goal = e.kind.is_goal();
        let xg = e.xg.unwrap_or(0.0);

        if match_for && !ft.is_empty() && (f.team_norm.is_empty() || norm_name(ft) == f.team_norm)
        {
            for &sym in for_list {
                let nm = snap.s(sym);
                if nm.is_empty() || goalie_names.contains(nm) {
                    continue;
                }
                let rec = get_or_new_oi(&mut agg, snap, by_game, nm, ft, e, op);
                rec.gp_games.insert(e.game_id);
                rec.cf += 1;
                if is_fen {
                    rec.ff += 1;
                }
                if is_shot {
                    rec.sf += 1;
                }
                if is_goal {
                    rec.gf += 1;
                }
                rec.xgf += xg;
            }
        }

        if match_ag && !op.is_empty() && (f.team_norm.is_empty() || norm_name(op) == f.team_norm) {
            for &sym in ag_list {
                let nm = snap.s(sym);
                if nm.is_empty() || goalie_names.contains(nm) {
                    continue;
                }
                let rec = get_or_new_oi(&mut agg, snap, by_game, nm, op, e, ft);
                rec.gp_games.insert(e.game_id);
                rec.ca += 1;
                if is_fen {
                    rec.fa += 1;
                }
                if is_shot {
                    rec.sa += 1;
                }
                if is_goal {
                    rec.ga += 1;
                }
                rec.xga += xg;
            }
        }
    }

    let strength_lbl = if f.strengths.is_empty() {
        "All".to_string()
    } else {
        f.strengths.join(",")
    };
    let single_strength_lbl = if f.strengths.len() == 1 {
        f.strengths[0].clone()
    } else {
        "All".to_string()
    };
    let season_lbl = if f.seasons.is_empty() {
        "All".to_string()
    } else {
        f.seasons.join(",")
    };
    let state_lbl = if f.states.is_empty() {
        "All".to_string()
    } else {
        f.states.join(",")
    };

    let shift_games_opt = allowed_gids
        .as_ref()
        .or_else(|| if f.games.is_empty() { None } else { Some(&f.games) });
    let (shift_by_pg, tracked_gids) = match (has_specific_strength, shifts) {
        (true, Some(sh)) => compute_shifts_toi_by_player_game(
            snap,
            sh,
            &f.seasons,
            &f.states,
            &f.strengths,
            false,
            shift_games_opt,
        ),
        _ => (HashMap::new(), HashSet::new()),
    };

    let zone_map = if !by_game {
        compute_skaters_zone_map(
            state,
            snap,
            &f.seasons,
            &f.states,
            shift_games_opt,
            &strength_lbl,
        )
    } else {
        HashMap::new()
    };

    let empty_set: HashSet<i32> = HashSet::new();
    let mut rows: Vec<(Option<f64>, Option<f64>, String, Value)> = Vec::with_capacity(agg.len());

    for r in agg.into_values() {
        let (gp, toi_opt) = if by_game {
            let toi = if has_specific_strength && tracked_gids.contains(&r.game_id) {
                let s_min = shift_by_pg
                    .get(&norm_name(&r.player))
                    .and_then(|m| m.get(&r.game_id))
                    .copied()
                    .unwrap_or(0.0);
                Some(round1(s_min))
            } else {
                let secs = lineup_game_toi_sec
                    .get(&(r.player.clone(), r.team.clone(), r.game_id))
                    .copied()
                    .unwrap_or(0.0);
                Some(if secs > 0.0 { round1(secs / 60.0) } else { 0.0 })
            };
            (1usize, toi)
        } else {
            let key = (r.player.clone(), r.team.clone());
            let lg = lineup_gp.get(&key).unwrap_or(&empty_set);
            let lsec = lineup_toi_sec.get(&key).copied().unwrap_or(0.0);
            let (gp_cnt, toi_m) = resolve_player_strength_gp_toi(
                &r.player,
                lg,
                &r.gp_games,
                lsec,
                has_specific_strength,
                &shift_by_pg,
                &tracked_gids,
            );
            if gp_cnt == 0 {
                continue;
            }
            (gp_cnt, toi_m.map(round1))
        };

        let xgf = round2(r.xgf);
        let xga = round2(r.xga);
        let cf_pct = pct1(r.cf as f64, (r.cf + r.ca) as f64);
        let ff_pct = pct1(r.ff as f64, (r.ff + r.fa) as f64);
        let sf_pct = pct1(r.sf as f64, (r.sf + r.sa) as f64);
        let gf_pct = pct1(r.gf as f64, (r.gf + r.ga) as f64);
        let xgf_pct = pct1(xgf, xgf + xga);
        let sh_pct = pct1(r.gf as f64, r.sf as f64);
        let sv_pct = if r.sa > 0 {
            Some(round1((1.0 - r.ga as f64 / r.sa as f64) * 100.0))
        } else {
            None
        };
        let pdo = match (sh_pct, sv_pct) {
            (Some(sh), Some(sv)) => Some(round1(sh + sv)),
            _ => None,
        };

        let mut obj = Map::with_capacity(30);
        obj.insert("player".to_string(), json!(r.player));
        obj.insert("team".to_string(), json!(r.team));
        obj.insert("GP".to_string(), json!(gp));
        obj.insert("TOI".to_string(), json!(toi_opt));
        obj.insert("CF".to_string(), json!(r.cf));
        obj.insert("CA".to_string(), json!(r.ca));
        obj.insert("CF%".to_string(), json!(cf_pct));
        obj.insert("FF".to_string(), json!(r.ff));
        obj.insert("FA".to_string(), json!(r.fa));
        obj.insert("FF%".to_string(), json!(ff_pct));
        obj.insert("SF".to_string(), json!(r.sf));
        obj.insert("SA".to_string(), json!(r.sa));
        obj.insert("SF%".to_string(), json!(sf_pct));
        obj.insert("GF".to_string(), json!(r.gf));
        obj.insert("GA".to_string(), json!(r.ga));
        obj.insert("GF%".to_string(), json!(gf_pct));
        obj.insert("xGF".to_string(), json!(xgf));
        obj.insert("xGA".to_string(), json!(xga));
        obj.insert("xGF%".to_string(), json!(xgf_pct));
        obj.insert("Sh%".to_string(), json!(sh_pct));
        obj.insert("Sv%".to_string(), json!(sv_pct));
        obj.insert("PDO".to_string(), json!(pdo));

        if by_game {
            obj.insert("game_id".to_string(), json!(r.game_id.to_string()));
            obj.insert("date".to_string(), json!(r.date));
            obj.insert("opponent".to_string(), json!(r.opponent));
            obj.insert("season".to_string(), json!(r.season));
            obj.insert("state".to_string(), json!(r.state));
            obj.insert("strength".to_string(), json!(single_strength_lbl));
        } else {
            obj.insert("Season".to_string(), json!(season_lbl));
            obj.insert("Season_State".to_string(), json!(state_lbl));
            obj.insert("Strength".to_string(), json!(strength_lbl));
            if let Some(&(oz, nz, dz)) = zone_map.get(&norm_name(&r.player)) {
                obj.insert("OZ%".to_string(), json!(oz));
                obj.insert("NZ%".to_string(), json!(nz));
                obj.insert("DZ%".to_string(), json!(dz));
            }
        }

        rows.push((xgf_pct, cf_pct, r.player, Value::Object(obj)));
    }

    rows.sort_by(|a, b| {
        b.0.unwrap_or(-1.0)
            .total_cmp(&a.0.unwrap_or(-1.0))
            .then_with(|| b.1.unwrap_or(-1.0).total_cmp(&a.1.unwrap_or(-1.0)))
            .then_with(|| a.2.cmp(&b.2))
    });
    rows.into_iter().map(|(_, _, _, v)| v).collect()
}

fn build_goalies_table(
    snap: &AnalyticsSnapshot,
    shifts: Option<&ShiftsToiSnapshot>,
    f: &ReportFilterArgs,
    by_game: bool,
) -> Vec<Value> {
    let has_specific_strength = resolve_strength_bucket(&f.strengths) != "all";

    let base_evts = filter_report_base_events(snap, f, true);
    let has_event_scope = f.has_event_scope();
    let allowed_gids: Option<HashSet<i32>> = if has_event_scope {
        Some(base_evts.iter().map(|e| e.game_id).collect())
    } else {
        None
    };

    let s_set: Option<HashSet<&str>> = if f.seasons.is_empty() {
        None
    } else {
        Some(f.seasons.iter().map(String::as_str).collect())
    };
    let st_set: Option<HashSet<&str>> = if f.states.is_empty() {
        None
    } else {
        Some(f.states.iter().map(String::as_str).collect())
    };

    let mut lineup_gp: HashMap<(String, String), HashSet<i32>> = HashMap::new();
    let mut lineup_toi_sec: HashMap<(String, String), f64> = HashMap::new();
    let mut lineup_game_toi_sec: HashMap<(String, String, i32), f64> = HashMap::new();

    for lr in &snap.lineups {
        let pos = snap.s(lr.position);
        if (!pos.eq_ignore_ascii_case("G") && !pos.eq_ignore_ascii_case("GOALIE"))
            || lr.toi_sec <= 0
        {
            continue;
        }
        if let Some(ref set) = s_set {
            if !set.contains(snap.s(lr.season)) {
                continue;
            }
        }
        if let Some(ref set) = st_set {
            if !set.contains(snap.s(lr.state)) {
                continue;
            }
        }
        if !f.games.is_empty() && !f.games.contains(&lr.game_id) {
            continue;
        }
        if let Some(ref ag) = allowed_gids {
            if !ag.contains(&lr.game_id) {
                continue;
            }
        }
        let t_str = snap.s(lr.team);
        if !f.team_norm.is_empty() && norm_name(t_str) != f.team_norm {
            continue;
        }
        let nm = snap.s(lr.name);
        let k = (nm.to_string(), t_str.to_string());
        lineup_gp.entry(k.clone()).or_default().insert(lr.game_id);
        *lineup_toi_sec.entry(k).or_insert(0.0) += lr.toi_sec as f64;
        *lineup_game_toi_sec
            .entry((nm.to_string(), t_str.to_string(), lr.game_id))
            .or_insert(0.0) += lr.toi_sec as f64;
    }

    struct GoalieAcc {
        player: String,
        team: String,
        game_id: i32,
        date: String,
        opponent: String,
        season: String,
        state: String,
        gp_games: HashSet<i32>,
        sa: i64,
        ga: i64,
        xga: f64,
        xga_sog: f64,
    }

    let mut agg: HashMap<(String, String, i32), GoalieAcc> = HashMap::new();
    for e in &base_evts {
        if e.kind.is_block() {
            continue;
        }
        let gnm = snap.s(e.goalie);
        let gteam = snap.s(e.team_against);
        if gnm.is_empty() || gteam.is_empty() {
            continue;
        }
        if !f.team_norm.is_empty() && norm_name(gteam) != f.team_norm {
            continue;
        }
        if !f.strengths.is_empty() && !strength_matches(snap.s(e.strength), &f.strengths, true) {
            continue;
        }
        let gid = if by_game { e.game_id } else { 0 };
        let rec = agg
            .entry((gnm.to_string(), gteam.to_string(), gid))
            .or_insert_with(|| GoalieAcc {
                player: gnm.to_string(),
                team: gteam.to_string(),
                game_id: gid,
                date: snap.s(e.date).to_string(),
                opponent: snap.s(e.team_for).to_string(),
                season: snap.s(e.season).to_string(),
                state: snap.s(e.state).to_string(),
                gp_games: HashSet::new(),
                sa: 0,
                ga: 0,
                xga: 0.0,
                xga_sog: 0.0,
            });
        rec.gp_games.insert(e.game_id);
        let xg = e.xg.unwrap_or(0.0);
        rec.xga += xg;
        if e.kind.is_shot_on_net() {
            rec.sa += 1;
            rec.xga_sog += xg;
            if e.kind.is_goal() {
                rec.ga += 1;
            }
        }
    }

    let strength_lbl = if f.strengths.is_empty() {
        "All".to_string()
    } else {
        f.strengths.join(",")
    };
    let single_strength_lbl = if f.strengths.len() == 1 {
        f.strengths[0].clone()
    } else {
        "All".to_string()
    };
    let season_lbl = if f.seasons.is_empty() {
        "All".to_string()
    } else {
        f.seasons.join(",")
    };
    let state_lbl = if f.states.is_empty() {
        "All".to_string()
    } else {
        f.states.join(",")
    };

    let shift_games_opt = allowed_gids
        .as_ref()
        .or_else(|| if f.games.is_empty() { None } else { Some(&f.games) });
    let (shift_by_pg, tracked_gids) = match (has_specific_strength, shifts) {
        (true, Some(sh)) => compute_shifts_toi_by_player_game(
            snap,
            sh,
            &f.seasons,
            &f.states,
            &f.strengths,
            true,
            shift_games_opt,
        ),
        _ => (HashMap::new(), HashSet::new()),
    };

    let empty_set: HashSet<i32> = HashSet::new();
    let mut rows: Vec<(f64, i64, String, Value)> = Vec::with_capacity(agg.len());

    for r in agg.into_values() {
        let (gp, toi_opt) = if by_game {
            let toi = if has_specific_strength && tracked_gids.contains(&r.game_id) {
                let s_min = shift_by_pg
                    .get(&norm_name(&r.player))
                    .and_then(|m| m.get(&r.game_id))
                    .copied()
                    .unwrap_or(0.0);
                Some(round1(s_min))
            } else {
                let secs = lineup_game_toi_sec
                    .get(&(r.player.clone(), r.team.clone(), r.game_id))
                    .copied()
                    .unwrap_or(0.0);
                Some(if secs > 0.0 { round1(secs / 60.0) } else { 0.0 })
            };
            (1usize, toi)
        } else {
            let key = (r.player.clone(), r.team.clone());
            let lg = lineup_gp.get(&key).unwrap_or(&empty_set);
            let lsec = lineup_toi_sec.get(&key).copied().unwrap_or(0.0);
            let (gp_cnt, toi_m) = resolve_player_strength_gp_toi(
                &r.player,
                lg,
                &r.gp_games,
                lsec,
                has_specific_strength,
                &shift_by_pg,
                &tracked_gids,
            );
            if gp_cnt == 0 {
                continue;
            }
            (gp_cnt, toi_m.map(round1))
        };

        let xga_all = round2(r.xga);
        let sv = if r.sa > 0 {
            Some(round1((1.0 - r.ga as f64 / r.sa as f64) * 100.0))
        } else {
            None
        };
        let xsv = if r.sa > 0 {
            Some(round1((1.0 - r.xga_sog / r.sa as f64) * 100.0))
        } else {
            None
        };
        let dsv = match (sv, xsv) {
            (Some(s), Some(xs)) => Some(round1(s - xs)),
            _ => None,
        };
        let gsax = round2(xga_all - r.ga as f64);

        let mut obj = Map::with_capacity(20);
        obj.insert("player".to_string(), json!(r.player));
        obj.insert("team".to_string(), json!(r.team));
        obj.insert("GP".to_string(), json!(gp));
        obj.insert("TOI".to_string(), json!(toi_opt));
        obj.insert("SA".to_string(), json!(r.sa));
        obj.insert("GA".to_string(), json!(r.ga));
        obj.insert("xGA".to_string(), json!(xga_all));
        obj.insert("xGA_sog".to_string(), json!(r.xga_sog));
        obj.insert("Sv%".to_string(), json!(sv));
        obj.insert("xSv%".to_string(), json!(xsv));
        obj.insert("dSv%".to_string(), json!(dsv));
        obj.insert("GSAx".to_string(), json!(gsax));

        if by_game {
            obj.insert("game_id".to_string(), json!(r.game_id.to_string()));
            obj.insert("date".to_string(), json!(r.date));
            obj.insert("opponent".to_string(), json!(r.opponent));
            obj.insert("season".to_string(), json!(r.season));
            obj.insert("state".to_string(), json!(r.state));
            obj.insert("strength".to_string(), json!(single_strength_lbl));
        } else {
            obj.insert("Season".to_string(), json!(season_lbl));
            obj.insert("Season_State".to_string(), json!(state_lbl));
            obj.insert("Strength".to_string(), json!(strength_lbl));
        }

        rows.push((gsax, r.sa, r.player, Value::Object(obj)));
    }

    rows.sort_by(|a, b| {
        b.0.total_cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    rows.into_iter().map(|(_, _, _, v)| v).collect()
}

fn build_teams_table(snap: &AnalyticsSnapshot, f: &ReportFilterArgs) -> Vec<Value> {
    let base_evts = filter_report_base_events(snap, f, true);

    struct TeamAcc {
        team: String,
        gp_games: HashSet<i32>,
        cf: i64,
        ca: i64,
        ff: i64,
        fa: i64,
        sf: i64,
        sa: i64,
        gf: i64,
        ga: i64,
        xgf: f64,
        xga: f64,
    }

    let mut agg: BTreeMap<String, TeamAcc> = BTreeMap::new();
    fn get_or_new_tm<'a>(agg: &'a mut BTreeMap<String, TeamAcc>, tm: &str) -> &'a mut TeamAcc {
        agg.entry(tm.to_string()).or_insert_with(|| TeamAcc {
            team: tm.to_string(),
            gp_games: HashSet::new(),
            cf: 0,
            ca: 0,
            ff: 0,
            fa: 0,
            sf: 0,
            sa: 0,
            gf: 0,
            ga: 0,
            xgf: 0.0,
            xga: 0.0,
        })
    }

    for e in &base_evts {
        let ft = snap.s(e.team_for);
        let op = snap.s(e.team_against);
        let raw_str = snap.s(e.strength);
        let is_fen = e.kind.is_fenwick();
        let is_shot = e.kind.is_shot_on_net();
        let is_goal = e.kind.is_goal();
        let xg = e.xg.unwrap_or(0.0);

        if !ft.is_empty() && (f.team_norm.is_empty() || norm_name(ft) == f.team_norm) {
            let rf = get_or_new_tm(&mut agg, ft);
            rf.gp_games.insert(e.game_id);
            if strength_matches(raw_str, &f.strengths, false) {
                rf.cf += 1;
                if is_fen {
                    rf.ff += 1;
                }
                if is_shot {
                    rf.sf += 1;
                }
                if is_goal {
                    rf.gf += 1;
                }
                rf.xgf += xg;
            }
        }
        if !op.is_empty() && (f.team_norm.is_empty() || norm_name(op) == f.team_norm) {
            let ra = get_or_new_tm(&mut agg, op);
            ra.gp_games.insert(e.game_id);
            if strength_matches(raw_str, &f.strengths, true) {
                ra.ca += 1;
                if is_fen {
                    ra.fa += 1;
                }
                if is_shot {
                    ra.sa += 1;
                }
                if is_goal {
                    ra.ga += 1;
                }
                ra.xga += xg;
            }
        }
    }

    let strength_lbl = if f.strengths.is_empty() {
        "All".to_string()
    } else {
        f.strengths.join(",")
    };
    let season_lbl = if f.seasons.is_empty() {
        "All".to_string()
    } else {
        f.seasons.join(",")
    };
    let state_lbl = if f.states.is_empty() {
        "All".to_string()
    } else {
        f.states.join(",")
    };

    let tzmap = compute_teams_zone_map(snap, &f.seasons, &f.states, &f.games, &strength_lbl);

    let mut rows: Vec<(Option<f64>, Option<f64>, String, Value)> = Vec::with_capacity(agg.len());
    for rec in agg.into_values() {
        let xgf = round2(rec.xgf);
        let xga = round2(rec.xga);
        let cf_pct = pct1(rec.cf as f64, (rec.cf + rec.ca) as f64);
        let ff_pct = pct1(rec.ff as f64, (rec.ff + rec.fa) as f64);
        let sf_pct = pct1(rec.sf as f64, (rec.sf + rec.sa) as f64);
        let gf_pct = pct1(rec.gf as f64, (rec.gf + rec.ga) as f64);
        let xgf_pct = pct1(xgf, xgf + xga);
        let sh_pct = pct1(rec.gf as f64, rec.sf as f64);
        let sv_pct = if rec.sa > 0 {
            Some(round1((1.0 - rec.ga as f64 / rec.sa as f64) * 100.0))
        } else {
            None
        };
        let pdo = match (sh_pct, sv_pct) {
            (Some(sh), Some(sv)) => Some(round1(sh + sv)),
            _ => None,
        };
        let zv = tzmap.get(&norm_name(&rec.team)).copied();

        let val = json!({
            "Team": rec.team,
            "team": rec.team,
            "Season": season_lbl,
            "Season_State": state_lbl,
            "Strength": strength_lbl,
            "GP": rec.gp_games.len(),
            "CF": rec.cf, "CA": rec.ca, "CF%": cf_pct,
            "FF": rec.ff, "FA": rec.fa, "FF%": ff_pct,
            "SF": rec.sf, "SA": rec.sa, "SF%": sf_pct,
            "GF": rec.gf, "GA": rec.ga, "GF%": gf_pct,
            "xGF": xgf, "xGA": xga, "xGF%": xgf_pct,
            "Sh%": sh_pct,
            "Sv%": sv_pct,
            "PDO": pdo,
            "OZ%": zv.map(|z| z.0),
            "NZ%": zv.map(|z| z.1),
            "DZ%": zv.map(|z| z.2),
        });
        rows.push((xgf_pct, cf_pct, rec.team, val));
    }

    rows.sort_by(|a, b| {
        b.0.unwrap_or(-1.0)
            .total_cmp(&a.0.unwrap_or(-1.0))
            .then_with(|| b.1.unwrap_or(-1.0).total_cmp(&a.1.unwrap_or(-1.0)))
            .then_with(|| a.2.cmp(&b.2))
    });
    rows.into_iter().map(|(_, _, _, v)| v).collect()
}

/// `GET /api/report/video_events`
async fn report_video_events(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let q = QueryParams::parse(raw_q.as_deref());
    let force_reload = q.get_one("reload") == "1";
    let snap = match state.analytics.load(force_reload).await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };

    let team = {
        let t = q.get_one("team").trim();
        if t.is_empty() { "All" } else { t }
    };
    let season = {
        let s = q.get_one("season").trim();
        if s.is_empty() { "All" } else { s }
    };
    let season_state = {
        let s = q.get_one("season_state").trim();
        if s.is_empty() { "All" } else { s }
    };
    let date_from = q.get_one("date_from");
    let date_to = q.get_one("date_to");

    let games: HashSet<i32> = q
        .get_multi("games")
        .into_iter()
        .filter_map(|g| g.trim().parse::<i32>().ok())
        .collect();
    let periods: HashSet<String> = q.get_multi("periods").into_iter().collect();
    let events_f: HashSet<String> = q.get_multi("events").into_iter().collect();
    let strengths_f = q.get_multi("strengths");
    let players_f: HashSet<String> = q.get_multi("players").into_iter().collect();
    let opponents_f: HashSet<String> = q.get_multi("opponents").into_iter().collect();

    let mut matched: Vec<(String, i64, Value)> = Vec::new();
    for r in &snap.pbp {
        if !r.kind.is_report_event() {
            continue;
        }
        let v_url = snap.s(r.video_url);
        if v_url.is_empty() {
            continue;
        }
        let tm = snap.s(r.team_for);
        let opp = snap.s(r.team_against);
        if team != "All" && tm != team && opp != team {
            continue;
        }
        if season != "All" && snap.s(r.season) != season {
            continue;
        }
        if season_state != "All" && snap.s(r.state) != season_state {
            continue;
        }
        if !games.is_empty() && !games.contains(&r.game_id) {
            continue;
        }
        let per = snap.s(r.period);
        if !periods.is_empty() && !periods.contains(per) {
            continue;
        }
        let ev = snap.s(r.event);
        if !events_f.is_empty() && !events_f.contains(ev) {
            continue;
        }
        let st = snap.s(r.strength);
        if !strengths_f.is_empty() && !strength_matches(st, &strengths_f, false) {
            continue;
        }
        let player = snap.s(r.shooter);
        if !players_f.is_empty() && !players_f.contains(player) {
            continue;
        }
        if !opponents_f.is_empty() && !opponents_f.contains(opp) {
            continue;
        }
        let dt = snap.s(r.date);
        if !date_from.is_empty() && dt < date_from {
            continue;
        }
        if !date_to.is_empty() && dt > date_to {
            continue;
        }

        let gid_s = r.game_id.to_string();
        let vtime = r.video_time.map(|v| v as i64).unwrap_or(0);
        let item = json!({
            "game_id": gid_s,
            "team": tm,
            "event": ev,
            "player": player,
            "video_url": v_url,
            "video_time": vtime,
            "period": per,
            "strength": st,
        });
        matched.push((gid_s, vtime, item));
    }

    matched.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let events: Vec<Value> = matched.into_iter().map(|(_, _, v)| v).collect();
    let count = events.len();
    Json(json!({ "events": events, "count": count })).into_response()
}

/// `POST /api/report/reload`
async fn report_reload(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let mut r2_updated = false;
    if let Some(db) = state.duckdb.as_deref() {
        if db.is_remote() {
            match db.sync_remote(&state.http).await {
                Ok(changed) => {
                    r2_updated = changed;
                    if changed {
                        state.invalidate_data_caches();
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "Remote R2 sync failed during /api/report/reload");
                }
            }
        }
    }
    match state.analytics.load(true).await {
        Ok(snap) => {
            let count = snap.pbp.iter().filter(|r| r.kind.is_report_event()).count();
            Json(json!({ "status": "reloaded", "rows": count, "r2_updated": r2_updated }))
                .into_response()
        }
        Err(e) => internal_err(e).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_query_params_repeated_and_comma() {
        let q = QueryParams::parse(Some(
            "team=Montr%C3%A9al+Victoire&seasons=2024/2025,2025/2026&strengths=5v5&strengths=PP",
        ));
        assert_eq!(q.get_one("team"), "Montréal Victoire");
        assert_eq!(q.get_multi("seasons"), vec!["2024/2025", "2025/2026"]);
        assert_eq!(q.get_multi("strengths"), vec!["5v5", "PP"]);
    }

    #[test]
    fn test_strength_matching_and_goalie_inversion() {
        let pp = vec!["PP".to_string()];
        let sh = vec!["SH".to_string()];
        let other = vec!["Other".to_string()];
        assert!(strength_matches("5v4", &pp, false));
        assert!(!strength_matches("5v4", &pp, true));
        assert!(strength_matches("4v5", &pp, true));
        assert!(strength_matches("5v4", &sh, true));
        assert!(strength_matches("4v4", &other, false));
        assert!(strength_matches("ENA", &other, false));
        assert!(!strength_matches("5v5", &other, false));
    }

    #[test]
    fn test_py_round_exact_parity() {
        assert_eq!(round1(681.0 / 60.0), 11.3);
        assert_eq!(round1(1197.0 / 60.0), 19.9);
        assert_eq!(round1(1.0 / 16.0 * 100.0), 6.2);
        assert_eq!(round1(9.0 / 16.0 * 100.0), 56.2);
        assert_eq!(round1(117.0 / 60.0), 1.9);
        assert_eq!(round1(31143.0 / 60.0), 519.0);
        assert_eq!(round2(1.575), 1.57);
    }
}
