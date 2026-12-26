use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use chrono::{Datelike, NaiveDate, Utc};
use serde_json::{json, Value};

use crate::clients::hockeytech::{abs_asset_url, prefer_240_asset_url};
use crate::state::{AppState, CachedSkaterProfile};
use crate::store::analytics::{
    shift_bucket_code, AnalyticsSnapshot, CompactPbpRow, EventKind, PlayerProfile,
    ShiftsToiSnapshot, BUCKET_5V5, BUCKET_OTHER, BUCKET_PP, BUCKET_SH,
};
use crate::store::intern::{norm_name, Sym};
use crate::store::teams::TeamDirectory;

const GROUPED_STRENGTHS: [&str; 4] = ["5v5", "PP", "SH", "Other"];
const SLOT_BOX_IDS: [&str; 4] = ["O07", "O11", "O06", "O08"];

/// `/api/skaters/*`, `/api/goalies/*`, and `/api/teams/card` (18 routes total).
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        // Legacy / core Skaters routes (flask_app.py)
        .route("/api/skaters/filters", get(skaters_filters))
        .route("/api/skaters/stats", get(skaters_stats))
        .route("/api/skaters/shotmap", get(skaters_shotmap))
        .route("/api/skaters/performance", get(skaters_performance))
        .route("/api/skaters/goalies", get(skaters_goalies))
        .route("/api/skaters/player_image", get(skaters_player_image))
        // Legacy / core Goalies routes (flask_app.py)
        .route("/api/goalies/filters", get(goalies_filters))
        .route("/api/goalies/stats", get(goalies_stats))
        .route("/api/goalies/shotmap", get(goalies_shotmap))
        .route("/api/goalies/performance", get(goalies_performance))
        .route("/api/goalies/player_image", get(goalies_player_image))
        // Player Pages Blueprint routes (player_pages_api.py)
        .route("/api/skaters/shooting-meta", get(skaters_shooting_meta))
        .route("/api/goalies/goaltending-meta", get(goalies_goaltending_meta))
        .route("/api/skaters/shooting", get(skaters_shooting))
        .route("/api/goalies/goaltending", get(goalies_goaltending))
        .route("/api/skaters/card", get(skaters_card))
        .route("/api/goalies/card", get(goalies_card))
        .route("/api/teams/card", get(teams_card))
}

// ============================================================================
// Query String & Formatting Helpers
// ============================================================================

#[derive(Debug, Default)]
struct QueryArgs {
    pairs: Vec<(String, String)>,
}

impl QueryArgs {
    fn parse(raw: Option<&str>) -> Self {
        let mut pairs = Vec::new();
        let Some(qs) = raw else {
            return Self { pairs };
        };
        for segment in qs.split('&') {
            if segment.is_empty() {
                continue;
            }
            let (k_raw, v_raw) = match segment.split_once('=') {
                Some((k, v)) => (k, v),
                None => (segment, ""),
            };
            let k = decode_query_component(k_raw);
            let v = decode_query_component(v_raw);
            pairs.push((k, v));
        }
        Self { pairs }
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.pairs
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    fn get_trimmed(&self, key: &str) -> &str {
        self.get(key).map(str::trim).unwrap_or("")
    }

    fn get_or<'a>(&'a self, key: &str, default: &'a str) -> &'a str {
        self.get(key).unwrap_or(default)
    }

    /// Mirrors `player_pages_api._get_multi_arg`: splits commas, trims, drops empty & `"all"`.
    fn get_multi_no_all(&self, key: &str) -> Vec<String> {
        let mut out = Vec::new();
        for (k, v) in &self.pairs {
            if k != key {
                continue;
            }
            for part in v.split(',') {
                let p = part.trim();
                if !p.is_empty() && !p.eq_ignore_ascii_case("all") {
                    out.push(p.to_string());
                }
            }
        }
        out
    }

    /// Mirrors `flask_app._get_multi`: collects repeated keys, splits comma if single value has `,`.
    fn get_multi_legacy(&self, key: &str) -> Vec<String> {
        let mut vals: Vec<String> = self
            .pairs
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
            .collect();
        if vals.len() == 1 && vals[0].contains(',') {
            vals = vals[0]
                .split(',')
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
                .collect();
        }
        vals.into_iter().filter(|v| !v.is_empty()).collect()
    }
}

fn decode_query_component(s: &str) -> String {
    let plus_replaced = s.replace('+', " ");
    urlencoding::decode(&plus_replaced)
        .map(|c| c.into_owned())
        .unwrap_or(plus_replaced)
}

#[inline]
fn clean_zero(v: f64) -> f64 {
    if v == 0.0 {
        0.0
    } else {
        v
    }
}

/// Exact Python 3 `round(v, prec)` semantics (IEEE-754 decimal round-half-to-even).
/// Uses a zero-allocation fast path when away from `.5` midpoints, and exact decimal
/// formatting on boundary values (e.g. `1137.0 / 60.0 = 18.949999999999999289... -> 18.9`).
#[inline]
fn py_round(v: f64, scale: f64, prec: usize) -> f64 {
    if !v.is_finite() {
        return v;
    }
    let scaled = v * scale;
    let frac = scaled.fract().abs();
    if (frac - 0.5).abs() > 1e-9 {
        return clean_zero(scaled.round_ties_even() / scale);
    }
    let s = format!("{v:.prec$}");
    clean_zero(
        s.parse::<f64>()
            .unwrap_or_else(|_| scaled.round_ties_even() / scale),
    )
}

#[inline]
fn r1(v: f64) -> f64 {
    py_round(v, 10.0, 1)
}

#[inline]
fn r2(v: f64) -> f64 {
    py_round(v, 100.0, 2)
}

#[inline]
fn r4(v: f64) -> f64 {
    py_round(v, 10_000.0, 4)
}

#[inline]
fn is_pp_strength(raw: &str) -> bool {
    matches!(raw, "5v4" | "5v3" | "4v3")
}

#[inline]
fn is_sh_strength(raw: &str) -> bool {
    matches!(raw, "4v5" | "3v5" | "3v4")
}

#[inline]
fn is_core_strength(raw: &str) -> bool {
    raw == "5v5" || is_pp_strength(raw) || is_sh_strength(raw)
}

/// Mirrors `player_pages_api._strength_matches`.
fn strength_matches(raw_strength: &str, strengths: &[String], is_goalie: bool) -> bool {
    if strengths.is_empty() {
        return true;
    }
    let s = raw_strength.trim();
    for tok in strengths {
        let tl = tok.trim().to_ascii_lowercase();
        if tl.is_empty() || tl == "all" {
            return true;
        }
        match tl.as_str() {
            "5v5" => {
                if s == "5v5" {
                    return true;
                }
            }
            "pp" => {
                if if is_goalie {
                    is_sh_strength(s)
                } else {
                    is_pp_strength(s)
                } {
                    return true;
                }
            }
            "sh" => {
                if if is_goalie {
                    is_pp_strength(s)
                } else {
                    is_sh_strength(s)
                } {
                    return true;
                }
            }
            "other" => {
                if !is_core_strength(s) {
                    return true;
                }
            }
            _ => {
                if s == tok.trim() {
                    return true;
                }
            }
        }
    }
    false
}

/// Parse `"5v4"` -> `Some((5, 4))` matching `report_data._parse_strength`.
fn parse_strength_pair(s: &str) -> Option<(i32, i32)> {
    let token = s.trim().split_whitespace().next()?;
    let (a, b) = token.split_once('v').or_else(|| token.split_once('V'))?;
    Some((a.parse().ok()?, b.parse().ok()?))
}

/// Mirrors `report_data._strength_group_match` (with `is_for = true`).
fn report_strength_group_match(row_strength: &str, group: &str) -> bool {
    let g = group.trim();
    let gl = g.to_ascii_lowercase();
    if gl.is_empty() || gl == "all" {
        return true;
    }
    let parsed = parse_strength_pair(row_strength);
    match gl.as_str() {
        "5v5" => parsed == Some((5, 5)) || row_strength.trim() == "5v5",
        "pp" => matches!(parsed, Some((5, 4) | (5, 3) | (4, 3))),
        "sh" => matches!(parsed, Some((4, 5) | (3, 5) | (3, 4))),
        "other" => !matches!(
            parsed,
            Some((5, 5) | (5, 4) | (5, 3) | (4, 3) | (4, 5) | (3, 5) | (3, 4))
        ),
        "ev" => matches!(parsed, Some((a, b)) if a == b),
        _ => row_strength.trim() == g,
    }
}

/// Mirrors `flask_app._invert_goalie_strengths`.
fn invert_goalie_strength(tok: &str) -> String {
    let vu = tok.trim().to_ascii_uppercase();
    if vu == "PP" {
        "SH".to_string()
    } else if vu == "SH" {
        "PP".to_string()
    } else {
        tok.to_string()
    }
}

fn team_code_and_color(team_name: &str, teams: &TeamDirectory) -> (String, String) {
    let trimmed = team_name.trim();
    if trimmed.is_empty() {
        return (String::new(), String::new());
    }
    if let Some(t) = teams.get_by_name(trimmed) {
        return (t.team_code.clone(), t.color.clone());
    }
    let code = trimmed
        .split_whitespace()
        .next()
        .map(|w| w.chars().take(3).collect::<String>().to_ascii_uppercase())
        .unwrap_or_default();
    (code, String::new())
}

fn calc_age(birth_date_str: &str) -> Option<i32> {
    if birth_date_str.len() < 10 {
        return None;
    }
    let b = NaiveDate::parse_from_str(&birth_date_str[..10], "%Y-%m-%d").ok()?;
    let today = Utc::now().date_naive();
    let mut years = today.year() - b.year();
    if (today.month(), today.day()) < (b.month(), b.day()) {
        years -= 1;
    }
    Some(years.max(0))
}

fn snapshot_error(err: anyhow::Error) -> impl IntoResponse {
    tracing::error!(error = %err, "Failed to load AnalyticsSnapshot");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": "failed to load analytics data" })),
    )
}

// ============================================================================
// Legacy Report-Backed Row Filter (for flask_app.py Skaters & Goalies routes)
// ============================================================================

struct LegacyFilter<'a> {
    season: &'a str,
    seasons_multi: Vec<String>,
    season_state: &'a str,
    season_states_multi: Vec<String>,
    strength: String,
    strengths_multi: Vec<String>,
    date_from: &'a str,
    date_to: &'a str,
    segment: &'a str,
}

impl<'a> LegacyFilter<'a> {
    fn from_args(args: &'a QueryArgs, is_goalie: bool) -> Self {
        let mut strength = args.get_or("strength", "All").to_string();
        let mut strengths_multi = args.get_multi_legacy("strengths");
        if is_goalie {
            if !strengths_multi.is_empty() {
                strengths_multi = strengths_multi
                    .iter()
                    .map(|s| invert_goalie_strength(s))
                    .collect();
            } else if !strength.is_empty() && strength != "All" {
                strength = invert_goalie_strength(&strength);
            }
        }
        Self {
            season: args.get_or("season", "All"),
            seasons_multi: args.get_multi_legacy("seasons"),
            season_state: args.get_or("season_state", "All"),
            season_states_multi: args.get_multi_legacy("season_states"),
            strength,
            strengths_multi,
            date_from: args.get_or("date_from", ""),
            date_to: args.get_or("date_to", ""),
            segment: args.get_or("segment", "all"),
        }
    }

    fn filter_rows<'b>(&self, snap: &'b AnalyticsSnapshot) -> Vec<&'b CompactPbpRow> {
        let mut rows: Vec<&'b CompactPbpRow> = Vec::new();
        for r in &snap.pbp {
            if !r.kind.is_report_event() {
                continue;
            }
            let r_season = snap.s(r.season);
            if !self.seasons_multi.is_empty() {
                if !self.seasons_multi.iter().any(|s| s == r_season) {
                    continue;
                }
            } else if self.season != "All" && r_season != self.season {
                continue;
            }

            let r_state = snap.s(r.state);
            if !self.season_states_multi.is_empty() {
                if !self.season_states_multi.iter().any(|s| s == r_state) {
                    continue;
                }
            } else if self.season_state != "All" && r_state != self.season_state {
                continue;
            }

            let r_str = snap.s(r.strength);
            if !self.strengths_multi.is_empty() {
                if !self
                    .strengths_multi
                    .iter()
                    .any(|sf| report_strength_group_match(r_str, sf))
                {
                    continue;
                }
            }

            let r_date = snap.s(r.date);
            if !self.date_from.is_empty() && r_date < self.date_from {
                continue;
            }
            if !self.date_to.is_empty() && r_date > self.date_to {
                continue;
            }

            if self.strength != "All" && !self.strength.is_empty() {
                if !report_strength_group_match(r_str, &self.strength) {
                    continue;
                }
            }

            rows.push(r);
        }

        let seg = self.segment.to_ascii_lowercase();
        if matches!(seg.as_str(), "last5" | "last_5" | "last10" | "last_10") {
            let n = if seg.ends_with("10") { 10 } else { 5 };
            let mut gids: Vec<i32> = rows
                .iter()
                .map(|r| r.game_id)
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();
            gids.sort_by(|a, b| {
                let da = snap.game_meta.get(a).map(|m| m.date.as_str()).unwrap_or("");
                let db = snap.game_meta.get(b).map(|m| m.date.as_str()).unwrap_or("");
                da.cmp(db).then_with(|| a.cmp(b))
            });
            let start = gids.len().saturating_sub(n);
            let keep: HashSet<i32> = gids[start..].iter().copied().collect();
            rows.retain(|r| keep.contains(&r.game_id));
        }

        rows
    }
}

/// Fetch or return cached HockeyTech profile fields (`jersey`, `position`, `birthDate`, `age`)
/// and optionally resolve team name from game summaries (up to `max_games` recent games).
async fn enrich_profile_from_summaries(
    state: &AppState,
    snap: &AnalyticsSnapshot,
    player_name: &str,
    games_played: &[i32],
    default_pos: &str,
    initial_team: String,
    max_games: usize,
) -> Value {
    let mut team = initial_team;
    let mut jersey = String::new();
    let mut position = default_pos.to_string();
    let mut birth_date = String::new();
    let mut age: Option<i32> = None;

    if let Some(cached) = state.player_profile_cache.get(player_name).await {
        jersey = cached.jersey;
        if !cached.position.is_empty() {
            position = cached.position;
        }
        birth_date = cached.birth_date;
        age = cached.age;
    } else if !games_played.is_empty() {
        let mut sorted_gids = games_played.to_vec();
        sorted_gids.sort_by(|a, b| {
            let da = snap.game_meta.get(a).map(|m| m.date.as_str()).unwrap_or("");
            let db = snap.game_meta.get(b).map(|m| m.date.as_str()).unwrap_or("");
            db.cmp(da).then_with(|| b.cmp(a))
        });

        let mut found = false;
        'outer: for &gid in sorted_gids.iter().take(max_games) {
            let Some(summary) = state.get_game_summary_cached(gid).await else {
                continue;
            };
            for side in ["homeTeam", "visitingTeam"] {
                let Some(t) = summary.get(side).and_then(Value::as_object) else {
                    continue;
                };
                let tname = t.get("name").and_then(Value::as_str).unwrap_or("");
                for group in ["skaters", "goalies"] {
                    let Some(arr) = t.get(group).and_then(Value::as_array) else {
                        continue;
                    };
                    for p in arr {
                        if p.get("name").and_then(Value::as_str) != Some(player_name) {
                            continue;
                        }
                        jersey = p
                            .get("jersey")
                            .and_then(|v| v.as_str().map(str::to_string).or_else(|| Some(v.to_string())))
                            .unwrap_or_default();
                        let pos_s = p.get("position").and_then(Value::as_str).unwrap_or("");
                        if !pos_s.is_empty() {
                            position = pos_s.to_string();
                        }
                        birth_date = p
                            .get("birthDate")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        age = calc_age(&birth_date);
                        if !tname.is_empty() && tname != "Home Team" && tname != "Visiting Team" {
                            team = tname.to_string();
                        }
                        found = true;
                        break 'outer;
                    }
                }
            }
        }

        // Backfill from AnalyticsSnapshot profile if summary didn't provide jersey/position
        if !found {
            if let Some(prof) = snap.profiles.get(player_name) {
                if jersey.is_empty() {
                    jersey = prof.jersey.clone();
                }
                if position.is_empty() && !prof.position.is_empty() {
                    position = prof.position.clone();
                }
            }
        }

        state
            .player_profile_cache
            .insert(
                player_name.to_string(),
                CachedSkaterProfile {
                    jersey: jersey.clone(),
                    position: position.clone(),
                    birth_date: birth_date.clone(),
                    age,
                },
            )
            .await;
    }

    json!({
        "team": team,
        "jersey": jersey,
        "position": position,
        "birthDate": birth_date,
        "age": age,
    })
}

/// Goal deduplication key matching `flask_app.py::skaters_stats` / `skaters_performance`.
fn goal_dedup_key(r: &CompactPbpRow) -> (i32, Sym, Sym, Sym, Sym, Sym, Sym, Option<u32>, Option<u32>) {
    (
        r.game_id,
        r.period,
        r.timestamp,
        r.shooter,
        r.assist1,
        r.assist2,
        r.strength,
        r.x.map(f32::to_bits),
        r.y.map(f32::to_bits),
    )
}

// ============================================================================
// Part A: Legacy / Core Skaters & Goalies Routes (`flask_app.py`)
// ============================================================================

async fn skaters_filters(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let mut players_set: HashSet<&str> = HashSet::new();
    for lr in &snap.lineups {
        let pos = snap.s(lr.position);
        let nm = snap.s(lr.name);
        if !nm.is_empty() && !pos.eq_ignore_ascii_case("G") {
            players_set.insert(nm);
        }
    }
    let mut players: Vec<&str> = players_set.into_iter().collect();
    players.sort_unstable();

    let (seasons, season_states, strengths) = report_filter_sets(&snap);

    Json(json!({
        "players": players,
        "seasons": seasons,
        "season_states": season_states,
        "strengths": strengths,
    }))
    .into_response()
}

async fn goalies_filters(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let mut goalies_set: HashSet<&str> = HashSet::new();
    for lr in &snap.lineups {
        let pos = snap.s(lr.position);
        let nm = snap.s(lr.name);
        if !nm.is_empty() && pos.eq_ignore_ascii_case("G") {
            goalies_set.insert(nm);
        }
    }
    let mut players: Vec<&str> = goalies_set.into_iter().collect();
    players.sort_unstable();

    let (seasons, season_states, strengths) = report_filter_sets(&snap);

    Json(json!({
        "players": players,
        "seasons": seasons,
        "season_states": season_states,
        "strengths": strengths,
    }))
    .into_response()
}

fn report_filter_sets(snap: &AnalyticsSnapshot) -> (Vec<&str>, Vec<&str>, Vec<&str>) {
    let mut seasons_set: HashSet<&str> = HashSet::new();
    let mut states_set: HashSet<&str> = HashSet::new();
    let mut strengths_set: HashSet<&str> = HashSet::new();
    for r in &snap.pbp {
        if !r.kind.is_report_event() {
            continue;
        }
        let s = snap.s(r.season);
        if !s.is_empty() {
            seasons_set.insert(s);
        }
        let st = snap.s(r.state);
        if !st.is_empty() {
            states_set.insert(st);
        }
        let sr = snap.s(r.strength);
        if !sr.is_empty() {
            strengths_set.insert(sr);
        }
    }
    let mut seasons: Vec<&str> = seasons_set.into_iter().collect();
    let mut states: Vec<&str> = states_set.into_iter().collect();
    let mut strengths: Vec<&str> = strengths_set.into_iter().collect();
    seasons.sort_unstable();
    states.sort_unstable();
    strengths.sort_unstable();
    (seasons, states, strengths)
}

async fn skaters_stats(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let player = args.get_trimmed("player").to_string();
    if player.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "player required" })))
            .into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let filter = LegacyFilter::from_args(&args, false);
    let rows = filter.filter_rows(&snap);
    let player_sym = snap.sym(&player);

    let mut game_ids: HashSet<i32> = HashSet::new();
    for r in &rows {
        game_ids.insert(r.game_id);
    }

    let mut games_played: Vec<i32> = Vec::new();
    let mut total_toi_secs: i64 = 0;
    if let Some(psym) = player_sym {
        for &gid in &game_ids {
            if let Some(&secs) = snap.toi_lookup.get(&(gid, psym)) {
                if secs > 0 {
                    games_played.push(gid);
                    total_toi_secs += secs as i64;
                }
            }
        }
    }
    let gp = games_played.len();
    let toi = if total_toi_secs > 0 {
        r1(total_toi_secs as f64 / 60.0)
    } else {
        0.0
    };

    let mut shots: usize = 0;
    let mut xg_sum: f64 = 0.0;
    let mut seen_goals = HashSet::new();
    let mut goals: usize = 0;
    let mut a1: usize = 0;
    let mut a2: usize = 0;
    let mut penalties_taken: usize = 0;

    if let Some(psym) = player_sym {
        for r in &rows {
            if r.shooter == psym && r.kind.is_report_shot() {
                shots += 1;
                xg_sum += r.xg.unwrap_or(0.0);
            }
            if r.kind == EventKind::Goal {
                if seen_goals.insert(goal_dedup_key(r)) {
                    if r.shooter == psym {
                        goals += 1;
                    }
                    if r.assist1 == psym {
                        a1 += 1;
                    }
                    if r.assist2 == psym {
                        a2 += 1;
                    }
                }
            }
            if r.kind == EventKind::Penalty && r.shooter == psym {
                penalties_taken += 1;
            }
        }
    }

    let xg = r2(xg_sum);
    let points = goals + a1 + a2;
    let sh_pct = if shots > 0 {
        r1(goals as f64 / shots as f64 * 100.0)
    } else {
        0.0
    };
    let pim = penalties_taken * 2;

    // Best-effort team from latest played game
    let mut team = String::new();
    if let Some(psym) = player_sym {
        if let Some(&latest_gid) = games_played.iter().max_by(|a, b| {
            let da = snap.game_meta.get(a).map(|m| m.date.as_str()).unwrap_or("");
            let db = snap.game_meta.get(b).map(|m| m.date.as_str()).unwrap_or("");
            da.cmp(db).then_with(|| a.cmp(b))
        }) {
            if let Some(det) = snap.lineup_detail.get(&(latest_gid, psym)) {
                team = snap.s(det.team).trim().to_string();
            }
            if team.is_empty() {
                for r in &rows {
                    if r.game_id == latest_gid && r.shooter == psym && !r.team_for.is_empty() {
                        team = snap.s(r.team_for).to_string();
                        break;
                    }
                }
            }
        }
        if team.is_empty() {
            for r in &rows {
                if r.shooter == psym && !r.team_for.is_empty() {
                    team = snap.s(r.team_for).to_string();
                    break;
                }
            }
        }
    }

    let profile =
        enrich_profile_from_summaries(&state, &snap, &player, &games_played, "", team, 2).await;

    Json(json!({
        "player": player,
        "profile": profile,
        "stats": {
            "GP": gp,
            "TOI": toi,
            "Shots": shots,
            "Goals": goals,
            "A1": a1,
            "A2": a2,
            "Points": points,
            "PIM": pim,
            "xG": xg,
            "Sh%": sh_pct,
        }
    }))
    .into_response()
}

async fn skaters_shotmap(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let player = args.get_trimmed("player");
    if player.is_empty() {
        return Json(json!({ "attempts": [] })).into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let Some(psym) = snap.sym(player) else {
        return Json(json!({ "attempts": [] })).into_response();
    };

    let filter = LegacyFilter::from_args(&args, false);
    let mut rows = filter.filter_rows(&snap);
    // Match `report_data.py::pbp_rows` sort key: (date, str(game_id), str(period))
    // while preserving deterministic chronological `event_id` order within each period.
    rows.sort_by(|a, b| {
        let da = snap
            .game_meta
            .get(&a.game_id)
            .map(|m| m.date.as_str())
            .filter(|d| !d.is_empty())
            .unwrap_or_else(|| snap.s(a.date));
        let db = snap
            .game_meta
            .get(&b.game_id)
            .map(|m| m.date.as_str())
            .filter(|d| !d.is_empty())
            .unwrap_or_else(|| snap.s(b.date));
        da.cmp(db)
            .then_with(|| a.game_id.to_string().cmp(&b.game_id.to_string()))
            .then_with(|| snap.s(a.period).cmp(snap.s(b.period)))
    });

    let mut attempts = Vec::new();
    for r in rows {
        if r.shooter != psym
            || !matches!(
                r.kind,
                EventKind::Shot | EventKind::Goal | EventKind::Miss | EventKind::Block
            )
        {
            continue;
        }
        attempts.push(json!({
            "adj_x": r.adj_x.map(|v| r4(v as f64)),
            "adj_y": r.adj_y.map(|v| r4(v as f64)),
            "event": snap.s(r.event),
            "forTeam": snap.s(r.team_for),
            "againstTeam": snap.s(r.team_against),
            "strength": snap.s(r.strength),
            "shooter": snap.s(r.shooter),
            "goalie": snap.s(r.goalie),
            "period": snap.s(r.period),
            "xG": r.xg,
        }));
    }

    Json(json!({ "attempts": attempts })).into_response()
}

async fn skaters_performance(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let player = args.get_trimmed("player").to_string();
    if player.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "player required" })))
            .into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let filter = LegacyFilter::from_args(&args, false);
    let rows = filter.filter_rows(&snap);
    let Some(psym) = snap.sym(&player) else {
        return Json(json!({ "player": player, "games": [] })).into_response();
    };

    let game_ids: HashSet<i32> = rows.iter().map(|r| r.game_id).collect();
    let mut games_played: Vec<i32> = game_ids
        .into_iter()
        .filter(|&gid| snap.toi_lookup.get(&(gid, psym)).copied().unwrap_or(0) > 0)
        .collect();

    games_played.sort_by(|a, b| {
        let da = snap
            .game_meta
            .get(a)
            .map(|m| m.date.as_str())
            .filter(|d| !d.is_empty())
            .unwrap_or("9999-99-99");
        let db = snap
            .game_meta
            .get(b)
            .map(|m| m.date.as_str())
            .filter(|d| !d.is_empty())
            .unwrap_or("9999-99-99");
        da.cmp(db).then_with(|| a.cmp(b))
    });

    #[derive(Default)]
    struct GameRec {
        goals: i64,
        assists: i64,
        shots: i64,
        xg: f64,
        pim: i64,
        toi: f64,
    }

    let mut by_game: HashMap<i32, GameRec> = HashMap::with_capacity(games_played.len());
    for &gid in &games_played {
        let secs = snap.toi_lookup.get(&(gid, psym)).copied().unwrap_or(0);
        by_game.insert(
            gid,
            GameRec {
                toi: if secs > 0 { r1(secs as f64 / 60.0) } else { 0.0 },
                ..Default::default()
            },
        );
    }

    let mut seen_goals = HashSet::new();
    for r in &rows {
        let Some(rec) = by_game.get_mut(&r.game_id) else {
            continue;
        };
        if r.shooter == psym && r.kind.is_report_shot() {
            rec.shots += 1;
            rec.xg += r.xg.unwrap_or(0.0);
        }
        if r.kind == EventKind::Goal {
            if seen_goals.insert(goal_dedup_key(r)) {
                if r.shooter == psym {
                    rec.goals += 1;
                }
                if r.assist1 == psym {
                    rec.assists += 1;
                }
                if r.assist2 == psym {
                    rec.assists += 1;
                }
            }
        }
        if r.kind == EventKind::Penalty && r.shooter == psym {
            rec.pim += 2;
        }
    }

    let mut run_goals: i64 = 0;
    let mut run_assists: i64 = 0;
    let mut run_points: i64 = 0;
    let mut run_shots: i64 = 0;
    let mut run_xg: f64 = 0.0;
    let mut run_gax: f64 = 0.0;
    let mut run_pim: i64 = 0;
    let mut run_toi: f64 = 0.0;

    let mut out_games = Vec::with_capacity(games_played.len());
    for (idx, gid) in games_played.into_iter().enumerate() {
        let rec = by_game.remove(&gid).unwrap_or_default();
        let xg = r2(rec.xg);
        let points = rec.goals + rec.assists;
        let gax = r2(rec.goals as f64 - xg);
        let toi = r1(rec.toi);

        run_goals += rec.goals;
        run_assists += rec.assists;
        run_points += points;
        run_shots += rec.shots;
        run_xg = r2(run_xg + xg);
        run_gax = r2(run_gax + gax);
        run_pim += rec.pim;
        run_toi = r1(run_toi + toi);

        let meta = snap.game_meta.get(&gid);
        out_games.push(json!({
            "gameNumber": idx + 1,
            "gameId": gid.to_string(),
            "date": meta.map(|m| m.date.as_str()).unwrap_or(""),
            "season": meta.map(|m| m.season.as_str()).unwrap_or(""),
            "per_game": {
                "Goals": rec.goals,
                "Assists": rec.assists,
                "Points": points,
                "Shots": rec.shots,
                "xG": xg,
                "GAx": gax,
                "PIM": rec.pim,
                "TOI": toi,
            },
            "running": {
                "Goals": run_goals,
                "Assists": run_assists,
                "Points": run_points,
                "Shots": run_shots,
                "xG": run_xg,
                "GAx": run_gax,
                "PIM": run_pim,
                "TOI": run_toi,
            }
        }));
    }

    Json(json!({ "player": player, "games": out_games })).into_response()
}

async fn skaters_goalies(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let player = args.get_trimmed("player");
    if player.is_empty() {
        return Json(json!({ "goalies": [] })).into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let Some(psym) = snap.sym(player) else {
        return Json(json!({ "goalies": [] })).into_response();
    };

    let filter = LegacyFilter::from_args(&args, false);
    let rows = filter.filter_rows(&snap);

    struct GRec {
        goals: i64,
        shots: i64,
        xg: f64,
    }
    let mut by_goalie: HashMap<&str, GRec> = HashMap::new();
    for r in rows {
        if r.shooter != psym || !r.kind.is_report_shot() {
            continue;
        }
        let gname = snap.s(r.goalie).trim();
        if gname.is_empty() {
            continue;
        }
        let rec = by_goalie.entry(gname).or_insert(GRec {
            goals: 0,
            shots: 0,
            xg: 0.0,
        });
        rec.shots += 1;
        if r.kind == EventKind::Goal {
            rec.goals += 1;
        }
        rec.xg += r.xg.unwrap_or(0.0);
    }

    struct OutRow<'a> {
        name: &'a str,
        goals: i64,
        shots: i64,
        xg: f64,
        sh_pct: f64,
        gax: f64,
    }

    let mut out: Vec<OutRow<'_>> = by_goalie
        .into_iter()
        .map(|(name, rec)| {
            let xg = r2(rec.xg);
            let sh_pct = if rec.shots > 0 {
                r1(rec.goals as f64 / rec.shots as f64 * 100.0)
            } else {
                0.0
            };
            let gax = r2(rec.goals as f64 - xg);
            OutRow {
                name,
                goals: rec.goals,
                shots: rec.shots,
                xg,
                sh_pct,
                gax,
            }
        })
        .collect();

    out.sort_by(|a, b| {
        b.gax
            .total_cmp(&a.gax)
            .then_with(|| b.xg.total_cmp(&a.xg))
            .then_with(|| b.shots.cmp(&a.shots))
            .then_with(|| a.name.cmp(b.name))
    });

    let goalies: Vec<Value> = out
        .into_iter()
        .map(|r| {
            json!({
                "Goaltender": r.name,
                "Goals": r.goals,
                "Shots": r.shots,
                "xG": r.xg,
                "Sh%": r.sh_pct,
                "GAx": r.gax,
            })
        })
        .collect();

    Json(json!({ "goalies": goalies })).into_response()
}

async fn skaters_player_image(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let player = args.get_trimmed("player").to_string();
    if player.is_empty() {
        return Json(json!({ "url": "" })).into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    // Fast path: if pwhl_players has a player_id, we can also check cached game summaries first
    let mut candidate_gids: HashSet<i32> = HashSet::new();
    if let Some(psym) = snap.sym(&player) {
        if let Some(games) = snap.player_games.get(&psym) {
            for &(gid, _) in games {
                candidate_gids.insert(gid);
            }
        }
        if candidate_gids.is_empty() {
            for r in &snap.pbp {
                if r.shooter == psym || r.goalie == psym || r.has_on_ice(psym) {
                    candidate_gids.insert(r.game_id);
                }
            }
        }
    }

    let mut unique_gids: Vec<i32> = candidate_gids.into_iter().collect();
    unique_gids.sort_by(|a, b| {
        let da = snap.game_meta.get(a).map(|m| m.date.as_str()).unwrap_or("");
        let db = snap.game_meta.get(b).map(|m| m.date.as_str()).unwrap_or("");
        db.cmp(da).then_with(|| b.cmp(a))
    });

    for &gid in unique_gids.iter().take(4) {
        let Some(summary) = state.get_game_summary_cached(gid).await else {
            continue;
        };
        for side in ["homeTeam", "visitingTeam"] {
            let Some(team) = summary.get(side).and_then(Value::as_object) else {
                continue;
            };
            for group in ["skaters", "goalies"] {
                let Some(arr) = team.get(group).and_then(Value::as_array) else {
                    continue;
                };
                for p in arr {
                    if p.get("name").and_then(Value::as_str) != Some(player.as_str()) {
                        continue;
                    }
                    let raw_url = p
                        .get("playerImageURL")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if !raw_url.is_empty() {
                        let url = prefer_240_asset_url(raw_url);
                        return Json(json!({ "url": url })).into_response();
                    }
                    let pid = p
                        .get("playerId")
                        .or_else(|| p.get("id"))
                        .and_then(|v| {
                            v.as_i64()
                                .map(|n| n.to_string())
                                .or_else(|| v.as_str().map(str::to_string))
                        })
                        .unwrap_or_default();
                    if !pid.is_empty() && pid.chars().all(|c| c.is_ascii_digit()) {
                        return Json(json!({
                            "url": format!("https://assets.leaguestat.com/pwhl/240x240/{pid}.jpg")
                        }))
                        .into_response();
                    }
                }
            }
        }
    }

    // Fallback to known player_id in AnalyticsSnapshot profiles
    if let Some(prof) = snap
        .profiles
        .get(&player)
        .or_else(|| {
            let nn = norm_name(&player);
            snap.player_by_norm
                .get(&nn)
                .and_then(|&idx| snap.players.get(idx))
                .and_then(|pr| snap.profiles.get(&pr.name))
        })
    {
        if let Some(pid) = prof.player_id {
            return Json(json!({
                "url": abs_asset_url(&format!("https://assets.leaguestat.com/pwhl/240x240/{pid}.jpg"))
            }))
            .into_response();
        }
    }

    Json(json!({ "url": "" })).into_response()
}

async fn goalies_player_image(
    state: State<Arc<AppState>>,
    raw_q: RawQuery,
) -> impl IntoResponse {
    skaters_player_image(state, raw_q).await
}

async fn goalies_stats(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let goalie = args.get_trimmed("player").to_string();
    if goalie.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "player required" })))
            .into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let filter = LegacyFilter::from_args(&args, true);
    let rows = filter.filter_rows(&snap);
    let goalie_sym = snap.sym(&goalie);

    let game_ids: HashSet<i32> = rows.iter().map(|r| r.game_id).collect();
    let mut games_played: Vec<i32> = Vec::new();
    let mut total_toi_secs: i64 = 0;
    if let Some(gsym) = goalie_sym {
        for &gid in &game_ids {
            if let Some(&secs) = snap.toi_lookup.get(&(gid, gsym)) {
                if secs > 0 {
                    games_played.push(gid);
                    total_toi_secs += secs as i64;
                }
            }
        }
    }
    let gp = games_played.len();
    let toi = if total_toi_secs > 0 {
        r1(total_toi_secs as f64 / 60.0)
    } else {
        0.0
    };

    let mut sa: usize = 0;
    let mut ga: usize = 0;
    let mut xga_sum: f64 = 0.0;
    if let Some(gsym) = goalie_sym {
        for r in &rows {
            if r.goalie == gsym && r.kind.is_report_shot() {
                sa += 1;
                if r.kind == EventKind::Goal {
                    ga += 1;
                }
                xga_sum += r.xg.unwrap_or(0.0);
            }
        }
    }

    let xga = r2(xga_sum);
    let sv_pct = if sa > 0 {
        r1((sa - ga) as f64 / sa as f64 * 100.0)
    } else {
        0.0
    };
    let xsv_pct = if sa > 0 {
        r1((1.0 - xga / sa as f64) * 100.0)
    } else {
        0.0
    };
    let dsv_pct = r1(sv_pct - xsv_pct);
    let gsax = r2(xga - ga as f64);

    // Best-effort team from latest game played (using cached lineup_detail — zero Supabase calls)
    let mut team = String::new();
    if let Some(gsym) = goalie_sym {
        if let Some(&latest_gid) = games_played.iter().max_by(|a, b| {
            let da = snap.game_meta.get(a).map(|m| m.date.as_str()).unwrap_or("");
            let db = snap.game_meta.get(b).map(|m| m.date.as_str()).unwrap_or("");
            da.cmp(db).then_with(|| a.cmp(b))
        }) {
            if let Some(det) = snap.lineup_detail.get(&(latest_gid, gsym)) {
                team = snap.s(det.team).trim().to_string();
            }
        }
    }
    if team.is_empty() {
        if let Some(prof) = snap.profiles.get(&goalie) {
            team = prof.team.clone();
        }
    }

    let profile =
        enrich_profile_from_summaries(&state, &snap, &goalie, &games_played, "G", team, 2).await;

    Json(json!({
        "player": goalie,
        "profile": profile,
        "stats": {
            "GP": gp,
            "TOI": toi,
            "SA": sa,
            "GA": ga,
            "Sv%": sv_pct,
            "xGA": xga,
            "xSv%": xsv_pct,
            "dSv%": dsv_pct,
            "GSAx": gsax,
        }
    }))
    .into_response()
}

async fn goalies_shotmap(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let goalie = args.get_trimmed("player");
    if goalie.is_empty() {
        return Json(json!({ "attempts": [] })).into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let Some(gsym) = snap.sym(goalie) else {
        return Json(json!({ "attempts": [] })).into_response();
    };

    let filter = LegacyFilter::from_args(&args, true);
    let mut rows = filter.filter_rows(&snap);
    // Match `report_data.py::pbp_rows` sort key: (date, str(game_id), str(period))
    // while preserving deterministic chronological `event_id` order within each period.
    rows.sort_by(|a, b| {
        let da = snap
            .game_meta
            .get(&a.game_id)
            .map(|m| m.date.as_str())
            .filter(|d| !d.is_empty())
            .unwrap_or_else(|| snap.s(a.date));
        let db = snap
            .game_meta
            .get(&b.game_id)
            .map(|m| m.date.as_str())
            .filter(|d| !d.is_empty())
            .unwrap_or_else(|| snap.s(b.date));
        da.cmp(db)
            .then_with(|| a.game_id.to_string().cmp(&b.game_id.to_string()))
            .then_with(|| snap.s(a.period).cmp(snap.s(b.period)))
    });

    let mut attempts = Vec::new();
    for r in rows {
        if r.goalie != gsym
            || !matches!(r.kind, EventKind::Shot | EventKind::Goal | EventKind::Miss)
        {
            continue;
        }
        attempts.push(json!({
            "adj_x": r.adj_x.map(|v| r4(v as f64)),
            "adj_y": r.adj_y.map(|v| r4(v as f64)),
            "event": snap.s(r.event),
            "forTeam": snap.s(r.team_for),
            "againstTeam": snap.s(r.team_against),
            "strength": snap.s(r.strength),
            "shooter": snap.s(r.shooter),
            "goalie": snap.s(r.goalie),
            "period": snap.s(r.period),
            "xG": r.xg,
        }));
    }

    Json(json!({ "attempts": attempts })).into_response()
}

async fn goalies_performance(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let goalie = args.get_trimmed("player").to_string();
    if goalie.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "player required" })))
            .into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let filter = LegacyFilter::from_args(&args, true);
    let rows = filter.filter_rows(&snap);
    let Some(gsym) = snap.sym(&goalie) else {
        return Json(json!({ "player": goalie, "games": [] })).into_response();
    };

    let game_ids: HashSet<i32> = rows.iter().map(|r| r.game_id).collect();
    let mut games_played: Vec<i32> = game_ids
        .into_iter()
        .filter(|&gid| snap.toi_lookup.get(&(gid, gsym)).copied().unwrap_or(0) > 0)
        .collect();

    games_played.sort_by(|a, b| {
        let da = snap
            .game_meta
            .get(a)
            .map(|m| m.date.as_str())
            .filter(|d| !d.is_empty())
            .unwrap_or("9999-99-99");
        let db = snap
            .game_meta
            .get(b)
            .map(|m| m.date.as_str())
            .filter(|d| !d.is_empty())
            .unwrap_or("9999-99-99");
        da.cmp(db).then_with(|| a.cmp(b))
    });

    #[derive(Default)]
    struct GoalieGameRec {
        ga: i64,
        sa: i64,
        xga: f64,
        toi: f64,
    }

    let mut by_game: HashMap<i32, GoalieGameRec> = HashMap::with_capacity(games_played.len());
    for &gid in &games_played {
        let secs = snap.toi_lookup.get(&(gid, gsym)).copied().unwrap_or(0);
        by_game.insert(
            gid,
            GoalieGameRec {
                toi: if secs > 0 { r1(secs as f64 / 60.0) } else { 0.0 },
                ..Default::default()
            },
        );
    }

    for r in &rows {
        if r.goalie != gsym {
            continue;
        }
        let Some(rec) = by_game.get_mut(&r.game_id) else {
            continue;
        };
        if r.kind.is_report_shot() {
            rec.sa += 1;
            rec.xga += r.xg.unwrap_or(0.0);
        }
        if r.kind == EventKind::Goal {
            rec.ga += 1;
        }
    }

    let mut run_ga: i64 = 0;
    let mut run_sa: i64 = 0;
    let mut run_xga: f64 = 0.0;
    let mut run_gsax: f64 = 0.0;
    let mut run_toi: f64 = 0.0;

    let mut out_games = Vec::with_capacity(games_played.len());
    for (idx, gid) in games_played.into_iter().enumerate() {
        let rec = by_game.remove(&gid).unwrap_or_default();
        let xga = r2(rec.xga);
        let gsax = r2(xga - rec.ga as f64);
        let toi = r1(rec.toi);

        run_ga += rec.ga;
        run_sa += rec.sa;
        run_xga = r2(run_xga + xga);
        run_gsax = r2(run_gsax + gsax);
        run_toi = r1(run_toi + toi);

        let meta = snap.game_meta.get(&gid);
        out_games.push(json!({
            "gameNumber": idx + 1,
            "gameId": gid.to_string(),
            "date": meta.map(|m| m.date.as_str()).unwrap_or(""),
            "season": meta.map(|m| m.season.as_str()).unwrap_or(""),
            "per_game": {
                "GA": rec.ga,
                "SA": rec.sa,
                "xGA": xga,
                "GSAx": gsax,
                "TOI": toi,
            },
            "running": {
                "GA": run_ga,
                "SA": run_sa,
                "xGA": run_xga,
                "GSAx": run_gsax,
                "TOI": run_toi,
            }
        }));
    }

    Json(json!({ "player": goalie, "games": out_games })).into_response()
}

// ============================================================================
// Part B: Player Pages Blueprint Routes (`player_pages_api.py`)
// ============================================================================

async fn skaters_shooting_meta(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };
    let default_player = if snap.skaters.iter().any(|s| s == "Marie-Philip Poulin") {
        "Marie-Philip Poulin"
    } else {
        snap.skaters.first().map(String::as_str).unwrap_or("")
    };
    Json(json!({
        "players": snap.skaters,
        "defaultPlayer": default_player,
        "seasons": snap.seasons,
        "season_states": snap.season_states,
        "strengths": GROUPED_STRENGTHS,
    }))
    .into_response()
}

async fn goalies_goaltending_meta(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };
    let default_player = if snap.goalies.iter().any(|s| s == "Aerin Frankel") {
        "Aerin Frankel"
    } else {
        snap.goalies.first().map(String::as_str).unwrap_or("")
    };
    Json(json!({
        "players": snap.goalies,
        "defaultPlayer": default_player,
        "seasons": snap.seasons,
        "season_states": snap.season_states,
        "strengths": GROUPED_STRENGTHS,
    }))
    .into_response()
}

fn event_matches_player_pages_filters(
    snap: &AnalyticsSnapshot,
    r: &CompactPbpRow,
    seasons: &[String],
    states: &[String],
    strengths: &[String],
    is_goalie: bool,
) -> bool {
    if !r.kind.is_shot_attempt() {
        return false;
    }
    if !seasons.is_empty() && !seasons.iter().any(|s| s == snap.s(r.season)) {
        return false;
    }
    if !states.is_empty() && !states.iter().any(|s| s == snap.s(r.state)) {
        return false;
    }
    if !strengths.is_empty() && !strength_matches(snap.s(r.strength), strengths, is_goalie) {
        return false;
    }
    true
}

fn serialize_shot_event(
    snap: &AnalyticsSnapshot,
    teams: &TeamDirectory,
    r: &CompactPbpRow,
    goalie_perspective: bool,
) -> Value {
    let for_team = snap.s(r.team_for);
    let opponent = snap.s(r.team_against);
    let (for_code, _) = team_code_and_color(for_team, teams);
    let (mut opp_code, _) = team_code_and_color(opponent, teams);
    if opp_code.is_empty() {
        opp_code = opponent.to_string();
    }

    let home_on: Vec<&str> = r.on_ice_home.iter().map(|&s| snap.s(s)).collect();
    let away_on: Vec<&str> = r.on_ice_away.iter().map(|&s| snap.s(s)).collect();

    let raw_sc = snap.s(r.score_state);
    let score_state = if goalie_perspective && !raw_sc.is_empty() {
        if let Ok(n) = raw_sc.parse::<f64>() {
            (-(n as i64)).to_string()
        } else {
            raw_sc.to_string()
        }
    } else {
        raw_sc.to_string()
    };

    let xg_val = r4(r.xg.unwrap_or(0.0));
    let x_val = r.x.map(|v| r4(v as f64));
    let y_val = r.y.map(|v| r4(v as f64));
    let dist_val = r.shot_distance.map(|v| r1(v as f64));
    let vid = snap.s(r.video_id);
    let vurl = if vid.is_empty() { "" } else { snap.s(r.video_url) };
    let vtime = if vid.is_empty() { None } else { r.video_time };

    let mut obj = json!({
        "gameId": r.game_id,
        "eventId": r.event_id,
        "date": snap.s(r.date),
        "season": snap.s(r.season),
        "state": snap.s(r.state),
        "period": snap.s(r.period),
        "timestamp": snap.s(r.timestamp),
        "strength": snap.s(r.strength),
        "scoreState": score_state,
        "event": snap.s(r.event),
        "outcome": r.kind.outcome_str(),
        "goal": if r.kind.is_goal() { 1 } else { 0 },
        "shot": if r.kind.is_shot_on_net() { 1 } else { 0 },
        "x": x_val,
        "y": y_val,
        "boxId": snap.s(r.box_id),
        "xG": xg_val,
        "shotDistance": dist_val,
        "forTeam": for_team,
        "forTeamCode": for_code,
        "opponent": if goalie_perspective { for_team } else { opponent },
        "opponentCode": if goalie_perspective { for_code.as_str() } else { opp_code.as_str() },
        "homeTeam": snap.s(r.team_home),
        "awayTeam": snap.s(r.team_away),
        "isHomeFor": r.is_home_for,
        "shooter": snap.s(r.shooter),
        "a1": snap.s(r.assist1),
        "a2": snap.s(r.assist2),
        "goalie": snap.s(r.goalie),
        "homeOnIce": home_on,
        "awayOnIce": away_on,
        "videoId": vid,
        "videoUrl": vurl,
        "videoTime": vtime,
    });

    if goalie_perspective {
        if let Some(map) = obj.as_object_mut() {
            map.insert("goalieTeam".to_string(), json!(opponent));
            map.insert("goalieTeamCode".to_string(), json!(opp_code));
        }
    }

    obj
}

fn profile_to_json(prof: &PlayerProfile) -> Value {
    serde_json::to_value(prof).unwrap_or_else(|_| json!({ "name": prof.name }))
}

async fn skaters_shooting(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let player = args.get_trimmed("player").to_string();
    if player.is_empty() {
        return Json(json!({
            "player": "",
            "profile": {},
            "events": [],
            "goalies": [],
        }))
        .into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let seasons = args.get_multi_no_all("seasons");
    let states = args.get_multi_no_all("season_states");
    let strengths = args.get_multi_no_all("strengths");

    let mut evts_refs: Vec<&CompactPbpRow> = Vec::new();
    if let Some(psym) = snap.sym(&player) {
        if let Some(indices) = snap.by_shooter.get(&psym) {
            for &idx in indices {
                let r = &snap.pbp[idx as usize];
                if event_matches_player_pages_filters(&snap, r, &seasons, &states, &strengths, false)
                {
                    evts_refs.push(r);
                }
            }
        }
    }

    struct GAgg {
        shots: i64,
        xg: f64,
        goals: i64,
    }
    let mut g_agg: HashMap<&str, GAgg> = HashMap::new();
    for r in &evts_refs {
        if !r.kind.is_shot_on_net() {
            continue;
        }
        let gname_raw = snap.s(r.goalie);
        let gname = if gname_raw.is_empty() {
            "Empty Net"
        } else {
            gname_raw
        };
        let rec = g_agg.entry(gname).or_insert(GAgg {
            shots: 0,
            xg: 0.0,
            goals: 0,
        });
        rec.shots += 1;
        rec.xg += r4(r.xg.unwrap_or(0.0));
        if r.kind.is_goal() {
            rec.goals += 1;
        }
    }

    struct GOut<'a> {
        name: &'a str,
        shots: i64,
        xg: f64,
        goals: i64,
        gax: f64,
    }
    let mut goalies_out: Vec<GOut<'_>> = g_agg
        .into_iter()
        .map(|(name, rec)| GOut {
            name,
            shots: rec.shots,
            xg: r2(rec.xg),
            goals: rec.goals,
            gax: r2(rec.goals as f64 - rec.xg),
        })
        .collect();
    goalies_out.sort_by(|a, b| {
        b.gax
            .total_cmp(&a.gax)
            .then_with(|| b.shots.cmp(&a.shots))
            .then_with(|| a.name.cmp(b.name))
    });

    let goalies_json: Vec<Value> = goalies_out
        .into_iter()
        .map(|g| {
            json!({
                "name": g.name,
                "shots": g.shots,
                "xG": g.xg,
                "goals": g.goals,
                "gax": g.gax,
            })
        })
        .collect();

    let mut profile = snap
        .profiles
        .get(&player)
        .map(profile_to_json)
        .unwrap_or_else(|| json!({ "name": player }));
    if let Some(last) = evts_refs.last() {
        let missing_team = profile
            .get("team")
            .and_then(Value::as_str)
            .unwrap_or("")
            .is_empty();
        if missing_team {
            let ft = snap.s(last.team_for);
            let (fc, _) = team_code_and_color(ft, &state.teams);
            if let Some(obj) = profile.as_object_mut() {
                obj.insert("team".to_string(), json!(ft));
                obj.insert("teamCode".to_string(), json!(fc));
            }
        }
    }

    let events_json: Vec<Value> = evts_refs
        .iter()
        .map(|r| serialize_shot_event(&snap, &state.teams, r, false))
        .collect();

    Json(json!({
        "player": player,
        "profile": profile,
        "events": events_json,
        "goalies": goalies_json,
    }))
    .into_response()
}

async fn goalies_goaltending(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let goalie = args.get_trimmed("player").to_string();
    if goalie.is_empty() {
        return Json(json!({
            "player": "",
            "profile": {},
            "events": [],
            "shooters": [],
        }))
        .into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };

    let seasons = args.get_multi_no_all("seasons");
    let states = args.get_multi_no_all("season_states");
    let strengths = args.get_multi_no_all("strengths");

    let mut evts_refs: Vec<&CompactPbpRow> = Vec::new();
    if let Some(gsym) = snap.sym(&goalie) {
        if let Some(indices) = snap.by_goalie.get(&gsym) {
            for &idx in indices {
                let r = &snap.pbp[idx as usize];
                if r.kind == EventKind::Block {
                    continue;
                }
                if event_matches_player_pages_filters(&snap, r, &seasons, &states, &strengths, true)
                {
                    evts_refs.push(r);
                }
            }
        }
    }

    struct SAgg {
        sa: i64,
        xga: f64,
        ga: i64,
    }
    let mut s_agg: HashMap<&str, SAgg> = HashMap::new();
    for r in &evts_refs {
        if !r.kind.is_shot_on_net() {
            continue;
        }
        let sname_raw = snap.s(r.shooter);
        let sname = if sname_raw.is_empty() {
            "Unknown"
        } else {
            sname_raw
        };
        let rec = s_agg.entry(sname).or_insert(SAgg {
            sa: 0,
            xga: 0.0,
            ga: 0,
        });
        rec.sa += 1;
        rec.xga += r4(r.xg.unwrap_or(0.0));
        if r.kind.is_goal() {
            rec.ga += 1;
        }
    }

    struct SOut<'a> {
        name: &'a str,
        sa: i64,
        xga: f64,
        ga: i64,
        gsax: f64,
    }
    let mut shooters_out: Vec<SOut<'_>> = s_agg
        .into_iter()
        .map(|(name, rec)| SOut {
            name,
            sa: rec.sa,
            xga: r2(rec.xga),
            ga: rec.ga,
            gsax: r2(rec.xga - rec.ga as f64),
        })
        .collect();
    shooters_out.sort_by(|a, b| {
        b.gsax
            .total_cmp(&a.gsax)
            .then_with(|| b.sa.cmp(&a.sa))
            .then_with(|| a.name.cmp(b.name))
    });

    let shooters_json: Vec<Value> = shooters_out
        .into_iter()
        .map(|s| {
            json!({
                "name": s.name,
                "sa": s.sa,
                "xGA": s.xga,
                "ga": s.ga,
                "gsax": s.gsax,
            })
        })
        .collect();

    let mut profile = snap
        .profiles
        .get(&goalie)
        .map(profile_to_json)
        .unwrap_or_else(|| json!({ "name": goalie, "position": "G" }));
    if let Some(last) = evts_refs.last() {
        let missing_team = profile
            .get("team")
            .and_then(Value::as_str)
            .unwrap_or("")
            .is_empty();
        if missing_team {
            let gt = snap.s(last.team_against);
            let (gc, _) = team_code_and_color(gt, &state.teams);
            if let Some(obj) = profile.as_object_mut() {
                obj.insert("team".to_string(), json!(gt));
                obj.insert("teamCode".to_string(), json!(gc));
            }
        }
    }

    let events_json: Vec<Value> = evts_refs
        .iter()
        .map(|r| serialize_shot_event(&snap, &state.teams, r, true))
        .collect();

    Json(json!({
        "player": goalie,
        "profile": profile,
        "events": events_json,
        "shooters": shooters_json,
    }))
    .into_response()
}

// ============================================================================
// Card Helpers (Percentiles, Rate Conversion, Formatting, Shift TOI)
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RateMode {
    Totals,
    Per60,
    PerGame,
}

impl RateMode {
    fn parse(raw: &str) -> Self {
        match raw.trim() {
            "Per60" => Self::Per60,
            "PerGame" => Self::PerGame,
            _ => Self::Totals,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Totals => "Totals",
            Self::Per60 => "Per60",
            Self::PerGame => "PerGame",
        }
    }
}

fn card_filter_args(args: &QueryArgs) -> (Vec<String>, Vec<String>, Vec<String>, RateMode) {
    let seasons = {
        let a = args.get_multi_no_all("season");
        if !a.is_empty() {
            a
        } else {
            args.get_multi_no_all("seasons")
        }
    };
    let states = {
        let a = args.get_multi_no_all("season_state");
        if !a.is_empty() {
            a
        } else {
            args.get_multi_no_all("season_states")
        }
    };
    let strengths = {
        let a = args.get_multi_no_all("strength");
        if !a.is_empty() {
            a
        } else {
            args.get_multi_no_all("strengths")
        }
    };
    let rates = RateMode::parse(args.get_or("rates", "Totals"));
    (seasons, states, strengths, rates)
}

fn resolve_strength_bucket(strengths: &[String]) -> &'static str {
    let Some(first) = strengths.first() else {
        return "all";
    };
    match first.trim().to_ascii_lowercase().as_str() {
        "all" => "all",
        "5v5" => "5v5",
        "pp" => "pp",
        "sh" => "sh",
        "other" => "other",
        _ => "custom",
    }
}

fn compute_percentile(pool_vals: &[f64], val: Option<f64>, lower_is_better: bool) -> Option<f64> {
    let v = val?;
    if !v.is_finite() {
        return None;
    }
    let mut n: usize = 0;
    let mut below: usize = 0;
    let mut equal: usize = 0;
    for &x in pool_vals {
        if !x.is_finite() {
            continue;
        }
        n += 1;
        if x < v {
            below += 1;
        } else if x == v {
            equal += 1;
        }
    }
    if n == 0 {
        return None;
    }
    if n == 1 {
        return Some(50.0);
    }
    let mut pct = if equal >= 1 {
        100.0 * (below as f64 + 0.5 * (equal - 1) as f64) / (n - 1) as f64
    } else {
        100.0 * below as f64 / n as f64
    };
    pct = pct.clamp(0.0, 100.0);
    if lower_is_better {
        pct = 100.0 - pct;
    }
    Some(r1(pct))
}

fn rate_val(total: Option<f64>, gp: f64, toi_min: f64, rates: RateMode) -> Option<f64> {
    let t = total?;
    if !t.is_finite() {
        return None;
    }
    match rates {
        RateMode::PerGame => {
            if gp > 0.0 {
                Some(t / gp)
            } else {
                None
            }
        }
        RateMode::Per60 => {
            if toi_min > 0.0 {
                Some(60.0 * t / toi_min)
            } else {
                None
            }
        }
        RateMode::Totals => Some(t),
    }
}

fn fmt_card_val(val: Option<f64>, kind: &str, rates: RateMode) -> String {
    let Some(v) = val else {
        return "—".to_string();
    };
    if !v.is_finite() {
        return "—".to_string();
    }
    match kind {
        "int" => format!("{}", v.round_ties_even() as i64),
        "pct" => format!("{:.1}%", clean_zero(v)),
        "spct" => {
            let sign = if v > 0.0 { "+" } else { "" };
            format!("{sign}{:.1}%", clean_zero(v))
        }
        "pdo" => format!("{:.1}", clean_zero(v)),
        "signed" => {
            let sign = if v > 0.0 { "+" } else { "" };
            format!("{sign}{:.2}", clean_zero(v))
        }
        "signed_count" => {
            if rates == RateMode::Totals {
                let iv = v.round_ties_even() as i64;
                let sign = if iv > 0 { "+" } else { "" };
                format!("{sign}{iv}")
            } else {
                let sign = if v > 0.0 { "+" } else { "" };
                format!("{sign}{:.2}", clean_zero(v))
            }
        }
        "toi" => {
            if rates == RateMode::PerGame {
                format!("{:.2}", clean_zero(v))
            } else {
                format!("{:.1}", clean_zero(v))
            }
        }
        "dec1" => format!("{:.1}", clean_zero(v)),
        "dec2" => format!("{:.2}", clean_zero(v)),
        "count" => {
            if rates == RateMode::Totals {
                format!("{}", v.round_ties_even() as i64)
            } else {
                format!("{:.2}", clean_zero(v))
            }
        }
        _ => format!("{:.2}", clean_zero(v)),
    }
}

fn build_metric_item(
    id: &str,
    name: &str,
    val: Option<f64>,
    pool_vals: &[f64],
    kind: &str,
    rates: RateMode,
    lower_is_better: bool,
) -> Value {
    let rounded = val.filter(|v| v.is_finite()).map(r4);
    json!({
        "id": id,
        "name": name,
        "value": rounded,
        "display": fmt_card_val(val, kind, rates),
        "pct": compute_percentile(pool_vals, val, lower_is_better),
        "lowerIsBetter": lower_is_better,
    })
}

/// Build `{norm_name(player) -> {game_id -> minutes}}` + scoped `tracked_game_ids`
/// from `ShiftsToiSnapshot` matching `player_pages_api.get_shifts_toi_by_player_game`.
fn shifts_toi_by_player_game(
    snap: &AnalyticsSnapshot,
    shifts_snap: &ShiftsToiSnapshot,
    seasons: &[String],
    states: &[String],
    strengths: &[String],
    is_goalie: bool,
) -> (HashMap<String, HashMap<i32, f64>>, HashSet<i32>) {
    let mut target_buckets: Option<HashSet<u8>> = None;
    if !strengths.is_empty() {
        let mut bkts = HashSet::new();
        let mut saw_all = false;
        for tok in strengths {
            let tl = tok.trim().to_ascii_lowercase();
            if tl.is_empty() || tl == "all" {
                saw_all = true;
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
        if !saw_all && !bkts.is_empty() {
            target_buckets = Some(bkts);
        }
    }

    let sec_map = if is_goalie {
        &shifts_snap.goalie_sec
    } else {
        &shifts_snap.skater_sec
    };

    let mut tracked_gids: HashSet<i32> = HashSet::new();
    let mut by_pid_game: HashMap<i32, HashMap<i32, f64>> = HashMap::new();

    for ((season, state, gid, bkt, pid), &dur) in sec_map {
        if !seasons.is_empty() && !seasons.iter().any(|s| s == season) {
            continue;
        }
        if !states.is_empty() && !states.iter().any(|s| s == state) {
            continue;
        }
        tracked_gids.insert(*gid);
        if let Some(ref bkts) = target_buckets {
            if !bkts.contains(bkt) {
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
        let raw_name = &snap.players[idx].name;
        let nn = norm_name(raw_name);
        let canon = snap
            .norm_skater_map
            .get(&nn)
            .or_else(|| snap.norm_goalie_map.get(&nn))
            .map(|s| norm_name(s))
            .unwrap_or(nn);
        let dest = by_player_game.entry(canon).or_default();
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
    let mut toi_min = 0.0;
    let mut effective_gp: HashSet<i32> = HashSet::new();

    if let Some(sh_map) = p_shifts {
        for (&gid, &mins) in sh_map {
            if !lineup_gids.is_empty() && !lineup_gids.contains(&gid) && !event_gids.contains(&gid)
            {
                continue;
            }
            toi_min += mins;
            if mins > 0.0 && tracked_gids.contains(&gid) {
                effective_gp.insert(gid);
            }
        }
    }
    for &gid in event_gids {
        if tracked_gids.contains(&gid) {
            effective_gp.insert(gid);
        }
    }
    for &gid in lineup_gids.union(event_gids) {
        if !tracked_gids.contains(&gid) {
            effective_gp.insert(gid);
        }
    }

    (
        effective_gp.len(),
        if toi_min > 0.0 { Some(toi_min) } else { None },
    )
}

// ============================================================================
// Card Routes: /api/skaters/card, /api/goalies/card, /api/teams/card
// ============================================================================

async fn skaters_card(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let player_q = args.get_trimmed("player").to_string();
    if player_q.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "player required" })))
            .into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };
    let (seasons, states, strengths, rates) = card_filter_args(&args);

    let mut player = player_q.clone();
    if !snap.profiles.contains_key(&player) {
        if let Some(cand) = snap.norm_skater_map.get(&norm_name(&player_q)) {
            player = cand.clone();
        }
    }

    let goalie_names: HashSet<&str> = snap.goalies.iter().map(String::as_str).collect();

    #[derive(Default)]
    struct SkAgg {
        lineup_games: HashSet<i32>,
        event_games: HashSet<i32>,
        toi_sec: f64,
        latest_team: String,
        i_goals: i64,
        a1: i64,
        a2: i64,
        i_cf: i64,
        i_sf: i64,
        ixg: f64,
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
        zt_live: f64,
        zt_oz: f64,
        zt_nz: f64,
        zt_dz: f64,
        zt_ev_live: f64,
        zt_ev_oz_w: f64,
        zt_ev_dz_w: f64,
    }

    let mut agg: HashMap<String, SkAgg> = HashMap::new();

    // 1. Lineups -> GP + TOI (excluding goalies and 0-TOI)
    for lr in &snap.lineups {
        if !seasons.is_empty() && !seasons.iter().any(|s| s == snap.s(lr.season)) {
            continue;
        }
        if !states.is_empty() && !states.iter().any(|s| s == snap.s(lr.state)) {
            continue;
        }
        let pos = snap.s(lr.position);
        if pos.eq_ignore_ascii_case("G") || pos.eq_ignore_ascii_case("GOALIE") || lr.toi_sec <= 0 {
            continue;
        }
        let nm = snap.s(lr.name);
        if nm.is_empty() {
            continue;
        }
        let rec = agg.entry(nm.to_string()).or_default();
        rec.lineup_games.insert(lr.game_id);
        rec.toi_sec += lr.toi_sec as f64;
        let tm = snap.s(lr.team);
        if !tm.is_empty() {
            rec.latest_team = tm.to_string();
        }
    }

    // 2. PBP shot attempts -> Individual + On-Ice stats
    for r in &snap.pbp {
        if !event_matches_player_pages_filters(&snap, r, &seasons, &states, &strengths, false) {
            continue;
        }
        let is_goal = r.kind.is_goal();
        let is_shot = r.kind.is_shot_on_net();
        let is_fenwick = r.kind != EventKind::Block;
        let xg = r4(r.xg.unwrap_or(0.0));
        let gid = r.game_id;

        let sh = snap.s(r.shooter);
        if !sh.is_empty() && !goalie_names.contains(sh) {
            let rs = agg.entry(sh.to_string()).or_default();
            rs.i_cf += 1;
            if is_shot {
                rs.i_sf += 1;
            }
            if is_goal {
                rs.i_goals += 1;
            }
            rs.ixg += xg;
            rs.event_games.insert(gid);
            if rs.latest_team.is_empty() && !r.team_for.is_empty() {
                rs.latest_team = snap.s(r.team_for).to_string();
            }
        }
        if is_goal {
            let a1 = snap.s(r.assist1);
            if !a1.is_empty() && !goalie_names.contains(a1) {
                let ra1 = agg.entry(a1.to_string()).or_default();
                ra1.a1 += 1;
                ra1.event_games.insert(gid);
            }
            let a2 = snap.s(r.assist2);
            if !a2.is_empty() && !goalie_names.contains(a2) {
                let ra2 = agg.entry(a2.to_string()).or_default();
                ra2.a2 += 1;
                ra2.event_games.insert(gid);
            }
        }

        let (for_list, ag_list) = if r.is_home_for {
            (&r.on_ice_home, &r.on_ice_away)
        } else {
            (&r.on_ice_away, &r.on_ice_home)
        };
        for &sym in for_list {
            let nm = snap.s(sym);
            if nm.is_empty() || goalie_names.contains(nm) {
                continue;
            }
            let rec = agg.entry(nm.to_string()).or_default();
            rec.event_games.insert(gid);
            rec.cf += 1;
            if is_fenwick {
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
        for &sym in ag_list {
            let nm = snap.s(sym);
            if nm.is_empty() || goalie_names.contains(nm) {
                continue;
            }
            let rec = agg.entry(nm.to_string()).or_default();
            rec.event_games.insert(gid);
            rec.ca += 1;
            if is_fenwick {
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

    // 3. Shifts TOI when filtering to a specific strength bucket
    let sbucket = resolve_strength_bucket(&strengths);
    let use_shift_toi = sbucket != "all";
    let (shift_by_pg, tracked_gids) = if use_shift_toi {
        match state.analytics.get_shifts_toi(false).await {
            Ok(sh) => shifts_toi_by_player_game(&snap, &sh, &seasons, &states, &strengths, false),
            Err(e) => {
                tracing::warn!(error = %e, "Shifts TOI load failed for skaters_card");
                (HashMap::new(), HashSet::new())
            }
        }
    } else {
        (HashMap::new(), HashSet::new())
    };

    // 4. Zone time (All or 5v5)
    if sbucket == "all" || sbucket == "5v5" {
        for zp in &snap.zone_time_players {
            if !seasons.is_empty() && !seasons.iter().any(|s| s == snap.s(zp.season)) {
                continue;
            }
            if !states.is_empty() && !states.iter().any(|s| s == snap.s(zp.state)) {
                continue;
            }
            let nm = snap.s(zp.name);
            let Some(rec) = agg.get_mut(nm) else {
                continue;
            };
            rec.zt_live += zp.live_on_ice_s;
            rec.zt_oz += zp.oz_s;
            rec.zt_nz += zp.nz_s;
            rec.zt_dz += zp.dz_s;
            if let (Some(ev_live), Some(ev_oz), Some(ev_dz)) =
                (zp.ev5v5_live_s, zp.ev5v5_oz_pct, zp.ev5v5_dz_pct)
            {
                if ev_live > 0.0 {
                    rec.zt_ev_live += ev_live;
                    rec.zt_ev_oz_w += ev_oz * ev_live;
                    rec.zt_ev_dz_w += ev_dz * ev_live;
                }
            }
        }
    }

    if !agg.contains_key(&player) {
        let p_norm = norm_name(&player);
        if let Some(found) = agg.keys().find(|k| norm_name(k) == p_norm).cloned() {
            player = found;
        }
    }

    if !agg.contains_key(&player) {
        return Json(json!({ "error": "not_found", "player": player })).into_response();
    }

    let mut gp_toi_map: HashMap<String, (usize, Option<f64>)> = HashMap::with_capacity(agg.len());
    let mut max_gp: usize = 0;
    for (nm, r) in &agg {
        let res = resolve_player_strength_gp_toi(
            nm,
            &r.lineup_games,
            &r.event_games,
            r.toi_sec,
            use_shift_toi,
            &shift_by_pg,
            &tracked_gids,
        );
        if res.0 > max_gp {
            max_gp = res.0;
        }
        gp_toi_map.insert(nm.clone(), res);
    }

    let min_gp = if max_gp > 0 {
        (max_gp / 4).min(5).max(1)
    } else {
        1
    };

    let mut derived: HashMap<String, HashMap<&'static str, Option<f64>>> =
        HashMap::with_capacity(agg.len());
    for (nm, r) in &agg {
        let (gp_i, toi_resolved) = gp_toi_map[nm];
        let gp = gp_i as f64;
        let toi_min = toi_resolved.unwrap_or(0.0);
        let pts = (r.i_goals + r.a1 + r.a2) as f64;
        let cf = r.cf as f64;
        let ca = r.ca as f64;
        let sf = r.sf as f64;
        let sa = r.sa as f64;
        let gf = r.gf as f64;
        let ga = r.ga as f64;
        let xgf = r.xgf;
        let xga = r.xga;
        let isf = r.i_sf as f64;
        let igoals = r.i_goals as f64;
        let ixg = r.ixg;

        let oi_sh = if sf > 0.0 {
            Some(100.0 * gf / sf)
        } else {
            None
        };
        let oi_sv = if sa > 0.0 {
            Some(100.0 * (1.0 - ga / sa))
        } else {
            None
        };
        let pdo = match (oi_sh, oi_sv) {
            (Some(a), Some(b)) => Some(a + b),
            _ => None,
        };
        let ish = if isf > 0.0 {
            Some(100.0 * igoals / isf)
        } else {
            None
        };
        let ixsh = if isf > 0.0 {
            Some(100.0 * ixg / isf)
        } else {
            None
        };

        let (oz_pct, nz_pct, dz_pct) = if sbucket == "5v5" && r.zt_ev_live > 0.0 {
            let oz = r.zt_ev_oz_w / r.zt_ev_live;
            let dz = r.zt_ev_dz_w / r.zt_ev_live;
            let nz = (100.0 - oz - dz).max(0.0);
            (Some(oz), Some(nz), Some(dz))
        } else if sbucket == "all" && r.zt_live > 0.0 {
            (
                Some(100.0 * r.zt_oz / r.zt_live),
                Some(100.0 * r.zt_nz / r.zt_live),
                Some(100.0 * r.zt_dz / r.zt_live),
            )
        } else {
            (None, None, None)
        };

        let toi_val = if rates == RateMode::PerGame && gp > 0.0 {
            Some(toi_min / gp)
        } else if toi_min > 0.0 {
            Some(toi_min)
        } else {
            None
        };

        let mut m: HashMap<&'static str, Option<f64>> = HashMap::with_capacity(28);
        m.insert("GP", Some(gp));
        m.insert("TOI", toi_val);
        m.insert("Goals", rate_val(Some(igoals), gp, toi_min, rates));
        m.insert("Assists1", rate_val(Some(r.a1 as f64), gp, toi_min, rates));
        m.insert("Assists2", rate_val(Some(r.a2 as f64), gp, toi_min, rates));
        m.insert("Points", rate_val(Some(pts), gp, toi_min, rates));
        m.insert(
            "CF%",
            if cf + ca > 0.0 {
                Some(100.0 * cf / (cf + ca))
            } else {
                None
            },
        );
        m.insert(
            "SF%",
            if sf + sa > 0.0 {
                Some(100.0 * sf / (sf + sa))
            } else {
                None
            },
        );
        m.insert(
            "GF%",
            if gf + ga > 0.0 {
                Some(100.0 * gf / (gf + ga))
            } else {
                None
            },
        );
        m.insert(
            "xGF%",
            if xgf + xga > 0.0 {
                Some(100.0 * xgf / (xgf + xga))
            } else {
                None
            },
        );
        m.insert("xG+/-", rate_val(Some(xgf - xga), gp, toi_min, rates));
        m.insert("oiSh%", oi_sh);
        m.insert("oiSv%", oi_sv);
        m.insert("PDO", pdo);
        m.insert("iSF", rate_val(Some(isf), gp, toi_min, rates));
        m.insert("ixG", rate_val(Some(ixg), gp, toi_min, rates));
        m.insert("iSh%", ish);
        m.insert("ixSh%", ixsh);
        m.insert("GAx", rate_val(Some(igoals - ixg), gp, toi_min, rates));
        m.insert("xGF", rate_val(Some(xgf), gp, toi_min, rates));
        m.insert("xGA", rate_val(Some(xga), gp, toi_min, rates));
        m.insert("GF", rate_val(Some(gf), gp, toi_min, rates));
        m.insert("GA", rate_val(Some(ga), gp, toi_min, rates));
        m.insert("OZ%", oz_pct);
        m.insert("NZ%", nz_pct);
        m.insert("DZ%", dz_pct);
        derived.insert(nm.clone(), m);
    }

    let mut qualified_names: Vec<&String> = agg
        .keys()
        .filter(|nm| gp_toi_map[*nm].0 >= min_gp)
        .collect();
    if qualified_names.len() < 5 {
        qualified_names = agg.keys().filter(|nm| gp_toi_map[*nm].0 > 0).collect();
        if qualified_names.is_empty() {
            qualified_names = agg.keys().collect();
        }
    }

    let pool = |mkey: &str| -> Vec<f64> {
        qualified_names
            .iter()
            .filter_map(|nm| derived[*nm].get(mkey).copied().flatten())
            .filter(|v| v.is_finite())
            .collect()
    };

    let d = &derived[&player];
    let get_d = |k: &str| d.get(k).copied().flatten();

    let mut col_left = vec![
        json!({
            "category": "Ice Time",
            "metrics": [
                build_metric_item("GP", "Games Played", get_d("GP"), &pool("GP"), "int", rates, false),
                build_metric_item(
                    "TOI",
                    if rates == RateMode::PerGame { "TOI / GP (min)" } else { "Time on Ice (min)" },
                    get_d("TOI"),
                    &pool("TOI"),
                    "toi",
                    rates,
                    false
                ),
            ]
        }),
        json!({
            "category": "Production",
            "metrics": [
                build_metric_item("Goals", "Goals", get_d("Goals"), &pool("Goals"), "count", rates, false),
                build_metric_item("Assists1", "Primary Assists", get_d("Assists1"), &pool("Assists1"), "count", rates, false),
                build_metric_item("Assists2", "Secondary Assists", get_d("Assists2"), &pool("Assists2"), "count", rates, false),
                build_metric_item("Points", "Points", get_d("Points"), &pool("Points"), "count", rates, false),
            ]
        }),
    ];
    if get_d("OZ%").is_some() {
        col_left.push(json!({
            "category": "Zone Time",
            "metrics": [
                build_metric_item("OZ%", "Offensive Zone %", get_d("OZ%"), &pool("OZ%"), "pct", rates, false),
                build_metric_item("NZ%", "Neutral Zone %", get_d("NZ%"), &pool("NZ%"), "pct", rates, false),
                build_metric_item("DZ%", "Defensive Zone %", get_d("DZ%"), &pool("DZ%"), "pct", rates, true),
            ]
        }));
    }

    let col_center = vec![
        json!({
            "category": "Play Driving",
            "metrics": [
                build_metric_item("CF%", "CF%", get_d("CF%"), &pool("CF%"), "pct", rates, false),
                build_metric_item("SF%", "SF%", get_d("SF%"), &pool("SF%"), "pct", rates, false),
                build_metric_item("GF%", "GF%", get_d("GF%"), &pool("GF%"), "pct", rates, false),
                build_metric_item("xGF%", "xGF%", get_d("xGF%"), &pool("xGF%"), "pct", rates, false),
                build_metric_item("xG+/-", "xG Differential", get_d("xG+/-"), &pool("xG+/-"), "signed", rates, false),
            ]
        }),
        json!({
            "category": "Context",
            "metrics": [
                build_metric_item("oiSh%", "On-Ice Sh%", get_d("oiSh%"), &pool("oiSh%"), "pct", rates, false),
                build_metric_item("oiSv%", "On-Ice Sv%", get_d("oiSv%"), &pool("oiSv%"), "pct", rates, false),
                build_metric_item("PDO", "PDO", get_d("PDO"), &pool("PDO"), "pdo", rates, false),
            ]
        }),
    ];

    let col_right = vec![
        json!({
            "category": "Shooting",
            "metrics": [
                build_metric_item("iSF", "Shots on Goal", get_d("iSF"), &pool("iSF"), "count", rates, false),
                build_metric_item("ixG", "Individual xG", get_d("ixG"), &pool("ixG"), "dec2", rates, false),
                build_metric_item("iSh%", "Sh%", get_d("iSh%"), &pool("iSh%"), "pct", rates, false),
                build_metric_item("ixSh%", "xSh%", get_d("ixSh%"), &pool("ixSh%"), "pct", rates, false),
                build_metric_item("GAx", "Goals Above Expected", get_d("GAx"), &pool("GAx"), "signed", rates, false),
            ]
        }),
        json!({
            "category": "On-Ice Impact",
            "metrics": [
                build_metric_item("xGF", "xG For", get_d("xGF"), &pool("xGF"), "dec2", rates, false),
                build_metric_item("xGA", "xG Against", get_d("xGA"), &pool("xGA"), "dec2", rates, true),
                build_metric_item("GF", "Goals For", get_d("GF"), &pool("GF"), "count", rates, false),
                build_metric_item("GA", "Goals Against", get_d("GA"), &pool("GA"), "count", rates, true),
            ]
        }),
    ];

    let mut profile = snap
        .profiles
        .get(&player)
        .map(profile_to_json)
        .unwrap_or_else(|| json!({ "name": player }));
    let latest_team = &agg[&player].latest_team;
    if !latest_team.is_empty()
        && profile
            .get("team")
            .and_then(Value::as_str)
            .unwrap_or("")
            .is_empty()
    {
        let (t_code, _) = team_code_and_color(latest_team, &state.teams);
        if let Some(obj) = profile.as_object_mut() {
            obj.insert("team".to_string(), json!(latest_team));
            obj.insert("teamCode".to_string(), json!(t_code));
        }
    }

    let toi_note = if use_shift_toi {
        " • Shift-predicted TOI"
    } else {
        ""
    };

    Json(json!({
        "player": player,
        "profile": profile,
        "rates": rates.as_str(),
        "cohort": {
            "count": qualified_names.len(),
            "minGp": min_gp,
            "label": format!("Percentiles ranked vs {} skaters (min {} GP){}", qualified_names.len(), min_gp, toi_note),
        },
        "columns": [col_left, col_center, col_right],
    }))
    .into_response()
}

async fn goalies_card(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let goalie_q = {
        let g = args.get_trimmed("goalie");
        if !g.is_empty() {
            g.to_string()
        } else {
            args.get_trimmed("player").to_string()
        }
    };
    if goalie_q.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "goalie required" })))
            .into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };
    let (seasons, states, strengths, rates) = card_filter_args(&args);

    let mut goalie = goalie_q.clone();
    if !snap.profiles.contains_key(&goalie) {
        if let Some(cand) = snap.norm_goalie_map.get(&norm_name(&goalie_q)) {
            goalie = cand.clone();
        }
    }

    #[derive(Default)]
    struct GlAgg {
        lineup_games: HashSet<i32>,
        event_games: HashSet<i32>,
        toi_sec: f64,
        latest_team: String,
        fa: i64,
        sa: i64,
        ga: i64,
        xga: f64,
        xga_sog: f64,
        slot_sa: i64,
        slot_ga: i64,
        dist_sum: f64,
        dist_cnt: i64,
    }

    let mut agg: HashMap<String, GlAgg> = HashMap::new();

    // 1. Goalie lineups -> GP & TOI (TOI > 0)
    for lr in &snap.lineups {
        if !seasons.is_empty() && !seasons.iter().any(|s| s == snap.s(lr.season)) {
            continue;
        }
        if !states.is_empty() && !states.iter().any(|s| s == snap.s(lr.state)) {
            continue;
        }
        let pos = snap.s(lr.position);
        if !(pos.eq_ignore_ascii_case("G") || pos.eq_ignore_ascii_case("GOALIE")) {
            continue;
        }
        if lr.toi_sec <= 0 {
            continue;
        }
        let nm = snap.s(lr.name);
        if nm.is_empty() {
            continue;
        }
        let rec = agg.entry(nm.to_string()).or_default();
        rec.lineup_games.insert(lr.game_id);
        rec.toi_sec += lr.toi_sec as f64;
        let tm = snap.s(lr.team);
        if !tm.is_empty() {
            rec.latest_team = tm.to_string();
        }
    }

    // 2. PBP non-blocked events facing goalie (with goalie PP <-> SH inversion)
    let mut total_league_sa: i64 = 0;
    let mut total_league_ga: i64 = 0;

    for r in &snap.pbp {
        if r.kind == EventKind::Block {
            continue;
        }
        if !event_matches_player_pages_filters(&snap, r, &seasons, &states, &strengths, true) {
            continue;
        }
        let gnm = snap.s(r.goalie);
        if gnm.is_empty() {
            continue;
        }
        let rec = agg.entry(gnm.to_string()).or_default();
        rec.event_games.insert(r.game_id);
        if rec.latest_team.is_empty() && !r.team_against.is_empty() {
            rec.latest_team = snap.s(r.team_against).to_string();
        }

        rec.fa += 1;
        let xg = r4(r.xg.unwrap_or(0.0));
        rec.xga += xg;
        if let Some(d) = r.shot_distance {
            rec.dist_sum += r1(d as f64);
            rec.dist_cnt += 1;
        }
        if r.kind.is_shot_on_net() {
            rec.sa += 1;
            rec.xga_sog += xg;
            total_league_sa += 1;
            if r.kind.is_goal() {
                rec.ga += 1;
                total_league_ga += 1;
            }
            let bid = snap.s(r.box_id);
            if SLOT_BOX_IDS.contains(&bid) {
                rec.slot_sa += 1;
                if r.kind.is_goal() {
                    rec.slot_ga += 1;
                }
            }
        }
    }

    if !agg.contains_key(&goalie) {
        let g_norm = norm_name(&goalie);
        if let Some(found) = agg.keys().find(|k| norm_name(k) == g_norm).cloned() {
            goalie = found;
        }
    }

    if !agg.contains_key(&goalie) {
        return Json(json!({ "error": "not_found", "goalie": goalie })).into_response();
    }

    let league_avg_sv = if total_league_sa > 0 {
        Some(1.0 - total_league_ga as f64 / total_league_sa as f64)
    } else {
        None
    };

    let sbucket = resolve_strength_bucket(&strengths);
    let use_shift_toi = sbucket != "all";
    let (shift_by_pg, tracked_gids) = if use_shift_toi {
        match state.analytics.get_shifts_toi(false).await {
            Ok(sh) => shifts_toi_by_player_game(&snap, &sh, &seasons, &states, &strengths, true),
            Err(e) => {
                tracing::warn!(error = %e, "Shifts TOI load failed for goalies_card");
                (HashMap::new(), HashSet::new())
            }
        }
    } else {
        (HashMap::new(), HashSet::new())
    };

    let max_sa = agg.values().map(|r| r.sa).max().unwrap_or(0);
    let min_sa = if max_sa > 0 {
        (max_sa / 5).min(30).max(1)
    } else {
        1
    };

    let mut derived: HashMap<String, HashMap<&'static str, Option<f64>>> =
        HashMap::with_capacity(agg.len());
    for (nm, r) in &agg {
        let (gp_i, toi_resolved) = resolve_player_strength_gp_toi(
            nm,
            &r.lineup_games,
            &r.event_games,
            r.toi_sec,
            use_shift_toi,
            &shift_by_pg,
            &tracked_gids,
        );
        let gp = gp_i as f64;
        let toi_min = toi_resolved.unwrap_or(0.0);
        let fa = r.fa as f64;
        let sa = r.sa as f64;
        let ga = r.ga as f64;
        let xga = r.xga;
        let xga_sog = r.xga_sog;

        let sv_pct = if sa > 0.0 {
            Some(100.0 * (1.0 - ga / sa))
        } else {
            None
        };
        let xsv_pct = if sa > 0.0 {
            Some(100.0 * (1.0 - xga_sog / sa))
        } else {
            None
        };
        let dsv_pct = match (sv_pct, xsv_pct) {
            (Some(a), Some(b)) => Some(a - b),
            _ => None,
        };
        let slot_sv = if r.slot_sa > 0 {
            Some(100.0 * (1.0 - r.slot_ga as f64 / r.slot_sa as f64))
        } else {
            None
        };
        let avg_dist = if r.dist_cnt > 0 {
            Some(r.dist_sum / r.dist_cnt as f64)
        } else {
            None
        };

        let gsax_raw = xga - ga;
        let gsaa_raw = match league_avg_sv {
            Some(lg_sv) if sa > 0.0 => Some(((1.0 - ga / sa) - lg_sv) * sa),
            _ => None,
        };

        let toi_val = if rates == RateMode::PerGame && gp > 0.0 {
            Some(toi_min / gp)
        } else if toi_min > 0.0 {
            Some(toi_min)
        } else {
            None
        };

        let mut m: HashMap<&'static str, Option<f64>> = HashMap::with_capacity(18);
        m.insert("GP", Some(gp));
        m.insert("TOI", toi_val);
        m.insert("FA", rate_val(Some(fa), gp, toi_min, rates));
        m.insert("SA", rate_val(Some(sa), gp, toi_min, rates));
        m.insert("xGA", rate_val(Some(xga), gp, toi_min, rates));
        m.insert("GA", rate_val(Some(ga), gp, toi_min, rates));
        m.insert("Sv%", sv_pct);
        m.insert("xSv%", xsv_pct);
        m.insert("dSv%", dsv_pct);
        m.insert("SlotSv%", slot_sv);
        m.insert("AvgDist", avg_dist);
        m.insert("GSAx", rate_val(Some(gsax_raw), gp, toi_min, rates));
        m.insert("GSAA", rate_val(gsaa_raw, gp, toi_min, rates));
        m.insert(
            "GAA",
            if toi_min > 0.0 {
                Some(60.0 * ga / toi_min)
            } else {
                None
            },
        );
        m.insert(
            "xGA60",
            if toi_min > 0.0 {
                Some(60.0 * xga / toi_min)
            } else {
                None
            },
        );
        derived.insert(nm.clone(), m);
    }

    let mut qualified_names: Vec<&String> = agg
        .iter()
        .filter(|(_, r)| r.sa >= min_sa)
        .map(|(nm, _)| nm)
        .collect();
    if qualified_names.len() < 4 {
        qualified_names = agg
            .iter()
            .filter(|(_, r)| r.sa > 0)
            .map(|(nm, _)| nm)
            .collect();
    }

    let pool = |mkey: &str| -> Vec<f64> {
        qualified_names
            .iter()
            .filter_map(|nm| derived[*nm].get(mkey).copied().flatten())
            .filter(|v| v.is_finite())
            .collect()
    };

    let d = &derived[&goalie];
    let get_d = |k: &str| d.get(k).copied().flatten();
    let is_rate = matches!(rates, RateMode::Per60 | RateMode::PerGame);

    let col_left = vec![json!({
        "category": "Workload",
        "metrics": [
            build_metric_item("GP", "Games Played", get_d("GP"), &pool("GP"), "int", rates, false),
            build_metric_item(
                "TOI",
                if rates == RateMode::PerGame { "TOI / GP (min)" } else { "Time on Ice (min)" },
                get_d("TOI"),
                &pool("TOI"),
                "toi",
                rates,
                false
            ),
            build_metric_item("FA", "Fenwick Against", get_d("FA"), &pool("FA"), "count", rates, is_rate),
            build_metric_item("SA", "Shots Against", get_d("SA"), &pool("SA"), "count", rates, is_rate),
            build_metric_item("xGA", "xG Against", get_d("xGA"), &pool("xGA"), "dec2", rates, is_rate),
            build_metric_item("GA", "Goals Against", get_d("GA"), &pool("GA"), "count", rates, is_rate),
        ]
    })];

    let col_center = vec![json!({
        "category": "Save Percentage",
        "metrics": [
            build_metric_item("Sv%", "Sv%", get_d("Sv%"), &pool("Sv%"), "pct", rates, false),
            build_metric_item("xSv%", "xSv%", get_d("xSv%"), &pool("xSv%"), "pct", rates, false),
            build_metric_item("dSv%", "dSv%", get_d("dSv%"), &pool("dSv%"), "spct", rates, false),
            build_metric_item("SlotSv%", "Slot Sv%", get_d("SlotSv%"), &pool("SlotSv%"), "pct", rates, false),
            build_metric_item("AvgDist", "Avg Shot Distance (ft)", get_d("AvgDist"), &pool("AvgDist"), "dec1", rates, false),
        ]
    })];

    let col_right = vec![json!({
        "category": "Results",
        "metrics": [
            build_metric_item("GSAx", "Goals Saved Above Expected", get_d("GSAx"), &pool("GSAx"), "signed", rates, false),
            build_metric_item("GSAA", "Goals Saved Above Average", get_d("GSAA"), &pool("GSAA"), "signed", rates, false),
            build_metric_item("GAA", "Goals Against Average", get_d("GAA"), &pool("GAA"), "dec2", rates, true),
            build_metric_item("xGA60", "xG Against / 60", get_d("xGA60"), &pool("xGA60"), "dec2", rates, true),
        ]
    })];

    let mut profile = snap
        .profiles
        .get(&goalie)
        .map(profile_to_json)
        .unwrap_or_else(|| json!({ "name": goalie, "position": "G" }));
    let latest_team = &agg[&goalie].latest_team;
    if !latest_team.is_empty()
        && profile
            .get("team")
            .and_then(Value::as_str)
            .unwrap_or("")
            .is_empty()
    {
        let (t_code, _) = team_code_and_color(latest_team, &state.teams);
        if let Some(obj) = profile.as_object_mut() {
            obj.insert("team".to_string(), json!(latest_team));
            obj.insert("teamCode".to_string(), json!(t_code));
        }
    }

    let toi_note = if use_shift_toi {
        " • Shift-predicted TOI"
    } else {
        ""
    };

    Json(json!({
        "goalie": goalie,
        "profile": profile,
        "rates": rates.as_str(),
        "cohort": {
            "count": qualified_names.len(),
            "minSa": min_sa,
            "label": format!("Percentiles ranked vs {} goalies (min {} SA){}", qualified_names.len(), min_sa, toi_note),
        },
        "columns": [col_left, col_center, col_right],
    }))
    .into_response()
}

async fn teams_card(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let args = QueryArgs::parse(raw_q.as_deref());
    let team_q = args.get_trimmed("team").to_string();
    if team_q.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "team required" })))
            .into_response();
    }

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return snapshot_error(e).into_response(),
    };
    let (seasons, states, strengths, mut rates) = card_filter_args(&args);
    if rates == RateMode::Per60 {
        rates = RateMode::Totals;
    }
    let sbucket = resolve_strength_bucket(&strengths);

    #[derive(Default)]
    struct TmAgg {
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
        zt_live: f64,
        zt_oz: f64,
        zt_nz: f64,
        zt_dz: f64,
    }

    let mut agg: HashMap<String, TmAgg> = HashMap::new();
    let mut norm_to_team: HashMap<String, String> = HashMap::new();

    let get_canon = |tm: &str, n2t: &mut HashMap<String, String>| -> String {
        let nt = norm_name(tm);
        n2t.entry(nt).or_insert_with(|| tm.to_string()).clone()
    };

    // 1. Games played & For/Against shot stats with proper PP <-> SH perspective
    for r in &snap.pbp {
        if !r.kind.is_shot_attempt() {
            continue;
        }
        if !seasons.is_empty() && !seasons.iter().any(|s| s == snap.s(r.season)) {
            continue;
        }
        if !states.is_empty() && !states.iter().any(|s| s == snap.s(r.state)) {
            continue;
        }

        let ft = snap.s(r.team_for);
        let op = snap.s(r.team_against);
        if !ft.is_empty() {
            let c = get_canon(ft, &mut norm_to_team);
            agg.entry(c).or_default().gp_games.insert(r.game_id);
        }
        if !op.is_empty() {
            let c = get_canon(op, &mut norm_to_team);
            agg.entry(c).or_default().gp_games.insert(r.game_id);
        }

        let raw_str = snap.s(r.strength);
        let match_for = strength_matches(raw_str, &strengths, false);
        let match_ag = strength_matches(raw_str, &strengths, true);
        if !match_for && !match_ag {
            continue;
        }

        let is_fenwick = r.kind != EventKind::Block;
        let is_shot = r.kind.is_shot_on_net();
        let is_goal = r.kind.is_goal();
        let xg = r4(r.xg.unwrap_or(0.0));

        if match_for && !ft.is_empty() {
            let c = get_canon(ft, &mut norm_to_team);
            let rf = agg.entry(c).or_default();
            rf.cf += 1;
            if is_fenwick {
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
        if match_ag && !op.is_empty() {
            let c = get_canon(op, &mut norm_to_team);
            let ra = agg.entry(c).or_default();
            ra.ca += 1;
            if is_fenwick {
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

    // 2. Team zone time
    for zt in &snap.zone_time_teams {
        if !seasons.is_empty() && !seasons.iter().any(|s| s == snap.s(zt.season)) {
            continue;
        }
        if !states.is_empty() && !states.iter().any(|s| s == snap.s(zt.state)) {
            continue;
        }
        let zstr = snap.s(zt.strength).to_ascii_uppercase();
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
        let c = get_canon(tname, &mut norm_to_team);
        let rt = agg.entry(c).or_default();
        rt.zt_live += zt.live_s;
        rt.zt_oz += zt.oz_s;
        rt.zt_nz += zt.nz_s;
        rt.zt_dz += zt.dz_s;
    }

    let Some(team) = norm_to_team.get(&norm_name(&team_q)).cloned() else {
        return Json(json!({ "error": "not_found", "team": team_q })).into_response();
    };
    if !agg.contains_key(&team) {
        return Json(json!({ "error": "not_found", "team": team_q })).into_response();
    }

    let mut derived: HashMap<String, HashMap<&'static str, Option<f64>>> =
        HashMap::with_capacity(agg.len());
    for (tm, r) in &agg {
        let gp = r.gp_games.len() as f64;
        let cf = r.cf as f64;
        let ca = r.ca as f64;
        let ff = r.ff as f64;
        let fa = r.fa as f64;
        let sf = r.sf as f64;
        let sa = r.sa as f64;
        let gf = r.gf as f64;
        let ga = r.ga as f64;
        let xgf = r.xgf;
        let xga = r.xga;

        let sh_pct = if sf > 0.0 {
            Some(100.0 * gf / sf)
        } else {
            None
        };
        let sv_pct = if sa > 0.0 {
            Some(100.0 * (1.0 - ga / sa))
        } else {
            None
        };
        let pdo = match (sh_pct, sv_pct) {
            (Some(a), Some(b)) => Some(a + b),
            _ => None,
        };
        let gax = gf - xgf;
        let gsax = xga - ga;
        let gdax = gax + gsax;

        let mut m: HashMap<&'static str, Option<f64>> = HashMap::with_capacity(28);
        m.insert("CA", rate_val(Some(ca), gp, 0.0, rates));
        m.insert("SA", rate_val(Some(sa), gp, 0.0, rates));
        m.insert("GA", rate_val(Some(ga), gp, 0.0, rates));
        m.insert("xGA", rate_val(Some(xga), gp, 0.0, rates));
        m.insert("CF", rate_val(Some(cf), gp, 0.0, rates));
        m.insert("SF", rate_val(Some(sf), gp, 0.0, rates));
        m.insert("GF", rate_val(Some(gf), gp, 0.0, rates));
        m.insert("xGF", rate_val(Some(xgf), gp, 0.0, rates));
        m.insert(
            "CF%",
            if cf + ca > 0.0 {
                Some(100.0 * cf / (cf + ca))
            } else {
                None
            },
        );
        m.insert(
            "FF%",
            if ff + fa > 0.0 {
                Some(100.0 * ff / (ff + fa))
            } else {
                None
            },
        );
        m.insert(
            "SF%",
            if sf + sa > 0.0 {
                Some(100.0 * sf / (sf + sa))
            } else {
                None
            },
        );
        m.insert(
            "GF%",
            if gf + ga > 0.0 {
                Some(100.0 * gf / (gf + ga))
            } else {
                None
            },
        );
        m.insert(
            "xGF%",
            if xgf + xga > 0.0 {
                Some(100.0 * xgf / (xgf + xga))
            } else {
                None
            },
        );
        m.insert("C+/-", rate_val(Some(cf - ca), gp, 0.0, rates));
        m.insert("G+/-", rate_val(Some(gf - ga), gp, 0.0, rates));
        m.insert("xG+/-", rate_val(Some(xgf - xga), gp, 0.0, rates));
        m.insert("Sh%", sh_pct);
        m.insert("Sv%", sv_pct);
        m.insert("PDO", pdo);
        m.insert("GAx", rate_val(Some(gax), gp, 0.0, rates));
        m.insert("GSAx", rate_val(Some(gsax), gp, 0.0, rates));
        m.insert("GDAx", rate_val(Some(gdax), gp, 0.0, rates));
        m.insert(
            "OZ%",
            if r.zt_live > 0.0 {
                Some(100.0 * r.zt_oz / r.zt_live)
            } else {
                None
            },
        );
        m.insert(
            "NZ%",
            if r.zt_live > 0.0 {
                Some(100.0 * r.zt_nz / r.zt_live)
            } else {
                None
            },
        );
        m.insert(
            "DZ%",
            if r.zt_live > 0.0 {
                Some(100.0 * r.zt_dz / r.zt_live)
            } else {
                None
            },
        );
        derived.insert(tm.clone(), m);
    }

    let qualified_teams: Vec<&String> = agg
        .iter()
        .filter(|(_, r)| !r.gp_games.is_empty())
        .map(|(tm, _)| tm)
        .collect();

    let pool = |mkey: &str| -> Vec<f64> {
        qualified_teams
            .iter()
            .filter_map(|tm| derived[*tm].get(mkey).copied().flatten())
            .filter(|v| v.is_finite())
            .collect()
    };

    let d = &derived[&team];
    let get_d = |k: &str| d.get(k).copied().flatten();

    let col_left = vec![
        json!({
            "category": "Defense",
            "metrics": [
                build_metric_item("CA", "Corsi Against", get_d("CA"), &pool("CA"), "count", rates, true),
                build_metric_item("SA", "Shots Against", get_d("SA"), &pool("SA"), "count", rates, true),
                build_metric_item("GA", "Goals Against", get_d("GA"), &pool("GA"), "count", rates, true),
                build_metric_item("xGA", "xG Against", get_d("xGA"), &pool("xGA"), "dec2", rates, true),
            ]
        }),
        json!({
            "category": "Offense",
            "metrics": [
                build_metric_item("CF", "Corsi For", get_d("CF"), &pool("CF"), "count", rates, false),
                build_metric_item("SF", "Shots For", get_d("SF"), &pool("SF"), "count", rates, false),
                build_metric_item("GF", "Goals For", get_d("GF"), &pool("GF"), "count", rates, false),
                build_metric_item("xGF", "xG For", get_d("xGF"), &pool("xGF"), "dec2", rates, false),
            ]
        }),
    ];

    let col_center = vec![json!({
        "category": "Play Driving",
        "metrics": [
            build_metric_item("CF%", "CF%", get_d("CF%"), &pool("CF%"), "pct", rates, false),
            build_metric_item("FF%", "FF%", get_d("FF%"), &pool("FF%"), "pct", rates, false),
            build_metric_item("SF%", "SF%", get_d("SF%"), &pool("SF%"), "pct", rates, false),
            build_metric_item("GF%", "GF%", get_d("GF%"), &pool("GF%"), "pct", rates, false),
            build_metric_item("xGF%", "xGF%", get_d("xGF%"), &pool("xGF%"), "pct", rates, false),
            build_metric_item("C+/-", "Corsi Differential", get_d("C+/-"), &pool("C+/-"), "signed_count", rates, false),
            build_metric_item("G+/-", "Goal Differential", get_d("G+/-"), &pool("G+/-"), "signed_count", rates, false),
            build_metric_item("xG+/-", "xG Differential", get_d("xG+/-"), &pool("xG+/-"), "signed", rates, false),
        ]
    })];

    let mut col_right = vec![json!({
        "category": "Context",
        "metrics": [
            build_metric_item("Sh%", "Sh%", get_d("Sh%"), &pool("Sh%"), "pct", rates, false),
            build_metric_item("Sv%", "Sv%", get_d("Sv%"), &pool("Sv%"), "pct", rates, false),
            build_metric_item("PDO", "PDO", get_d("PDO"), &pool("PDO"), "pdo", rates, false),
            build_metric_item("GAx", "GAx", get_d("GAx"), &pool("GAx"), "signed", rates, false),
            build_metric_item("GSAx", "GSAx", get_d("GSAx"), &pool("GSAx"), "signed", rates, false),
            build_metric_item("GDAx", "GDAx", get_d("GDAx"), &pool("GDAx"), "signed", rates, false),
        ]
    })];

    if get_d("OZ%").is_some() {
        col_right.push(json!({
            "category": "Zone Time",
            "metrics": [
                build_metric_item("OZ%", "Offensive Zone %", get_d("OZ%"), &pool("OZ%"), "pct", rates, false),
                build_metric_item("NZ%", "Neutral Zone %", get_d("NZ%"), &pool("NZ%"), "pct", rates, false),
                build_metric_item("DZ%", "Defensive Zone %", get_d("DZ%"), &pool("DZ%"), "pct", rates, true),
            ]
        }));
    }

    let (t_code, t_color) = team_code_and_color(&team, &state.teams);
    let logo_url = if t_code.is_empty() {
        String::new()
    } else {
        format!("/api/pwhl/team-logo/{t_code}.png")
    };

    Json(json!({
        "team": team,
        "profile": {
            "team": team,
            "teamCode": t_code,
            "teamColor": t_color,
            "gp": agg[&team].gp_games.len(),
            "logoUrl": logo_url,
        },
        "rates": rates.as_str(),
        "cohort": {
            "count": qualified_teams.len(),
            "label": format!("Percentiles ranked vs {} PWHL teams", qualified_teams.len()),
        },
        "columns": [col_left, col_center, col_right],
    }))
    .into_response()
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_query_args_repeated_and_csv() {
        let qa = QueryArgs::parse(Some(
            "player=Marie-Philip+Poulin&seasons=2025%2F2026,2024%2F2025&strengths=5v5&strengths=PP&strengths=all",
        ));
        assert_eq!(qa.get_trimmed("player"), "Marie-Philip Poulin");
        assert_eq!(
            qa.get_multi_no_all("seasons"),
            vec!["2025/2026".to_string(), "2024/2025".to_string()]
        );
        assert_eq!(
            qa.get_multi_no_all("strengths"),
            vec!["5v5".to_string(), "PP".to_string()]
        );
        assert_eq!(
            qa.get_multi_legacy("seasons"),
            vec!["2025/2026".to_string(), "2024/2025".to_string()]
        );
    }

    #[test]
    fn test_strength_matches_goalie_inversion() {
        let pp = vec!["PP".to_string()];
        let sh = vec!["SH".to_string()];
        let other = vec!["Other".to_string()];

        assert!(strength_matches("5v4", &pp, false));
        assert!(!strength_matches("4v5", &pp, false));

        // Goalie perspective flips PP <-> SH
        assert!(strength_matches("4v5", &pp, true));
        assert!(!strength_matches("5v4", &pp, true));
        assert!(strength_matches("5v4", &sh, true));
        assert!(!strength_matches("4v5", &sh, true));

        assert!(strength_matches("4v4", &other, false));
        assert!(strength_matches("ENA", &other, true));
        assert!(!strength_matches("5v5", &other, false));
    }

    #[test]
    fn test_compute_percentile() {
        let pool = vec![10.0, 20.0, 30.0, 40.0, 50.0];
        assert_eq!(compute_percentile(&pool, Some(10.0), false), Some(0.0));
        assert_eq!(compute_percentile(&pool, Some(30.0), false), Some(50.0));
        assert_eq!(compute_percentile(&pool, Some(50.0), false), Some(100.0));
        assert_eq!(compute_percentile(&pool, Some(10.0), true), Some(100.0));
        assert_eq!(compute_percentile(&pool, Some(50.0), true), Some(0.0));

        // Ties use mid-rank formula: (below + 0.5*(equal-1)) / (n-1)
        let ties = vec![10.0, 20.0, 20.0, 40.0];
        assert_eq!(compute_percentile(&ties, Some(20.0), false), Some(50.0));

        assert_eq!(compute_percentile(&[42.0], Some(42.0), false), Some(50.0));
        assert_eq!(compute_percentile(&[], Some(42.0), false), None);
    }

    #[test]
    fn test_fmt_card_val() {
        assert_eq!(fmt_card_val(None, "pct", RateMode::Totals), "—");
        assert_eq!(fmt_card_val(Some(54.34), "pct", RateMode::Totals), "54.3%");
        assert_eq!(fmt_card_val(Some(1.25), "spct", RateMode::Totals), "+1.2%");
        assert_eq!(fmt_card_val(Some(-0.4), "spct", RateMode::Totals), "-0.4%");
        assert_eq!(fmt_card_val(Some(3.0), "signed_count", RateMode::Totals), "+3");
        assert_eq!(fmt_card_val(Some(3.0), "signed_count", RateMode::PerGame), "+3.00");
        assert_eq!(fmt_card_val(Some(18.45), "toi", RateMode::PerGame), "18.45");
        assert_eq!(fmt_card_val(Some(18.45), "toi", RateMode::Totals), "18.4");
    }

    #[test]
    fn test_invert_goalie_strength() {
        assert_eq!(invert_goalie_strength("PP"), "SH");
        assert_eq!(invert_goalie_strength("sh"), "PP");
        assert_eq!(invert_goalie_strength("5v5"), "5v5");
    }

    #[test]
    fn test_py_round_bankers_and_binary_boundary() {
        // Exact Python 3 round(sec / 60.0, 1) parity for TOI edge cases
        assert_eq!(r1(1137.0 / 60.0), 18.9);
        assert_eq!(r1(3579.0 / 60.0), 59.6);
        assert_eq!(r1(3819.0 / 60.0), 63.6);
        // Banker's rounding (ties to even) & exact IEEE-754 decimal parity with Python 3:
        // 6.25 and 6.75 are exact in binary; 6.35 is 6.34999999999999964... -> 6.3 in Python 3!
        assert_eq!(r1(6.25), 6.2);
        assert_eq!(r1(6.75), 6.8);
        assert_eq!(r1(6.35), 6.3);
        assert_eq!(r2(0.125), 0.12);
        assert_eq!(r2(0.375), 0.38);
        assert_eq!(r1(-0.0), 0.0);
    }
}
