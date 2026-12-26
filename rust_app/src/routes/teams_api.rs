use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};

use crate::state::AppState;
use crate::store::analytics::AnalyticsSnapshot;

/// `/api/teams/{filters,kpis,standings,performance}`.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/api/teams/filters", get(teams_filters))
        .route("/api/teams/kpis", get(teams_kpis))
        .route("/api/teams/standings", get(teams_standings))
        .route("/api/teams/performance", get(teams_performance))
}

// ============================================================================
// Query & strength helpers matching `flask_app.py` + `report_data.py`
// ============================================================================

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
            let k = decode_component(k_raw);
            let v = decode_component(v_raw);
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

fn decode_component(s: &str) -> String {
    let plus_replaced = s.replace('+', " ");
    urlencoding::decode(&plus_replaced)
        .map(|c| c.into_owned())
        .unwrap_or(plus_replaced)
}

/// Exact CPython `round(v, digits)` parity (binary-to-decimal round-half-to-even).
#[inline]
fn py_round(v: f64, digits: usize) -> f64 {
    if !v.is_finite() {
        return v;
    }
    let scale = match digits {
        1 => 10.0,
        2 => 100.0,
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
fn pct1(numer: f64, denom: f64) -> Option<f64> {
    if denom > 0.0 {
        Some(round1(numer / denom * 100.0))
    } else {
        None
    }
}

fn parse_strength(s: &str) -> Option<(i32, i32)> {
    let token = s.trim().split(' ').next().unwrap_or("");
    let (a, b) = token.split_once(['v', 'V'])?;
    Some((a.parse::<i32>().ok()?, b.parse::<i32>().ok()?))
}

/// Exact port of `report_data.py::ReportDataStore._strength_group_match`.
fn strength_group_match(row_strength: &str, group: &str, is_for: bool) -> bool {
    let g = group.trim();
    let gl = g.to_lowercase();
    if gl.is_empty() || gl == "all" {
        return true;
    }
    let parsed = parse_strength(row_strength).map(|(a, b)| if is_for { (a, b) } else { (b, a) });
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

fn row_ok_strength(
    row_strength: &str,
    strength_filter: &str,
    strengths_multi: &[String],
    is_for: bool,
) -> bool {
    if !strengths_multi.is_empty() {
        if strengths_multi.iter().any(|s| s == "All") {
            return true;
        }
        return strengths_multi
            .iter()
            .any(|sf| strength_group_match(row_strength, sf, is_for));
    }
    strength_group_match(row_strength, strength_filter, is_for)
}

#[derive(Debug, Clone)]
struct TeamTableRow {
    team: String,
    gp: usize,
    cf: i64,
    ca: i64,
    cf_pct: Option<f64>,
    ff: i64,
    fa: i64,
    ff_pct: Option<f64>,
    sf: i64,
    sa: i64,
    sf_pct: Option<f64>,
    gf: i64,
    ga: i64,
    gf_pct: Option<f64>,
    xgf: f64,
    xga: f64,
    xgf_pct: Option<f64>,
    sh_pct: Option<f64>,
    sv_pct: Option<f64>,
    pdo: Option<f64>,
}

/// Exact port of `report_data.py::ReportDataStore.tables_teams` used by `/api/teams/kpis`
/// and `/api/teams/standings`.
fn compute_tables_teams(
    snap: &AnalyticsSnapshot,
    season_filter: &str,
    season_state_filter: &str,
    strength_filter: &str,
    seasons_multi: &[String],
    season_states_multi: &[String],
    strengths_multi: &[String],
) -> Vec<TeamTableRow> {
    let use_seasons_multi = !seasons_multi.is_empty() && !seasons_multi.iter().any(|s| s == "All");
    let use_states_multi =
        !season_states_multi.is_empty() && !season_states_multi.iter().any(|s| s == "All");

    struct Acc {
        games: HashSet<i32>,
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

    let mut teams: BTreeMap<String, Acc> = BTreeMap::new();

    for r in &snap.pbp {
        if !r.kind.is_report_event() {
            continue;
        }
        let rs = snap.s(r.season);
        if use_seasons_multi {
            if !seasons_multi.iter().any(|s| s == rs) {
                continue;
            }
        } else if season_filter != "All" && rs != season_filter {
            continue;
        }

        let rst = snap.s(r.state);
        if use_states_multi {
            if !season_states_multi.iter().any(|s| s == rst) {
                continue;
            }
        } else if season_state_filter != "All" && rst != season_state_filter {
            continue;
        }

        let team_for = snap.s(r.team_for);
        let team_against = snap.s(r.team_against);
        let raw_str = snap.s(r.strength);
        let xg = r.xg.unwrap_or(0.0);

        if !team_for.is_empty() && row_ok_strength(raw_str, strength_filter, strengths_multi, true)
        {
            let rec = teams.entry(team_for.to_string()).or_insert_with(|| Acc {
                games: HashSet::new(),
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
            });
            rec.games.insert(r.game_id);
            if r.kind.is_corsi() {
                rec.cf += 1;
            }
            if r.kind.is_fenwick() {
                rec.ff += 1;
            }
            if r.kind.is_report_shot() {
                rec.sf += 1;
            }
            if r.kind.is_goal() {
                rec.gf += 1;
            }
            rec.xgf += xg;
        }

        if !team_against.is_empty()
            && row_ok_strength(raw_str, strength_filter, strengths_multi, false)
        {
            let rec = teams
                .entry(team_against.to_string())
                .or_insert_with(|| Acc {
                    games: HashSet::new(),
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
                });
            rec.games.insert(r.game_id);
            if r.kind.is_corsi() {
                rec.ca += 1;
            }
            if r.kind.is_fenwick() {
                rec.fa += 1;
            }
            if r.kind.is_report_shot() {
                rec.sa += 1;
            }
            if r.kind.is_goal() {
                rec.ga += 1;
            }
            rec.xga += xg;
        }
    }

    let mut out: Vec<TeamTableRow> = Vec::with_capacity(teams.len());
    for (team, rec) in teams {
        let xgf = round2(rec.xgf);
        let xga = round2(rec.xga);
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
        out.push(TeamTableRow {
            team,
            gp: rec.games.len(),
            cf: rec.cf,
            ca: rec.ca,
            cf_pct: pct1(rec.cf as f64, (rec.cf + rec.ca) as f64),
            ff: rec.ff,
            fa: rec.fa,
            ff_pct: pct1(rec.ff as f64, (rec.ff + rec.fa) as f64),
            sf: rec.sf,
            sa: rec.sa,
            sf_pct: pct1(rec.sf as f64, (rec.sf + rec.sa) as f64),
            gf: rec.gf,
            ga: rec.ga,
            gf_pct: pct1(rec.gf as f64, (rec.gf + rec.ga) as f64),
            xgf,
            xga,
            xgf_pct: pct1(xgf, xgf + xga),
            sh_pct,
            sv_pct,
            pdo,
        });
    }

    out.sort_by(|a, b| {
        b.cf_pct
            .unwrap_or(-1.0)
            .total_cmp(&a.cf_pct.unwrap_or(-1.0))
            .then_with(|| {
                b.gf_pct
                    .unwrap_or(-1.0)
                    .total_cmp(&a.gf_pct.unwrap_or(-1.0))
            })
            .then_with(|| a.team.cmp(&b.team))
    });
    out
}

fn infer_season_label(date_str: &str) -> String {
    if date_str.len() < 7 {
        return String::new();
    }
    let Ok(yr) = date_str[0..4].parse::<i32>() else {
        return String::new();
    };
    let Ok(mo) = date_str[5..7].parse::<u32>() else {
        return String::new();
    };
    let start = if mo >= 7 { yr } else { yr - 1 };
    format!("{start}/{}", start + 1)
}

fn norm_multi_or_fallback(vals: &[String], fallback: &str) -> Vec<String> {
    if vals.is_empty() {
        return vec![fallback.to_string()];
    }
    if vals.iter().any(|v| v == "All") {
        return vec!["All".to_string()];
    }
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for v in vals {
        if seen.insert(v.clone()) {
            out.push(v.clone());
        }
    }
    out
}

fn internal_err(err: anyhow::Error) -> impl IntoResponse {
    tracing::error!(error = %err, "Teams API error");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": err.to_string() })),
    )
}

// ============================================================================
// Route Handlers
// ============================================================================

/// `GET /api/teams/filters`
async fn teams_filters(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };

    let mut teams_set: BTreeSet<String> = BTreeSet::new();
    let mut seasons_set: BTreeSet<String> = BTreeSet::new();
    let mut states_set: BTreeSet<String> = BTreeSet::new();
    let mut strengths_set: BTreeSet<String> = BTreeSet::new();

    for r in &snap.pbp {
        if !r.kind.is_report_event() {
            continue;
        }
        let tf = snap.s(r.team_for);
        if !tf.is_empty() {
            teams_set.insert(tf.to_string());
        }
        let se = snap.s(r.season);
        if !se.is_empty() {
            seasons_set.insert(se.to_string());
        }
        let st = snap.s(r.state);
        if !st.is_empty() {
            states_set.insert(st.to_string());
        }
        let sr = snap.s(r.strength);
        if !sr.is_empty() {
            strengths_set.insert(sr.to_string());
        }
    }

    if teams_set.is_empty() {
        for t in &state.teams.teams {
            teams_set.insert(t.name.clone());
        }
    }

    let teams: Vec<String> = teams_set.into_iter().collect();
    let mut team_logos: BTreeMap<String, String> = BTreeMap::new();
    for t in &teams {
        team_logos.insert(t.clone(), state.teams.logo_url(t));
    }

    Json(json!({
        "teams": teams,
        "team_logos": team_logos,
        "seasons": seasons_set.into_iter().collect::<Vec<_>>(),
        "season_states": states_set.into_iter().collect::<Vec<_>>(),
        "strengths": strengths_set.into_iter().collect::<Vec<_>>(),
    }))
    .into_response()
}

/// `GET /api/teams/kpis`
async fn teams_kpis(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let q = QueryParams::parse(raw_q.as_deref());
    let team = q.get_one("team").trim().to_string();
    if team.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "team required" })))
            .into_response();
    }

    let seasons_multi = q.get_multi("seasons");
    let season_states_multi = q.get_multi("season_states");
    let strengths_multi = q.get_multi("strengths");

    let season = if !seasons_multi.is_empty() {
        "All"
    } else {
        let s = q.get_one("season");
        if s.is_empty() { "All" } else { s }
    };
    let season_state = if !season_states_multi.is_empty() {
        "All"
    } else {
        let s = q.get_one("season_state");
        if s.is_empty() { "All" } else { s }
    };
    let strength = if !strengths_multi.is_empty() {
        "All"
    } else {
        let s = q.get_one("strength");
        if s.is_empty() { "All" } else { s }
    };

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };

    let rows = compute_tables_teams(
        &snap,
        season,
        season_state,
        strength,
        &seasons_multi,
        &season_states_multi,
        &strengths_multi,
    );
    let logo = state.teams.logo_url(&team);

    let Some(rec) = rows.into_iter().find(|r| r.team == team) else {
        return Json(json!({
            "team": team,
            "logo": logo,
            "GP": 0,
            "SF%": Value::Null,
            "GF%": Value::Null,
            "xGF%": Value::Null,
            "Sh%": Value::Null,
            "Sv%": Value::Null,
            "PDO": Value::Null,
        }))
        .into_response();
    };

    Json(json!({
        "team": team,
        "logo": logo,
        "GP": rec.gp,
        "SF%": rec.sf_pct,
        "GF%": rec.gf_pct,
        "xGF%": rec.xgf_pct,
        "Sh%": rec.sh_pct,
        "Sv%": rec.sv_pct,
        "PDO": rec.pdo,
    }))
    .into_response()
}

/// `GET /api/teams/standings`
async fn teams_standings(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let q = QueryParams::parse(raw_q.as_deref());
    let seasons_multi = q.get_multi("seasons");
    let season_states_multi = q.get_multi("season_states");
    let strengths_multi = q.get_multi("strengths");

    let season = if !seasons_multi.is_empty() {
        "All"
    } else {
        let s = q.get_one("season");
        if s.is_empty() { "All" } else { s }
    };
    let season_state = if !season_states_multi.is_empty() {
        "All"
    } else {
        let s = q.get_one("season_state");
        if s.is_empty() { "All" } else { s }
    };
    let strength = if !strengths_multi.is_empty() {
        "All"
    } else {
        let s = q.get_one("strength");
        if s.is_empty() { "All" } else { s }
    };

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };

    let rows = compute_tables_teams(
        &snap,
        season,
        season_state,
        strength,
        &seasons_multi,
        &season_states_multi,
        &strengths_multi,
    );

    let yrs = norm_multi_or_fallback(&seasons_multi, season);
    let sts = norm_multi_or_fallback(&season_states_multi, season_state);

    #[derive(Default)]
    struct PtsAcc {
        gp: i32,
        w: i32,
        otw: i32,
        otl: i32,
        l: i32,
        points: i32,
        pct: Option<f64>,
    }
    let mut points_by_team: HashMap<String, PtsAcc> = HashMap::new();
    for yr in &yrs {
        for st in &sts {
            let part = state.schedule.compute_team_points_table(yr, st).await;
            for (team_name, rec) in part {
                let agg = points_by_team.entry(team_name).or_default();
                agg.gp += rec.gp;
                agg.w += rec.w;
                agg.otw += rec.otw;
                agg.otl += rec.otl;
                agg.l += rec.l;
                agg.points += rec.points;
            }
        }
    }
    for rec in points_by_team.values_mut() {
        rec.pct = if rec.gp > 0 {
            Some(rec.points as f64 / (rec.gp as f64 * 3.0))
        } else {
            None
        };
    }

    let mut out: Vec<(i32, f64, String, Value)> = Vec::with_capacity(rows.len());
    for r in rows {
        let pts = points_by_team.get(&r.team);
        let gp_points = pts.map(|p| p.gp).unwrap_or(0);
        let points = pts.map(|p| p.points).unwrap_or(0);
        let pct = pts.and_then(|p| p.pct);
        let val = json!({
            "Team": r.team,
            "Logo": state.teams.logo_url(&r.team),
            "GP": gp_points,
            "Points": points,
            "W": pts.map(|p| p.w).unwrap_or(0),
            "OTW": pts.map(|p| p.otw).unwrap_or(0),
            "OTL": pts.map(|p| p.otl).unwrap_or(0),
            "L": pts.map(|p| p.l).unwrap_or(0),
            "Pct": pct,
            "GF%": r.gf_pct,
            "xGF%": r.xgf_pct,
            "PDO": r.pdo,
            "GP_metrics": r.gp,
            "SF": r.sf,
            "SA": r.sa,
            "GF": r.gf,
            "GA": r.ga,
            "xGF": r.xgf,
            "xGA": r.xga,
            "SF%": r.sf_pct,
            "Sh%": r.sh_pct,
            "Sv%": r.sv_pct,
        });
        out.push((points, pct.unwrap_or(0.0), r.team, val));
    }

    out.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.total_cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let final_rows: Vec<Value> = out.into_iter().map(|(_, _, _, v)| v).collect();
    Json(json!({ "rows": final_rows })).into_response()
}

/// `GET /api/teams/performance`
async fn teams_performance(
    State(state): State<Arc<AppState>>,
    RawQuery(raw_q): RawQuery,
) -> impl IntoResponse {
    let q = QueryParams::parse(raw_q.as_deref());
    let team = q.get_one("team").trim().to_string();
    if team.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "team required" })))
            .into_response();
    }

    let seasons_multi = q.get_multi("seasons");
    let season_states_multi = q.get_multi("season_states");
    let strengths_multi = q.get_multi("strengths");

    let season = if !seasons_multi.is_empty() {
        "All"
    } else {
        let s = q.get_one("season");
        if s.is_empty() { "All" } else { s }
    };
    let season_state = if !season_states_multi.is_empty() {
        "All"
    } else {
        let s = q.get_one("season_state");
        if s.is_empty() { "All" } else { s }
    };
    let strength_filter = if !strengths_multi.is_empty() {
        "All"
    } else {
        let s = q.get_one("strength");
        if s.is_empty() { "All" } else { s }
    };

    let snap = match state.analytics.get().await {
        Ok(s) => s,
        Err(e) => return internal_err(e).into_response(),
    };

    let use_seasons_multi = !seasons_multi.is_empty() && !seasons_multi.iter().any(|s| s == "All");
    let use_states_multi =
        !season_states_multi.is_empty() && !season_states_multi.iter().any(|s| s == "All");

    struct GameAcc {
        game_id: String,
        date: String,
        season: String,
        state: String,
        opponent: String,
        sf: i64,
        sa: i64,
        gf: i64,
        ga: i64,
        xgf: f64,
        xga: f64,
    }

    let mut by_game: HashMap<i32, GameAcc> = HashMap::new();

    for r in &snap.pbp {
        if !r.kind.is_report_event() {
            continue;
        }
        let tf = snap.s(r.team_for);
        let ta = snap.s(r.team_against);
        if tf != team && ta != team {
            continue;
        }

        let rs = snap.s(r.season);
        if use_seasons_multi {
            if !seasons_multi.iter().any(|s| s == rs) {
                continue;
            }
        } else if season != "All" && rs != season {
            continue;
        }

        let rst = snap.s(r.state);
        if use_states_multi {
            if !season_states_multi.iter().any(|s| s == rst) {
                continue;
            }
        } else if season_state != "All" && rst != season_state {
            continue;
        }

        let rec = by_game.entry(r.game_id).or_insert_with(|| {
            let meta = snap.game_meta.get(&r.game_id);
            let date = meta
                .map(|m| m.date.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| snap.s(r.date))
                .to_string();
            let season_lbl = meta
                .map(|m| m.season.as_str())
                .filter(|s| !s.is_empty())
                .or_else(|| if !rs.is_empty() { Some(rs) } else { None })
                .map(ToString::to_string)
                .unwrap_or_else(|| infer_season_label(&date));
            let state_lbl = meta
                .map(|m| m.state.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(rst)
                .to_string();
            GameAcc {
                game_id: r.game_id.to_string(),
                date,
                season: season_lbl,
                state: state_lbl,
                opponent: String::new(),
                sf: 0,
                sa: 0,
                gf: 0,
                ga: 0,
                xgf: 0.0,
                xga: 0.0,
            }
        });

        let raw_str = snap.s(r.strength);
        let xg = r.xg.unwrap_or(0.0);

        if tf == team && row_ok_strength(raw_str, strength_filter, &strengths_multi, true) {
            if r.kind.is_report_shot() {
                rec.sf += 1;
            }
            if r.kind.is_goal() {
                rec.gf += 1;
            }
            rec.xgf += xg;
            if rec.opponent.is_empty() && !ta.is_empty() {
                rec.opponent = ta.to_string();
            }
        }

        if ta == team && row_ok_strength(raw_str, strength_filter, &strengths_multi, false) {
            if r.kind.is_report_shot() {
                rec.sa += 1;
            }
            if r.kind.is_goal() {
                rec.ga += 1;
            }
            rec.xga += xg;
            if rec.opponent.is_empty() && !tf.is_empty() {
                rec.opponent = tf.to_string();
            }
        }
    }

    let mut series: Vec<(String, String, Value)> = Vec::with_capacity(by_game.len());
    for rec in by_game.into_values() {
        let sf_pct = pct1(rec.sf as f64, (rec.sf + rec.sa) as f64);
        let gf_pct = pct1(rec.gf as f64, (rec.gf + rec.ga) as f64);
        let xgf_pct = pct1(rec.xgf, rec.xgf + rec.xga);
        let sh_pct = pct1(rec.gf as f64, rec.sf as f64);
        let sv_pct = pct1((rec.sa - rec.ga) as f64, rec.sa as f64);
        let pdo = match (sh_pct, sv_pct) {
            (Some(sh), Some(sv)) => Some(round1(sh + sv)),
            _ => None,
        };
        let val = json!({
            "game_id": rec.game_id,
            "date": rec.date,
            "season": rec.season,
            "state": rec.state,
            "opponent": rec.opponent,
            "SF": rec.sf,
            "SA": rec.sa,
            "GF": rec.gf,
            "GA": rec.ga,
            "xGF": round2(rec.xgf),
            "xGA": round2(rec.xga),
            "SF%": sf_pct,
            "GF%": gf_pct,
            "xGF%": xgf_pct,
            "Sh%": sh_pct,
            "Sv%": sv_pct,
            "PDO": pdo,
        });
        series.push((rec.date, rec.game_id, val));
    }

    series.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let series_vals: Vec<Value> = series.into_iter().map(|(_, _, v)| v).collect();
    Json(json!({ "team": team, "series": series_vals })).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_strength_group_match_perspective() {
        assert!(strength_group_match("5v4", "PP", true));
        assert!(!strength_group_match("5v4", "PP", false));
        assert!(strength_group_match("5v4", "SH", false));
        assert!(strength_group_match("4v4", "EV", true));
        assert!(strength_group_match("5v5", "EV", true));
        assert!(strength_group_match("4v4", "Other", true));
        assert!(strength_group_match("ENA", "Other", true));
    }

    #[test]
    fn test_infer_season_label() {
        assert_eq!(infer_season_label("2025-11-21"), "2025/2026");
        assert_eq!(infer_season_label("2026-02-14"), "2025/2026");
        assert_eq!(infer_season_label("2024-01-01"), "2023/2024");
    }

    #[test]
    fn test_py_round_teams() {
        assert_eq!(round1(1.0 / 16.0 * 100.0), 6.2);
        assert_eq!(round2(1.575), 1.57);
    }
}
