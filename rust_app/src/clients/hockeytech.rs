use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{Datelike, NaiveDate, Utc};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::config::AppConfig;
use crate::store::teams::TeamDirectory;

const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36";

const MONTH_NAMES: [&str; 13] = [
    "", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const DAY_NAMES: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

/// Parsed schedule game matching `flask_app.py::PWHLDataAPI.parse_games_data`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleGame {
    pub date: String,
    pub full_date: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub date_obj: Option<String>,
    pub season_year: String,
    pub season_state: String,
    pub away_team: String,
    pub home_team: String,
    pub away_team_id: String,
    pub home_team_id: String,
    pub away_team_city: String,
    pub home_team_city: String,
    pub away_team_logo: String,
    pub home_team_logo: String,
    pub status: String,
    pub away_score: String,
    pub home_score: String,
    pub game_id: String,
    pub venue: String,
}

#[derive(Clone)]
pub struct HockeyTechClient {
    http: Client,
    base_url: String,
    api_key: String,
    client_code: String,
}

impl HockeyTechClient {
    pub fn new(http: Client, cfg: &AppConfig) -> Self {
        Self {
            http,
            base_url: cfg.hockeytech_base_url.clone(),
            api_key: cfg.hockeytech_api_key.clone(),
            client_code: cfg.hockeytech_client_code.clone(),
        }
    }

    async fn fetch_json(&self, params: &[(&str, String)]) -> Result<Value> {
        let resp = self
            .http
            .get(&self.base_url)
            .header("User-Agent", USER_AGENT)
            .query(params)
            .timeout(Duration::from_secs(30))
            .send()
            .await
            .context("HockeyTech HTTP request failed")?
            .error_for_status()
            .context("HockeyTech HTTP status error")?;

        let raw_text = resp.text().await.context("HockeyTech response text error")?;
        let cleaned = strip_jsonp(&raw_text);
        serde_json::from_str(cleaned).context("HockeyTech JSON parse error")
    }

    /// Fetch raw schedule array (`data[0].sections[0].data`) for a season ID.
    pub async fn fetch_schedule_data(&self, season_id: i32) -> Result<Vec<Value>> {
        let params = vec![
            ("feed", "statviewfeed".to_string()),
            ("view", "schedule".to_string()),
            ("team", "-1".to_string()),
            ("season", season_id.to_string()),
            ("month", "-1".to_string()),
            ("location", "homeaway".to_string()),
            ("key", self.api_key.clone()),
            ("client_code", self.client_code.clone()),
            ("site_id", "0".to_string()),
            ("league_id", "1".to_string()),
            ("conference_id", "-1".to_string()),
            ("division_id", "-1".to_string()),
            ("lang", "en".to_string()),
        ];

        let data = self.fetch_json(&params).await?;
        let items = data
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|first| first.get("sections"))
            .and_then(|s| s.as_array())
            .and_then(|arr| arr.first())
            .and_then(|sec| sec.get("data"))
            .and_then(|d| d.as_array())
            .cloned()
            .unwrap_or_default();
        Ok(items)
    }

    /// Fetch & expand game summary/lineups (`feed=statviewfeed&view=gameSummary`).
    pub async fn fetch_game_summary(&self, game_id: i32) -> Result<Option<Value>> {
        let params = vec![
            ("feed", "statviewfeed".to_string()),
            ("view", "gameSummary".to_string()),
            ("game_id", game_id.to_string()),
            ("key", self.api_key.clone()),
            ("site_id", "0".to_string()),
            ("client_code", self.client_code.clone()),
            ("lang", "en".to_string()),
            ("league_id", String::new()),
        ];

        match self.fetch_json(&params).await {
            Ok(data) => Ok(Some(process_game_summary_data(&data))),
            Err(err) => {
                tracing::warn!(game_id, error = %err, "Error fetching HockeyTech gameSummary");
                Ok(None)
            }
        }
    }

    /// Fetch raw play-by-play array (`feed=statviewfeed&view=gameCenterPlayByPlay`).
    pub async fn fetch_play_by_play(&self, game_id: i32) -> Result<Option<Value>> {
        let params = vec![
            ("feed", "statviewfeed".to_string()),
            ("view", "gameCenterPlayByPlay".to_string()),
            ("game_id", game_id.to_string()),
            ("key", self.api_key.clone()),
            ("site_id", "0".to_string()),
            ("client_code", self.client_code.clone()),
            ("lang", "en".to_string()),
            ("league_id", String::new()),
        ];

        match self.fetch_json(&params).await {
            Ok(data) => Ok(Some(data)),
            Err(err) => {
                tracing::warn!(game_id, error = %err, "Error fetching HockeyTech playByPlay");
                Ok(None)
            }
        }
    }

    /// Parse raw HockeyTech schedule rows into `ScheduleGame` structs.
    pub fn parse_games_data(
        games_data: &[Value],
        season_id: i32,
        teams: &TeamDirectory,
    ) -> Vec<ScheduleGame> {
        let (season_year, season_state) = AppConfig::season_meta_for_id(season_id);
        let mut parsed = Vec::with_capacity(games_data.len());

        for game in games_data {
            let row = match game.get("row").and_then(Value::as_object) {
                Some(r) => r,
                None => continue,
            };

            let date_str = val_to_string(row.get("date_with_day"));
            let (formatted_date, full_date, date_obj) = if !date_str.is_empty() {
                let is_spring = ["Jan", "Feb", "Mar", "Apr", "May", "Jun"]
                    .iter()
                    .any(|m| date_str.contains(m));
                let year = match season_year {
                    "2023/2024" => if is_spring { 2024 } else { 2023 },
                    "2024/2025" => if is_spring { 2025 } else { 2024 },
                    "2025/2026" => if is_spring { 2026 } else { 2025 },
                    "2026/2027" => if is_spring { 2027 } else { 2026 },
                    _ => Utc::now().year(),
                };
                if let Some(dt) = parse_schedule_date(&date_str, year) {
                    let fmt = format_schedule_date(dt);
                    let iso = dt.format("%Y-%m-%d").to_string();
                    let rfc = format!(
                        "{}, {:02} {} {} 00:00:00 GMT",
                        DAY_NAMES[dt.weekday().num_days_from_monday() as usize],
                        dt.day(),
                        MONTH_NAMES[dt.month() as usize],
                        dt.year()
                    );
                    (fmt, iso, Some(rfc))
                } else {
                    ("TBD".to_string(), String::new(), None)
                }
            } else {
                ("TBD".to_string(), String::new(), None)
            };

            let away_city = val_to_string(row.get("visiting_team_city"));
            let home_city = val_to_string(row.get("home_team_city"));

            let away_full = teams.full_name_from_city(&away_city);
            let home_full = teams.full_name_from_city(&home_city);

            let away_meta = teams.get_by_name(&away_full);
            let home_meta = teams.get_by_name(&home_full);

            let away_logo = away_meta.map(|t| t.logo.clone()).unwrap_or_default();
            let home_logo = home_meta.map(|t| t.logo.clone()).unwrap_or_default();

            let mut away_id = val_to_string(row.get("visiting_team_id"));
            if away_id.is_empty() {
                if let Some(t) = away_meta {
                    away_id = t.id.clone();
                }
            }
            let mut home_id = val_to_string(row.get("home_team_id"));
            if home_id.is_empty() {
                if let Some(t) = home_meta {
                    home_id = t.id.clone();
                }
            }

            parsed.push(ScheduleGame {
                date: formatted_date,
                full_date,
                date_obj,
                season_year: season_year.to_string(),
                season_state: season_state.to_string(),
                away_team: away_full,
                home_team: home_full,
                away_team_id: away_id,
                home_team_id: home_id,
                away_team_city: away_city,
                home_team_city: home_city,
                away_team_logo: away_logo,
                home_team_logo: home_logo,
                status: val_to_string(row.get("game_status")),
                away_score: val_to_string(row.get("visiting_goal_count")),
                home_score: val_to_string(row.get("home_goal_count")),
                game_id: val_to_string(row.get("game_id")),
                venue: val_to_string(row.get("venue_name")),
            });
        }

        parsed
    }
}

/// Strip outer JSONP parentheses `(...)` returned by HockeyTech feeds.
pub fn strip_jsonp(raw: &str) -> &str {
    let trimmed = raw.trim();
    if trimmed.starts_with('(') && trimmed.ends_with(')') && trimmed.len() >= 2 {
        &trimmed[1..trimmed.len() - 1]
    } else {
        trimmed
    }
}

/// Ensure asset URLs are absolute (`https://...`), matching `flask_app._abs_asset_url`.
pub fn abs_asset_url(url: &str) -> String {
    let u = url.trim();
    if u.is_empty() {
        return String::new();
    }
    if u.starts_with("//") {
        return format!("https:{u}");
    }
    let lower = u.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        return u.to_string();
    }
    if u.starts_with('/') {
        return format!("https://assets.leaguestat.com{u}");
    }
    format!("https://{u}")
}

/// Normalize asset URL and upgrade `/120x160/` LeagueStat headshots to `/240x240/`.
pub fn prefer_240_asset_url(url: &str) -> String {
    let abs = abs_asset_url(url);
    if abs.contains("assets.leaguestat.com") && abs.contains("/120x160/") {
        abs.replace("/120x160/", "/240x240/")
    } else {
        abs
    }
}

/// Normalize `playerImageURL` fields in place on a processed gameSummary JSON object.
pub fn normalize_summary_image_urls(summary: &mut Value) {
    let Some(obj) = summary.as_object_mut() else {
        return;
    };
    for side in ["homeTeam", "visitingTeam"] {
        let Some(team) = obj.get_mut(side).and_then(Value::as_object_mut) else {
            continue;
        };
        for group in ["skaters", "goalies"] {
            let Some(players) = team.get_mut(group).and_then(Value::as_array_mut) else {
                continue;
            };
            for p in players {
                if let Some(po) = p.as_object_mut() {
                    if let Some(url) = po.get("playerImageURL").and_then(Value::as_str) {
                        if !url.is_empty() {
                            po.insert(
                                "playerImageURL".to_string(),
                                Value::String(abs_asset_url(url)),
                            );
                        }
                    }
                }
            }
        }
    }
}

/// Expand nested `homeTeam` / `visitingTeam` player objects matching
/// `PWHLDataAPI.process_game_summary_data`.
pub fn process_game_summary_data(data: &Value) -> Value {
    let Some(obj) = data.as_object() else {
        return data.clone();
    };
    let mut processed = Map::new();

    for (side, default_name) in [("homeTeam", "Home Team"), ("visitingTeam", "Visiting Team")] {
        let Some(team) = obj.get(side).and_then(Value::as_object) else {
            continue;
        };
        let name = team
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or(default_name)
            .to_string();

        let goalies = team
            .get("goalies")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(expand_player_data).collect::<Vec<_>>())
            .unwrap_or_default();
        let skaters = team
            .get("skaters")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(expand_player_data).collect::<Vec<_>>())
            .unwrap_or_default();

        processed.insert(
            side.to_string(),
            json!({
                "name": name,
                "goalies": goalies,
                "skaters": skaters,
            }),
        );
    }

    Value::Object(processed)
}

fn expand_player_data(player: &Value) -> Option<Value> {
    let obj = player.as_object()?;
    let mut expanded = Map::new();

    if let Some(info) = obj.get("info").and_then(Value::as_object) {
        let first = val_to_string(info.get("firstName"));
        let last = val_to_string(info.get("lastName"));
        let full = format!("{first} {last}").trim().to_string();
        expanded.insert("name".to_string(), Value::String(full));
        let jersey_val = info
            .get("jerseyNumber")
            .filter(|v| !v.is_null())
            .cloned()
            .unwrap_or_else(|| Value::String(String::new()));
        expanded.insert("jersey".to_string(), jersey_val);
        expanded.insert(
            "position".to_string(),
            Value::String(val_to_string(info.get("position"))),
        );
        expanded.insert(
            "birthDate".to_string(),
            Value::String(val_to_string(info.get("birthDate"))),
        );
        expanded.insert(
            "playerImageURL".to_string(),
            Value::String(val_to_string(info.get("playerImageURL"))),
        );
    }

    if let Some(stats) = obj.get("stats").and_then(Value::as_object) {
        expanded.insert("stats".to_string(), Value::Object(stats.clone()));
    }

    if expanded.is_empty() {
        None
    } else {
        Some(Value::Object(expanded))
    }
}

/// Parse locale-independent `'Mon, Jan 01'` with year into `NaiveDate`.
pub fn parse_schedule_date(date_str: &str, year: i32) -> Option<NaiveDate> {
    let cleaned = date_str.replace(',', " ");
    let parts: Vec<&str> = cleaned.split_whitespace().collect();
    if parts.len() < 3 {
        return None;
    }
    let mon_str = parts[1].trim();
    let mon_prefix: String = mon_str.chars().take(3).collect();
    let month = MONTH_NAMES
        .iter()
        .position(|&m| !m.is_empty() && m.eq_ignore_ascii_case(&mon_prefix))? as u32;
    let day = parts[2].parse::<u32>().ok()?;
    NaiveDate::from_ymd_opt(year, month, day)
}

pub fn format_schedule_date(dt: NaiveDate) -> String {
    let dow = DAY_NAMES[dt.weekday().num_days_from_monday() as usize];
    let mon = MONTH_NAMES[dt.month() as usize];
    format!("{dow}, {mon} {:02}", dt.day())
}

fn val_to_string(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_process_game_summary_preserves_jersey_int_and_omits_id() {
        let raw = json!({
            "homeTeam": {
                "name": "Boston Fleet",
                "goalies": [
                    {
                        "info": {
                            "id": 99,
                            "firstName": "Aerin",
                            "lastName": "Frankel",
                            "jerseyNumber": 31,
                            "position": "G",
                            "birthDate": "1999-05-24",
                            "playerImageURL": "assets.leaguestat.com/pwhl/120x160/99.jpg"
                        },
                        "stats": { "saves": 25 }
                    }
                ],
                "skaters": []
            }
        });

        let processed = process_game_summary_data(&raw);
        let g = &processed["homeTeam"]["goalies"][0];
        assert_eq!(g["name"], "Aerin Frankel");
        assert_eq!(g["jersey"], json!(31));
        assert!(g.get("id").is_none());
    }
}
