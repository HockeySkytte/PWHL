use std::collections::HashMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::clients::duckdb_store::DuckDbStore;
use crate::clients::supabase::SupabaseClient;
use crate::store::intern::norm_name;

/// Canonical team identity matching `pwhl_teams` and `Teams.csv`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamMeta {
    pub id: String,
    pub name: String,
    pub nickname: String,
    pub team_code: String,
    pub logo: String,
    pub color: String,
}

/// Team shape expected by `templates/line_tool.html` (`teams|tojson|safe`) and `/api/line-tool/meta`.
#[derive(Debug, Clone, Serialize)]
pub struct LineToolTeam {
    pub id: String,
    pub code: String,
    pub name: String,
    pub nickname: String,
    pub logo: String,
    pub color: String,
}

impl From<&TeamMeta> for LineToolTeam {
    fn from(t: &TeamMeta) -> Self {
        Self {
            id: t.id.clone(),
            code: t.team_code.to_uppercase(),
            name: t.name.clone(),
            nickname: t.nickname.clone(),
            logo: t.logo.clone(),
            color: if t.color.is_empty() {
                "#8E7CD6".to_string()
            } else {
                t.color.clone()
            },
        }
    }
}

/// Immutable lookup directory for PWHL teams.
#[derive(Debug, Clone, Default)]
pub struct TeamDirectory {
    pub teams: Vec<TeamMeta>,
    pub by_name: HashMap<String, usize>,
    pub by_code: HashMap<String, usize>,
    pub by_id: HashMap<String, usize>,
    pub by_norm: HashMap<String, usize>,
    pub city_to_full_name: HashMap<String, String>,
}

#[derive(Debug, Deserialize)]
struct SupabaseTeamRow {
    id: Option<serde_json::Value>,
    name: Option<String>,
    nickname: Option<String>,
    team_code: Option<String>,
    logo: Option<String>,
    color: Option<String>,
}

impl TeamDirectory {
    /// Load teams from DuckDB/Parquet `pwhl_teams` when active, otherwise Supabase
    /// `pwhl_teams`, falling back to `Teams.csv` if unavailable or empty.
    pub async fn load(
        duckdb: Option<&DuckDbStore>,
        supabase: &SupabaseClient,
        teams_csv_path: &Path,
    ) -> Self {
        let mut list = Vec::new();

        if let Some(db) = duckdb {
            match db
                .query_typed::<SupabaseTeamRow>(
                    "SELECT id, name, nickname, team_code, logo, color FROM pwhl_teams ORDER BY id ASC",
                    vec![],
                )
                .await
            {
                Ok(rows) if !rows.is_empty() => {
                    for r in rows {
                        let name = r.name.unwrap_or_default().trim().to_string();
                        if name.is_empty() {
                            continue;
                        }
                        let id = match r.id {
                            Some(serde_json::Value::Number(n)) => n.to_string(),
                            Some(serde_json::Value::String(s)) => s.trim().to_string(),
                            _ => String::new(),
                        };
                        list.push(TeamMeta {
                            id,
                            name,
                            nickname: r.nickname.unwrap_or_default().trim().to_string(),
                            team_code: r
                                .team_code
                                .unwrap_or_default()
                                .trim()
                                .to_uppercase(),
                            logo: r.logo.unwrap_or_default().trim().to_string(),
                            color: r.color.unwrap_or_default().trim().to_string(),
                        });
                    }
                    tracing::info!(count = list.len(), "Loaded teams from DuckDB/Parquet pwhl_teams");
                }
                Ok(_) => {
                    tracing::warn!("DuckDB pwhl_teams returned 0 rows; falling back to Teams.csv");
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to load pwhl_teams from DuckDB; falling back to Teams.csv");
                }
            }
        } else if supabase.is_configured() {
            match supabase
                .fetch_all::<SupabaseTeamRow, _, _>("pwhl_teams", &[("select", "*")])
                .await
            {
                Ok(rows) if !rows.is_empty() => {
                    for r in rows {
                        let name = r.name.unwrap_or_default().trim().to_string();
                        if name.is_empty() {
                            continue;
                        }
                        let id = match r.id {
                            Some(serde_json::Value::Number(n)) => n.to_string(),
                            Some(serde_json::Value::String(s)) => s.trim().to_string(),
                            _ => String::new(),
                        };
                        list.push(TeamMeta {
                            id,
                            name,
                            nickname: r.nickname.unwrap_or_default().trim().to_string(),
                            team_code: r
                                .team_code
                                .unwrap_or_default()
                                .trim()
                                .to_uppercase(),
                            logo: r.logo.unwrap_or_default().trim().to_string(),
                            color: r.color.unwrap_or_default().trim().to_string(),
                        });
                    }
                    tracing::info!(count = list.len(), "Loaded teams from Supabase pwhl_teams");
                }
                Ok(_) => {
                    tracing::warn!("Supabase pwhl_teams returned 0 rows; falling back to Teams.csv");
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to load pwhl_teams from Supabase; falling back to Teams.csv");
                }
            }
        }

        if list.is_empty() {
            list = load_teams_from_csv(teams_csv_path);
            tracing::info!(count = list.len(), path = %teams_csv_path.display(), "Loaded teams from Teams.csv");
        }

        Self::from_vec(list)
    }

    pub fn from_vec(mut teams: Vec<TeamMeta>) -> Self {
        teams.sort_by(|a, b| a.name.cmp(&b.name));
        let mut by_name = HashMap::new();
        let mut by_code = HashMap::new();
        let mut by_id = HashMap::new();
        let mut by_norm = HashMap::new();
        let mut city_to_full_name = HashMap::new();

        for (idx, t) in teams.iter().enumerate() {
            by_name.insert(t.name.clone(), idx);
            if !t.team_code.is_empty() {
                by_code.insert(t.team_code.to_uppercase(), idx);
            }
            if !t.id.is_empty() {
                by_id.insert(t.id.clone(), idx);
            }
            let nn = norm_name(&t.name);
            by_norm.insert(nn.clone(), idx);
            if !t.nickname.is_empty() {
                by_norm.insert(norm_name(&t.nickname), idx);
            }

            // Build city -> full team name mapping matching flask_app.py::load_team_data
            let city_name = if t.name.starts_with("New York") {
                by_norm.insert("pwhl new york".to_string(), idx);
                by_norm.insert("new york".to_string(), idx);
                "New York".to_string()
            } else if t.name.starts_with("San Jose") {
                by_norm.insert("san jose".to_string(), idx);
                "San Jose".to_string()
            } else if t.name.starts_with("Montréal") || t.name.starts_with("Montreal") {
                city_to_full_name.insert("Montreal".to_string(), t.name.clone());
                city_to_full_name.insert("Montréal".to_string(), t.name.clone());
                by_norm.insert("montreal".to_string(), idx);
                by_norm.insert("pwhl montreal".to_string(), idx);
                "Montréal".to_string()
            } else {
                let parts: Vec<&str> = t.name.split_whitespace().collect();
                let c = if parts.first().copied() == Some("PWHL") && parts.len() > 1 {
                    parts[1].to_string()
                } else {
                    parts.first().copied().unwrap_or("").to_string()
                };
                if !c.is_empty() {
                    let cn = norm_name(&c);
                    by_norm.insert(cn.clone(), idx);
                    by_norm.insert(format!("pwhl {cn}"), idx);
                }
                c
            };

            if !city_name.is_empty() {
                city_to_full_name.insert(city_name, t.name.clone());
            }
            city_to_full_name.insert(t.name.clone(), t.name.clone());
        }

        Self {
            teams,
            by_name,
            by_code,
            by_id,
            by_norm,
            city_to_full_name,
        }
    }

    pub fn line_tool_teams(&self) -> Vec<LineToolTeam> {
        self.teams.iter().map(LineToolTeam::from).collect()
    }

    /// Return teams ordered by numeric `id` ascending (matching `pwhl_teams` / Flask `/api/teams` & `/Teams.csv`).
    pub fn teams_by_id(&self) -> Vec<TeamMeta> {
        let mut out = self.teams.clone();
        out.sort_by(|a, b| {
            let aid = a.id.trim().parse::<i64>().unwrap_or(i64::MAX);
            let bid = b.id.trim().parse::<i64>().unwrap_or(i64::MAX);
            aid.cmp(&bid).then_with(|| a.name.cmp(&b.name))
        });
        out
    }

    pub fn get_by_name(&self, name: &str) -> Option<&TeamMeta> {
        if let Some(&idx) = self.by_name.get(name) {
            return self.teams.get(idx);
        }
        if let Some(full) = self.city_to_full_name.get(name) {
            if let Some(&idx) = self.by_name.get(full) {
                return self.teams.get(idx);
            }
        }
        let nn = norm_name(name);
        self.by_norm.get(&nn).and_then(|&idx| self.teams.get(idx))
    }

    pub fn get_by_code(&self, code: &str) -> Option<&TeamMeta> {
        let up = code.trim().to_uppercase();
        self.by_code.get(&up).and_then(|&idx| self.teams.get(idx))
    }

    pub fn get_by_id(&self, id: &str) -> Option<&TeamMeta> {
        self.by_id
            .get(id.trim())
            .and_then(|&idx| self.teams.get(idx))
    }

    /// Resolve any team code, ID, full name, city, or historical alias to a `TeamMeta`.
    pub fn resolve(&self, raw: &str) -> Option<&TeamMeta> {
        let s = raw.trim();
        if s.is_empty() {
            return None;
        }
        if let Some(t) = self.get_by_code(s) {
            return Some(t);
        }
        if let Some(t) = self.get_by_id(s) {
            return Some(t);
        }
        if let Some(t) = self.get_by_name(s) {
            return Some(t);
        }
        // Prefix / substring fallback matching game_page_api._resolve_team
        let nn = norm_name(s);
        if nn.is_empty() {
            return None;
        }
        for t in &self.teams {
            let tn = norm_name(&t.name);
            if tn.starts_with(&nn) || nn.starts_with(&tn) || tn.contains(&nn) {
                return Some(t);
            }
        }
        None
    }

    pub fn logo_url(&self, team_name: &str) -> String {
        self.get_by_name(team_name)
            .map(|t| t.logo.clone())
            .unwrap_or_default()
    }

    pub fn full_name_from_city(&self, city: &str) -> String {
        self.city_to_full_name
            .get(city)
            .cloned()
            .unwrap_or_else(|| city.to_string())
    }

    pub fn resolve_team_code(&self, raw: &str) -> String {
        self.resolve(raw)
            .map(|t| t.team_code.clone())
            .unwrap_or_else(|| raw.trim().to_uppercase())
    }
}

fn load_teams_from_csv(path: &Path) -> Vec<TeamMeta> {
    let mut rows = Vec::new();
    let Ok(mut rdr) = csv::Reader::from_path(path) else {
        return rows;
    };
    let headers = match rdr.headers() {
        Ok(h) => h.clone(),
        Err(_) => return rows,
    };
    let idx = |names: &[&str]| -> Option<usize> {
        headers.iter().position(|h| {
            let clean = h.trim().trim_start_matches('\u{feff}');
            names.iter().any(|n| clean.eq_ignore_ascii_case(n))
        })
    };
    let i_id = idx(&["id"]);
    let i_name = idx(&["name"]);
    let i_nick = idx(&["nickname"]);
    let i_code = idx(&["team_code", "code"]);
    let i_logo = idx(&["logo"]);
    let i_color = idx(&["color"]);

    for rec in rdr.records().flatten() {
        let get = |i: Option<usize>| -> String {
            i.and_then(|pos| rec.get(pos))
                .unwrap_or("")
                .trim()
                .to_string()
        };
        let name = get(i_name);
        if name.is_empty() {
            continue;
        }
        rows.push(TeamMeta {
            id: get(i_id),
            name,
            nickname: get(i_nick),
            team_code: get(i_code).to_uppercase(),
            logo: get(i_logo),
            color: get(i_color),
        });
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_teams_by_id_vs_line_tool_order() {
        let dir = TeamDirectory::from_vec(vec![
            TeamMeta {
                id: "10".into(),
                name: "Detroit Clutch".into(),
                nickname: "Clutch".into(),
                team_code: "DET".into(),
                logo: String::new(),
                color: String::new(),
            },
            TeamMeta {
                id: "2".into(),
                name: "Minnesota Frost".into(),
                nickname: "Frost".into(),
                team_code: "MIN".into(),
                logo: String::new(),
                color: String::new(),
            },
            TeamMeta {
                id: "1".into(),
                name: "Boston Fleet".into(),
                nickname: "Fleet".into(),
                team_code: "BOS".into(),
                logo: String::new(),
                color: String::new(),
            },
        ]);

        let by_id: Vec<String> = dir.teams_by_id().into_iter().map(|t| t.id).collect();
        assert_eq!(by_id, vec!["1", "2", "10"]);

        let lt_names: Vec<String> = dir.line_tool_teams().into_iter().map(|t| t.name).collect();
        assert_eq!(
            lt_names,
            vec!["Boston Fleet", "Detroit Clutch", "Minnesota Frost"]
        );
    }
}
