use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::join_all;
use serde::Serialize;
use tokio::sync::RwLock;

use crate::clients::hockeytech::{HockeyTechClient, ScheduleGame};
use crate::config::AppConfig;
use crate::store::teams::TeamDirectory;

const SCHEDULE_TTL_ACTIVE: Duration = Duration::from_secs(60);
const SCHEDULE_TTL_HISTORICAL: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, Default, Serialize)]
pub struct TeamPointsRecord {
    #[serde(rename = "GP")]
    pub gp: i32,
    #[serde(rename = "W")]
    pub w: i32,
    #[serde(rename = "OTW")]
    pub otw: i32,
    #[serde(rename = "OTL")]
    pub otl: i32,
    #[serde(rename = "L")]
    pub l: i32,
    #[serde(rename = "Points")]
    pub points: i32,
    #[serde(rename = "Pct")]
    pub pct: Option<f64>,
}

/// TTL-cached schedule game store (60s active season 11, 600s historical seasons).
pub struct ScheduleStore {
    hockeytech: HockeyTechClient,
    config: Arc<AppConfig>,
    teams: Arc<TeamDirectory>,
    cache: RwLock<HashMap<i32, (Instant, Arc<Vec<ScheduleGame>>)>>,
}

impl ScheduleStore {
    pub fn new(
        hockeytech: HockeyTechClient,
        config: Arc<AppConfig>,
        teams: Arc<TeamDirectory>,
    ) -> Self {
        Self {
            hockeytech,
            config,
            teams,
            cache: RwLock::new(HashMap::new()),
        }
    }

    pub async fn get_season_games(&self, season_id: i32) -> Arc<Vec<ScheduleGame>> {
        let ttl = if self.config.is_active_season(season_id) {
            SCHEDULE_TTL_ACTIVE
        } else {
            SCHEDULE_TTL_HISTORICAL
        };

        let stale_fallback = {
            let guard = self.cache.read().await;
            if let Some((ts, games)) = guard.get(&season_id) {
                if ts.elapsed() < ttl {
                    return Arc::clone(games);
                }
                Some(Arc::clone(games))
            } else {
                None
            }
        };

        match self.hockeytech.fetch_schedule_data(season_id).await {
            Ok(raw) => {
                let parsed = Arc::new(HockeyTechClient::parse_games_data(
                    &raw,
                    season_id,
                    &self.teams,
                ));
                let mut guard = self.cache.write().await;
                guard.insert(season_id, (Instant::now(), Arc::clone(&parsed)));
                parsed
            }
            Err(err) => {
                tracing::warn!(season_id, error = %err, "Schedule fetch failed");
                if let Some(stale) = stale_fallback {
                    return stale;
                }
                let empty = Arc::new(Vec::new());
                let mut guard = self.cache.write().await;
                guard.insert(season_id, (Instant::now(), Arc::clone(&empty)));
                empty
            }
        }
    }

    /// Fetch multiple seasons concurrently and flatten into one `Vec<ScheduleGame>`.
    pub async fn get_seasons_games(&self, season_ids: &[i32]) -> Vec<ScheduleGame> {
        let futs = season_ids.iter().map(|&sid| self.get_season_games(sid));
        let results = join_all(futs).await;
        let mut out = Vec::new();
        for games in results {
            out.extend(games.iter().cloned());
        }
        out
    }

    /// Find a single game by `game_id` across all seasons (searching newest first).
    pub async fn find_game(&self, game_id: i32) -> Option<ScheduleGame> {
        let gid_str = game_id.to_string();
        let mut seasons = self.config.all_seasons.clone();
        seasons.reverse();
        for sid in seasons {
            let games = self.get_season_games(sid).await;
            if let Some(found) = games.iter().find(|g| g.game_id == gid_str) {
                return Some(found.clone());
            }
        }
        None
    }

    /// Compute 3-2-1-0 standings points from parsed schedule results matching
    /// `flask_app._compute_team_points_table`.
    pub async fn compute_team_points_table(
        &self,
        season_year: &str,
        season_state: &str,
    ) -> HashMap<String, TeamPointsRecord> {
        let season_ids = self.config.season_ids_for_filters(season_year, season_state);
        let games = self.get_seasons_games(&season_ids).await;
        let mut results: HashMap<String, TeamPointsRecord> = HashMap::new();

        for g in games {
            let status = g.status.trim();
            if !status.starts_with("Final") {
                continue;
            }
            let home = g.home_team.trim();
            let away = g.away_team.trim();
            if home.is_empty() || away.is_empty() {
                continue;
            }
            let Ok(hs) = g.home_score.trim().parse::<i32>() else {
                continue;
            };
            let Ok(as_) = g.away_score.trim().parse::<i32>() else {
                continue;
            };
            if hs == as_ {
                continue;
            }

            let is_otso = status.contains("OT") || status.contains("SO");
            let (winner, loser) = if hs > as_ { (home, away) } else { (away, home) };

            for team in [home, away] {
                results.entry(team.to_string()).or_default().gp += 1;
            }
            if is_otso {
                let w_rec = results.entry(winner.to_string()).or_default();
                w_rec.otw += 1;
                w_rec.points += 2;
                let l_rec = results.entry(loser.to_string()).or_default();
                l_rec.otl += 1;
                l_rec.points += 1;
            } else {
                let w_rec = results.entry(winner.to_string()).or_default();
                w_rec.w += 1;
                w_rec.points += 3;
                let l_rec = results.entry(loser.to_string()).or_default();
                l_rec.l += 1;
            }
        }

        for rec in results.values_mut() {
            rec.pct = if rec.gp > 0 {
                Some(rec.points as f64 / (rec.gp as f64 * 3.0))
            } else {
                None
            };
        }

        results
    }
}
