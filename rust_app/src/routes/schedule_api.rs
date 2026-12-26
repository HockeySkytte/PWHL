use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::header::{CONTENT_DISPOSITION, CONTENT_TYPE};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::clients::hockeytech::{
    normalize_summary_image_urls, process_game_summary_data, ScheduleGame,
};
use crate::domain::export_csv::{generate_lineups_csv, generate_pbp_csv};
use crate::state::AppState;

#[derive(Debug, Deserialize, Default)]
struct ScheduleQuery {
    season_year: Option<String>,
    season_state: Option<String>,
    team: Option<String>,
    status: Option<String>,
    date_from: Option<String>,
    date_to: Option<String>,
}

async fn get_seasons(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(serde_json::to_value(state.config.seasons_response()).unwrap_or_else(|_| json!({})))
}

async fn get_schedule(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ScheduleQuery>,
) -> Json<Value> {
    let season_year = q.season_year.unwrap_or_else(|| "All".to_string());
    let season_state = q.season_state.unwrap_or_else(|| "All".to_string());
    let team = q.team.unwrap_or_else(|| "All".to_string());
    let status = q.status.unwrap_or_else(|| "All".to_string());
    let date_from = q.date_from.unwrap_or_default();
    let date_to = q.date_to.unwrap_or_default();

    let seasons_to_fetch = state
        .config
        .season_ids_for_filters(&season_year, &season_state);

    let all_games = state.schedule.get_seasons_games(&seasons_to_fetch).await;

    let mut filtered_games: Vec<ScheduleGame> = Vec::with_capacity(all_games.len());
    let mut all_teams: BTreeSet<String> = BTreeSet::new();
    let mut all_statuses: BTreeSet<String> = BTreeSet::new();

    for game in all_games {
        if !game.home_team.is_empty() {
            all_teams.insert(game.home_team.clone());
        }
        if !game.away_team.is_empty() {
            all_teams.insert(game.away_team.clone());
        }
        if !game.status.is_empty() {
            all_statuses.insert(game.status.clone());
        }

        if season_year != "All" && game.season_year != season_year {
            continue;
        }
        if season_state != "All" && game.season_state != season_state {
            continue;
        }
        if team != "All" && game.home_team != team && game.away_team != team {
            continue;
        }
        if status != "All" && game.status != status {
            continue;
        }
        if !date_from.is_empty() && !game.full_date.is_empty() && game.full_date < date_from {
            continue;
        }
        if !date_to.is_empty() && !game.full_date.is_empty() && game.full_date > date_to {
            continue;
        }

        filtered_games.push(game);
    }

    // Sort ascending by date (empty full_date sorts first, matching Flask's `datetime.min`).
    filtered_games.sort_by(|a, b| a.full_date.cmp(&b.full_date));

    let total_games = filtered_games.len();
    let completed_games = filtered_games
        .iter()
        .filter(|g| g.status.contains("Final"))
        .count();
    let pending_games = total_games - completed_games;

    Json(json!({
        "games": filtered_games,
        "filters": {
            "teams": all_teams.into_iter().collect::<Vec<_>>(),
            "statuses": all_statuses.into_iter().collect::<Vec<_>>(),
        },
        "stats": {
            "total_games": total_games,
            "completed_games": completed_games,
            "pending_games": pending_games,
        }
    }))
}

async fn get_game_info(
    State(state): State<Arc<AppState>>,
    Path(game_id): Path<i32>,
) -> (StatusCode, Json<Value>) {
    let Some(game_info) = state.schedule.find_game(game_id).await else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Game not found" })),
        );
    };

    (
        StatusCode::OK,
        Json(json!({
            "game_id": game_info.game_id,
            "date": game_info.date,
            "home_team": game_info.home_team,
            "away_team": game_info.away_team,
            "home_score": game_info.home_score,
            "away_score": game_info.away_score,
            "status": game_info.status,
            "season_year": game_info.season_year,
            "season_state": game_info.season_state,
            "home_team_logo": game_info.home_team_logo,
            "away_team_logo": game_info.away_team_logo,
            "home_team_id": game_info.home_team_id,
            "away_team_id": game_info.away_team_id,
        })),
    )
}

async fn get_game_summary(
    State(state): State<Arc<AppState>>,
    Path(game_id): Path<i32>,
) -> (StatusCode, Json<Value>) {
    let Some(summary) = state.get_game_summary_cached(game_id).await else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Game summary not found" })),
        );
    };

    let mut summary_owned = (*summary).clone();
    normalize_summary_image_urls(&mut summary_owned);
    (StatusCode::OK, Json(summary_owned))
}

async fn get_game_summary_test(Path(_game_id): Path<i32>) -> Json<Value> {
    let sample_data = json!({
        "homeTeam": {
            "name": "Toronto Sceptres",
            "goalies": [
                {
                    "info": {
                        "firstName": "Kristen",
                        "lastName": "Campbell",
                        "jerseyNumber": "33",
                        "position": "G",
                        "birthDate": "1992-01-15",
                        "playerImageURL": "https://assets.leaguestat.com/pwhl/120x160/33.jpg"
                    },
                    "stats": {
                        "gamesPlayed": 15,
                        "wins": 8,
                        "losses": 5,
                        "saves": 387,
                        "savePct": 0.915
                    }
                }
            ],
            "skaters": [
                {
                    "info": {
                        "firstName": "Sarah",
                        "lastName": "Nurse",
                        "jerseyNumber": "20",
                        "position": "LW",
                        "birthDate": "1995-01-04",
                        "playerImageURL": "https://assets.leaguestat.com/pwhl/120x160/75.jpg"
                    },
                    "stats": {
                        "goals": 12,
                        "assists": 18,
                        "points": 30,
                        "penaltyMinutes": 8,
                        "plusMinus": 5
                    }
                },
                {
                    "info": {
                        "firstName": "Emma",
                        "lastName": "Maltais",
                        "jerseyNumber": "27",
                        "position": "C",
                        "birthDate": "1999-11-04",
                        "playerImageURL": "https://assets.leaguestat.com/pwhl/120x160/73.jpg"
                    },
                    "stats": {
                        "goals": 8,
                        "assists": 15,
                        "points": 23,
                        "penaltyMinutes": 12,
                        "plusMinus": 3
                    }
                }
            ]
        },
        "visitingTeam": {
            "name": "Montreal Victoire",
            "goalies": [
                {
                    "info": {
                        "firstName": "Ann-Renée",
                        "lastName": "Desbiens",
                        "jerseyNumber": "30",
                        "position": "G",
                        "birthDate": "1994-08-29",
                        "playerImageURL": "https://assets.leaguestat.com/pwhl/120x160/30.jpg"
                    },
                    "stats": {
                        "gamesPlayed": 18,
                        "wins": 10,
                        "losses": 6,
                        "saves": 423,
                        "savePct": 0.908
                    }
                }
            ],
            "skaters": [
                {
                    "info": {
                        "firstName": "Marie-Philip",
                        "lastName": "Poulin",
                        "jerseyNumber": "29",
                        "position": "C",
                        "birthDate": "1991-03-28",
                        "playerImageURL": "https://assets.leaguestat.com/pwhl/120x160/29.jpg"
                    },
                    "stats": {
                        "goals": 15,
                        "assists": 22,
                        "points": 37,
                        "penaltyMinutes": 6,
                        "plusMinus": 8
                    }
                }
            ]
        }
    });

    Json(process_game_summary_data(&sample_data))
}

async fn get_play_by_play(
    State(state): State<Arc<AppState>>,
    Path(game_id): Path<i32>,
) -> (StatusCode, Json<Value>) {
    match state.hockeytech.fetch_play_by_play(game_id).await {
        Ok(Some(pbp)) => (StatusCode::OK, Json(pbp)),
        _ => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Play-by-play data not found" })),
        ),
    }
}

fn parse_csv_game_id(file_param: &str) -> Option<i32> {
    file_param.strip_suffix(".csv")?.parse::<i32>().ok()
}

fn csv_download_response(csv_text: String, filename: &str) -> Response {
    let disp = HeaderValue::from_str(&format!("attachment; filename=\"{filename}\""))
        .unwrap_or_else(|_| HeaderValue::from_static("attachment"));
    (
        StatusCode::OK,
        [
            (
                CONTENT_TYPE,
                HeaderValue::from_static("text/csv; charset=utf-8"),
            ),
            (CONTENT_DISPOSITION, disp),
        ],
        csv_text,
    )
        .into_response()
}

async fn export_lineups_csv(
    State(state): State<Arc<AppState>>,
    Path(file_param): Path<String>,
) -> Response {
    let Some(game_id) = parse_csv_game_id(&file_param) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Game not found" })),
        )
            .into_response();
    };

    let Some(game_info) = state.schedule.find_game(game_id).await else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Game not found" })),
        )
            .into_response();
    };

    let Some(summary) = state.get_game_summary_cached(game_id).await else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Summary unavailable" })),
        )
            .into_response();
    };

    if !summary.is_object() {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Summary unavailable" })),
        )
            .into_response();
    }

    let mut team_color_by_name: HashMap<String, String> = HashMap::new();
    let mut team_color_by_id: HashMap<String, String> = HashMap::new();
    for t in &state.teams.teams {
        team_color_by_name.insert(t.name.clone(), t.color.clone());
        if !t.id.is_empty() {
            team_color_by_id.insert(t.id.clone(), t.color.clone());
        }
    }

    let csv_text =
        generate_lineups_csv(&game_info, &summary, &team_color_by_name, &team_color_by_id);
    csv_download_response(csv_text, &format!("{game_id}_teams.csv"))
}

async fn export_pbp_csv(
    State(state): State<Arc<AppState>>,
    Path(file_param): Path<String>,
) -> Response {
    let Some(game_id) = parse_csv_game_id(&file_param) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Game not found" })),
        )
            .into_response();
    };

    let Some(game_info) = state.schedule.find_game(game_id).await else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Game not found" })),
        )
            .into_response();
    };

    let pbp_opt = state
        .hockeytech
        .fetch_play_by_play(game_id)
        .await
        .ok()
        .flatten();
    let Some(pbp_val) = pbp_opt else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Play-by-play unavailable" })),
        )
            .into_response();
    };
    let Some(pbp_arr) = pbp_val.as_array() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Play-by-play unavailable" })),
        )
            .into_response();
    };

    let summary = state.get_game_summary_cached(game_id).await;
    let summary_ref = summary.as_deref().filter(|v| v.is_object());

    let mut code_to_name: HashMap<String, String> = HashMap::new();
    let mut name_to_code: HashMap<String, String> = HashMap::new();
    for t in &state.teams.teams {
        if !t.team_code.is_empty() {
            code_to_name.insert(t.team_code.clone(), t.name.clone());
            name_to_code.insert(t.name.clone(), t.team_code.clone());
        }
    }

    let csv_text = generate_pbp_csv(
        &game_info,
        pbp_arr,
        summary_ref,
        &code_to_name,
        &name_to_code,
    );
    csv_download_response(csv_text, &format!("{game_id}_shots.csv"))
}

/// `/api/seasons`, `/api/schedule`, `/api/game/{info,summary,playbyplay}/*`, `/api/export/*`.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/api/seasons", get(get_seasons))
        .route("/api/schedule", get(get_schedule))
        .route("/api/game/info/{game_id}", get(get_game_info))
        .route("/api/game/summary/{game_id}", get(get_game_summary))
        .route(
            "/api/game/summary/test/{game_id}",
            get(get_game_summary_test),
        )
        .route("/api/game/playbyplay/{game_id}", get(get_play_by_play))
        .route("/api/export/lineups/{file}", get(export_lineups_csv))
        .route("/api/export/pbp/{file}", get(export_pbp_csv))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_csv_game_id() {
        assert_eq!(parse_csv_game_id("210.csv"), Some(210));
        assert_eq!(parse_csv_game_id("6.csv"), Some(6));
        assert_eq!(parse_csv_game_id("210"), None);
        assert_eq!(parse_csv_game_id("abc.csv"), None);
    }

    #[tokio::test]
    async fn test_game_summary_test_endpoint() {
        let Json(val) = get_game_summary_test(Path(1)).await;
        assert_eq!(val["homeTeam"]["name"], "Toronto Sceptres");
        assert_eq!(val["visitingTeam"]["name"], "Montreal Victoire");
        assert_eq!(val["homeTeam"]["skaters"][0]["name"], "Sarah Nurse");
        assert_eq!(val["homeTeam"]["goalies"][0]["name"], "Kristen Campbell");
        assert_eq!(val["visitingTeam"]["skaters"][0]["name"], "Marie-Philip Poulin");
    }
}
