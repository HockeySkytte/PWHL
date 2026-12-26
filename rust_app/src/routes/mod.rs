pub mod data_hub_api;
pub mod game_page_api;
pub mod line_tool_api;
pub mod pages;
pub mod players_api;
pub mod report_api;
pub mod schedule_api;
pub mod teams_api;

use std::sync::Arc;

use axum::Router;

use crate::state::AppState;

/// Compose all 8 sub-routers into the top-level Axum router.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .merge(pages::router())
        .merge(schedule_api::router())
        .merge(report_api::router())
        .merge(teams_api::router())
        .merge(players_api::router())
        .merge(line_tool_api::router())
        .merge(data_hub_api::router())
        .merge(game_page_api::router())
}
