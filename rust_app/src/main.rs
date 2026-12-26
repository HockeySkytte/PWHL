#![allow(dead_code)]

mod clients;
mod config;
mod domain;
mod middleware;
mod routes;
mod state;
mod store;
mod templates;

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use axum::middleware as axum_mw;
use axum::Router;
use tokio::net::TcpListener;
use tower_http::services::ServeDir;
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;

use crate::config::AppConfig;
use crate::state::AppState;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,tower_http=info")),
        )
        .init();

    let config = AppConfig::from_env();
    let port = config.port;
    let static_dir = config.static_dir.clone();
    let disable_prewarm = config.disable_prewarm;

    tracing::info!(
        port,
        repo_root = %config.repo_root.display(),
        templates_dir = %config.templates_dir.display(),
        static_dir = %static_dir.display(),
        supabase_configured = config.supabase_url.is_some() && config.supabase_key.is_some(),
        "Starting PWHL Rust web server"
    );

    let app_state = AppState::init(config).await?;

    // Optional schedule prewarm matching flask_app.py (seasons 11 & 8 only)
    if !disable_prewarm {
        let warm_state = Arc::clone(&app_state);
        tokio::spawn(async move {
            let (_, _) = tokio::join!(
                warm_state.schedule.get_season_games(11),
                warm_state.schedule.get_season_games(8),
            );
            tracing::info!("Prewarmed schedule cache for seasons 11 & 8");
        });
    }

    let app = Router::new()
        .merge(routes::router())
        .nest_service("/static", ServeDir::new(static_dir))
        .with_state(app_state)
        .layer(axum_mw::from_fn(middleware::response_headers_middleware))
        .layer(middleware::gzip_layer())
        .layer(middleware::cors_layer())
        .layer(TraceLayer::new_for_http());

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    tracing::info!(%addr, "Listening on http://{addr}");
    let listener = TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}
