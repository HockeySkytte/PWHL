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

    if let Some(db) = app_state.duckdb.as_deref() {
        tracing::info!(
            data_backend = "duckdb",
            source = db.source_description(),
            memory_limit = %app_state.config.duckdb_memory_limit,
            threads = app_state.config.duckdb_threads,
            "Active data backend: DuckDB/Parquet"
        );
    } else {
        tracing::info!(
            data_backend = "supabase",
            supabase_configured = app_state.supabase.is_configured(),
            "Active data backend: Supabase PostgREST"
        );
    }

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

    // Periodic ETag-checked Parquet refresh when backed by remote Cloudflare R2
    if app_state.duckdb.as_deref().is_some_and(|db| db.is_remote())
        && app_state.config.parquet_refresh_secs > 0
    {
        let refresh_state = Arc::clone(&app_state);
        let interval_secs = app_state.config.parquet_refresh_secs;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(interval_secs));
            ticker.tick().await; // skip immediate tick (just synced on boot)
            loop {
                ticker.tick().await;
                if let Some(db) = refresh_state.duckdb.as_deref() {
                    match db.sync_remote(&refresh_state.http).await {
                        Ok(true) => {
                            refresh_state.invalidate_data_caches();
                            if let Err(err) = refresh_state.analytics.load(true).await {
                                tracing::warn!(error = %err, "Failed reloading analytics after R2 Parquet update");
                            } else {
                                tracing::info!("Reloaded analytics snapshot after R2 Parquet update");
                            }
                        }
                        Ok(false) => {}
                        Err(err) => {
                            tracing::warn!(error = %err, "Periodic R2 Parquet refresh check failed");
                        }
                    }
                }
            }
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
