use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::header::{CONTENT_TYPE, HOST, LOCATION};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use minijinja::context;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::state::AppState;

#[derive(Debug, Deserialize, Default)]
struct CoffeeQuery {
    success: Option<String>,
    canceled: Option<String>,
}

async fn index(State(state): State<Arc<AppState>>) -> Response {
    state.templates.render_html("schedule.html", context! {})
}

async fn schedule_redirect() -> Response {
    (
        StatusCode::FOUND,
        [(LOCATION, HeaderValue::from_static("/"))],
    )
        .into_response()
}

async fn report_page(State(state): State<Arc<AppState>>) -> Response {
    state.templates.render_html("report.html", context! {})
}

async fn data_page(State(state): State<Arc<AppState>>) -> Response {
    state.templates.render_html("data.html", context! {})
}

async fn skaters_page(State(state): State<Arc<AppState>>) -> Response {
    state.templates.render_html("skaters.html", context! {})
}

async fn goalies_page(State(state): State<Arc<AppState>>) -> Response {
    state.templates.render_html("goalies.html", context! {})
}

async fn teams_page(State(state): State<Arc<AppState>>) -> Response {
    state.templates.render_html("teams.html", context! {})
}

async fn game_page(State(state): State<Arc<AppState>>, Path(game_id): Path<i64>) -> Response {
    state
        .templates
        .render_html("game.html", context! { game_id => game_id })
}

async fn coffee_page(
    State(state): State<Arc<AppState>>,
    Query(q): Query<CoffeeQuery>,
) -> Response {
    let success = q.success.as_deref() == Some("1");
    let canceled = q.canceled.as_deref() == Some("1");
    let stripe_enabled = state.stripe.is_enabled();
    state.templates.render_html(
        "coffee.html",
        context! {
            success => success,
            canceled => canceled,
            stripe_enabled => stripe_enabled,
        },
    )
}

async fn line_tool_page(State(state): State<Arc<AppState>>) -> Response {
    let teams = state.teams.line_tool_teams();
    state
        .templates
        .render_html("line_tool.html", context! { teams => teams })
}

async fn health() -> (StatusCode, Json<Value>) {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

async fn api_teams(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(serde_json::to_value(state.teams.teams_by_id()).unwrap_or_else(|_| json!([])))
}

async fn serve_first_existing(candidates: Vec<(PathBuf, &'static str)>) -> Response {
    for (path, mime) in candidates {
        if path.is_file() {
            match tokio::fs::read(&path).await {
                Ok(data) => {
                    return (
                        StatusCode::OK,
                        [(CONTENT_TYPE, HeaderValue::from_static(mime))],
                        data,
                    )
                        .into_response();
                }
                Err(err) => {
                    tracing::warn!(path = %path.display(), error = %err, "Failed reading static fallback asset");
                }
            }
        }
    }
    StatusCode::NOT_FOUND.into_response()
}

async fn hockey_rink_image(State(state): State<Arc<AppState>>) -> Response {
    let static_dir = &state.config.static_dir;
    let root = &state.config.repo_root;
    serve_first_existing(vec![
        (static_dir.join("hockey-rink.png"), "image/png"),
        (root.join("hockey-rink.png"), "image/png"),
        (static_dir.join("PWHL_logo.png"), "image/png"),
    ])
    .await
}

async fn favicon_ico(State(state): State<Arc<AppState>>) -> Response {
    let static_dir = &state.config.static_dir;
    let root = &state.config.repo_root;
    serve_first_existing(vec![
        (root.join("favicon.ico"), "image/x-icon"),
        (static_dir.join("favicon.ico"), "image/x-icon"),
        (root.join("favicon.png"), "image/png"),
        (static_dir.join("favicon.png"), "image/png"),
        (static_dir.join("PWHL_logo.png"), "image/png"),
    ])
    .await
}

async fn favicon_png(State(state): State<Arc<AppState>>) -> Response {
    let static_dir = &state.config.static_dir;
    let root = &state.config.repo_root;
    serve_first_existing(vec![
        (root.join("favicon.png"), "image/png"),
        (static_dir.join("favicon.png"), "image/png"),
        (static_dir.join("PWHL_logo.png"), "image/png"),
    ])
    .await
}

async fn stripe_create_checkout_session(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, Json<Value>) {
    if !state.stripe.is_enabled() {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Json(json!({
                "error": "Stripe is not configured (missing STRIPE_SECRET_KEY)."
            })),
        );
    }

    let payload: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
    let amount_dollars: i64 = match payload.get("amount") {
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0),
        Some(Value::String(s)) => s.trim().parse::<i64>().unwrap_or(0),
        _ => 0,
    };

    if !matches!(amount_dollars, 3 | 5 | 10 | 20 | 50) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "Invalid amount. Choose 3, 5, 10, 20, or 50."
            })),
        );
    }

    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("http");

    let default_host = format!("localhost:{}", state.config.port);
    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get(HOST))
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default_host);

    let success_url = format!("{proto}://{host}/coffee?success=1");
    let cancel_url = format!("{proto}://{host}/coffee?canceled=1");

    match state
        .stripe
        .create_checkout_session(amount_dollars, &success_url, &cancel_url)
        .await
    {
        Ok(url) => (StatusCode::OK, Json(json!({ "url": url }))),
        Err(err) => {
            tracing::error!(error = %err, "Stripe checkout session creation failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "Unable to create Stripe checkout session." })),
            )
        }
    }
}

/// HTML page routes, static fallbacks, `/health`, `/Teams.csv`, `/api/teams`, and Stripe endpoints.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/", get(index))
        .route("/schedule", get(schedule_redirect))
        .route("/report", get(report_page))
        .route("/data", get(data_page))
        .route("/skaters", get(skaters_page))
        .route("/goalies", get(goalies_page))
        .route("/teams", get(teams_page))
        .route("/game/{game_id}", get(game_page))
        .route("/coffee", get(coffee_page))
        .route("/line-tool", get(line_tool_page))
        .route("/health", get(health))
        .route("/Teams.csv", get(api_teams))
        .route("/api/teams", get(api_teams))
        .route("/hockey-rink.png", get(hockey_rink_image))
        .route("/favicon.ico", get(favicon_ico))
        .route("/favicon.png", get(favicon_png))
        .route(
            "/api/stripe/create-checkout-session",
            post(stripe_create_checkout_session),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_health_and_schedule_redirect() {
        let (status, Json(body)) = health().await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "ok");

        let resp = schedule_redirect().await;
        assert_eq!(resp.status(), StatusCode::FOUND);
        assert_eq!(resp.headers().get(LOCATION).unwrap(), "/");
    }
}
