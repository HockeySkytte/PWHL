use axum::extract::Request;
use axum::http::header::{CACHE_CONTROL, CONTENT_SECURITY_POLICY, HeaderValue};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use tower_http::compression::predicate::{DefaultPredicate, NotForContentType, Predicate, SizeAbove};
use tower_http::compression::CompressionLayer;
use tower_http::cors::CorsLayer;

const ALLOWED_FRAME_ANCESTORS: &str =
    "frame-ancestors 'self' https://hockey-statistics.com https://www.hockey-statistics.com";

/// Mirrors Flask's `@app.after_request` `_allow_wp_embed` hook:
/// 1. Adds WordPress `frame-ancestors` CSP policy and removes `X-Frame-Options`.
/// 2. Sets `Cache-Control: public, max-age=604800` on `/static/*` (if unset).
/// 3. Sets `Cache-Control: private, max-age=120` on `GET` 200 responses for
///    `/api/report/*`, `/api/skaters/*`, `/api/goalies/*`, `/api/teams/*` (if unset).
pub async fn response_headers_middleware(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    let mut resp = next.run(req).await;
    let status = resp.status();
    let headers = resp.headers_mut();

    // 1. WordPress iframe embedding CSP + strip X-Frame-Options
    let updated_csp = match headers.get(CONTENT_SECURITY_POLICY).and_then(|v| v.to_str().ok()) {
        Some(existing) if existing.contains("frame-ancestors") => None,
        Some(existing) if !existing.is_empty() => {
            Some(format!("{existing}; {ALLOWED_FRAME_ANCESTORS}"))
        }
        _ => Some(ALLOWED_FRAME_ANCESTORS.to_string()),
    };
    if let Some(csp) = updated_csp {
        if let Ok(val) = HeaderValue::from_str(&csp) {
            headers.insert(CONTENT_SECURITY_POLICY, val);
        }
    }
    headers.remove("x-frame-options");

    // 2. Static asset caching
    if path.starts_with("/static/") && !headers.contains_key(CACHE_CONTROL) {
        headers.insert(
            CACHE_CONTROL,
            HeaderValue::from_static("public, max-age=604800"),
        );
    }

    // 3. Private short-lived cache for aggregate analytics GET endpoints
    if method == Method::GET
        && status == StatusCode::OK
        && (path.starts_with("/api/report/")
            || path.starts_with("/api/skaters/")
            || path.starts_with("/api/goalies/")
            || path.starts_with("/api/teams/"))
        && !headers.contains_key(CACHE_CONTROL)
    {
        headers.insert(
            CACHE_CONTROL,
            HeaderValue::from_static("private, max-age=120"),
        );
    }

    resp
}

/// Permissive CORS matching `flask_cors.CORS(app)`.
pub fn cors_layer() -> CorsLayer {
    CorsLayer::permissive()
}

/// Gzip compression layer for responses >= 1024 bytes (excluding binary images).
pub fn gzip_layer() -> CompressionLayer<
    tower_http::compression::predicate::And<
        tower_http::compression::predicate::And<DefaultPredicate, SizeAbove>,
        NotForContentType,
    >,
> {
    let predicate = DefaultPredicate::new()
        .and(SizeAbove::new(1024))
        .and(NotForContentType::IMAGES);
    CompressionLayer::new()
        .gzip(true)
        .no_br()
        .no_deflate()
        .no_zstd()
        .compress_when(predicate)
}
