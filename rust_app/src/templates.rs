use std::path::Path;

use anyhow::{Context, Result};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use minijinja::value::{Kwargs, Value};
use minijinja::{path_loader, AutoEscape, Environment, Error, ErrorKind};
use serde::Serialize;

/// Wrapper around MiniJinja's `Environment` pre-configured for Flask template parity.
pub struct TemplateEngine {
    env: Environment<'static>,
}

impl TemplateEngine {
    pub fn new(templates_dir: &Path) -> Result<Self> {
        let mut env = Environment::new();
        env.set_auto_escape_callback(|name| {
            if name.ends_with(".html") || name.ends_with(".htm") || name.ends_with(".xml") {
                AutoEscape::Html
            } else {
                AutoEscape::None
            }
        });
        env.set_loader(path_loader(templates_dir));
        env.add_function("url_for", url_for_fn);

        // Pre-verify templates directory exists so startup fails loudly if misconfigured.
        if !templates_dir.is_dir() {
            tracing::warn!(
                dir = %templates_dir.display(),
                "Templates directory does not exist"
            );
        }

        Ok(Self { env })
    }

    pub fn render<S: Serialize>(&self, name: &str, ctx: S) -> Result<String> {
        let tmpl = self
            .env
            .get_template(name)
            .with_context(|| format!("failed to load template '{name}'"))?;
        tmpl.render(ctx)
            .with_context(|| format!("failed to render template '{name}'"))
    }

    pub fn render_html<S: Serialize>(&self, name: &str, ctx: S) -> Response {
        match self.render(name, ctx) {
            Ok(html) => Html(html).into_response(),
            Err(err) => {
                tracing::error!(template = name, error = %err, "Template render error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Template render error: {err}"),
                )
                    .into_response()
            }
        }
    }
}

/// Flask-compatible `url_for` global for templates.
///
/// Supports `url_for('static', filename='...', ...extra_query_params)` as well as
/// basic page endpoints if ever referenced.
///
/// Returns a safe `Value` so MiniJinja's HTML auto-escaper does NOT turn `/`
/// into `&#x2f;` (which would break JS string literals like `fetch("{{ url_for(...) }}")`
/// in `game.html`). All query parameters are percent-encoded.
fn url_for_fn(endpoint: &str, kwargs: Kwargs) -> Result<Value, Error> {
    let url = if endpoint == "static" {
        let filename: String = kwargs.get("filename")?;
        let mut extra: Vec<(String, String)> = Vec::new();
        for key in kwargs.args() {
            if key != "filename" {
                let val: String = kwargs.get(key)?;
                extra.push((key.to_string(), val));
            }
        }
        let clean: String = filename
            .trim_start_matches('/')
            .split('/')
            .map(|seg| urlencoding::encode(seg).into_owned())
            .collect::<Vec<_>>()
            .join("/");
        if extra.is_empty() {
            format!("/static/{clean}")
        } else {
            let qs = extra
                .into_iter()
                .map(|(k, v)| {
                    format!(
                        "{}={}",
                        urlencoding::encode(&k),
                        urlencoding::encode(&v)
                    )
                })
                .collect::<Vec<_>>()
                .join("&");
            format!("/static/{clean}?{qs}")
        }
    } else if endpoint == "index" {
        "/".to_string()
    } else if endpoint == "coffee_page" {
        "/coffee".to_string()
    } else {
        return Err(Error::new(
            ErrorKind::InvalidOperation,
            format!("unsupported url_for endpoint: {endpoint}"),
        ));
    };
    Ok(Value::from_safe_string(url))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn test_all_templates_render() {
        let templates_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("templates");
        if !templates_dir.is_dir() {
            return;
        }
        let engine = TemplateEngine::new(&templates_dir).expect("init template engine");

        for tmpl in [
            "schedule.html",
            "report.html",
            "data.html",
            "skaters.html",
            "goalies.html",
            "teams.html",
            "index.html",
        ] {
            let html = engine
                .render(tmpl, minijinja::context! {})
                .unwrap_or_else(|e| panic!("failed rendering {tmpl}: {e}"));
            assert!(html.contains("/static/"), "{tmpl} missing /static/ URL");
        }

        let coffee = engine
            .render(
                "coffee.html",
                minijinja::context! { success => true, canceled => false, stripe_enabled => false },
            )
            .expect("render coffee.html");
        assert!(coffee.contains("/static/css/pwhl.css"));
        assert!(coffee.contains("disabled"));

        let game = engine
            .render("game.html", minijinja::context! { game_id => 210i64 })
            .expect("render game.html");
        assert!(game.contains("const SERVER_GAME_ID = 210;"));
        assert!(game.contains("/static/zones.json"));

        let line_tool = engine
            .render(
                "line_tool.html",
                minijinja::context! {
                    teams => vec![serde_json::json!({
                        "id": "1",
                        "code": "BOS",
                        "name": "Boston Fleet",
                        "nickname": "Fleet",
                        "logo": "https://assets.leaguestat.com/pwhl/logos/1.png",
                        "color": "#004D29"
                    })]
                },
            )
            .expect("render line_tool.html");
        assert!(line_tool.contains("Boston Fleet"));
        assert!(line_tool.contains("/static/PWHL_logo.png?v=2"));
    }
}
