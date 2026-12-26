use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use futures::stream::{self, StreamExt};
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION};
use reqwest::{Client, StatusCode};
use serde::de::DeserializeOwned;

pub const DEFAULT_PAGE_SIZE: usize = 1000;
pub const MAX_CONCURRENT_PAGES: usize = 4;

/// Async PostgREST client for Supabase with bounded concurrent pagination
/// and graceful HTTP 416 handling.
#[derive(Clone)]
pub struct SupabaseClient {
    http: Client,
    base_url: Option<String>,
    api_key: Option<String>,
}

impl SupabaseClient {
    pub fn new(http: Client, base_url: Option<String>, api_key: Option<String>) -> Self {
        Self {
            http,
            base_url: base_url.map(|u| u.trim_end_matches('/').to_string()),
            api_key,
        }
    }

    pub fn is_configured(&self) -> bool {
        self.base_url.as_deref().is_some_and(|s| !s.is_empty())
            && self.api_key.as_deref().is_some_and(|s| !s.is_empty())
    }

    fn endpoint(&self, table: &str) -> Result<(String, HeaderMap)> {
        let base = self
            .base_url
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("SUPABASE_URL is not configured"))?;
        let key = self
            .api_key
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("SUPABASE_KEY is not configured"))?;

        let mut headers = HeaderMap::new();
        headers.insert(
            "apikey",
            HeaderValue::from_str(key).context("invalid SUPABASE_KEY header")?,
        );
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {key}"))
                .context("invalid Authorization header")?,
        );
        headers.insert("Range-Unit", HeaderValue::from_static("items"));
        Ok((format!("{base}/rest/v1/{table}"), headers))
    }

    /// Fetch a single page `[offset, offset + limit - 1]` with optional `Prefer: count=exact`.
    /// Gracefully handles HTTP `416 Range Not Satisfiable` by returning `(vec![], total)`.
    pub async fn query_page<T, K, V>(
        &self,
        table: &str,
        params: &[(K, V)],
        offset: usize,
        limit: usize,
        with_count: bool,
    ) -> Result<(Vec<T>, Option<usize>)>
    where
        T: DeserializeOwned,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let (url, mut headers) = self.endpoint(table)?;
        let end = offset.saturating_add(limit.saturating_sub(1));
        headers.insert(
            "Range",
            HeaderValue::from_str(&format!("{offset}-{end}")).context("invalid Range header")?,
        );
        if with_count {
            headers.insert("Prefer", HeaderValue::from_static("count=exact"));
        }

        let query_pairs: Vec<(&str, &str)> = params
            .iter()
            .map(|(k, v)| (k.as_ref(), v.as_ref()))
            .collect();

        let resp = self
            .http
            .get(&url)
            .headers(headers)
            .query(&query_pairs)
            .timeout(Duration::from_secs(60))
            .send()
            .await
            .with_context(|| format!("Supabase request failed for {table}"))?;

        let total = parse_content_range_total(resp.headers());

        if resp.status() == StatusCode::RANGE_NOT_SATISFIABLE {
            return Ok((Vec::new(), total));
        }

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Supabase HTTP {status} on {table}: {}",
                &body[..body.len().min(300)]
            ));
        }

        let rows: Vec<T> = resp
            .json()
            .await
            .with_context(|| format!("Supabase JSON decode failed for {table}"))?;
        Ok((rows, total))
    }

    /// Convenience wrapper returning raw `serde_json::Value` rows (used by Data Hub dynamic queries).
    pub async fn query_raw_page(
        &self,
        table: &str,
        params: &[(String, String)],
        offset: usize,
        limit: usize,
        with_count: bool,
    ) -> Result<(Vec<serde_json::Value>, Option<usize>)> {
        self.query_page::<serde_json::Value, _, _>(table, params, offset, limit, with_count)
            .await
    }

    /// Stream every page of `table` in bounded concurrent waves (preserving page order),
    /// invoking `on_page` for each page and immediately dropping the page buffer.
    pub async fn stream_pages<T, K, V, F>(
        &self,
        table: &str,
        params: &[(K, V)],
        page_size: usize,
        mut on_page: F,
    ) -> Result<usize>
    where
        T: DeserializeOwned + Send + 'static,
        K: AsRef<str>,
        V: AsRef<str>,
        F: FnMut(Vec<T>),
    {
        let page_size = page_size.max(1);
        let owned_params: Vec<(String, String)> = params
            .iter()
            .map(|(k, v)| (k.as_ref().to_string(), v.as_ref().to_string()))
            .collect();

        // Probe total count with a 1-row Range request (`0-0`).
        let (first_probe, total_opt) = self
            .query_page::<T, _, _>(table, &owned_params, 0, 1, true)
            .await?;

        let total = match total_opt {
            Some(0) => return Ok(0),
            Some(1) => {
                let n = first_probe.len();
                if n > 0 {
                    on_page(first_probe);
                }
                return Ok(n);
            }
            Some(t) => t,
            None => {
                // Server did not return Content-Range total; fall back to sequential pagination.
                let mut offset = 0usize;
                let mut count = 0usize;
                loop {
                    let (page, _) = self
                        .query_page::<T, _, _>(table, &owned_params, offset, page_size, false)
                        .await?;
                    let n = page.len();
                    if n == 0 {
                        break;
                    }
                    count += n;
                    on_page(page);
                    if n < page_size {
                        break;
                    }
                    offset += page_size;
                }
                return Ok(count);
            }
        };

        let offsets: Vec<usize> = (0..total).step_by(page_size).collect();
        let mut fetched = 0usize;

        let mut pages = stream::iter(offsets.into_iter().map(|offset| {
            let client = self.clone();
            let table_name = table.to_string();
            let params_ref = owned_params.clone();
            async move {
                client
                    .query_page::<T, _, _>(&table_name, &params_ref, offset, page_size, false)
                    .await
                    .map(|(rows, _)| rows)
            }
        }))
        .buffered(MAX_CONCURRENT_PAGES);

        while let Some(page_res) = pages.next().await {
            let page = page_res?;
            if !page.is_empty() {
                fetched += page.len();
                on_page(page);
            }
        }

        Ok(fetched)
    }

    /// Fetch all rows of a Supabase table into a `Vec<T>` using bounded concurrent pagination.
    pub async fn fetch_all<T, K, V>(&self, table: &str, params: &[(K, V)]) -> Result<Vec<T>>
    where
        T: DeserializeOwned + Send + 'static,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let mut all = Vec::new();
        self.stream_pages::<T, _, _, _>(table, params, DEFAULT_PAGE_SIZE, |mut page| {
            all.append(&mut page);
        })
        .await?;
        Ok(all)
    }
}

fn parse_content_range_total(headers: &HeaderMap) -> Option<usize> {
    let raw = headers.get("content-range")?.to_str().ok()?;
    let (_, total_part) = raw.split_once('/')?;
    let trimmed = total_part.trim();
    if trimmed == "*" {
        return None;
    }
    trimmed.parse::<usize>().ok()
}
