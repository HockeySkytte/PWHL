use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde::Deserialize;

use crate::config::AppConfig;

#[derive(Clone)]
pub struct StripeClient {
    http: Client,
    secret_key: Option<String>,
    currency: String,
    product_name: String,
}

#[derive(Debug, Deserialize)]
struct CheckoutSessionResponse {
    url: Option<String>,
}

impl StripeClient {
    pub fn new(http: Client, cfg: &AppConfig) -> Self {
        Self {
            http,
            secret_key: cfg.stripe_secret_key.clone(),
            currency: cfg.stripe_currency.clone(),
            product_name: cfg.stripe_product_name.clone(),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.secret_key.as_deref().is_some_and(|s| !s.is_empty())
    }

    /// Create a Stripe Checkout Session via REST form-POST (`POST /v1/checkout/sessions`).
    pub async fn create_checkout_session(
        &self,
        amount_dollars: i64,
        success_url: &str,
        cancel_url: &str,
    ) -> Result<String> {
        let secret = self
            .secret_key
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("Stripe is not configured (missing STRIPE_SECRET_KEY)."))?;

        let unit_amount = (amount_dollars * 100).to_string();
        let amount_str = amount_dollars.to_string();

        let form_params = [
            ("mode", "payment"),
            ("line_items[0][price_data][currency]", self.currency.as_str()),
            ("line_items[0][price_data][unit_amount]", unit_amount.as_str()),
            (
                "line_items[0][price_data][product_data][name]",
                self.product_name.as_str(),
            ),
            ("line_items[0][quantity]", "1"),
            ("success_url", success_url),
            ("cancel_url", cancel_url),
            ("metadata[kind]", "coffee"),
            ("metadata[amount_dollars]", amount_str.as_str()),
        ];

        let resp = self
            .http
            .post("https://api.stripe.com/v1/checkout/sessions")
            .basic_auth(secret, Option::<&str>::None)
            .form(&form_params)
            .timeout(Duration::from_secs(20))
            .send()
            .await
            .context("Stripe Checkout API request failed")?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Stripe API HTTP {status}: {}",
                &body[..body.len().min(300)]
            ));
        }

        let parsed: CheckoutSessionResponse = resp
            .json()
            .await
            .context("Failed to parse Stripe Checkout response")?;
        parsed
            .url
            .ok_or_else(|| anyhow!("Stripe Checkout session response missing url"))
    }
}
