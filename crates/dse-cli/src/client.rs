//! Thin HTTP client for `dse-server`'s `/api/v1/*` endpoints.
//!
//! Reads credentials strictly from `--token-file` or `DSE_TOKEN`, sends them via
//! `Authorization: Bearer`, and NEVER prints or persists tokens.

use crate::cli::{EXIT_BAD_INPUT, EXIT_NOT_AUTHORIZED, EXIT_SERVER_ERROR};
use reqwest::{Client, Method, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::path::Path;

#[derive(Debug)]
pub struct CliError {
    pub exit_code: i32,
    pub message: String,
}

impl CliError {
    pub fn bad_input(msg: impl Into<String>) -> Self {
        Self {
            exit_code: EXIT_BAD_INPUT,
            message: msg.into(),
        }
    }

    pub fn not_authorized(msg: impl Into<String>) -> Self {
        Self {
            exit_code: EXIT_NOT_AUTHORIZED,
            message: msg.into(),
        }
    }

    pub fn server_error(msg: impl Into<String>) -> Self {
        Self {
            exit_code: EXIT_SERVER_ERROR,
            message: msg.into(),
        }
    }
}

/// Resolve the Bearer token from `--token-file` (if provided) or `DSE_TOKEN` env var.
/// Never echoes the token in errors or logs, and never writes to disk.
pub fn resolve_token(
    token_file: Option<&Path>,
    env_token: Option<&str>,
) -> Result<String, CliError> {
    if let Some(path) = token_file {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            CliError::bad_input(format!(
                "failed to read token file '{}': {e}",
                path.display()
            ))
        })?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(CliError::not_authorized(format!(
                "token file '{}' is empty",
                path.display()
            )));
        }
        return Ok(trimmed.to_string());
    }
    if let Some(raw) = env_token {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    Err(CliError::not_authorized(
        "missing authentication token: set DSE_TOKEN or pass --token-file",
    ))
}

pub struct ApiClient {
    base_url: String,
    token: String,
    http: Client,
}

impl std::fmt::Debug for ApiClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiClient")
            .field("base_url", &self.base_url)
            .field("token", &"<redacted>")
            .finish()
    }
}

impl ApiClient {
    pub fn new(base_url: &str, token: String) -> Result<Self, CliError> {
        let trimmed = base_url.trim().trim_end_matches('/');
        if trimmed.is_empty()
            || (!trimmed.starts_with("http://") && !trimmed.starts_with("https://"))
        {
            return Err(CliError::bad_input(format!(
                "invalid --server URL '{base_url}' (must start with http:// or https://)"
            )));
        }
        let http = Client::builder()
            .no_proxy()
            .build()
            .map_err(|e| CliError::server_error(format!("failed to build HTTP client: {e}")))?;
        Ok(Self {
            base_url: trimmed.to_string(),
            token,
            http,
        })
    }

    pub async fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, CliError> {
        self.request::<(), T>(Method::GET, path, None).await
    }

    pub async fn post_empty<T: DeserializeOwned>(&self, path: &str) -> Result<T, CliError> {
        self.request::<(), T>(Method::POST, path, None).await
    }

    pub async fn post_json<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, CliError> {
        self.request(Method::POST, path, Some(body)).await
    }

    async fn request<B: Serialize, T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
    ) -> Result<T, CliError> {
        let url = format!("{}{}", self.base_url, path);
        let mut req = self.http.request(method, &url).bearer_auth(&self.token);
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| CliError::server_error(format!("HTTP request failed: {e}")))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| CliError::server_error(format!("failed to read HTTP body: {e}")))?;

        if !status.is_success() {
            return Err(map_http_error(status, &text));
        }
        serde_json::from_str(&text)
            .map_err(|e| CliError::server_error(format!("invalid JSON response from server: {e}")))
    }
}

pub fn map_http_error(status: StatusCode, body: &str) -> CliError {
    let detail = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("error").and_then(Value::as_str).map(str::to_string))
        .unwrap_or_else(|| {
            let trimmed = body.trim();
            if trimmed.is_empty() {
                status.to_string()
            } else {
                trimmed.to_string()
            }
        });
    match status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            CliError::not_authorized(format!("HTTP {}: {detail}", status.as_u16()))
        }
        s if s.is_client_error() => {
            CliError::bad_input(format!("HTTP {}: {detail}", status.as_u16()))
        }
        _ => CliError::server_error(format!("HTTP {}: {detail}", status.as_u16())),
    }
}
