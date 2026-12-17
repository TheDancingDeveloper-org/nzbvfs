//! The real [`ReadyApi`]: blocking HTTP to nzbvault with a bearer token.

use std::time::Duration;

use crate::api::{ApiError, ChangesOutcome, ChangesPage, Feedback, ListOutcome, ReadyApi};

/// The API prefix nzbvault serves under.
pub(crate) const PREFIX: &str = "/api/v1";
/// Largest NZB accepted from nzbvault.
pub(crate) const MAX_NZB_BYTES: u64 = 256 * 1024 * 1024;
/// Largest JSON page accepted.
pub(crate) const MAX_JSON_BYTES: u64 = 64 * 1024 * 1024;

/// nzbvault over HTTP. Tokens travel only in the `Authorization` header and
/// never appear in an error message.
pub struct HttpReadyApi {
    base: String,
    token: String,
    feedback_token: String,
    agent: ureq::Agent,
}

impl std::fmt::Debug for HttpReadyApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpReadyApi")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl HttpReadyApi {
    /// `base` is nzbvault's URL (`http://nzbvault:8080`); a trailing
    /// `/api/v1` is accepted. `feedback_token` is the verifier-role token for
    /// `/ready/feedback`, `None` to use `token`.
    pub fn new(
        base: &str,
        token: String,
        feedback_token: Option<String>,
        timeout: Duration,
    ) -> Self {
        let base = base.trim().trim_end_matches('/');
        let base = base.strip_suffix(PREFIX).unwrap_or(base).to_string();
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(timeout))
            .build()
            .into();
        HttpReadyApi {
            base,
            feedback_token: feedback_token.unwrap_or_else(|| token.clone()),
            token,
            agent,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{PREFIX}{path}", self.base)
    }

    fn get(
        &self,
        url: &str,
        accept: &str,
        etag: Option<&str>,
    ) -> Result<ureq::http::Response<ureq::Body>, ApiError> {
        let mut request = self
            .agent
            .get(url)
            .header("Accept", accept)
            .header("Authorization", &format!("Bearer {}", self.token))
            .header("User-Agent", "nzbvfs-ready/0.1");
        if let Some(etag) = etag {
            request = request.header("If-None-Match", etag);
        }
        request.call().map_err(|error| transport_error(url, &error))
    }
}

pub(crate) fn transport_error(url: &str, error: &ureq::Error) -> ApiError {
    // Every transport failure (refused, reset, timeout, DNS) may pass.
    ApiError::transient(format!("{url}: {error}"))
}

pub(crate) fn status_error(url: &str, status: u16) -> ApiError {
    let message = format!("{url}: HTTP {status}");
    if status == 429 || status >= 500 || status == 408 {
        ApiError::transient(message)
    } else {
        ApiError::fatal(message)
    }
}

pub(crate) fn read_json<T: serde::de::DeserializeOwned>(
    url: &str,
    response: ureq::http::Response<ureq::Body>,
) -> Result<T, ApiError> {
    let body = response
        .into_body()
        .with_config()
        .limit(MAX_JSON_BYTES)
        .read_to_vec()
        .map_err(|error| ApiError::transient(format!("{url}: reading the body: {error}")))?;
    serde_json::from_slice(&body)
        .map_err(|error| ApiError::fatal(format!("{url}: unexpected JSON: {error}")))
}

fn ready_seq(response: &ureq::http::Response<ureq::Body>) -> i64 {
    response
        .headers()
        .get("X-Ready-Seq")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0)
}

/// Percent-encode a query value or path segment (RFC 3986 unreserved kept).
pub(crate) fn encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

impl ReadyApi for HttpReadyApi {
    fn list(
        &self,
        cursor: &str,
        limit: usize,
        etag: Option<&str>,
    ) -> Result<ListOutcome, ApiError> {
        let mut url = self.url(&format!("/ready?limit={limit}"));
        if !cursor.is_empty() {
            url.push_str(&format!("&cursor={}", encode(cursor)));
        }
        let response = self.get(&url, "application/json", etag)?;
        let status = response.status().as_u16();
        let seq = ready_seq(&response);
        if status == 304 {
            return Ok(ListOutcome::NotModified { seq });
        }
        if status != 200 {
            return Err(status_error(&url, status));
        }
        let etag = response
            .headers()
            .get("ETag")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let page = read_json(&url, response)?;
        Ok(ListOutcome::Page { page, etag, seq })
    }

    fn changes(&self, since: i64, limit: usize) -> Result<ChangesOutcome, ApiError> {
        let url = self.url(&format!("/ready/changes?since={since}&limit={limit}"));
        let response = self.get(&url, "application/json", None)?;
        let status = response.status().as_u16();
        if status == 410 {
            return Ok(ChangesOutcome::Gone);
        }
        if status != 200 {
            return Err(status_error(&url, status));
        }
        let page: ChangesPage = read_json(&url, response)?;
        Ok(ChangesOutcome::Changes(page))
    }

    fn fetch_nzb(&self, release_id: &str, sha256: &str) -> Result<Vec<u8>, ApiError> {
        let url = self.url(&format!(
            "/releases/{}/nzb?sha={}",
            encode(release_id),
            encode(sha256)
        ));
        let response = self.get(&url, "application/x-nzb", None)?;
        let status = response.status().as_u16();
        if status != 200 {
            return Err(status_error(&url, status));
        }
        response
            .into_body()
            .with_config()
            .limit(MAX_NZB_BYTES)
            .read_to_vec()
            .map_err(|error| ApiError::transient(format!("{url}: reading the NZB: {error}")))
    }

    fn feedback(&self, feedback: &Feedback) -> Result<(), ApiError> {
        let url = self.url("/ready/feedback");
        let body = serde_json::to_vec(feedback)
            .map_err(|error| ApiError::fatal(format!("feedback JSON: {error}")))?;
        let response = self
            .agent
            .post(&url)
            .header("Content-Type", "application/json")
            .header("Authorization", &format!("Bearer {}", self.feedback_token))
            .header("User-Agent", "nzbvfs-ready/0.1")
            .send(&body[..])
            .map_err(|error| transport_error(&url, &error))?;
        match response.status().as_u16() {
            200..=299 => Ok(()),
            status => Err(status_error(&url, status)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_values_are_percent_encoded() {
        assert_eq!(encode("a b/c=d"), "a%20b%2Fc%3Dd");
        assert_eq!(encode("bW92aWU6MQ"), "bW92aWU6MQ");
    }

    #[test]
    fn the_api_prefix_is_not_doubled() {
        let api = HttpReadyApi::new(
            "http://vault:8080/api/v1/",
            "t".into(),
            None,
            Duration::from_secs(1),
        );
        assert_eq!(api.url("/ready"), "http://vault:8080/api/v1/ready");
        let api = HttpReadyApi::new(
            "http://vault:8080",
            "t".into(),
            None,
            Duration::from_secs(1),
        );
        assert_eq!(api.url("/ready"), "http://vault:8080/api/v1/ready");
    }

    #[test]
    fn statuses_split_transient_from_final() {
        assert!(status_error("u", 503).transient);
        assert!(status_error("u", 429).transient);
        assert!(!status_error("u", 404).transient);
        assert!(!status_error("u", 401).transient);
    }
}
