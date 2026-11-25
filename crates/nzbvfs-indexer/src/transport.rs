use std::time::Duration;

/// A GET. The Prowlarr API key travels only in the `X-Api-Key` header, and
/// only when `api_key` is set (never to a host other than Prowlarr's own).
pub(crate) struct Request {
    pub(crate) url: String,
    pub(crate) api_key: Option<String>,
}

pub(crate) struct Response {
    pub(crate) status: u16,
    pub(crate) retry_after: Option<String>,
    pub(crate) body: Vec<u8>,
}

/// Injectable HTTP seam. Errors are plain strings and must be redacted by the
/// caller before they leave the crate (they can contain the request URL).
pub(crate) trait Transport: Send + Sync {
    fn send(&self, req: &Request) -> Result<Response, String>;
}

pub(crate) struct UreqTransport {
    agent: ureq::Agent,
}

impl UreqTransport {
    pub(crate) fn new(timeout: Duration) -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(timeout))
            .build()
            .into();
        Self { agent }
    }
}

impl Transport for UreqTransport {
    fn send(&self, req: &Request) -> Result<Response, String> {
        let mut b = ureq::http::Request::builder()
            .method("GET")
            .uri(&req.url)
            .header("Accept", "*/*")
            .header("User-Agent", "nzbvfs-indexer/0.1");
        if let Some(k) = &req.api_key {
            b = b.header("X-Api-Key", k);
        }
        let http = b.body(Vec::<u8>::new()).map_err(|e| e.to_string())?;
        let resp = self
            .agent
            .run(http)
            .map_err(|e| format!("GET {}: {e}", req.url))?;
        let status = resp.status().as_u16();
        let retry_after = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let body = resp.into_body().read_to_vec().map_err(|e| e.to_string())?;
        Ok(Response {
            status,
            retry_after,
            body,
        })
    }
}
