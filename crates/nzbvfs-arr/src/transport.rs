use std::time::Duration;

pub(crate) struct Request {
    pub(crate) method: String,
    pub(crate) url: String,
    pub(crate) api_key: String,
    pub(crate) body: Option<Vec<u8>>,
}

pub(crate) struct Response {
    pub(crate) status: u16,
    pub(crate) body: Vec<u8>,
}

/// Injectable HTTP seam. The API key travels only in a header.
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

impl Default for UreqTransport {
    fn default() -> Self {
        Self::new(Duration::from_secs(30))
    }
}

impl Transport for UreqTransport {
    fn send(&self, req: &Request) -> Result<Response, String> {
        let mut b = ureq::http::Request::builder()
            .method(req.method.as_str())
            .uri(&req.url)
            .header("Accept", "application/json")
            .header("X-Api-Key", &req.api_key)
            .header("User-Agent", "nzbvfs-arr/0.1");
        if req.body.is_some() {
            b = b.header("Content-Type", "application/json");
        }
        let http = b
            .body(req.body.clone().unwrap_or_default())
            .map_err(|e| e.to_string())?;
        let resp = self
            .agent
            .run(http)
            .map_err(|e| format!("{} {}: {e}", req.method, req.url))?;
        let status = resp.status().as_u16();
        let body = resp.into_body().read_to_vec().map_err(|e| e.to_string())?;
        Ok(Response { status, body })
    }
}
