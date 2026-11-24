use crate::{API_PATH, ArrError, Instance, Request, Transport, UreqTransport};
use serde_json::Value;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArrVersion {
    V4,
    V5,
}

/// Accept Sonarr 4.x and 5.x; refuse older, newer-than-known and malformed.
pub fn parse_version(raw: &str) -> Result<ArrVersion, ArrError> {
    let major = raw
        .trim()
        .split('.')
        .next()
        .and_then(|m| m.parse::<u32>().ok());
    match major {
        Some(4) => Ok(ArrVersion::V4),
        Some(5) => Ok(ArrVersion::V5),
        Some(n) if n < 4 => Err(ArrError::Version(format!(
            "Sonarr {raw} is older than v4; upgrade to v4 or v5"
        ))),
        Some(_) => Err(ArrError::Version(format!(
            "Sonarr {raw} is newer than the supported v4/v5"
        ))),
        None => Err(ArrError::Version(format!(
            "cannot read a version from {raw:?}"
        ))),
    }
}

/// Read `GET /api/v3/system/status` (a read, so it is never gated).
pub fn detect_version(instance: &Instance) -> Result<ArrVersion, ArrError> {
    let transport = UreqTransport::new(Duration::from_secs(30));
    detect_with(&transport, instance)
}

/// The raw version string from `GET /api/v3/system/status` (a read).
pub fn read_version_string(instance: &Instance) -> Result<String, ArrError> {
    let transport = UreqTransport::new(Duration::from_secs(10));
    raw_version(&transport, instance)
}

fn detect_with<T: Transport>(transport: &T, instance: &Instance) -> Result<ArrVersion, ArrError> {
    let raw = raw_version(transport, instance)?;
    parse_version(&raw).map_err(|e| ArrError::Version(format!("{}: {e}", instance.name)))
}

/// `GET /api/v3/system/status` and the `version` string (never gated).
pub(crate) fn raw_version<T: Transport>(
    transport: &T,
    instance: &Instance,
) -> Result<String, ArrError> {
    let req = Request {
        method: "GET".into(),
        url: format!(
            "{}{API_PATH}/system/status",
            instance.base_url.trim_end_matches('/')
        ),
        api_key: instance.api_key.clone(),
        body: None,
    };
    let resp = transport.send(&req).map_err(ArrError::Transport)?;
    if resp.status >= 400 {
        return Err(ArrError::Version(format!(
            "{}: system status returned {}",
            instance.name, resp.status
        )));
    }
    let v: Value = serde_json::from_slice(&resp.body)
        .map_err(|_| ArrError::Version(format!("{}: system status is not JSON", instance.name)))?;
    let raw = v.get("version").and_then(Value::as_str).ok_or_else(|| {
        ArrError::Version(format!("{}: system status has no version", instance.name))
    })?;
    Ok(raw.to_string())
}

/// Both instances must be supported; a mixed v4/v5 pair is allowed.
pub fn detect_pair(disk: &Instance, nzb: &Instance) -> Result<(ArrVersion, ArrVersion), ArrError> {
    Ok((detect_version(disk)?, detect_version(nzb)?))
}
