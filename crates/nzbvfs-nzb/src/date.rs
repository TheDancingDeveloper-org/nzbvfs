use chrono::{DateTime, Utc};

/// Interpret an NZB `date` attribute.
///
/// Real NZBs carry either a Unix timestamp or an RFC 2822/3339 date. An
/// unparseable value is not fatal: callers keep the raw attribute and this
/// returns `None`.
pub fn parse_date(raw: &str) -> Option<DateTime<Utc>> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    if raw.bytes().all(|byte| byte.is_ascii_digit())
        && let Ok(seconds) = raw.parse::<i64>()
    {
        return DateTime::<Utc>::from_timestamp(seconds, 0);
    }
    if let Ok(date) = DateTime::parse_from_rfc2822(raw) {
        return Some(date.with_timezone(&Utc));
    }
    if let Ok(date) = DateTime::parse_from_rfc3339(raw) {
        return Some(date.with_timezone(&Utc));
    }
    None
}
