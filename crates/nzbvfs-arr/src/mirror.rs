//! Mirror add body (WI-4937): turn a disk series record into the body for
//! `POST /series` on the nzb instance. Pure: no I/O, no writes.

use serde_json::{Map, Value, json};

use crate::ArrError;

/// Keys that belong to the disk instance and are not sent to nzb: `id` and
/// `path` name a disk-side row, `statistics` describes the disk's files, and
/// `tags` / `languageProfileId` are per-instance ids that would point at the
/// wrong rows on nzb.
const DISK_ONLY_KEYS: [&str; 5] = ["id", "path", "statistics", "tags", "languageProfileId"];

/// Build the `POST /series` body that mirrors one disk series onto nzb.
///
/// `disk` is one element of `GET /series` from the disk instance. The result
/// keeps the disk record's metadata (title, tvdbId, and the rest), drops the
/// disk-only keys, and sets the nzb quality profile and root folder. The
/// series is monitored, each season is monitored as it is on disk, and the
/// add does not search.
///
/// Errors when `disk` is not an object, or has no positive `tvdbId`, no
/// `title`, or no `seasons` array.
pub fn mirror_series_body(
    disk: &Value,
    quality_profile_id: i64,
    root_folder_path: &str,
) -> Result<Value, ArrError> {
    let shape = |expected: &'static str| ArrError::Shape {
        instance: "disk".into(),
        path: "/series".into(),
        expected,
    };
    let obj = disk.as_object().ok_or_else(|| shape("a JSON object"))?;
    let tvdb_id = obj
        .get("tvdbId")
        .and_then(Value::as_i64)
        .filter(|id| *id > 0)
        .ok_or_else(|| shape("a series with a positive tvdbId"))?;
    let title = obj
        .get("title")
        .and_then(Value::as_str)
        .filter(|t| !t.trim().is_empty())
        .ok_or_else(|| shape("a series with a title"))?;
    let seasons = obj
        .get("seasons")
        .and_then(Value::as_array)
        .ok_or_else(|| shape("a series with a seasons array"))?;

    let mut body: Map<String, Value> = obj
        .iter()
        .filter(|(k, _)| !DISK_ONLY_KEYS.contains(&k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();

    body.insert("tvdbId".into(), json!(tvdb_id));
    body.insert("title".into(), json!(title));
    body.insert("qualityProfileId".into(), json!(quality_profile_id));
    body.insert("rootFolderPath".into(), json!(root_folder_path));
    body.insert("monitored".into(), json!(true));
    body.insert("seasons".into(), mirror_seasons(seasons));
    body.insert(
        "addOptions".into(),
        json!({
            "searchForMissingEpisodes": false,
            "searchForCutoffUnmetEpisodes": false,
        }),
    );
    Ok(Value::Object(body))
}

/// Each disk season as `{seasonNumber, monitored}`, in disk order. A season
/// without a `seasonNumber` is dropped; a missing `monitored` reads as false.
fn mirror_seasons(seasons: &[Value]) -> Value {
    Value::Array(
        seasons
            .iter()
            .filter_map(|s| {
                let number = s.get("seasonNumber")?.as_i64()?;
                let monitored = s.get("monitored").and_then(Value::as_bool).unwrap_or(false);
                Some(json!({ "seasonNumber": number, "monitored": monitored }))
            })
            .collect(),
    )
}
