//! Compare our parse with what Sonarr/Radarr parsed for the same title
//! (`GET /api/v3/parse?title=`), for the corpus mismatch report.

use crate::parse::{MediaKind, ParsedRelease};
use crate::quality::{App, table_entry};
use serde_json::Value;

fn norm(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

/// The fields that differ. Empty means our parse agrees with the arr's.
/// Handles a Sonarr reply (`parsedEpisodeInfo`) and a Radarr one
/// (`parsedMovieInfo`). A reply with neither means the arr could not parse
/// the title, which is a mismatch when we did.
pub fn sonarr_radarr_diff(arr: &Value, ours: &ParsedRelease) -> Vec<String> {
    let mut out = Vec::new();
    let (info, is_movie) = if let Some(i) = arr.get("parsedEpisodeInfo").filter(|v| v.is_object()) {
        (i, false)
    } else if let Some(i) = arr.get("parsedMovieInfo").filter(|v| v.is_object()) {
        (i, true)
    } else {
        return vec!["arr could not parse the title".into()];
    };
    if is_movie != (ours.kind == MediaKind::Movie) {
        out.push("kind".into());
        return out;
    }
    let title_key = if is_movie {
        "movieTitle"
    } else {
        "seriesTitle"
    };
    let arr_title = info.get(title_key).and_then(Value::as_str).unwrap_or("");
    if norm(arr_title) != norm(&ours.title) {
        out.push(format!("title: arr {arr_title:?} vs {:?}", ours.title));
    }
    if is_movie {
        let y = info.get("year").and_then(Value::as_u64).filter(|y| *y > 0);
        if y != ours.year.map(u64::from) {
            out.push("year".into());
        }
    } else if ours.kind == MediaKind::Episode {
        let s = info.get("seasonNumber").and_then(Value::as_u64);
        if s != ours.season.map(u64::from) {
            out.push("season".into());
        }
        let e: Vec<u64> = info
            .get("episodeNumbers")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_u64).collect())
            .unwrap_or_default();
        let mine: Vec<u64> = ours.episodes.iter().map(|n| u64::from(*n)).collect();
        if e != mine {
            out.push("episodes".into());
        }
    }
    let qid = info.pointer("/quality/quality/id").and_then(Value::as_i64);
    // Radarr numbers remux differently from Sonarr.
    let app = if is_movie { App::Radarr } else { App::Sonarr };
    let ours_id = ours
        .quality
        .and_then(|q| table_entry(app, q.name))
        .map_or(0, |q| q.id);
    if qid.unwrap_or(0) != ours_id {
        out.push("quality".into());
    }
    let group = info
        .get("releaseGroup")
        .and_then(Value::as_str)
        .filter(|g| !g.is_empty());
    if group.map(str::to_ascii_lowercase) != ours.group.as_ref().map(|g| g.to_ascii_lowercase()) {
        out.push("group".into());
    }
    let ver = info
        .pointer("/quality/revision/version")
        .and_then(Value::as_u64)
        .unwrap_or(1);
    if ver != u64::from(ours.revision.version) {
        out.push("revision".into());
    }
    out
}
