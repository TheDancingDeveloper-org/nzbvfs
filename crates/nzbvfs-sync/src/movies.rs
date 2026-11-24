//! Per-movie ownership planning, read-only (WI-4542, S7).
//!
//! Mirrors the episode rule: a movie monitored on both Radarr instances is
//! resolved to one owner, disk when it holds a file, otherwise nzb. This
//! module only plans. It is built on [`MovieReadApi`], which has no write
//! methods, and nothing calls it unless the sync master flag is on.

use std::collections::BTreeMap;

use nzbvfs_arr::{ArrError, RadarrApi};
use serde_json::Value;

use crate::plan::PlanningError;

/// The GET-only slice of the Radarr client.
pub trait MovieReadApi {
    fn list_movies(&self) -> Result<Vec<Value>, ArrError>;
}

impl<T: RadarrApi + ?Sized> MovieReadApi for T {
    fn list_movies(&self) -> Result<Vec<Value>, ArrError> {
        RadarrApi::list_movies(self)
    }
}

/// Unmonitor `side`'s copy of a movie monitored on both sides.
#[derive(Debug, Clone, PartialEq)]
pub struct MovieAction {
    pub side: &'static str,
    pub owner: &'static str,
    pub key: String,
    pub title: String,
    pub resource: Value,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct MoviePlan {
    /// Keys of movies present on both instances.
    pub shared: Vec<String>,
    pub actions: Vec<MovieAction>,
}

fn int(v: &Value, f: &str) -> i64 {
    v.get(f).and_then(Value::as_i64).unwrap_or(0)
}
fn flag(v: &Value, f: &str) -> bool {
    v.get(f).and_then(Value::as_bool).unwrap_or(false)
}

/// Stable cross-instance identity: TMDB id, then IMDB id, then local id.
pub fn movie_key(m: &Value) -> String {
    let tmdb = int(m, "tmdbId");
    if tmdb != 0 {
        return format!("tmdb:{tmdb}");
    }
    if let Some(i) = m
        .get("imdbId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return format!("imdb:{i}");
    }
    format!("id:{}", int(m, "id"))
}

fn index<'a>(
    movies: &'a [Value],
    side: &str,
) -> Result<BTreeMap<String, &'a Value>, PlanningError> {
    let mut out: BTreeMap<String, &Value> = BTreeMap::new();
    for m in movies {
        let key = movie_key(m);
        if let Some(prev) = out.get(&key) {
            return Err(PlanningError(format!(
                "{side} instance lists {key} twice (ids {} and {}); refusing to guess",
                int(prev, "id"),
                int(m, "id")
            )));
        }
        out.insert(key, m);
    }
    Ok(out)
}

pub fn plan_movies(disk: &[Value], nzb: &[Value]) -> Result<MoviePlan, PlanningError> {
    let disk = index(disk, "disk")?;
    let nzb = index(nzb, "nzb")?;
    let mut plan = MoviePlan::default();
    for (key, n) in &nzb {
        let Some(d) = disk.get(key) else { continue };
        plan.shared.push(key.clone());
        if !(flag(d, "monitored") && flag(n, "monitored")) {
            continue;
        }
        let (side, owner, resource) = if flag(d, "hasFile") {
            ("nzb", "disk", *n)
        } else {
            ("disk", "nzb", *d)
        };
        let title = d
            .get("title")
            .and_then(Value::as_str)
            .or_else(|| n.get("title").and_then(Value::as_str))
            .unwrap_or("");
        plan.actions.push(MovieAction {
            side,
            owner,
            key: key.clone(),
            title: title.to_string(),
            resource: resource.clone(),
        });
    }
    Ok(plan)
}

#[derive(Debug)]
pub enum MovieSyncError {
    Arr(ArrError),
    Planning(PlanningError),
}

impl std::fmt::Display for MovieSyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Arr(e) => write!(f, "{e}"),
            Self::Planning(e) => write!(f, "{e}"),
        }
    }
}
impl std::error::Error for MovieSyncError {}

/// One dry-run cycle: two GETs and a plan. Nothing is written or logged as
/// applied; the caller decides what to do with the plan.
pub fn plan_movie_dry_run(
    disk: &dyn MovieReadApi,
    nzb: &dyn MovieReadApi,
) -> Result<MoviePlan, MovieSyncError> {
    let d = disk.list_movies().map_err(MovieSyncError::Arr)?;
    let n = nzb.list_movies().map_err(MovieSyncError::Arr)?;
    plan_movies(&d, &n).map_err(MovieSyncError::Planning)
}
