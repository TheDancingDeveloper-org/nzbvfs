//! Typed Sonarr/Radarr `qualityprofile` and `qualitydefinition` resources.

use crate::language::Language;
use serde_json::Value;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileError(pub String);

impl fmt::Display for ProfileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "quality profile: {}", self.0)
    }
}

impl std::error::Error for ProfileError {}

fn bad(what: &str) -> ProfileError {
    ProfileError(what.to_string())
}

/// One quality inside a profile. `position` counts from the lowest quality
/// (the arr returns items lowest first); qualities inside a group are
/// ordered within the group's slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileQuality {
    pub quality_id: i64,
    pub name: String,
    pub allowed: bool,
    pub position: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualityProfile {
    pub id: i64,
    pub name: String,
    pub qualities: Vec<ProfileQuality>,
    /// Radarr (and Sonarr v3) profiles carry one language; v4+ Sonarr does not.
    pub language: Option<Language>,
}

impl QualityProfile {
    /// From one element of `GET /api/v3/qualityprofile`.
    pub fn from_json(v: &Value) -> Result<Self, ProfileError> {
        let id = v
            .get("id")
            .and_then(Value::as_i64)
            .ok_or_else(|| bad("missing id"))?;
        let name = v
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| bad("missing name"))?
            .to_string();
        let items = v
            .get("items")
            .and_then(Value::as_array)
            .ok_or_else(|| bad("missing items"))?;
        let mut qualities = Vec::new();
        for item in items {
            collect(
                item,
                item.get("allowed").and_then(Value::as_bool),
                &mut qualities,
            )?;
        }
        let language = v
            .pointer("/language/name")
            .and_then(Value::as_str)
            .and_then(Language::from_name);
        Ok(Self {
            id,
            name,
            qualities,
            language,
        })
    }

    pub fn from_json_list(list: &[Value]) -> Result<Vec<Self>, ProfileError> {
        list.iter().map(Self::from_json).collect()
    }

    pub fn position_of(&self, quality_id: i64) -> Option<usize> {
        self.qualities
            .iter()
            .find(|q| q.quality_id == quality_id)
            .map(|q| q.position)
    }

    pub fn is_allowed(&self, quality_id: i64) -> bool {
        self.qualities
            .iter()
            .any(|q| q.quality_id == quality_id && q.allowed)
    }

    /// Positions of the lowest and highest allowed quality.
    pub fn allowed_range(&self) -> Option<(usize, usize)> {
        let mut it = self
            .qualities
            .iter()
            .filter(|q| q.allowed)
            .map(|q| q.position);
        let first = it.next()?;
        Some(it.fold((first, first), |(lo, hi), p| (lo.min(p), hi.max(p))))
    }
}

fn collect(
    item: &Value,
    group_allowed: Option<bool>,
    out: &mut Vec<ProfileQuality>,
) -> Result<(), ProfileError> {
    let allowed = item
        .get("allowed")
        .and_then(Value::as_bool)
        .or(group_allowed)
        .unwrap_or(false);
    if let Some(q) = item.get("quality").filter(|q| q.is_object()) {
        let quality_id = q
            .get("id")
            .and_then(Value::as_i64)
            .ok_or_else(|| bad("quality without id"))?;
        let name = q
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        out.push(ProfileQuality {
            quality_id,
            name,
            allowed,
            position: out.len(),
        });
        return Ok(());
    }
    // A group: its members inherit the group's `allowed`.
    if let Some(members) = item.get("items").and_then(Value::as_array) {
        for m in members {
            collect(m, Some(allowed), out)?;
        }
        return Ok(());
    }
    Err(bad("item is neither a quality nor a group"))
}

/// One element of `GET /api/v3/qualitydefinition`. Sizes are MB per minute
/// of runtime, as the arrs hold them. `max_mb_per_min` is `None` for
/// unlimited (the arrs send null or 0).
#[derive(Debug, Clone, PartialEq)]
pub struct QualityDefinition {
    pub quality_id: i64,
    pub min_mb_per_min: f64,
    pub max_mb_per_min: Option<f64>,
}

pub fn parse_definitions(list: &[Value]) -> Result<Vec<QualityDefinition>, ProfileError> {
    list.iter()
        .map(|v| {
            let quality_id = v
                .pointer("/quality/id")
                .and_then(Value::as_i64)
                .ok_or_else(|| bad("definition without quality id"))?;
            let min = v.get("minSize").and_then(Value::as_f64).unwrap_or(0.0);
            let max = v
                .get("maxSize")
                .and_then(Value::as_f64)
                .filter(|m| *m > 0.0);
            Ok(QualityDefinition {
                quality_id,
                min_mb_per_min: min,
                max_mb_per_min: max,
            })
        })
        .collect()
}
