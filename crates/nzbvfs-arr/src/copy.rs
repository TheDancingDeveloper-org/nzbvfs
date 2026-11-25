//! Copy settings from the existing ("disk") arr to the nzb arr (WI-4550, design 4.6).
//!
//! On request only: every kind is off in [`CopyOptions::default`]. The source is
//! only ever read; the target gets creates (and one naming PUT). A run is
//! idempotent: items are matched by name, so a second run creates nothing.
//! Whatever cannot be copied is named in the [`CopyReport`], never dropped
//! silently. The planning is pure and the transport sits behind [`SettingsApi`].

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

use crate::{ArrError, SonarrV3, Written};

/// The calls the copy needs. [`SonarrV3`] implements it; tests use a fake.
pub trait SettingsApi {
    fn list_custom_formats(&self) -> Result<Vec<Value>, ArrError>;
    fn list_quality_profiles(&self) -> Result<Vec<Value>, ArrError>;
    fn list_indexers(&self) -> Result<Vec<Value>, ArrError>;
    fn get_naming(&self) -> Result<Value, ArrError>;
    fn create_custom_format(&self, body: &Value) -> Result<Written<Value>, ArrError>;
    fn create_quality_profile(&self, body: &Value) -> Result<Written<Value>, ArrError>;
    fn create_indexer(&self, body: &Value) -> Result<Written<Value>, ArrError>;
    fn put_naming(&self, body: &Value) -> Result<Written<Value>, ArrError>;
    /// True when this handle may send writes (the gate is open).
    fn writes_allowed(&self) -> bool;
}

impl SettingsApi for SonarrV3 {
    fn list_custom_formats(&self) -> Result<Vec<Value>, ArrError> {
        self.custom_formats()
    }
    fn list_quality_profiles(&self) -> Result<Vec<Value>, ArrError> {
        self.quality_profiles()
    }
    fn list_indexers(&self) -> Result<Vec<Value>, ArrError> {
        self.indexers()
    }
    fn get_naming(&self) -> Result<Value, ArrError> {
        self.naming()
    }
    fn create_custom_format(&self, body: &Value) -> Result<Written<Value>, ArrError> {
        self.write_object("POST", "/customformat", Some(body))
    }
    fn create_quality_profile(&self, body: &Value) -> Result<Written<Value>, ArrError> {
        self.write_object("POST", "/qualityprofile", Some(body))
    }
    fn create_indexer(&self, body: &Value) -> Result<Written<Value>, ArrError> {
        self.write_object("POST", "/indexer", Some(body))
    }
    fn put_naming(&self, body: &Value) -> Result<Written<Value>, ArrError> {
        let id = body.get("id").and_then(Value::as_i64).unwrap_or(1);
        self.write_object("PUT", &format!("/config/naming/{id}"), Some(body))
    }
    fn writes_allowed(&self) -> bool {
        SonarrV3::writes_allowed(self)
    }
}

/// What to copy. Everything is off by default: copying is on request only.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CopyOptions {
    pub custom_formats: bool,
    pub quality_profiles: bool,
    pub indexers: bool,
    pub naming: bool,
}

impl CopyOptions {
    pub fn all() -> Self {
        Self {
            custom_formats: true,
            quality_profiles: true,
            indexers: true,
            naming: true,
        }
    }
    fn any(&self) -> bool {
        self.custom_formats || self.quality_profiles || self.indexers || self.naming
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    CustomFormat,
    QualityProfile,
    Indexer,
    Naming,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Created,
    /// Already on the target (same name, or naming already equal). Not touched.
    Exists,
    /// Could not be copied; the reason is for the operator.
    Skipped(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportItem {
    pub kind: Kind,
    pub name: String,
    pub outcome: Outcome,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CopyReport {
    pub items: Vec<ReportItem>,
}

impl CopyReport {
    fn push(&mut self, kind: Kind, name: impl Into<String>, outcome: Outcome) {
        self.items.push(ReportItem {
            kind,
            name: name.into(),
            outcome,
        });
    }
    pub fn created(&self) -> usize {
        self.count(|o| matches!(o, Outcome::Created))
    }
    pub fn existing(&self) -> usize {
        self.count(|o| matches!(o, Outcome::Exists))
    }
    pub fn skipped(&self) -> Vec<&ReportItem> {
        self.items
            .iter()
            .filter(|i| matches!(i.outcome, Outcome::Skipped(_)))
            .collect()
    }
    fn count(&self, f: impl Fn(&Outcome) -> bool) -> usize {
        self.items.iter().filter(|i| f(&i.outcome)).count()
    }
}

fn name_of(v: &Value) -> Option<&str> {
    v.get("name").and_then(Value::as_str)
}

fn id_of(v: &Value) -> Option<i64> {
    v.get("id").and_then(Value::as_i64)
}

fn without_id(v: &Value) -> Value {
    let mut out = v.clone();
    if let Some(o) = out.as_object_mut() {
        o.remove("id");
    }
    out
}

/// True when a field value is an arr-masked secret (all asterisks).
fn is_masked(v: &Value) -> bool {
    v.as_str()
        .is_some_and(|s| !s.is_empty() && s.chars().all(|c| c == '*'))
}

/// Indexer body for the target: no id, no tags or download client (those ids
/// belong to the source instance). `Err` names why it cannot be copied.
pub fn indexer_for_target(src: &Value) -> Result<Value, String> {
    if let Some(fields) = src.get("fields").and_then(Value::as_array) {
        for f in fields {
            if f.get("value").is_some_and(is_masked) {
                let n = f.get("name").and_then(Value::as_str).unwrap_or("?");
                return Err(format!(
                    "secret field {n:?} is masked by the source arr; add this indexer by hand"
                ));
            }
        }
    }
    let mut out = without_id(src);
    if let Some(o) = out.as_object_mut() {
        o.insert("tags".into(), Value::Array(vec![]));
        o.insert("downloadClientId".into(), Value::from(0));
    }
    Ok(out)
}

/// Quality profile body for the target. Custom-format scores are re-pointed
/// by format name from the source's ids to the target's ids; a target format
/// the profile does not mention is added at score 0. `Err` when a scored
/// format is not on the target (it was not copied).
pub fn profile_for_target(
    src: &Value,
    src_format_names: &BTreeMap<i64, String>,
    target_format_ids: &BTreeMap<String, i64>,
) -> Result<Value, String> {
    let mut out = without_id(src);
    let mut items: Vec<Value> = vec![];
    let mut seen: BTreeSet<i64> = BTreeSet::new();
    if let Some(list) = src.get("formatItems").and_then(Value::as_array) {
        for fi in list {
            let sid = fi.get("format").and_then(Value::as_i64).unwrap_or(-1);
            let score = fi.get("score").and_then(Value::as_i64).unwrap_or(0);
            let fname = fi.get("name").and_then(Value::as_str).map(str::to_string);
            let name = src_format_names.get(&sid).cloned().or(fname);
            let Some(name) = name else {
                return Err(format!("custom format id {sid} is unknown on the source"));
            };
            let Some(&tid) = target_format_ids.get(&name) else {
                if score == 0 {
                    continue;
                }
                return Err(format!(
                    "scores custom format {name:?}, which is not on the target"
                ));
            };
            seen.insert(tid);
            let mut m = Map::new();
            m.insert("format".into(), Value::from(tid));
            m.insert("name".into(), Value::from(name));
            m.insert("score".into(), Value::from(score));
            items.push(Value::Object(m));
        }
    }
    for (name, &tid) in target_format_ids {
        if !seen.contains(&tid) {
            let mut m = Map::new();
            m.insert("format".into(), Value::from(tid));
            m.insert("name".into(), Value::from(name.clone()));
            m.insert("score".into(), Value::from(0));
            items.push(Value::Object(m));
        }
    }
    if let Some(o) = out.as_object_mut() {
        o.insert("formatItems".into(), Value::Array(items));
    }
    Ok(out)
}

/// Naming body for the target: the source's values for the keys both versions
/// have, on the target's own id. Keys only the source has (a v4/v5 difference)
/// are returned so they can be reported.
pub fn naming_for_target(src: &Value, tgt: &Value) -> (Value, Vec<String>) {
    let mut out = tgt.clone();
    let mut dropped = vec![];
    if let (Some(s), Some(o)) = (src.as_object(), out.as_object_mut()) {
        for (k, v) in s {
            if k == "id" {
                continue;
            }
            if o.contains_key(k) {
                o.insert(k.clone(), v.clone());
            } else {
                dropped.push(k.clone());
            }
        }
    }
    (out, dropped)
}

/// Copy the requested kinds from `source` to `target`. Never writes to the
/// source: refuses to run when the source's gate is open.
pub fn copy_settings<S: SettingsApi, T: SettingsApi>(
    source: &S,
    target: &T,
    opts: CopyOptions,
) -> Result<CopyReport, ArrError> {
    let mut report = CopyReport::default();
    if !opts.any() {
        return Ok(report);
    }
    if source.writes_allowed() {
        return Err(ArrError::Version(
            "refusing to copy: the source instance's write gate is open".into(),
        ));
    }

    // Custom formats come first: profiles score them by id.
    let need_formats = opts.custom_formats || opts.quality_profiles;
    let src_formats = if need_formats {
        source.list_custom_formats()?
    } else {
        vec![]
    };
    let mut tgt_ids: BTreeMap<String, i64> = BTreeMap::new();
    if need_formats {
        for f in target.list_custom_formats()? {
            if let (Some(n), Some(i)) = (name_of(&f), id_of(&f)) {
                tgt_ids.insert(n.to_string(), i);
            }
        }
    }
    if opts.custom_formats {
        for f in &src_formats {
            let Some(name) = name_of(f) else { continue };
            if tgt_ids.contains_key(name) {
                report.push(Kind::CustomFormat, name, Outcome::Exists);
                continue;
            }
            match target.create_custom_format(&without_id(f))? {
                Written::Applied(v) => {
                    if let Some(i) = id_of(&v) {
                        tgt_ids.insert(name.to_string(), i);
                    }
                    report.push(Kind::CustomFormat, name, Outcome::Created);
                }
                Written::Skipped => report.push(
                    Kind::CustomFormat,
                    name,
                    Outcome::Skipped("target write gate is closed".into()),
                ),
            }
        }
    }

    if opts.quality_profiles {
        let names: BTreeMap<i64, String> = src_formats
            .iter()
            .filter_map(|f| Some((id_of(f)?, name_of(f)?.to_string())))
            .collect();
        let existing: BTreeSet<String> = target
            .list_quality_profiles()?
            .iter()
            .filter_map(|p| name_of(p).map(str::to_string))
            .collect();
        for p in source.list_quality_profiles()? {
            let Some(name) = name_of(&p).map(str::to_string) else {
                continue;
            };
            if existing.contains(&name) {
                report.push(Kind::QualityProfile, name, Outcome::Exists);
                continue;
            }
            match profile_for_target(&p, &names, &tgt_ids) {
                Err(why) => report.push(Kind::QualityProfile, name, Outcome::Skipped(why)),
                Ok(body) => match target.create_quality_profile(&body)? {
                    Written::Applied(_) => {
                        report.push(Kind::QualityProfile, name, Outcome::Created)
                    }
                    Written::Skipped => report.push(
                        Kind::QualityProfile,
                        name,
                        Outcome::Skipped("target write gate is closed".into()),
                    ),
                },
            }
        }
    }

    if opts.indexers {
        let existing: BTreeSet<String> = target
            .list_indexers()?
            .iter()
            .filter_map(|p| name_of(p).map(str::to_string))
            .collect();
        for ix in source.list_indexers()? {
            let Some(name) = name_of(&ix).map(str::to_string) else {
                continue;
            };
            if existing.contains(&name) {
                report.push(Kind::Indexer, name, Outcome::Exists);
                continue;
            }
            match indexer_for_target(&ix) {
                Err(why) => report.push(Kind::Indexer, name, Outcome::Skipped(why)),
                Ok(body) => match target.create_indexer(&body)? {
                    Written::Applied(_) => report.push(Kind::Indexer, name, Outcome::Created),
                    Written::Skipped => report.push(
                        Kind::Indexer,
                        name,
                        Outcome::Skipped("target write gate is closed".into()),
                    ),
                },
            }
        }
    }

    if opts.naming {
        let src_n = source.get_naming()?;
        let tgt_n = target.get_naming()?;
        let (body, dropped) = naming_for_target(&src_n, &tgt_n);
        let note = if dropped.is_empty() {
            None
        } else {
            Some(format!(
                "not on the target's version, left out: {}",
                dropped.join(", ")
            ))
        };
        if body == tgt_n {
            report.push(Kind::Naming, "naming", Outcome::Exists);
        } else {
            match target.put_naming(&body)? {
                Written::Applied(_) => report.push(Kind::Naming, "naming", Outcome::Created),
                Written::Skipped => report.push(
                    Kind::Naming,
                    "naming",
                    Outcome::Skipped("target write gate is closed".into()),
                ),
            }
        }
        if let Some(n) = note {
            report.push(
                Kind::Naming,
                "naming (version difference)",
                Outcome::Skipped(n),
            );
        }
    }
    Ok(report)
}
