//! Copy settings from the existing ("disk") arr to the nzb arr (WI-4550, design 4.6).
//!
//! On request only: every kind is off in [`CopyOptions::default`]. The source is
//! only ever read; the target gets creates (and one naming PUT). A run is
//! idempotent: items are matched by name (trimmed, case-insensitive), so a second
//! run creates nothing. Whatever cannot be copied is named in the [`CopyReport`],
//! never dropped silently. The planning is pure and the transport sits behind
//! [`SettingsApi`].
//!
//! # Secrets
//!
//! A real arr returns indexer secret fields (`apiKey`, `password`, ...) masked as
//! `********`. Such an indexer is never created with the masked value. It is
//! listed in [`CopyReport::needs_secrets`] for the operator, unless the caller
//! supplies the value by indexer and field name in an [`IndexerSecrets`] map.
//! Secret values are never written into the report.
//!
//! # Calling it (nzbvfs-sync)
//!
//! The source is the existing instance, opened with [`Side::Disk`] (its gate is
//! closed, so it cannot be written); the target is the nzb instance, opened with
//! [`Side::Nzb`] (its gate is open):
//!
//! ```text
//! let source = SonarrV3::new(Instance::new("disk", disk_url, disk_key, Side::Disk));
//! let target = SonarrV3::new(Instance::new("nzb", nzb_url, nzb_key, Side::Nzb));
//! let opts = CopyOptions { quality_profiles: true, ..Default::default() }; // what the user asked for
//! let report = copy_settings_with_secrets(&source, &target, opts, &secrets)?;
//! ```
//!
//! Call it only from an explicit user request. [`copy_settings`] is the same
//! call with no supplied secrets. A refused run (source gate open, or source and
//! target the same instance) returns `Err` before any request is sent.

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
    /// Normalised base URL identifying the instance, for the same-instance guard.
    /// `None` when unknown; the guard only applies when both sides know theirs.
    fn identity(&self) -> Option<String> {
        None
    }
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
    fn identity(&self) -> Option<String> {
        Some(
            self.instance
                .base_url
                .trim_end_matches('/')
                .to_ascii_lowercase(),
        )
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

/// Secret values the caller supplies, keyed by (indexer name, field name), e.g.
/// `("NZBgeek", "apiKey")`. Indexer names match like every other name.
pub type IndexerSecrets = BTreeMap<(String, String), String>;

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

/// An indexer the operator must add by hand: its secret fields are masked on the
/// source and no value was supplied. Carries field names only, never values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NeedsSecrets {
    pub name: String,
    pub implementation: String,
    pub fields: Vec<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CopyReport {
    pub items: Vec<ReportItem>,
    /// Indexers skipped because a secret field is masked and none was supplied.
    pub needs_secrets: Vec<NeedsSecrets>,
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

/// Match key for names: trimmed and lowercased.
fn norm(name: &str) -> String {
    name.trim().to_lowercase()
}

fn name_of(v: &Value) -> Option<&str> {
    v.get("name").and_then(Value::as_str)
}

fn id_of(v: &Value) -> Option<i64> {
    v.get("id").and_then(Value::as_i64)
}

fn str_of(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(Value::as_str)
        .unwrap_or("?")
        .to_string()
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

/// Maps a write result to its outcome. `Err` carries what to report.
fn write_outcome<T>(r: Result<Written<T>, ArrError>) -> Result<T, Outcome> {
    match r {
        Ok(Written::Applied(v)) => Ok(v),
        Ok(Written::Skipped) => Err(Outcome::Skipped("target write gate is closed".into())),
        Err(e) => Err(Outcome::Skipped(format!("write failed: {e}"))),
    }
}

/// Indexer body for the target: no id, no tags or download client (those ids
/// belong to the source instance). Each masked secret field takes its value from
/// `supplied` (keyed by field name); a masked field with no supplied value is
/// never sent. `Err` lists those fields.
pub fn indexer_for_target(
    src: &Value,
    supplied: &BTreeMap<String, String>,
) -> Result<Value, Vec<String>> {
    let mut out = without_id(src);
    let mut missing = vec![];
    if let Some(fields) = out.get_mut("fields").and_then(Value::as_array_mut) {
        for f in fields.iter_mut() {
            if !f.get("value").is_some_and(is_masked) {
                continue;
            }
            let fname = str_of(f, "name");
            match supplied.get(&fname) {
                Some(v) => f["value"] = Value::from(v.clone()),
                None => missing.push(fname),
            }
        }
    }
    if !missing.is_empty() {
        return Err(missing);
    }
    if let Some(o) = out.as_object_mut() {
        o.insert("tags".into(), Value::Array(vec![]));
        o.insert("downloadClientId".into(), Value::from(0));
    }
    Ok(out)
}

/// Quality profile body for the target. Custom-format scores are re-pointed
/// by format name from the source's ids to the target's ids; a target format
/// the profile does not mention is added at score 0. `target_formats` maps a
/// normalised format name to the target's (id, display name). `Err` when a
/// scored format is not on the target (it was not copied).
pub fn profile_for_target(
    src: &Value,
    src_format_names: &BTreeMap<i64, String>,
    target_formats: &BTreeMap<String, (i64, String)>,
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
            let Some((tid, tname)) = target_formats.get(&norm(&name)) else {
                if score == 0 {
                    continue;
                }
                return Err(format!(
                    "scores custom format {name:?}, which is not on the target"
                ));
            };
            seen.insert(*tid);
            let mut m = Map::new();
            m.insert("format".into(), Value::from(*tid));
            m.insert("name".into(), Value::from(tname.clone()));
            m.insert("score".into(), Value::from(score));
            items.push(Value::Object(m));
        }
    }
    for (tid, tname) in target_formats.values() {
        if !seen.contains(tid) {
            let mut m = Map::new();
            m.insert("format".into(), Value::from(*tid));
            m.insert("name".into(), Value::from(tname.clone()));
            m.insert("score".into(), Value::from(0));
            items.push(Value::Object(m));
        }
    }
    if let Some(o) = out.as_object_mut() {
        o.insert("formatItems".into(), Value::Array(items));
    }
    Ok(out)
}

fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Naming body for the target: the source's value for each key both versions
/// have, on the target's own id. A key the target lacks (renamed or removed on
/// that version), or one whose JSON type differs on the target, keeps the
/// target's value and is returned, named, so it can be reported.
pub fn naming_for_target(src: &Value, tgt: &Value) -> (Value, Vec<String>) {
    let mut out = tgt.clone();
    let mut left_out = vec![];
    if let (Some(s), Some(o)) = (src.as_object(), out.as_object_mut()) {
        for (k, v) in s {
            if k == "id" {
                continue;
            }
            match o.get(k).cloned() {
                None => left_out.push(format!("{k} (not on the target's version)")),
                Some(t) if json_kind(&t) != json_kind(v) => left_out.push(format!(
                    "{k} ({} on the source, {} on the target)",
                    json_kind(v),
                    json_kind(&t)
                )),
                Some(_) => {
                    o.insert(k.clone(), v.clone());
                }
            }
        }
    }
    (out, left_out)
}

/// Copy the requested kinds from `source` to `target`, with no secret values
/// supplied: indexers with masked secrets are listed in
/// [`CopyReport::needs_secrets`]. See [`copy_settings_with_secrets`].
pub fn copy_settings<S: SettingsApi, T: SettingsApi>(
    source: &S,
    target: &T,
    opts: CopyOptions,
) -> Result<CopyReport, ArrError> {
    copy_settings_with_secrets(source, target, opts, &IndexerSecrets::new())
}

/// Copy the requested kinds from `source` to `target`, filling masked indexer
/// secrets from `secrets`. Never writes to the source: refuses to run when the
/// source's gate is open, or when source and target are the same instance.
/// Per-item write failures are reported and do not stop the run.
pub fn copy_settings_with_secrets<S: SettingsApi, T: SettingsApi>(
    source: &S,
    target: &T,
    opts: CopyOptions,
    secrets: &IndexerSecrets,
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
    if let (Some(s), Some(t)) = (source.identity(), target.identity())
        && s == t
    {
        return Err(ArrError::Version(
            "refusing to copy: source and target are the same instance".into(),
        ));
    }

    // Custom formats come first: profiles score them by id.
    let need_formats = opts.custom_formats || opts.quality_profiles;
    let src_formats = if need_formats {
        source.list_custom_formats()?
    } else {
        vec![]
    };
    let mut tgt_formats: BTreeMap<String, (i64, String)> = BTreeMap::new();
    if need_formats {
        for f in target.list_custom_formats()? {
            if let (Some(n), Some(i)) = (name_of(&f), id_of(&f)) {
                tgt_formats.insert(norm(n), (i, n.to_string()));
            }
        }
    }
    if opts.custom_formats {
        for f in &src_formats {
            let Some(name) = name_of(f) else { continue };
            let key = norm(name);
            if tgt_formats.contains_key(&key) {
                report.push(Kind::CustomFormat, name, Outcome::Exists);
                continue;
            }
            match write_outcome(target.create_custom_format(&without_id(f))) {
                Ok(v) => {
                    if let Some(i) = id_of(&v) {
                        tgt_formats.insert(key, (i, name.to_string()));
                    }
                    report.push(Kind::CustomFormat, name, Outcome::Created);
                }
                Err(o) => report.push(Kind::CustomFormat, name, o),
            }
        }
    }

    if opts.quality_profiles {
        let names: BTreeMap<i64, String> = src_formats
            .iter()
            .filter_map(|f| Some((id_of(f)?, name_of(f)?.to_string())))
            .collect();
        let mut existing: BTreeSet<String> = target
            .list_quality_profiles()?
            .iter()
            .filter_map(|p| name_of(p).map(norm))
            .collect();
        for p in source.list_quality_profiles()? {
            let Some(name) = name_of(&p).map(str::to_string) else {
                continue;
            };
            let key = norm(&name);
            if existing.contains(&key) {
                report.push(Kind::QualityProfile, name, Outcome::Exists);
                continue;
            }
            match profile_for_target(&p, &names, &tgt_formats) {
                Err(why) => report.push(Kind::QualityProfile, name, Outcome::Skipped(why)),
                Ok(body) => match write_outcome(target.create_quality_profile(&body)) {
                    Ok(_) => {
                        existing.insert(key);
                        report.push(Kind::QualityProfile, name, Outcome::Created);
                    }
                    Err(o) => report.push(Kind::QualityProfile, name, o),
                },
            }
        }
    }

    if opts.indexers {
        let mut existing: BTreeSet<String> = target
            .list_indexers()?
            .iter()
            .filter_map(|p| name_of(p).map(norm))
            .collect();
        for ix in source.list_indexers()? {
            let Some(name) = name_of(&ix).map(str::to_string) else {
                continue;
            };
            let key = norm(&name);
            if existing.contains(&key) {
                report.push(Kind::Indexer, name, Outcome::Exists);
                continue;
            }
            let supplied: BTreeMap<String, String> = secrets
                .iter()
                .filter(|((n, _), _)| norm(n) == key)
                .map(|((_, f), v)| (f.clone(), v.clone()))
                .collect();
            match indexer_for_target(&ix, &supplied) {
                Err(missing) => {
                    report.push(
                        Kind::Indexer,
                        name.clone(),
                        Outcome::Skipped(format!(
                            "secret fields are masked by the source: {}; add them by hand",
                            missing.join(", ")
                        )),
                    );
                    report.needs_secrets.push(NeedsSecrets {
                        name,
                        implementation: str_of(&ix, "implementation"),
                        fields: missing,
                    });
                }
                Ok(body) => match write_outcome(target.create_indexer(&body)) {
                    Ok(_) => {
                        existing.insert(key);
                        report.push(Kind::Indexer, name, Outcome::Created);
                    }
                    Err(o) => report.push(Kind::Indexer, name, o),
                },
            }
        }
    }

    if opts.naming {
        let src_n = source.get_naming()?;
        let tgt_n = target.get_naming()?;
        let (body, left_out) = naming_for_target(&src_n, &tgt_n);
        if body == tgt_n {
            report.push(Kind::Naming, "naming", Outcome::Exists);
        } else {
            match write_outcome(target.put_naming(&body)) {
                Ok(_) => report.push(Kind::Naming, "naming", Outcome::Created),
                Err(o) => report.push(Kind::Naming, "naming", o),
            }
        }
        if !left_out.is_empty() {
            report.push(
                Kind::Naming,
                "naming (version difference)",
                Outcome::Skipped(format!(
                    "not copied, differs on the target's version: {}",
                    left_out.join(", ")
                )),
            );
        }
    }
    Ok(report)
}
