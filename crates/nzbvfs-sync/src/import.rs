//! Library import planner: a pure diff of the disk library against the nzb
//! library (WI-4942, design `library-import-2026-11-29.md` §3 step 1).
//!
//! No I/O. The caller lists both instances and both quality-profile sets and
//! passes them in. The planner returns what to add, what is already present,
//! and what is blocked. It writes nothing and calls nothing.

use std::collections::{HashMap, HashSet};

use serde_json::Value;

/// One disk title to create on the nzb arr, monitored and without a search.
#[derive(Debug, Clone, PartialEq)]
pub struct ToAdd {
    pub title: String,
    pub tvdb_id: i64,
    pub tmdb_id: i64,
    /// The nzb quality profile id whose name matches the disk profile's name.
    pub profile_id: i64,
    pub root_folder: String,
}

/// A disk title the nzb arr already holds, matched by tvdbId or tmdbId.
#[derive(Debug, Clone, PartialEq)]
pub struct AlreadyPresent {
    pub title: String,
    pub tvdb_id: i64,
    pub tmdb_id: i64,
}

/// Why a disk title cannot be imported yet.
#[derive(Debug, Clone, PartialEq)]
pub enum BlockReason {
    /// The disk profile has no nzb profile of the same name (trimmed,
    /// case-insensitive). Nothing is guessed.
    NoNzbProfile { disk_profile: String },
    /// The title points at a disk profile id the disk instance does not list.
    UnknownDiskProfile { disk_profile_id: i64 },
    /// Neither tvdbId nor tmdbId is set, so the title cannot be matched or added.
    NoId,
}

/// A disk title held back, with the reason.
#[derive(Debug, Clone, PartialEq)]
pub struct Blocked {
    pub title: String,
    pub tvdb_id: i64,
    pub tmdb_id: i64,
    pub reason: BlockReason,
}

/// The result of one plan. Each disk title lands in exactly one bucket, and
/// each bucket keeps the disk input order.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ImportPlan {
    pub to_add: Vec<ToAdd>,
    pub already_present: Vec<AlreadyPresent>,
    pub blocked: Vec<Blocked>,
}

/// Plan the import of disk series or movies onto the nzb instance.
///
/// `disk` and `nzb` are arr series or movie records (both use `title`,
/// `tvdbId` and `tmdbId`). `disk` titles carry `qualityProfileId`; the two
/// profile slices carry `id` and `name`. `nzb_root_folder` is copied onto each
/// [`ToAdd`].
///
/// Matching: a disk title is present on nzb when its tvdbId equals an nzb
/// tvdbId, or its tmdbId equals an nzb tmdbId. Zero ids never match. Profile
/// names match after trimming and lowercasing, as `copy.rs` does. When two nzb
/// profiles share a name, the first one listed wins.
pub fn plan_import(
    disk: &[Value],
    nzb: &[Value],
    disk_profiles: &[Value],
    nzb_profiles: &[Value],
    nzb_root_folder: &str,
) -> ImportPlan {
    let nzb_tvdb: HashSet<i64> = nzb
        .iter()
        .map(|v| int(v, "tvdbId"))
        .filter(|&i| i != 0)
        .collect();
    let nzb_tmdb: HashSet<i64> = nzb
        .iter()
        .map(|v| int(v, "tmdbId"))
        .filter(|&i| i != 0)
        .collect();

    let disk_names: HashMap<i64, String> = disk_profiles
        .iter()
        .filter_map(|p| Some((p.get("id")?.as_i64()?, str_field(p, "name"))))
        .collect();

    let mut nzb_by_name: HashMap<String, i64> = HashMap::new();
    for p in nzb_profiles {
        if let Some(id) = p.get("id").and_then(Value::as_i64) {
            nzb_by_name.entry(norm(&str_field(p, "name"))).or_insert(id);
        }
    }

    let mut plan = ImportPlan::default();
    for d in disk {
        let title = str_field(d, "title");
        let tvdb_id = int(d, "tvdbId");
        let tmdb_id = int(d, "tmdbId");

        if tvdb_id == 0 && tmdb_id == 0 {
            plan.blocked.push(Blocked {
                title,
                tvdb_id,
                tmdb_id,
                reason: BlockReason::NoId,
            });
            continue;
        }

        let present = (tvdb_id != 0 && nzb_tvdb.contains(&tvdb_id))
            || (tmdb_id != 0 && nzb_tmdb.contains(&tmdb_id));
        if present {
            plan.already_present.push(AlreadyPresent {
                title,
                tvdb_id,
                tmdb_id,
            });
            continue;
        }

        let disk_profile_id = int(d, "qualityProfileId");
        let Some(disk_profile) = disk_names.get(&disk_profile_id) else {
            plan.blocked.push(Blocked {
                title,
                tvdb_id,
                tmdb_id,
                reason: BlockReason::UnknownDiskProfile { disk_profile_id },
            });
            continue;
        };

        match nzb_by_name.get(&norm(disk_profile)) {
            Some(&profile_id) => plan.to_add.push(ToAdd {
                title,
                tvdb_id,
                tmdb_id,
                profile_id,
                root_folder: nzb_root_folder.to_string(),
            }),
            None => plan.blocked.push(Blocked {
                title,
                tvdb_id,
                tmdb_id,
                reason: BlockReason::NoNzbProfile {
                    disk_profile: disk_profile.clone(),
                },
            }),
        }
    }
    plan
}

/// Match key for profile names: trimmed and lowercased, as `copy.rs` does.
fn norm(name: &str) -> String {
    name.trim().to_lowercase()
}

fn int(v: &Value, field: &str) -> i64 {
    v.get(field).and_then(Value::as_i64).unwrap_or(0)
}

fn str_field(v: &Value, field: &str) -> String {
    v.get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// What a single disk title should come out as.
    #[derive(Debug)]
    enum Expect {
        Add { profile_id: i64 },
        Present,
        Blocked(BlockReason),
    }

    fn profiles() -> (Vec<Value>, Vec<Value>) {
        let disk = vec![
            json!({"id": 1, "name": "HD-1080p"}),
            json!({"id": 2, "name": "Any"}),
            json!({"id": 3, "name": "Ultra-HD"}),
        ];
        let nzb = vec![
            json!({"id": 10, "name": "  hd-1080P "}),
            json!({"id": 11, "name": "Any"}),
            json!({"id": 12, "name": "Other"}),
            json!({"id": 13, "name": "any"}),
        ];
        (disk, nzb)
    }

    #[test]
    fn table_one_title_per_outcome() {
        let (disk_profiles, nzb_profiles) = profiles();
        let cases: Vec<(&str, Value, Vec<Value>, Expect)> = vec![
            (
                "missing on nzb, profile matches by trimmed case-insensitive name",
                json!({"title": "A", "tvdbId": 100, "tmdbId": 0, "qualityProfileId": 1}),
                vec![],
                Expect::Add { profile_id: 10 },
            ),
            (
                "present by tvdbId",
                json!({"title": "B", "tvdbId": 200, "tmdbId": 0, "qualityProfileId": 2}),
                vec![json!({"title": "B", "tvdbId": 200, "tmdbId": 0})],
                Expect::Present,
            ),
            (
                "present by tmdbId when tvdbId differs",
                json!({"title": "C", "tvdbId": 300, "tmdbId": 9, "qualityProfileId": 2}),
                vec![json!({"title": "C", "tvdbId": 0, "tmdbId": 9})],
                Expect::Present,
            ),
            (
                "blocked: disk profile has no nzb profile of that name",
                json!({"title": "D", "tvdbId": 400, "tmdbId": 0, "qualityProfileId": 3}),
                vec![],
                Expect::Blocked(BlockReason::NoNzbProfile {
                    disk_profile: "Ultra-HD".into(),
                }),
            ),
            (
                "blocked: disk profile id is not listed on disk",
                json!({"title": "E", "tvdbId": 500, "tmdbId": 0, "qualityProfileId": 99}),
                vec![],
                Expect::Blocked(BlockReason::UnknownDiskProfile {
                    disk_profile_id: 99,
                }),
            ),
            (
                "blocked: no tvdbId and no tmdbId",
                json!({"title": "F", "tvdbId": 0, "tmdbId": 0, "qualityProfileId": 1}),
                vec![],
                Expect::Blocked(BlockReason::NoId),
            ),
        ];

        for (label, disk_title, nzb_items, expect) in cases {
            let plan = plan_import(
                &[disk_title],
                &nzb_items,
                &disk_profiles,
                &nzb_profiles,
                "/lib",
            );
            let placed = plan.to_add.len() + plan.already_present.len() + plan.blocked.len();
            assert_eq!(placed, 1, "{label}: one bucket per title");
            match expect {
                Expect::Add { profile_id } => {
                    assert_eq!(plan.to_add.len(), 1, "{label}");
                    assert_eq!(plan.to_add[0].profile_id, profile_id, "{label}");
                    assert_eq!(plan.to_add[0].root_folder, "/lib", "{label}");
                }
                Expect::Present => assert_eq!(plan.already_present.len(), 1, "{label}"),
                Expect::Blocked(reason) => {
                    assert_eq!(plan.blocked.len(), 1, "{label}");
                    assert_eq!(plan.blocked[0].reason, reason, "{label}");
                }
            }
        }
    }

    #[test]
    fn duplicate_nzb_profile_names_take_the_first() {
        let (disk_profiles, nzb_profiles) = profiles();
        // Disk "Any" (id 2) matches nzb id 11 first, not the later "any" (id 13).
        let disk = [json!({"title": "G", "tvdbId": 600, "qualityProfileId": 2})];
        let plan = plan_import(&disk, &[], &disk_profiles, &nzb_profiles, "/lib");
        assert_eq!(plan.to_add[0].profile_id, 11);
    }

    #[test]
    fn buckets_keep_input_order_and_cover_every_title() {
        let (disk_profiles, nzb_profiles) = profiles();
        let disk = [
            json!({"title": "one", "tvdbId": 1, "qualityProfileId": 1}),
            json!({"title": "two", "tvdbId": 2, "qualityProfileId": 3}),
            json!({"title": "three", "tvdbId": 3, "qualityProfileId": 2}),
            json!({"title": "four", "tvdbId": 4, "qualityProfileId": 1}),
        ];
        let nzb = [json!({"title": "four", "tvdbId": 4})];
        let plan = plan_import(&disk, &nzb, &disk_profiles, &nzb_profiles, "/lib");

        let added: Vec<&str> = plan.to_add.iter().map(|a| a.title.as_str()).collect();
        assert_eq!(added, ["one", "three"]);
        assert_eq!(plan.blocked.len(), 1);
        assert_eq!(plan.blocked[0].title, "two");
        assert_eq!(plan.already_present.len(), 1);
        assert_eq!(plan.already_present[0].title, "four");
        assert_eq!(
            plan.to_add.len() + plan.blocked.len() + plan.already_present.len(),
            disk.len()
        );
    }

    #[test]
    fn empty_disk_yields_empty_plan() {
        let (disk_profiles, nzb_profiles) = profiles();
        assert_eq!(
            plan_import(&[], &[], &disk_profiles, &nzb_profiles, "/lib"),
            ImportPlan::default()
        );
    }
}
