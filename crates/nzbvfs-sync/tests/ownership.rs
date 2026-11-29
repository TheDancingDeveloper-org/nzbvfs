//! Port of `tools/arr-sync/tests/test_ownership.py` (T4). Apply-mode tests
//! (writes, tag creation, second-cycle no-op after apply) have no counterpart:
//! this crate is dry-run only and has no write path.

use std::collections::BTreeSet;
use std::sync::Arc;

use nzbvfs_arr::ArrError;
use nzbvfs_sync::{
    EpisodeAction, EpisodeLists, Metrics, PairSyncer, Plan, ReadApi, episode_file_count,
    plan_cycle, series_key,
};
use serde_json::{Value, json};

const TVDB_SHARED: i64 = 81189;
const TAG_OWNER_DISK: i64 = 1;
const TAG_OWNER_NZB: i64 = 2;
const TAG_TV: i64 = 3;

fn load(name: &str) -> Vec<Value> {
    let p = format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"));
    serde_json::from_str(&std::fs::read_to_string(p).unwrap()).unwrap()
}

fn tags() -> Vec<Value> {
    vec![
        json!({"id": 1, "label": "owner:disk"}),
        json!({"id": 2, "label": "owner:nzb"}),
        json!({"id": 3, "label": "tv"}),
    ]
}

fn series(id: i64, tvdb: Option<i64>, tags: &[i64]) -> Value {
    let mut v = json!({
        "id": id, "title": format!("Show {id}"), "monitored": true,
        "tags": tags, "statistics": {"episodeFileCount": 1},
    });
    if let Some(t) = tvdb {
        v["tvdbId"] = json!(t);
    }
    v
}

fn episode(id: i64, season: i64, number: i64, monitored: bool, has_file: bool) -> Value {
    json!({
        "id": id, "seriesId": 1, "seasonNumber": season, "episodeNumber": number,
        "title": format!("E{number}"), "monitored": monitored, "hasFile": has_file,
        "episodeFileId": 0,
    })
}

fn plan(
    disk: &[Value],
    nzb: &[Value],
    episodes: &EpisodeLists,
    probes: &BTreeSet<i64>,
) -> Result<Plan, nzbvfs_sync::PlanningError> {
    plan_cycle(
        disk,
        nzb,
        &tags(),
        &tags(),
        "owner-disk",
        "owner-nzb",
        episodes,
        probes,
    )
}

fn plan_simple(disk: &[Value], nzb: &[Value], eps: &EpisodeLists) -> Plan {
    plan(disk, nzb, eps, &BTreeSet::new()).unwrap()
}

fn one(key: &str, d: Vec<Value>, n: Vec<Value>) -> EpisodeLists {
    EpisodeLists::from([(key.to_string(), (d, n))])
}

struct Fake {
    series: Vec<Value>,
    tags: Vec<Value>,
    episodes: Vec<Value>,
}

impl ReadApi for Fake {
    fn list_series(&self) -> Result<Vec<Value>, ArrError> {
        Ok(self.series.clone())
    }
    fn list_tags(&self) -> Result<Vec<Value>, ArrError> {
        Ok(self.tags.clone())
    }
    fn list_episodes(&self, _id: i64) -> Result<Vec<Value>, ArrError> {
        Ok(self.episodes.clone())
    }
}

fn syncer(disk: Fake, nzb: Fake, probes: &[i64]) -> (PairSyncer, Arc<Metrics>) {
    let metrics = Arc::new(Metrics::new());
    (
        PairSyncer {
            disk: Box::new(disk),
            nzb: Box::new(nzb),
            metrics: metrics.clone(),
            tag_disk: "owner-disk".into(),
            tag_nzb: "owner-nzb".into(),
            probes: probes.iter().copied().collect(),
            catalog: None,
            probe_preview: None,
            follow_new: None,
            mirror_search: None,
        },
        metrics,
    )
}

fn fixture_pair() -> (Fake, Fake) {
    (
        Fake {
            series: load("series_disk.json"),
            tags: load("tags_disk.json"),
            episodes: load("episodes_disk.json"),
        },
        Fake {
            series: load("series_nzb.json"),
            tags: load("tags_nzb.json"),
            episodes: load("episodes_nzb.json"),
        },
    )
}

#[test]
fn dry_run_default_plans_per_episode_and_counts_shared() {
    let (d, n) = fixture_pair();
    let (s, metrics) = syncer(d, n, &[]);
    let r = s.run_cycle().unwrap();
    assert_eq!(
        (r.shared, r.actions, r.tagged, r.episodes_resolved),
        (1, 7, 0, 0)
    );
    assert_eq!(
        metrics.get("shared_series_total", &[("pair", "sonarr")]),
        1.0
    );
    assert_eq!(
        metrics.get("dry_run_actions_total", &[("pair", "sonarr")]),
        7.0
    );
    assert_eq!(
        metrics.get(
            "episodes_resolved_total",
            &[("pair", "sonarr"), ("side", "nzb")]
        ),
        0.0
    );
    assert!(
        metrics
            .render()
            .contains("arr_sync_shared_series_total{pair=\"sonarr\"} 1")
    );
}

#[test]
fn fixture_plan_resolves_each_double_monitored_episode_once() {
    let eps = one(
        &format!("tvdb:{TVDB_SHARED}"),
        load("episodes_disk.json"),
        load("episodes_nzb.json"),
    );
    let p = plan_simple(&load("series_disk.json"), &load("series_nzb.json"), &eps);
    assert_eq!(p.shared.len(), 1);
    assert_eq!(p.shared[0].disk_episode_files, 3);
    assert_eq!(p.shared[0].nzb_episode_files, 0);
    let got: Vec<(i64, &str, &str)> = p
        .episode_actions
        .iter()
        .map(|a| (a.episode, a.side, a.owner))
        .collect();
    // Disk has a file for E01 and E03, so nzb copies go; E04 has none, so disk goes.
    assert_eq!(
        got,
        vec![(1, "nzb", "disk"), (3, "nzb", "disk"), (4, "disk", "nzb")]
    );
    // E02 is unmonitored on disk and E05 is unmonitored on nzb: left alone.
    // The resource is the recorded one, unreduced.
    let recorded: Vec<Value> = load("episodes_disk.json");
    assert_eq!(p.episode_actions[2].resource, recorded[3]);
}

#[test]
fn shared_series_is_never_tagged_or_deleted_in_the_fixture_plan() {
    let p = plan_simple(
        &load("series_disk.json"),
        &load("series_nzb.json"),
        &EpisodeLists::new(),
    );
    assert!(
        p.actions
            .iter()
            .all(|a| a.key != format!("tvdb:{TVDB_SHARED}"))
    );
    assert_eq!(p.actions.len(), 4);
}

#[test]
fn probe_episode_is_not_resolved() {
    let eps = one(
        &format!("tvdb:{TVDB_SHARED}"),
        load("episodes_disk.json"),
        load("episodes_nzb.json"),
    );
    let p = plan(
        &load("series_disk.json"),
        &load("series_nzb.json"),
        &eps,
        &BTreeSet::from([404]),
    )
    .unwrap();
    assert_eq!(p.episode_actions.len(), 2);
    let (d, n) = fixture_pair();
    let (s, _) = syncer(d, n, &[404]);
    assert_eq!(s.run_cycle().unwrap().actions, 6);
}

#[test]
fn one_sided_series_get_owner_tags() {
    let p = plan_simple(
        &load("series_disk.json"),
        &load("series_nzb.json"),
        &EpisodeLists::new(),
    );
    let by_tvdb = |t: i64| {
        p.actions
            .iter()
            .find(|a| a.key == format!("tvdb:{t}"))
            .unwrap()
    };
    // Fixture tags are the legacy colon labels (v4 data). Writes are hyphen.
    // expanse: disk, tagged owner:nzb -> add owner-disk, remove owner:nzb.
    let a = by_tvdb(280619);
    assert_eq!(
        (a.side, a.add_tags.clone(), a.remove_tags.clone()),
        (
            "disk",
            vec!["owner-disk".to_string()],
            vec!["owner:nzb".to_string()]
        )
    );
    // fringe: disk, tagged tv only -> add owner-disk.
    let a = by_tvdb(82066);
    assert_eq!(
        (a.add_tags.clone(), a.remove_tags.clone()),
        (vec!["owner-disk".to_string()], vec![])
    );
    // dark: disk, already owner:disk (legacy) -> nothing planned.
    assert!(p.actions.iter().all(|a| a.key != "tvdb:334824"));
    let a = by_tvdb(371980);
    assert_eq!(a.side, "nzb");
    assert_eq!(a.add_tags, vec!["owner-nzb".to_string()]);
    let _ = (TAG_OWNER_DISK, TAG_OWNER_NZB, TAG_TV);
}

#[test]
fn missing_owner_tags_plan_without_error_and_without_writes() {
    // Dry-run never creates tags: the plan just names the label to add.
    let bare = vec![json!({"id": 3, "label": "tv"})];
    let p = plan_cycle(
        &[series(1, Some(1), &[3])],
        &[],
        &bare,
        &bare,
        "owner-disk",
        "owner-nzb",
        &EpisodeLists::new(),
        &BTreeSet::new(),
    )
    .unwrap();
    assert_eq!(p.actions[0].add_tags, vec!["owner-disk".to_string()]);
}

#[test]
fn shared_series_count_and_metric_are_per_series() {
    let disk = vec![series(1, Some(5001), &[]), series(2, Some(5002), &[])];
    let nzb = vec![series(10, Some(5001), &[]), series(11, Some(5002), &[])];
    let mk = |s: Vec<Value>| Fake {
        series: s,
        tags: tags(),
        episodes: vec![],
    };
    let (s, metrics) = syncer(mk(disk), mk(nzb), &[]);
    let r = s.run_cycle().unwrap();
    assert_eq!(r.shared, 2);
    assert_eq!(
        metrics.get("shared_series_total", &[("pair", "sonarr")]),
        2.0
    );
}

#[test]
fn planning_rejects_a_duplicate_identity() {
    let e = plan(
        &[series(1, Some(5001), &[]), series(2, Some(5001), &[])],
        &[],
        &EpisodeLists::new(),
        &BTreeSet::new(),
    )
    .unwrap_err();
    assert!(e.0.contains("tvdb:5001"), "{e}");
}

#[test]
fn planning_rejects_a_duplicate_episode_number() {
    let e = plan(
        &[series(1, Some(5001), &[])],
        &[series(2, Some(5001), &[])],
        &one(
            "tvdb:5001",
            vec![episode(1, 1, 1, true, false), episode(2, 1, 1, true, false)],
            vec![],
        ),
        &BTreeSet::new(),
    )
    .unwrap_err();
    assert!(e.0.contains("S01E01 twice"), "{e}");
}

#[test]
fn series_key_falls_back_to_slug_then_local_id() {
    assert_eq!(
        series_key(&json!({"id": 1, "tvdbId": 9, "titleSlug": "show"})),
        "tvdb:9"
    );
    assert_eq!(
        series_key(&json!({"id": 1, "tvdbId": 0, "titleSlug": "show"})),
        "slug:show"
    );
    assert_eq!(series_key(&json!({"id": 1})), "id:1");
}

#[test]
fn episode_file_count_reads_statistics_then_top_level() {
    assert_eq!(
        episode_file_count(&json!({"statistics": {"episodeFileCount": 4}})),
        4
    );
    assert_eq!(episode_file_count(&json!({"episodeFileCount": 3})), 3);
    assert_eq!(
        episode_file_count(&json!({"statistics": {"episodeFileCount": "4"}})),
        0
    );
}

#[test]
fn already_owned_pair_produces_no_actions() {
    let p = plan_simple(
        &[series(1, Some(5001), &[1])],
        &[series(2, Some(5002), &[2])],
        &EpisodeLists::new(),
    );
    assert!(p.shared.is_empty() && p.actions.is_empty() && p.episode_actions.is_empty());
}

#[test]
fn a_shared_series_keeps_its_tags_and_is_not_deleted_in_the_plan() {
    let p = plan_simple(
        &[series(1, Some(5001), &[])],
        &[series(2, Some(5001), &[TAG_OWNER_NZB])],
        &EpisodeLists::new(),
    );
    assert_eq!(
        p.shared.iter().map(|s| s.key.as_str()).collect::<Vec<_>>(),
        ["tvdb:5001"]
    );
    assert!(p.actions.is_empty());
}

#[test]
fn episode_monitored_on_one_side_only_is_left_alone() {
    let p = plan_simple(
        &[series(1, Some(5001), &[])],
        &[series(2, Some(5001), &[])],
        &one(
            "tvdb:5001",
            vec![episode(1, 1, 1, false, true)],
            vec![episode(2, 1, 1, true, false)],
        ),
    );
    assert!(p.episode_actions.is_empty());
}

#[test]
fn double_monitored_episode_goes_to_disk_when_disk_has_no_file() {
    let p = plan_simple(
        &[series(1, Some(5001), &[])],
        &[series(2, Some(5001), &[])],
        &one(
            "tvdb:5001",
            vec![episode(1, 1, 1, true, false)],
            vec![episode(2, 1, 1, true, false)],
        ),
    );
    assert_eq!(
        p.episode_actions,
        vec![EpisodeAction {
            side: "disk",
            owner: "nzb",
            key: "tvdb:5001".into(),
            title: "Show 1".into(),
            season: 1,
            episode: 1,
            resource: episode(1, 1, 1, true, false),
        }]
    );
}

#[test]
fn already_resolved_pair_plans_nothing() {
    // Counterpart of "second cycle after apply is a no-op": once only one side
    // monitors each episode, a re-plan produces no episode actions.
    let p = plan_simple(
        &[series(1, Some(5001), &[])],
        &[series(2, Some(5001), &[])],
        &one(
            "tvdb:5001",
            vec![episode(1, 1, 1, true, true)],
            vec![episode(2, 1, 1, false, false)],
        ),
    );
    assert!(p.episode_actions.is_empty());
}

#[test]
fn shared_series_without_episode_data_plans_no_episode_actions() {
    let p = plan_simple(
        &[series(1, Some(5001), &[])],
        &[series(2, Some(5001), &[])],
        &EpisodeLists::new(),
    );
    assert_eq!(p.shared.len(), 1);
    assert!(p.episode_actions.is_empty());
}

#[test]
fn fixture_files_are_the_recorded_shapes() {
    let ids = |f: &str| -> BTreeSet<i64> {
        load(f)
            .iter()
            .map(|v| v["tvdbId"].as_i64().unwrap())
            .collect()
    };
    assert_eq!(
        ids("series_disk.json"),
        BTreeSet::from([TVDB_SHARED, 280619, 82066, 334824])
    );
    assert_eq!(
        ids("series_nzb.json"),
        BTreeSet::from([TVDB_SHARED, 371980, 366972, 403245])
    );
}

fn load_v5(name: &str) -> Vec<Value> {
    let p = format!(
        "{}/../../tools/arr-sync/tests/fixtures/sonarr_v5/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(p).unwrap()).unwrap()
}

fn plan_v5() -> Plan {
    plan_cycle(
        &load_v5("series_disk.json"),
        &load_v5("series_nzb.json"),
        &load_v5("tags_disk.json"),
        &load_v5("tags_nzb.json"),
        "owner-disk",
        "owner-nzb",
        &EpisodeLists::new(),
        &BTreeSet::new(),
    )
    .unwrap()
}

#[test]
fn v5_hyphen_tags_plan_hyphen_labels() {
    let p = plan_v5();
    let by_tvdb = |t: i64| p.actions.iter().find(|a| a.key == format!("tvdb:{t}"));
    // expanse: disk, tagged owner-nzb -> add owner-disk, remove owner-nzb.
    let a = by_tvdb(280619).unwrap();
    assert_eq!(
        (a.side, a.add_tags.clone(), a.remove_tags.clone()),
        (
            "disk",
            vec!["owner-disk".to_string()],
            vec!["owner-nzb".to_string()]
        )
    );
    // fringe: disk, tagged tv only -> add owner-disk.
    let a = by_tvdb(82066).unwrap();
    assert_eq!(
        (a.add_tags.clone(), a.remove_tags.clone()),
        (vec!["owner-disk".to_string()], vec![])
    );
    // dark: disk, already owner-disk -> nothing planned.
    assert!(by_tvdb(334824).is_none());
    // severance: nzb, tagged tv only -> add owner-nzb.
    let a = by_tvdb(371980).unwrap();
    assert_eq!(
        (a.side, a.add_tags.clone()),
        ("nzb", vec!["owner-nzb".to_string()])
    );
    // foundation: nzb, tagged owner-disk -> add owner-nzb, remove owner-disk.
    let a = by_tvdb(366972).unwrap();
    assert_eq!(
        (a.add_tags.clone(), a.remove_tags.clone()),
        (
            vec!["owner-nzb".to_string()],
            vec!["owner-disk".to_string()]
        )
    );
    // silo: nzb, already owner-nzb -> nothing planned.
    assert!(by_tvdb(403245).is_none());
    // No colon label is ever planned for writing.
    assert!(
        p.actions
            .iter()
            .flat_map(|a| a.add_tags.iter())
            .all(|l| !l.contains(':'))
    );
}

#[test]
fn legacy_colon_label_counts_as_owned_and_is_removed_from_the_other_side() {
    // v4 data: disk series carrying the colon owner label is already owned.
    let disk = vec![series(1, Some(1), &[TAG_OWNER_DISK])];
    let p = plan_cycle(
        &disk,
        &[],
        &tags(),
        &tags(),
        "owner-disk",
        "owner-nzb",
        &EpisodeLists::new(),
        &BTreeSet::new(),
    )
    .unwrap();
    assert!(p.actions.is_empty());
    // A disk series with both the hyphen and colon nzb labels sheds both.
    let both = vec![
        json!({"id": 1, "label": "owner-disk"}),
        json!({"id": 2, "label": "owner-nzb"}),
        json!({"id": 4, "label": "owner:nzb"}),
    ];
    let p = plan_cycle(
        &[series(1, Some(1), &[1, 2, 4])],
        &[],
        &both,
        &both,
        "owner-disk",
        "owner-nzb",
        &EpisodeLists::new(),
        &BTreeSet::new(),
    )
    .unwrap();
    assert!(p.actions[0].add_tags.is_empty());
    assert_eq!(
        p.actions[0].remove_tags,
        vec!["owner-nzb".to_string(), "owner:nzb".to_string()]
    );
}
