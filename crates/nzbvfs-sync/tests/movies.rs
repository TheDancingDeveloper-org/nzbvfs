//! T9: Radarr ownership planning (read-only).

use nzbvfs_arr::ArrError;
use nzbvfs_sync::{MovieReadApi, plan_movie_dry_run, plan_movies};
use serde_json::{Value, json};

fn m(id: i64, tmdb: i64, mon: bool, file: bool) -> Value {
    json!({"id": id, "tmdbId": tmdb, "title": format!("M{tmdb}"), "monitored": mon, "hasFile": file})
}

#[test]
fn disk_with_file_owns() {
    let p = plan_movies(&[m(1, 10, true, true)], &[m(7, 10, true, false)]).unwrap();
    assert_eq!(p.shared, vec!["tmdb:10"]);
    assert_eq!((p.actions[0].side, p.actions[0].owner), ("nzb", "disk"));
    assert_eq!(p.actions[0].resource["id"], 7);
}

#[test]
fn nzb_owns_when_disk_has_no_file() {
    let p = plan_movies(&[m(1, 10, true, false)], &[m(7, 10, true, true)]).unwrap();
    assert_eq!((p.actions[0].side, p.actions[0].owner), ("disk", "nzb"));
    assert_eq!(p.actions[0].resource["id"], 1);
}

#[test]
fn already_single_owner_or_unshared_is_a_noop() {
    let p = plan_movies(&[m(1, 10, true, true)], &[m(7, 10, false, false)]).unwrap();
    assert!(p.actions.is_empty());
    let p = plan_movies(&[m(1, 10, true, true)], &[m(7, 11, true, false)]).unwrap();
    assert!(p.actions.is_empty() && p.shared.is_empty());
}

#[test]
fn duplicate_key_refuses() {
    assert!(plan_movies(&[m(1, 10, true, true), m(2, 10, true, true)], &[]).is_err());
}

struct Fake(Vec<Value>);
impl MovieReadApi for Fake {
    fn list_movies(&self) -> Result<Vec<Value>, ArrError> {
        Ok(self.0.clone())
    }
}

#[test]
fn dry_run_plans_from_reads() {
    let p = plan_movie_dry_run(
        &Fake(vec![m(1, 5, true, true)]),
        &Fake(vec![m(2, 5, true, false)]),
    )
    .unwrap();
    assert_eq!(p.actions.len(), 1);
}
