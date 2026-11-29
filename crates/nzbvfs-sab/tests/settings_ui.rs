//! WI-4552: settings stored in the database, overridden by environment and
//! config file, shown on the Settings page.

use std::collections::BTreeMap;
use std::sync::Arc;

use nzbvfs_catalog::Catalog;
use nzbvfs_engine::{ArticleError, ByteSource, Decoded, Engine, MessageId, SizeHint};
use nzbvfs_sab::{Category, Handler, PoolHealth, Request, SabConfig, SabService, SettingsResolver};
use serde_json::{Value, json};

struct NoArticles;

impl ByteSource for NoArticles {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        Err(ArticleError::Missing { tried: Vec::new() })
    }
}

const KEY: &str = "sab-key";
const SECRET: &str = "hunter2-provider-secret";

fn service(
    catalog: Catalog,
    env: &'static [(&'static str, &'static str)],
    file: Value,
) -> SabService<NoArticles> {
    let resolver = SettingsResolver::new(file).with_env(move |name| {
        env.iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.to_string())
    });
    SabService::new(
        SabConfig {
            api_key: KEY.into(),
            complete_dir: "/mnt/x/complete".into(),
            mount_path: std::env::temp_dir(),
            categories: vec![Category::new("*", "")],
            pool: PoolHealth {
                servers: 1,
                state: "configured".into(),
            },
        },
        catalog,
        Arc::new(Engine::with_default_capacity(Arc::new(NoArticles))),
    )
    .with_settings(resolver)
}

fn call(
    service: &SabService<NoArticles>,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, String) {
    let request = Request {
        method: method.into(),
        path: path.into(),
        query: Vec::new(),
        headers: headers
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect::<BTreeMap<_, _>>(),
        body: body.as_bytes().to_vec(),
    };
    let response = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(Handler::handle(service, request));
    (
        response.status,
        String::from_utf8_lossy(&response.body).into_owned(),
    )
}

fn post(service: &SabService<NoArticles>, body: Value) -> (u16, String) {
    call(
        service,
        "POST",
        "/api/ui/settings",
        &[("x-api-key", KEY)],
        &body.to_string(),
    )
}

fn list(service: &SabService<NoArticles>) -> Vec<Value> {
    let (status, body) = call(service, "GET", "/api/ui/settings", &[], "");
    assert_eq!(status, 200);
    serde_json::from_str(&body).unwrap()
}

fn row(rows: &[Value], key: &str) -> Value {
    rows.iter().find(|r| r["key"] == key).cloned().unwrap()
}

#[test]
fn the_app_runs_with_no_database_settings() {
    let svc = service(Catalog::open_in_memory().unwrap(), &[], Value::Null);
    let rows = list(&svc);
    assert!(!rows.is_empty());
    assert!(
        rows.iter()
            .all(|r| r["source"] == "unset" && r["locked"] == false)
    );
}

#[test]
fn a_value_written_in_the_gui_is_stored_in_the_database() {
    let catalog = Catalog::open_in_memory().unwrap();
    let svc = service(catalog.clone(), &[], Value::Null);
    let (status, _) = post(
        &svc,
        json!({"provider.host": "news.example", "provider.port": "563"}),
    );
    assert_eq!(status, 200);
    let stored = catalog.settings_all().unwrap();
    assert!(stored.contains(&("provider.host".into(), "news.example".into())));
    let rows = list(&svc);
    assert_eq!(row(&rows, "provider.host")["value"], "news.example");
    assert_eq!(row(&rows, "provider.host")["source"], "database");
}

#[test]
fn environment_overrides_the_database_and_config_sits_between() {
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.setting_set("provider.host", "db.example").unwrap();
    catalog.setting_set("mount.path", "/db/mount").unwrap();
    let svc = service(
        catalog,
        &[("NZBVFS_PROVIDER_HOST", "env.example")],
        json!({"usenet": {"servers": [{"host": "file.example"}]}, "fuse": {"mountpoint": "/file/mount"}}),
    );
    let rows = list(&svc);
    let host = row(&rows, "provider.host");
    assert_eq!(host["value"], "env.example");
    assert_eq!(host["source"], "environment");
    assert_eq!(host["locked"], true);
    let mount = row(&rows, "mount.path");
    assert_eq!(mount["value"], "/file/mount");
    assert_eq!(mount["source"], "config file");
    assert_eq!(mount["locked"], true);
}

#[test]
fn a_locked_key_cannot_be_changed_and_nothing_else_is_written() {
    let catalog = Catalog::open_in_memory().unwrap();
    let svc = service(
        catalog.clone(),
        &[("NZBVFS_PROVIDER_HOST", "env.example")],
        Value::Null,
    );
    let (status, body) = post(
        &svc,
        json!({"provider.port": "119", "provider.host": "other"}),
    );
    assert_eq!(status, 409);
    assert!(
        body.contains("provider.host") && body.contains("environment"),
        "{body}"
    );
    assert!(
        catalog.settings_all().unwrap().is_empty(),
        "a refused write changes nothing"
    );
}

#[test]
fn bad_values_and_unknown_keys_are_refused() {
    let svc = service(Catalog::open_in_memory().unwrap(), &[], Value::Null);
    assert_eq!(post(&svc, json!({"provider.port": "99999"})).0, 400);
    assert_eq!(post(&svc, json!({"provider.ssl": "maybe"})).0, 400);
    assert_eq!(post(&svc, json!({"nope": "x"})).0, 400);
}

#[test]
fn a_write_without_the_key_is_401() {
    let catalog = Catalog::open_in_memory().unwrap();
    let svc = service(catalog.clone(), &[], Value::Null);
    let body = json!({"provider.host": "x"}).to_string();
    assert_eq!(call(&svc, "POST", "/api/ui/settings", &[], &body).0, 401);
    assert_eq!(
        call(
            &svc,
            "POST",
            "/api/ui/settings",
            &[("x-api-key", "wrong")],
            &body
        )
        .0,
        401
    );
    assert!(catalog.settings_all().unwrap().is_empty());
}

#[test]
fn a_cookie_write_needs_a_same_origin_header() {
    let svc = service(Catalog::open_in_memory().unwrap(), &[], Value::Null);
    let (status, _) = call(&svc, "POST", "/api/ui/session", &[("x-api-key", KEY)], "");
    assert_eq!(status, 200);
    // Rebuild the cookie the way the session route does: from its Set-Cookie.
    let request = Request {
        method: "POST".into(),
        path: "/api/ui/session".into(),
        query: Vec::new(),
        headers: BTreeMap::from([("x-api-key".to_string(), KEY.to_string())]),
        body: Vec::new(),
    };
    let response = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(Handler::handle(&svc, request));
    let cookie = response
        .headers
        .iter()
        .find(|(k, _)| k == "Set-Cookie")
        .map(|(_, v)| v.split(';').next().unwrap().to_string())
        .unwrap();
    let body = json!({"provider.host": "x"}).to_string();
    let no_origin = call(
        &svc,
        "POST",
        "/api/ui/settings",
        &[("cookie", &cookie), ("host", "h:1")],
        &body,
    );
    assert_eq!(no_origin.0, 403);
    let foreign = call(
        &svc,
        "POST",
        "/api/ui/settings",
        &[
            ("cookie", &cookie),
            ("host", "h:1"),
            ("origin", "http://evil.example"),
        ],
        &body,
    );
    assert_eq!(foreign.0, 403);
    let ok = call(
        &svc,
        "POST",
        "/api/ui/settings",
        &[
            ("cookie", &cookie),
            ("host", "h:1"),
            ("origin", "http://h:1"),
        ],
        &body,
    );
    assert_eq!(ok.0, 200);
}

#[test]
fn secrets_are_never_in_a_response() {
    let catalog = Catalog::open_in_memory().unwrap();
    let svc = service(
        catalog,
        &[("NZBVFS_API_KEY", "env-api-key-value")],
        Value::Null,
    );
    let (status, body) = post(&svc, json!({"provider.password": SECRET}));
    assert_eq!(status, 200);
    assert!(!body.contains(SECRET));
    let (_, listed) = call(&svc, "GET", "/api/ui/settings", &[], "");
    let (_, page) = call(&svc, "GET", "/ui/p/settings", &[], "");
    for text in [&listed, &page] {
        assert!(!text.contains(SECRET), "stored secret leaked");
        assert!(!text.contains("env-api-key-value"), "env secret leaked");
    }
    let rows = list(&svc);
    let password = row(&rows, "provider.password");
    assert_eq!(password["value"], Value::Null);
    assert_eq!(password["set"], true);
    assert_eq!(row(&rows, "sab.api_key")["locked"], true);
    // A blank secret on a later save keeps what is stored.
    assert_eq!(post(&svc, json!({"provider.password": ""})).0, 200);
    assert_eq!(row(&list(&svc), "provider.password")["set"], true);
}

#[test]
fn the_page_escapes_stored_values_and_groups_the_settings() {
    let catalog = Catalog::open_in_memory().unwrap();
    let evil = "<script>alert(1)</script>\"'&";
    catalog.setting_set("provider.host", evil).unwrap();
    let svc = service(catalog, &[], Value::Null);
    let (status, page) = call(&svc, "GET", "/ui/p/settings", &[], "");
    assert_eq!(status, 200);
    assert!(!page.contains("<script>alert"), "{page}");
    assert!(page.contains("&lt;script&gt;alert(1)&lt;/script&gt;&quot;&#39;&amp;"));
    for group in ["Provider", "Mount", "SAB API", "Intake", "Sync"] {
        assert!(page.contains(&format!("<h2>{group}</h2>")), "{group}");
    }
    assert!(
        call(&svc, "GET", "/ui/settings", &[], "")
            .1
            .contains("/ui/p/settings")
    );
}

#[test]
fn locked_fields_render_read_only_with_their_source() {
    let svc = service(
        Catalog::open_in_memory().unwrap(),
        &[("NZBVFS_PROVIDER_HOST", "env.example")],
        Value::Null,
    );
    let (_, page) = call(&svc, "GET", "/ui/p/settings", &[], "");
    assert!(page.contains("locked: environment"));
    assert!(!page.contains("name=\"provider.host\""));
    assert!(page.contains("name=\"provider.port\""));
}

#[test]
fn a_form_post_is_accepted() {
    let catalog = Catalog::open_in_memory().unwrap();
    let svc = service(catalog.clone(), &[], Value::Null);
    let (status, _) = call(
        &svc,
        "POST",
        "/api/ui/settings",
        &[("x-api-key", KEY)],
        "provider.host=news.example&provider.port=&sab.categories=tv%2Cmovies",
    );
    assert_eq!(status, 200);
    let stored = catalog.settings_all().unwrap();
    assert!(stored.contains(&("sab.categories".into(), "tv,movies".into())));
}

fn refused(svc: &SabService<NoArticles>, catalog: &Catalog, key: &str, value: &str) {
    let (status, body) = post(svc, json!({ key: value }));
    assert_eq!(status, 400, "{key}={value}: {body}");
    assert!(body.contains(key), "message names the key: {body}");
    assert!(
        catalog
            .settings_all()
            .unwrap()
            .iter()
            .all(|(k, _)| k != key),
        "{key}={value} must not be stored"
    );
}

#[test]
fn invalid_paths_urls_listen_and_numbers_are_400_and_not_stored() {
    let catalog = Catalog::open_in_memory().unwrap();
    let svc = service(catalog.clone(), &[], Value::Null);
    for bad in ["relative/x", "/", "/a/../b"] {
        refused(&svc, &catalog, "mount.path", bad);
    }
    // complete_dir is rooted rather than refused when relative (one rule with
    // start-up), but root and `..` are still refused.
    for bad in ["/", "/a/../b", "a/../b"] {
        refused(&svc, &catalog, "mount.complete_dir", bad);
    }
    for key in ["sync.disk_url", "sync.nzb_url"] {
        for bad in [
            "ftp://h",
            "http://",
            "http://u:p@h",
            "http://h/?k=1",
            "http://h/#f",
            "http://h:abc",
        ] {
            refused(&svc, &catalog, key, bad);
        }
    }
    refused(&svc, &catalog, "sab.listen", "not-an-address");
    for key in [
        "provider.connections",
        "intake.concurrency",
        "sync.interval_secs",
    ] {
        refused(&svc, &catalog, key, "0");
    }
    refused(&svc, &catalog, "provider.connections", "1001");
    // Good values still go through.
    let (status, _) = post(
        &svc,
        json!({"mount.path": "/mnt/nzbvfs", "sab.listen": "127.0.0.1:8080",
               "sync.disk_url": "https://sonarr.example:8989", "provider.connections": "20"}),
    );
    assert_eq!(status, 200);
}

#[test]
fn sync_enabled_needs_both_instances() {
    let catalog = Catalog::open_in_memory().unwrap();
    let svc = service(catalog.clone(), &[], Value::Null);
    refused(&svc, &catalog, "sync.enabled", "true");
    let (status, _) = post(
        &svc,
        json!({"sync.enabled": "true",
               "sync.disk_url": "http://d:8989", "sync.disk_api_key": "k1",
               "sync.nzb_url": "http://n:8989", "sync.nzb_api_key": "k2"}),
    );
    assert_eq!(status, 200);
}

#[test]
fn an_invalid_stored_setting_is_skipped_at_startup() {
    let catalog = Catalog::open_in_memory().unwrap();
    for (k, v) in [
        ("mount.path", "/a/../b"),
        ("sab.listen", "bogus"),
        ("provider.connections", "0"),
        ("sync.disk_url", "http://u:p@h"),
        ("sync.enabled", "true"),
        ("provider.host", "news.example"),
    ] {
        catalog.setting_set(k, v).unwrap();
    }
    let resolver = SettingsResolver::new(Value::Null).with_env(|_| None);
    for key in [
        "mount.path",
        "sab.listen",
        "provider.connections",
        "sync.disk_url",
        "sync.enabled",
    ] {
        assert_eq!(resolver.value(&catalog, key), None, "{key}");
    }
    assert_eq!(
        resolver.value(&catalog, "provider.host").as_deref(),
        Some("news.example")
    );
    // An environment value is never second-guessed here.
    let env = SettingsResolver::new(Value::Null)
        .with_env(|n| (n == "NZBVFS_LISTEN").then(|| "bogus".to_string()));
    assert_eq!(env.value(&catalog, "sab.listen").as_deref(), Some("bogus"));
}

#[test]
fn import_settings_show_only_with_sync_and_are_validated() {
    let catalog = Catalog::open_in_memory().unwrap();
    let off = service(catalog.clone(), &[], Value::Null);
    let (_, page) = call(&off, "GET", "/ui/p/settings", &[], "");
    for key in [
        "sync.import_search_cap_sonarr",
        "sync.import_search_cap_radarr",
        "sync.import_follow_new",
    ] {
        assert!(!page.contains(key), "{key} must be absent with sync off");
    }

    let svc = service(catalog.clone(), &[], Value::Null).with_sync_enabled(true);
    let (_, page) = call(&svc, "GET", "/ui/p/settings", &[], "");
    for key in [
        "sync.import_search_cap_sonarr",
        "sync.import_search_cap_radarr",
        "sync.import_follow_new",
    ] {
        assert!(
            page.contains(&format!("name=\"{key}\"")),
            "{key} on the page"
        );
    }

    for bad in ["-1", "abc", "10001"] {
        refused(&svc, &catalog, "sync.import_search_cap_sonarr", bad);
        refused(&svc, &catalog, "sync.import_search_cap_radarr", bad);
    }
    refused(&svc, &catalog, "sync.import_follow_new", "maybe");

    // Zero is a valid cap (no searches today), and the flag reads on/off.
    let (status, _) = post(
        &svc,
        json!({"sync.import_search_cap_sonarr": "0",
               "sync.import_search_cap_radarr": "25",
               "sync.import_follow_new": "on"}),
    );
    assert_eq!(status, 200);
    let rows = list(&svc);
    assert_eq!(row(&rows, "sync.import_search_cap_sonarr")["value"], "0");
    assert_eq!(row(&rows, "sync.import_search_cap_radarr")["value"], "25");
    assert_eq!(row(&rows, "sync.import_follow_new")["value"], "true");
}
