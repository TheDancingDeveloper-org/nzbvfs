//! WI-4547: the Setup page: provider test, SAB URL and key, connection check.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nzbvfs_catalog::Catalog;
use nzbvfs_engine::{ArticleError, ByteSource, Decoded, Engine, MessageId, SizeHint};
use nzbvfs_sab::{Category, Handler, PoolHealth, Request, SabConfig, SabService, SettingsResolver};
use serde_json::Value;

struct NoArticles;

impl ByteSource for NoArticles {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        Err(ArticleError::Missing { tried: Vec::new() })
    }
}

const KEY: &str = "sab-key";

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
    .with_provider_test_timeout(Duration::from_millis(400))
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

const PW: &str = "hunter2-provider-secret";
const ENV_HOST: &[(&str, &str)] = &[
    ("NZBVFS_PROVIDER_HOST", "127.0.0.1"),
    ("NZBVFS_PROVIDER_SSL", "false"),
    ("NZBVFS_PROVIDER_USERNAME", "alice"),
    ("NZBVFS_PROVIDER_PASSWORD", PW),
];

fn env_with_port(port: u16) -> &'static [(&'static str, &'static str)] {
    let port: &'static str = Box::leak(port.to_string().into_boxed_str());
    let mut all = ENV_HOST.to_vec();
    all.push(("NZBVFS_PROVIDER_PORT", port));
    Box::leak(all.into_boxed_slice())
}

/// A tiny NNTP server: greets, then answers AUTHINFO; `accept_pass` picks the
/// outcome. `hold` keeps every connection open that long and says nothing.
fn fake_nntp(accept_pass: bool, hold: Option<Duration>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || {
                if let Some(wait) = hold {
                    std::thread::sleep(wait);
                    return;
                }
                let mut out = stream.try_clone().unwrap();
                let _ = out.write_all(b"200 fake ready\r\n");
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    let reply: &[u8] = if line.starts_with("AUTHINFO USER") {
                        b"381 password please\r\n"
                    } else if line.starts_with("AUTHINFO PASS") {
                        if accept_pass {
                            b"281 welcome\r\n"
                        } else {
                            b"481 nope\r\n"
                        }
                    } else if line.starts_with("QUIT") {
                        let _ = out.write_all(b"205 bye\r\n");
                        return;
                    } else {
                        b"500 what\r\n"
                    };
                    let _ = out.write_all(reply);
                }
            });
        }
    });
    port
}

fn test_provider(svc: &SabService<NoArticles>) -> (u16, String) {
    call(
        svc,
        "POST",
        "/api/ui/setup/provider-test",
        &[("x-api-key", KEY)],
        "",
    )
}

#[test]
fn an_unauthenticated_provider_test_and_reveal_are_401() {
    let svc = service(Catalog::open_in_memory().unwrap(), &[], Value::Null);
    for path in ["/api/ui/setup/provider-test", "/api/ui/setup/reveal"] {
        assert_eq!(call(&svc, "POST", path, &[], "").0, 401, "{path}");
        assert_eq!(
            call(&svc, "POST", path, &[("x-api-key", "wrong")], "").0,
            401
        );
    }
    assert_eq!(
        call(&svc, "GET", "/api/ui/setup/provider-test", &[], "").0,
        405
    );
}

#[test]
fn a_provider_test_signs_in_and_reports_success() {
    let port = fake_nntp(true, None);
    let svc = service(
        Catalog::open_in_memory().unwrap(),
        env_with_port(port),
        Value::Null,
    );
    let (status, body) = test_provider(&svc);
    assert_eq!(status, 200, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["ok"], true, "{body}");
    let (_, check) = call(&svc, "GET", "/api/ui/setup/check", &[], "");
    let check: Value = serde_json::from_str(&check).unwrap();
    assert_eq!(check["provider"]["ok"], true);
}

#[test]
fn a_refused_login_is_reported_without_the_server_text_or_credentials() {
    let port = fake_nntp(false, None);
    let svc = service(
        Catalog::open_in_memory().unwrap(),
        env_with_port(port),
        Value::Null,
    );
    let (status, body) = test_provider(&svc);
    assert_eq!(status, 200);
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["ok"], false, "{body}");
    assert_eq!(v["code"], "auth");
    assert!(!body.contains(PW) && !body.contains("alice") && !body.contains("nope"));
}

#[test]
fn a_silent_server_times_out_and_a_second_test_is_rate_limited() {
    let port = fake_nntp(true, Some(Duration::from_millis(1500)));
    let svc = service(
        Catalog::open_in_memory().unwrap(),
        env_with_port(port),
        Value::Null,
    );
    let started = Instant::now();
    let (status, body) = test_provider(&svc);
    assert_eq!(status, 200, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["ok"], false);
    assert_eq!(v["code"], "timeout");
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(test_provider(&svc).0, 429);
}

#[test]
fn a_test_with_no_provider_set_is_400() {
    let svc = service(Catalog::open_in_memory().unwrap(), &[], Value::Null);
    assert_eq!(test_provider(&svc).0, 400);
}

#[test]
fn no_secret_appears_in_any_response_but_the_keyed_reveal() {
    let port = fake_nntp(false, None);
    let svc = service(
        Catalog::open_in_memory().unwrap(),
        env_with_port(port),
        Value::Null,
    );
    let mut seen = Vec::new();
    for path in [
        "/ui/setup",
        "/ui/p/setup",
        "/ui/p/setupcheck",
        "/ui/p/settings",
        "/api/ui/setup/check",
        "/api/ui/settings",
        "/api/ui/status",
    ] {
        seen.push(call(&svc, "GET", path, &[], "").1);
    }
    seen.push(call(&svc, "POST", "/api/ui/setup/provider-test", &[], "").1);
    seen.push(call(&svc, "POST", "/api/ui/setup/reveal", &[], "").1);
    seen.push(test_provider(&svc).1);
    for body in &seen {
        assert!(!body.contains(PW), "provider password leaked: {body}");
        assert!(!body.contains(KEY), "api key leaked: {body}");
    }
    let (status, shown) = call(
        &svc,
        "POST",
        "/api/ui/setup/reveal",
        &[("x-api-key", KEY)],
        "",
    );
    assert_eq!(status, 200);
    assert!(shown.contains(KEY) && !shown.contains(PW));
}

#[test]
fn the_reveal_fragment_shows_a_copyable_url_and_key() {
    let svc = service(Catalog::open_in_memory().unwrap(), &[], Value::Null);
    let (status, html) = call(
        &svc,
        "POST",
        "/api/ui/setup/reveal",
        &[
            ("x-api-key", KEY),
            ("hx-request", "true"),
            ("host", "nzb.lan:8080"),
        ],
        "",
    );
    assert_eq!(status, 200);
    assert!(html.contains("http://nzb.lan:8080") && html.contains(KEY));
    assert!(html.contains("data-copy"));
}

#[test]
fn the_check_shows_when_sonarr_has_connected() {
    let svc = service(Catalog::open_in_memory().unwrap(), &[], Value::Null);
    let state = |svc: &SabService<NoArticles>| -> Value {
        serde_json::from_str(&call(svc, "GET", "/api/ui/setup/check", &[], "").1).unwrap()
    };
    assert_eq!(state(&svc)["arr"]["connected"], false);
    // A wrong key is not a connection.
    api_call(&svc, "wrong", "Sonarr/4.0");
    assert_eq!(state(&svc)["arr"]["connected"], false);
    api_call(&svc, KEY, "Sonarr/4.0");
    let seen = state(&svc);
    assert_eq!(seen["arr"]["connected"], true);
    assert_eq!(seen["arr"]["client"], "Sonarr/4.0");
    assert_eq!(seen["mount"]["state"], "mounted");
    assert!(
        call(&svc, "GET", "/ui/p/setupcheck", &[], "")
            .1
            .contains("connected")
    );
}

fn api_call(svc: &SabService<NoArticles>, key: &str, agent: &str) {
    let request = Request {
        method: "GET".into(),
        path: "/api".into(),
        query: vec![
            ("mode".into(), "queue".into()),
            ("apikey".into(), key.into()),
            ("output".into(), "json".into()),
        ],
        headers: BTreeMap::from([("user-agent".to_string(), agent.to_string())]),
        body: Vec::new(),
    };
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(Handler::handle(svc, request));
}

#[test]
fn the_setup_page_escapes_stored_values_and_client_names() {
    let catalog = Catalog::open_in_memory().unwrap();
    catalog
        .setting_set("provider.host", "<script>alert(1)</script>")
        .unwrap();
    let svc = service(catalog, &[], Value::Null);
    api_call(&svc, KEY, "<img src=x onerror=alert(1)>");
    for path in ["/ui/p/setup", "/ui/p/setupcheck"] {
        let (status, html) = call(&svc, "GET", path, &[], "");
        assert_eq!(status, 200);
        assert!(
            !html.contains("<script>alert") && !html.contains("<img src=x"),
            "{html}"
        );
    }
    let (_, setup) = call(&svc, "GET", "/ui/p/setup", &[], "");
    assert!(setup.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
}

#[test]
fn the_setup_page_keeps_the_csp_and_loads_nothing_external() {
    let svc = service(Catalog::open_in_memory().unwrap(), &[], Value::Null);
    let request = Request {
        method: "GET".into(),
        path: "/ui/setup".into(),
        query: Vec::new(),
        headers: BTreeMap::new(),
        body: Vec::new(),
    };
    let response = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(Handler::handle(&svc, request));
    let csp = response
        .headers
        .iter()
        .find(|(k, _)| k == "Content-Security-Policy")
        .map(|(_, v)| v.clone())
        .unwrap();
    assert!(csp.starts_with("default-src 'none'; script-src 'self'; style-src 'self'"));
    let html = String::from_utf8_lossy(&response.body);
    assert!(!html.contains("http://") && !html.contains("https://") && !html.contains("<script>"));
}
