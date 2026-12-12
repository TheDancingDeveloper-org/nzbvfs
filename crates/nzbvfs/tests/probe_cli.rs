//! ED-2 done-when 1 (WI-5513): the `nzbvfs-probe` binary (and `nzbvfs
//! probe`) as verify-bridge runs it, against the mock NNTP server: facts on
//! stdout with exit 0, exit 1 transient, exit 2 bad input, and no provider
//! credential anywhere in stderr, even with trace logging on.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use nzbvfs_fixture::article::ArticleStore;
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::nzb::{self, NzbFile};
use nzbvfs_fixture::yenc::{self, PostOptions, PostedFile};

const USER: &str = "canary-user-7d1f";
const PASS: &str = "canary-pass-4be9";

fn media(len: usize, salt: usize) -> Vec<u8> {
    (0..len)
        .map(|n| {
            ((n + salt * 7919)
                .wrapping_mul(2_654_435_761)
                .rotate_left(13)
                >> 11) as u8
        })
        .collect()
}

fn post(store: &ArticleStore, files: &[(&str, Vec<u8>)]) -> (Vec<u8>, Vec<PostedFile>) {
    let options = PostOptions {
        article_size: 16 * 1024,
        ..PostOptions::default()
    };
    let mut nzb_files = Vec::new();
    let mut posted = Vec::new();
    for (name, bytes) in files {
        let file = yenc::post_file(name, bytes, &options, &mut |a| store.insert(a));
        nzb_files.push(NzbFile::from_posted(
            "fixture <f@nzbvfs.invalid>",
            "Wed, 18 Nov 2026 00:00:00 +0000",
            &file,
        ));
        posted.push(file);
    }
    (nzb::render(&nzb_files).into_bytes(), posted)
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut out = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    out.write_all(bytes).unwrap();
    out.finish().unwrap()
}

/// Ether's provider list, as verify-bridge writes it.
fn providers(dir: &Path, port: u16, user: &str, pass: &str) -> PathBuf {
    let path = dir.join("providers.json");
    std::fs::write(
        &path,
        format!(
            r#"{{"providers":[{{"id":"wd1-1","host":"127.0.0.1","port":{port},"tls":false,
            "username":"{user}","password":"{pass}","connections":2,"enabled":true}}]}}"#
        ),
    )
    .unwrap();
    path
}

async fn run(bin: &str, args: Vec<String>) -> Output {
    let bin = bin.to_string();
    tokio::task::spawn_blocking(move || {
        Command::new(bin)
            .args(args)
            .env("NZBVFS_LOG", "trace")
            .output()
            .unwrap()
    })
    .await
    .unwrap()
}

fn bridge_args(providers: &Path, nzb: &Path) -> Vec<String> {
    vec![
        "--providers".into(),
        providers.display().to_string(),
        "--nzb".into(),
        nzb.display().to_string(),
        "--timeout".into(),
        "30s".into(),
    ]
}

fn assert_clean(out: &Output) {
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    for secret in [USER, PASS] {
        assert!(
            !stderr.contains(secret),
            "stderr leaks a credential:\n{stderr}"
        );
        assert!(
            !stdout.contains(secret),
            "stdout leaks a credential:\n{stdout}"
        );
    }
}

const PROBE: &str = env!("CARGO_BIN_EXE_nzbvfs-probe");
const NZBVFS: &str = env!("CARGO_BIN_EXE_nzbvfs");

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_bridge_command_line_prints_probe_facts() {
    let store = ArticleStore::new();
    let server = MockNntpServer::start(store.clone(), MockServerConfig::new(USER, PASS))
        .await
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let data = media(90 * 1024 + 5, 1);
    let (nzb, _) = post(&store, &[("Heat.1995.1080p.mkv", data.clone())]);
    let nzb_path = tmp.path().join("x.nzb.gz");
    std::fs::write(&nzb_path, gzip(&nzb)).unwrap();
    let prov = providers(tmp.path(), server.port(), USER, PASS);

    let out = run(PROBE, bridge_args(&prov, &nzb_path)).await;
    assert_clean(&out);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let facts: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(facts["facts_version"], 1);
    assert_eq!(
        facts["planner"],
        format!("nzbvfs-{}", env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(facts["kind"], "direct");
    assert_eq!(facts["inner_name"], "Heat.1995.1080p.mkv");
    assert_eq!(facts["container"], "mkv");
    assert_eq!(facts["size"], data.len() as u64);
    assert_eq!(facts["video"], true);
    assert_eq!(facts["head_sha256"].as_str().unwrap().len(), 64);
    assert!(facts["articles_read"].as_i64().unwrap() > 0);

    // `nzbvfs probe` is the same program, and a plain NZB on stdin works.
    let mut args = vec!["probe".to_string()];
    args.extend(bridge_args(&prov, &nzb_path));
    let sub = run(NZBVFS, args).await;
    assert_eq!(sub.status.code(), Some(0));
    let sub: serde_json::Value = serde_json::from_slice(&sub.stdout).unwrap();
    assert_eq!(sub, facts);

    let plain = tmp.path().join("x.nzb");
    std::fs::write(&plain, &nzb).unwrap();
    let positional = run(
        PROBE,
        vec![
            "--providers".into(),
            prov.display().to_string(),
            plain.display().to_string(),
        ],
    )
    .await;
    assert_eq!(positional.status.code(), Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transient_failures_exit_1_without_credentials() {
    let store = ArticleStore::new();
    let server = MockNntpServer::start(store.clone(), MockServerConfig::new(USER, PASS))
        .await
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let (nzb, posted) = post(&store, &[("Broken.mkv", media(100 * 1024, 2))]);
    store.remove(&posted[0].articles[3].message_id).unwrap();
    let nzb_path = tmp.path().join("broken.nzb");
    std::fs::write(&nzb_path, &nzb).unwrap();

    // Missing articles.
    let prov = providers(tmp.path(), server.port(), USER, PASS);
    let out = run(PROBE, bridge_args(&prov, &nzb_path)).await;
    assert_clean(&out);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("missing"), "{stderr}");

    // A refused login: the file holds the canaries, the server wants others.
    let other = MockNntpServer::start(store.clone(), MockServerConfig::new("someone", "else"))
        .await
        .unwrap();
    let prov = providers(tmp.path(), other.port(), USER, PASS);
    let out = run(PROBE, bridge_args(&prov, &nzb_path)).await;
    assert_clean(&out);
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Nothing listening.
    let closed = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let prov = providers(tmp.path(), closed, USER, PASS);
    let mut args = bridge_args(&prov, &nzb_path);
    args[5] = "5s".into();
    let out = run(PROBE, args).await;
    assert_clean(&out);
    assert_eq!(out.status.code(), Some(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bad_input_exits_2_without_quoting_the_providers_file() {
    let tmp = tempfile::tempdir().unwrap();
    let store = ArticleStore::new();
    let (nzb, _) = post(&store, &[("A.mkv", media(1000, 3))]);
    let good_nzb = tmp.path().join("a.nzb");
    std::fs::write(&good_nzb, &nzb).unwrap();
    let good_prov = providers(tmp.path(), 1, USER, PASS);

    let bad_prov = tmp.path().join("bad.json");
    std::fs::write(
        &bad_prov,
        format!(r#"{{"providers":[{{"host":"h","port":"{PASS}","username":"{USER}"}}]}}"#),
    )
    .unwrap();
    let broken_prov = tmp.path().join("broken.yml");
    std::fs::write(
        &broken_prov,
        format!("providers: [{{ username: {USER}, password: [{PASS}"),
    )
    .unwrap();
    let empty = tmp.path().join("empty.nzb");
    std::fs::write(&empty, b"").unwrap();
    let junk = tmp.path().join("junk.nzb.gz");
    std::fs::write(&junk, [0x1f, 0x8b, 0, 1, 2, 3]).unwrap();
    let missing = tmp.path().join("missing.nzb");

    for (prov, nzb_path) in [
        (&bad_prov, &good_nzb),
        (&broken_prov, &good_nzb),
        (&tmp.path().join("nope.json"), &good_nzb),
        (&good_prov, &empty),
        (&good_prov, &junk),
        (&good_prov, &missing),
    ] {
        let out = run(PROBE, bridge_args(prov, nzb_path)).await;
        assert_clean(&out);
        assert_eq!(
            out.status.code(),
            Some(2),
            "{prov:?} {nzb_path:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty());
    }
    let out = run(PROBE, vec!["--bogus".into()]).await;
    assert_eq!(out.status.code(), Some(2));
}
