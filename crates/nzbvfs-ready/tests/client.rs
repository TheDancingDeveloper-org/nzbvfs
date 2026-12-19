//! `HttpReadyApi` against a scripted nzbvault: paths, bearer tokens, ETag,
//! `X-Ready-Seq`, 304, 410 and the feedback body.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nzbvfs_ready::{ApiError, ChangesOutcome, Feedback, HttpReadyApi, ListOutcome, ReadyApi};

#[derive(Debug, Clone)]
struct Seen {
    line: String,
    auth: String,
    if_none_match: Option<String>,
    body: String,
}

/// Answer each request with `respond(request line)`; record what came in.
fn serve(
    respond: impl Fn(&Seen) -> (u16, Vec<(String, String)>, Vec<u8>) + Send + 'static,
) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut request = Seen {
                line: line.trim().to_string(),
                auth: String::new(),
                if_none_match: None,
                body: String::new(),
            };
            let mut length = 0usize;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                let header = header.trim();
                if header.is_empty() {
                    break;
                }
                let (name, value) = header.split_once(':').unwrap();
                match name.to_ascii_lowercase().as_str() {
                    "authorization" => request.auth = value.trim().into(),
                    "if-none-match" => request.if_none_match = Some(value.trim().into()),
                    "content-length" => length = value.trim().parse().unwrap(),
                    _ => {}
                }
            }
            let mut body = vec![0u8; length];
            reader.read_exact(&mut body).unwrap();
            request.body = String::from_utf8(body).unwrap();
            let (status, headers, body) = respond(&request);
            log.lock().unwrap().push(request);
            let mut out = format!(
                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n",
                body.len()
            );
            for (name, value) in headers {
                out.push_str(&format!("{name}: {value}\r\n"));
            }
            out.push_str("\r\n");
            stream.write_all(out.as_bytes()).unwrap();
            stream.write_all(&body).unwrap();
        }
    });
    (base, seen)
}

const PAGE: &str = r#"{"items":[{"slot":"movie:1","title_id":"t1","type":"movie","tmdb_id":949,"title":"Heat","year":1995,"season":0,"episode":0,"release_id":"r1","nzb_sha256":"ab","inner_name":"Heat.mkv","container":"mkv","size":123,"facts_version":2,"slot_since":1700000000,"binding_rev":4}],"next_cursor":"bW92aWU6MQ"}"#;

#[test]
fn the_client_speaks_nzbvaults_ready_api() {
    let (base, seen) = serve(|request| {
        let line = request.line.as_str();
        let json = |body: &str| body.as_bytes().to_vec();
        if line.starts_with("GET /api/v1/ready?") {
            if request.if_none_match.as_deref() == Some("\"e1\"") {
                return (304, vec![("X-Ready-Seq".into(), "42".into())], Vec::new());
            }
            return (
                200,
                vec![
                    ("X-Ready-Seq".into(), "42".into()),
                    ("ETag".into(), "\"e1\"".into()),
                ],
                json(PAGE),
            );
        }
        if line.starts_with("GET /api/v1/ready/changes?since=1&") {
            return (410, Vec::new(), Vec::new());
        }
        if line.starts_with("GET /api/v1/ready/changes?") {
            return (
                200,
                Vec::new(),
                json(
                    r#"{"changes":[{"seq":43,"action":"unbind","slot":"movie:1","reason":"x","binding_rev":4}],"next_seq":43,"has_more":false}"#,
                ),
            );
        }
        if line.starts_with("GET /api/v1/releases/r%2F1/nzb?sha=ab ") {
            return (200, Vec::new(), b"<nzb/>".to_vec());
        }
        if line.starts_with("POST /api/v1/ready/feedback") {
            return (204, Vec::new(), Vec::new());
        }
        (503, Vec::new(), Vec::new())
    });
    let api = HttpReadyApi::new(
        &format!("{base}/api/v1/"),
        "read-token".into(),
        Some("verifier-token".into()),
        Duration::from_secs(5),
    );

    let ListOutcome::Page { page, etag, seq } = api.list("", 2, None).unwrap() else {
        panic!("expected a page");
    };
    assert_eq!(seq, 42);
    assert_eq!(etag.as_deref(), Some("\"e1\""));
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].media_type, "movie");
    assert_eq!(page.items[0].binding_rev, 4);
    assert_eq!(page.next_cursor, "bW92aWU6MQ");
    assert_eq!(
        api.list("bW92aWU6MQ", 2, Some("\"e1\"")).unwrap(),
        ListOutcome::NotModified { seq: 42 }
    );

    assert_eq!(api.changes(1, 10).unwrap(), ChangesOutcome::Gone);
    let ChangesOutcome::Changes(changes) = api.changes(42, 10).unwrap() else {
        panic!("expected changes");
    };
    assert_eq!(changes.next_seq, 43);
    assert_eq!(changes.changes[0].action, "unbind");
    assert!(changes.changes[0].item.is_none());

    assert_eq!(api.fetch_nzb("r/1", "ab").unwrap(), b"<nzb/>");
    let error: ApiError = api.fetch_nzb("r2", "cd").unwrap_err();
    assert!(error.transient, "a 503 is retried");
    assert!(!error.message.contains("token"));

    api.feedback(&Feedback {
        release_id: "r1".into(),
        nzb_sha256: "ab".into(),
        reason: "health".into(),
        kind: nzbvfs_ready::FeedbackKind::MissingArticles,
        advertised_size: 0,
        actual_size: 0,
        planner: "nzbvfs".into(),
        detail: String::new(),
        offset: None,
    })
    .unwrap();

    let seen = seen.lock().unwrap().clone();
    assert!(
        seen[0].line.starts_with("GET /api/v1/ready?limit=2 "),
        "{seen:?}"
    );
    assert!(seen[1].line.contains("cursor=bW92aWU6MQ"), "{seen:?}");
    for request in &seen {
        let want = if request.line.starts_with("POST") {
            "Bearer verifier-token"
        } else {
            "Bearer read-token"
        };
        assert_eq!(request.auth, want, "{}", request.line);
    }
    let feedback = &seen.last().unwrap().body;
    assert!(feedback.contains(r#""reason":"health""#), "{feedback}");
    assert!(feedback.contains(r#""planner":"nzbvfs""#), "{feedback}");
    assert!(!feedback.contains("advertised_size"), "{feedback}");
}
