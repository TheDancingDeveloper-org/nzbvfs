//! Tell the stream board what Plex is playing (WI-6419).
//!
//! While files are being read, `GET /status/sessions` is polled, and asked
//! again as soon as a new file is requested. A session's part file under
//! `NZBVFS_PLEX_PATH_PREFIX` is the served path under `/ready`.

use std::sync::Arc;
use std::time::Duration;

use nzbvfs_article::StreamBoard;
use serde_json::Value;

use crate::plex_refresh::PlexConfig;

/// Poll interval while files are being read.
const POLL: Duration = Duration::from_secs(2);
/// Shortest gap between two requests.
const MIN_GAP: Duration = Duration::from_millis(500);

/// The served paths (`/ready/...`) of the ready files in a sessions reply.
pub fn playing_paths(body: &str, path_prefix: &str) -> Result<Vec<String>, String> {
    let reply: Value =
        serde_json::from_str(body).map_err(|error| format!("bad sessions reply: {error}"))?;
    let list = |value: &Value, key: &str| value[key].as_array().cloned().unwrap_or_default();
    let mut paths = Vec::new();
    for item in list(&reply["MediaContainer"], "Metadata") {
        for media in list(&item, "Media") {
            for part in list(&media, "Part") {
                if let Some(rest) = part["file"]
                    .as_str()
                    .and_then(|file| file.strip_prefix(path_prefix))
                    .filter(|rest| rest.starts_with('/'))
                {
                    paths.push(format!("{}{rest}", nzbvfs_http::READY_ROOT));
                }
            }
        }
    }
    Ok(paths)
}

fn fetch(agent: &ureq::Agent, config: &PlexConfig) -> Result<Vec<String>, String> {
    let body = agent
        .get(format!("{}/status/sessions", config.base_url))
        .header("X-Plex-Token", &config.token)
        .header("Accept", "application/json")
        .call()
        .map_err(|error| error.to_string())?
        .body_mut()
        .read_to_string()
        .map_err(|error| error.to_string())?;
    playing_paths(&body, &config.path_prefix)
}

/// Report Plex's sessions to `board` for as long as the runtime lives.
pub async fn watch(config: PlexConfig, board: Arc<StreamBoard>) {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(5)))
        .build()
        .into();
    let mut failing = false;
    loop {
        if !board.active() {
            board.requested().await;
        }
        let (asker, asked) = (agent.clone(), config.clone());
        match tokio::task::spawn_blocking(move || fetch(&asker, &asked)).await {
            Ok(Ok(paths)) => {
                failing = false;
                board.report_blind(false);
                if board.report_playing(&paths) {
                    log::info!("stream-first: Plex is playing {}", paths.join(", "));
                }
            }
            Ok(Err(error)) => {
                if !failing {
                    log::warn!("stream-first: cannot read Plex sessions: {error}");
                }
                failing = true;
                board.report_blind(true);
            }
            Err(error) => log::warn!("stream-first: sessions task failed: {error}"),
        }
        tokio::time::sleep(MIN_GAP).await;
        let _ = tokio::time::timeout(POLL - MIN_GAP, board.requested()).await;
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    use nzbvfs_article::{FetchClass, StreamFirstConfig};

    use super::*;

    const REPLY: &str = r#"{"MediaContainer":{"size":2,"Metadata":[
        {"Media":[{"Part":[{"file":"/mnt/nzbvfs-ready/ready/Movies/A (2016)/A.mkv"}]}]},
        {"Media":[{"Part":[{"file":"/media/Movies/B.mkv"}]}]}]}}"#;

    #[test]
    fn only_ready_files_are_reported_as_served_paths() {
        let paths = playing_paths(REPLY, "/mnt/nzbvfs-ready/ready").unwrap();
        assert_eq!(paths, ["/ready/Movies/A (2016)/A.mkv"]);
        let idle = r#"{"MediaContainer":{"size":0}}"#;
        assert!(playing_paths(idle, "/mnt").unwrap().is_empty());
        assert!(playing_paths("<html>", "/mnt").is_err());
    }

    #[tokio::test]
    async fn a_requested_file_gets_plex_asked_and_marked_playing() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for mut stream in listener.incoming().map_while(Result::ok) {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                while reader.read_line(&mut line).is_ok_and(|n| n > 2) {
                    line.clear();
                }
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{REPLY}",
                    REPLY.len()
                );
            }
        });
        let config = PlexConfig {
            base_url,
            token: "t".into(),
            sections: Default::default(),
            path_prefix: "/mnt/nzbvfs-ready/ready".into(),
            delay: Duration::ZERO,
            debounce: Duration::ZERO,
            retry_delay: Duration::ZERO,
            max_attempts: 1,
            timeout: Duration::from_secs(5),
        };
        let board = Arc::new(StreamBoard::new(StreamFirstConfig {
            new_window: Duration::ZERO,
            scanners: vec![std::net::Ipv4Addr::LOCALHOST.into()],
            ..StreamFirstConfig::default()
        }));
        let path = "/ready/Movies/A (2016)/A.mkv";
        let task = tokio::spawn(watch(config, board.clone()));
        board.note_read(path, 0);
        assert_eq!(board.speculation_class(path), FetchClass::Background);
        tokio::time::timeout(Duration::from_secs(10), async {
            while board.speculation_class(path) != FetchClass::Readahead {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("Plex was never asked");
        task.abort();
    }
}
