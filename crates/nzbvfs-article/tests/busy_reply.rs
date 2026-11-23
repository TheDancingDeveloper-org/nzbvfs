//! WI-4519: a server (or proxy) that answers every article command with
//! `503 busy` is transient on both clients: a `Timeout`, never a `Protocol`
//! error, and a STAT is `Unknown`, never `Missing`.

use atlas::config::UsenetServer;
use nzbvfs_article::{
    ArticleError, ArticleSource, AtlasArticleSource, MessageId, NzbNntpArticleSource, Presence,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

async fn busy_server() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let (read, mut write) = stream.into_split();
                let mut lines = BufReader::new(read).lines();
                if write.write_all(b"200 hello\r\n").await.is_err() {
                    return;
                }
                while let Ok(Some(line)) = lines.next_line().await {
                    let upper = line.to_ascii_uppercase();
                    let reply: &[u8] = if upper.starts_with("AUTHINFO USER") {
                        b"381 password\r\n"
                    } else if upper.starts_with("AUTHINFO PASS") {
                        b"281 ok\r\n"
                    } else if upper.starts_with("ARTICLE")
                        || upper.starts_with("BODY")
                        || upper.starts_with("STAT")
                        || upper.starts_with("HEAD")
                    {
                        b"503 Backend busy\r\n"
                    } else if upper.starts_with("QUIT") {
                        return;
                    } else {
                        b"200 ok\r\n"
                    };
                    if write.write_all(reply).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    port
}

fn server(port: u16) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(1);
    server
}

fn id() -> MessageId {
    MessageId::parse("busy-test@example").unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn atlas_treats_503_as_transient() {
    let port = busy_server().await;
    let source = AtlasArticleSource::new(&[server(port)]);
    let error = source.fetch(&id(), Default::default()).await.unwrap_err();
    assert_eq!(error, ArticleError::Timeout, "{error}");
    assert_eq!(source.metrics().miss, 0, "busy is not a miss");
    assert!(matches!(
        source.exists(&id()).await,
        Presence::Unknown(ArticleError::Timeout)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nzb_nntp_treats_503_as_transient() {
    let port = busy_server().await;
    let source = NzbNntpArticleSource::new(&[server(port)]);
    let error = source.fetch(&id(), Default::default()).await.unwrap_err();
    assert_eq!(error, ArticleError::Timeout, "{error}");
    assert!(matches!(
        source.exists(&id()).await,
        Presence::Unknown(ArticleError::Timeout)
    ));
}
