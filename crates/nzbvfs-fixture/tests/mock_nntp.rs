//! The mock server through Atlas's real client: auth, BODY, ARTICLE, STAT,
//! 430 for missing ids, and failover between two servers.

use std::time::Duration;

use atlas::config::UsenetServer;
use atlas::nntp::{Conn, Pool};
use nzbvfs_fixture::article::ArticleStore;
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};
use nzbvfs_fixture::yenc::{PostOptions, post_file};

fn server_config(port: u16) -> UsenetServer {
    let mut server = UsenetServer::new("127.0.0.1", "fixture", "fixture", port);
    server.ssl = Some(false);
    server.compress = Some(false);
    server.connections = Some(2);
    server
}

fn store_with_two_articles() -> (ArticleStore, String, String, Vec<u8>, Vec<u8>) {
    let store = ArticleStore::new();
    let mut posted = Vec::new();
    let a = post_file(
        "a.bin",
        b"first article payload",
        &PostOptions {
            article_size: 1 << 20,
            ..Default::default()
        },
        &mut |article| posted.push(article),
    );
    let b = post_file(
        "b.bin",
        b"second article payload",
        &PostOptions {
            article_size: 1 << 20,
            ..Default::default()
        },
        &mut |article| posted.push(article),
    );
    for article in &posted {
        store.insert(article.clone());
    }
    let id_a = a.articles[0].message_id.clone();
    let id_b = b.articles[0].message_id.clone();
    (
        store,
        id_a,
        id_b,
        b"first article payload".to_vec(),
        b"second article payload".to_vec(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn body_article_and_stat_answer_and_missing_ids_are_430() {
    let (store, id_a, id_b, data_a, _data_b) = store_with_two_articles();
    let server = MockNntpServer::start(store, MockServerConfig::default().missing([id_b.clone()]))
        .await
        .unwrap();
    let mut conn = Conn::open(&server_config(server.port()), Duration::from_secs(5), false)
        .await
        .unwrap();

    assert_eq!(conn.body(&id_a).await.unwrap(), data_a);
    conn.stat(&id_a).await.expect("STAT finds the article");
    let raw = conn
        .article_raw(&id_a, 1 << 20)
        .await
        .unwrap()
        .expect("ARTICLE fits");
    let text = String::from_utf8_lossy(&raw);
    assert!(text.contains("Subject: "), "ARTICLE includes headers");
    assert!(text.contains("=ybegin"), "ARTICLE includes the body");

    let error = conn.body(&id_b).await.unwrap_err();
    assert!(
        error.to_string().contains("430"),
        "missing id is a 430: {error}"
    );
    assert!(conn.stat(&id_b).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wrong_password_is_refused() {
    let (store, _id_a, _id_b, _data_a, _data_b) = store_with_two_articles();
    let server = MockNntpServer::start(store, MockServerConfig::default())
        .await
        .unwrap();
    let mut wrong = UsenetServer::new("127.0.0.1", "fixture", "not-the-password", server.port());
    wrong.ssl = Some(false);
    wrong.compress = Some(false);
    let error = match Conn::open(&wrong, Duration::from_secs(5), false).await {
        Ok(_) => panic!("a wrong password must not open a connection"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("481"),
        "rejected auth is a 481: {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pool_fails_over_to_the_server_that_has_the_article() {
    let (store, _id_a, id_b, _data_a, data_b) = store_with_two_articles();
    let first = MockNntpServer::start(
        store.clone(),
        MockServerConfig::default().missing([id_b.clone()]),
    )
    .await
    .unwrap();
    let second = MockNntpServer::start(store, MockServerConfig::default())
        .await
        .unwrap();

    let mut config_a = server_config(first.port());
    config_a.priority = 1;
    let mut config_b = server_config(second.port());
    config_b.priority = 2;
    let pool = Pool::new(&[config_a, config_b]);

    assert_eq!(
        pool.fetch_body(&id_b).await.unwrap(),
        data_b,
        "server two serves what server one lacks"
    );
}
