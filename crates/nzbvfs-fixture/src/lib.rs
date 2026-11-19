//! No-network fixture for nzbvfs: a mock NNTP server and a posted-release
//! generator (yEnc articles, NZB, RAR4/RAR5/7z and PAR2 sets).
//!
//! Everything here is dev-only. The mock server speaks the subset of NNTP that
//! `atlas::nntp` uses (`BODY`, `ARTICLE`, `HEAD`, `STAT`, `AUTHINFO`, `DATE`,
//! `GROUP`, `QUIT`), so a test can build a complete release, post it in
//! process, and read it back through the real Atlas client with no network.
//!
//! ```no_run
//! # async fn demo() -> anyhow::Result<()> {
//! use nzbvfs_fixture::{fixture, nntp};
//!
//! let made = fixture::generate(
//!     std::path::Path::new("episode.mkv"),
//!     std::path::Path::new("/tmp/fixture"),
//!     &fixture::FixtureOptions::default(),
//! )?;
//! let server = nntp::MockNntpServer::start(made.store.clone(), nntp::MockServerConfig::default()).await?;
//! // point an Atlas pool at server.addr()
//! # let _ = server; Ok(())
//! # }
//! ```

pub mod article;
pub mod config;
pub mod fixture;
pub mod nntp;
pub mod nzb;
pub mod rar;
pub mod sevenz;
pub mod yenc;

pub use article::{Article, ArticleStore};
pub use config::{NzbvfsConfig, ServerEndpoint, write_nzbvfs_config};
pub use fixture::{Fixture, FixtureKind, FixtureOptions, Release, generate};
pub use nntp::{MockNntpServer, MockServerConfig, RequestCounts};
