//! The byte source the engine needs, and the bridge to the article layer.
//!
//! N4 must not depend on N3's cache, which is still being written. The engine
//! therefore asks only for one thing: decode one article by message-id and say
//! where its bytes belong. N3's `Fetcher` can implement [`ByteSource`] (or
//! implement [`ArticleSource`], which gets it for free) and slot in unchanged.

pub use nzbvfs_article::{ArticleError, ArticleSource, Decoded, Presence, SizeHint};
pub use nzbvfs_nzb::MessageId;

/// A source of decoded yEnc articles.
///
/// The signature is deliberately identical to `nzbvfs-article`'s
/// [`ArticleSource`]: the engine needs no cache, no readahead and no policy,
/// only `fetch(id) -> decoded bytes with extents`.
pub trait ByteSource: Send + Sync + 'static {
    fn fetch(
        &self,
        id: &MessageId,
        hint: SizeHint,
    ) -> impl std::future::Future<Output = Result<Decoded, ArticleError>> + Send;

    /// Whether the article is present, without its body. A source that
    /// cannot ask answers `Unknown`, which no caller treats as a miss.
    fn exists(&self, _id: &MessageId) -> impl std::future::Future<Output = Presence> + Send {
        async {
            Presence::Unknown(ArticleError::Protocol {
                detail: "this source cannot STAT".into(),
            })
        }
    }
}

impl<T> ByteSource for T
where
    T: ArticleSource + Send + Sync + 'static,
{
    fn fetch(
        &self,
        id: &MessageId,
        hint: SizeHint,
    ) -> impl std::future::Future<Output = Result<Decoded, ArticleError>> + Send {
        ArticleSource::fetch(self, id, hint)
    }

    fn exists(&self, id: &MessageId) -> impl std::future::Future<Output = Presence> + Send {
        ArticleSource::exists(self, id)
    }
}
