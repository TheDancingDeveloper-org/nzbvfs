//! The byte source the engine needs, and the bridge to the article layer.
//!
//! N4 must not depend on N3's cache, which is still being written. The engine
//! therefore asks only for one thing: decode one article by message-id and say
//! where its bytes belong. N3's `Fetcher` can implement [`ByteSource`] (or
//! implement [`ArticleSource`], which gets it for free) and slot in unchanged.

pub use nzbvfs_article::{ArticleError, ArticleSource, Decoded, SizeHint};
pub use nzbvfs_nzb::MessageId;

/// A source of decoded yEnc articles.
///
/// The signature is deliberately identical to `nzbvfs-article`'s
/// [`ArticleSource`]: the engine needs no cache, no readahead and no policy,
/// only `fetch(id) -> decoded bytes with extents`.
#[allow(async_fn_in_trait)]
pub trait ByteSource: Send + Sync {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError>;
}

impl<T> ByteSource for T
where
    T: ArticleSource + Send + Sync,
{
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        ArticleSource::fetch(self, id, hint).await
    }
}
