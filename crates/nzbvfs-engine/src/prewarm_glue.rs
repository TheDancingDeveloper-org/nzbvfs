//! Engine glue for the pre-warm (WI-4491): a [`Fetcher`] that reads a member's
//! range through the engine at [`FetchClass::Background`].

use std::marker::PhantomData;
use std::ops::Range;
use std::sync::Arc;

use nzbvfs_article::priority::{FetchClass, with_class};

use crate::member::Member;
use crate::prewarm::{FetchError, FetchFuture, Fetcher, MemberKey};
use crate::source::ByteSource;

/// Bytes read per call while warming a range.
const CHUNK: usize = 1024 * 1024;

/// Warms ranges by reading them through the member, so the articles land in
/// the source's evictable cache. `resolve` maps a key to an open member (the
/// embedder holds the engine and its releases).
pub struct MemberFetcher<S, F> {
    resolve: F,
    _source: PhantomData<fn() -> S>,
}

impl<S, F> MemberFetcher<S, F> {
    pub fn new(resolve: F) -> Self {
        MemberFetcher {
            resolve,
            _source: PhantomData,
        }
    }
}

impl<S, F> Fetcher for MemberFetcher<S, F>
where
    S: ByteSource,
    F: Fn(&MemberKey) -> Option<Arc<Member<S>>> + Send + Sync,
{
    fn fetch_low_priority(&self, key: &MemberKey, range: Range<u64>) -> FetchFuture {
        let member = (self.resolve)(key);
        Box::pin(async move {
            let member = member.ok_or_else(|| FetchError("member is not open".into()))?;
            with_class(FetchClass::Background, async move {
                let mut buf = vec![0u8; CHUNK];
                let mut at = range.start;
                while at < range.end {
                    let want = ((range.end - at) as usize).min(CHUNK);
                    let n = member
                        .read_uncached(at, &mut buf[..want])
                        .await
                        .map_err(|error| FetchError(error.to_string()))?;
                    if n == 0 {
                        break;
                    }
                    at += n as u64;
                }
                Ok(())
            })
            .await
        })
    }
}
