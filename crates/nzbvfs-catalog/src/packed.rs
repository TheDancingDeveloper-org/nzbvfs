//! Packed ready NZBs (WI-5868).
//!
//! A ready NZB is stored once per opened release, with its layout. Both are
//! large (about 0.9 MB of NZB and 0.8 MB of layout JSON on average) and
//! repetitive, and 37 000 of them made a 64 GB catalogue. They are stored
//! gzip-packed behind a short marker. A value without the marker is a legacy
//! plain row and reads as it is, so no schema change is needed and an old
//! row stays readable until [`Catalog::ready_pack_batch`] rewrites it.
//!
//! [`Catalog::ready_pack_batch`]: crate::Catalog::ready_pack_batch

use std::borrow::Cow;
use std::io::{Read, Write};

use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;

use crate::error::{CatalogError, Result};

/// Starts every packed value. An NZB (XML) or layout (JSON) never starts so.
const MAGIC: &[u8] = b"nzbvfs-gz1\0";

/// Pack `plain` for storage.
pub(crate) fn pack(plain: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(plain.len() / 4 + MAGIC.len() + 64);
    out.extend_from_slice(MAGIC);
    let mut encoder = GzEncoder::new(out, Compression::new(6));
    encoder
        .write_all(plain)
        .map_err(|error| CatalogError::Corrupt(format!("packing a ready NZB: {error}")))?;
    encoder
        .finish()
        .map_err(|error| CatalogError::Corrupt(format!("packing a ready NZB: {error}")))
}

/// The plain bytes of a stored value, packed or legacy.
pub(crate) fn unpack(stored: &[u8]) -> Result<Cow<'_, [u8]>> {
    let Some(body) = stored.strip_prefix(MAGIC) else {
        return Ok(Cow::Borrowed(stored));
    };
    let mut plain = Vec::with_capacity(body.len().saturating_mul(4));
    GzDecoder::new(body)
        .read_to_end(&mut plain)
        .map_err(|error| CatalogError::Corrupt(format!("unpacking a ready NZB: {error}")))?;
    Ok(Cow::Owned(plain))
}

/// The plain text of a stored value, packed or legacy.
pub(crate) fn unpack_text(stored: &[u8]) -> Result<String> {
    String::from_utf8(unpack(stored)?.into_owned())
        .map_err(|error| CatalogError::Corrupt(format!("stored layout is not UTF-8: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_packed_value_round_trips_and_shrinks() {
        let plain = "{\"volume\":0,\"len\":199999864},".repeat(5000);
        let packed = pack(plain.as_bytes()).unwrap();
        assert!(packed.len() * 10 < plain.len(), "repetitive JSON shrinks");
        assert_eq!(unpack(&packed).unwrap().as_ref(), plain.as_bytes());
        assert_eq!(unpack_text(&packed).unwrap(), plain);
    }

    #[test]
    fn a_legacy_value_reads_as_it_is() {
        assert_eq!(unpack(b"<nzb/>").unwrap().as_ref(), b"<nzb/>");
        assert_eq!(unpack_text(b"{}").unwrap(), "{}");
        assert_eq!(unpack(b"").unwrap().as_ref(), b"");
    }

    #[test]
    fn a_damaged_packed_value_is_corrupt() {
        let mut packed = pack(b"hello hello hello").unwrap();
        packed.truncate(MAGIC.len() + 4);
        assert!(matches!(unpack(&packed), Err(CatalogError::Corrupt(_))));
    }
}
