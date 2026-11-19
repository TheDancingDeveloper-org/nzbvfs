use bytes::Bytes;
use nntmux_yenc::{ArticleFrame, Fields};

use crate::error::ArticleError;

/// What the yEnc framing said about the article, including the fields the
/// extents rule throws away.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct YencMeta {
    /// The header's `name=`, surfaced for diagnostics. Never used to place
    /// bytes: a randomising poster can put anything here.
    pub name: Option<String>,
    /// The header's whole-file `size=`.
    pub header_size: Option<u64>,
    /// The header's `part=`.
    pub part: Option<u64>,
    /// The header's `total=`.
    pub total: Option<u64>,
    /// The trailer's per-part `size=`.
    pub trailer_size: Option<u64>,
    /// The whole-file CRC-32 when the trailer carries one (single part, or the
    /// last part of a multi-part file).
    pub crc32: Option<u32>,
    /// The per-part CRC-32 from the trailer's `pcrc32=`.
    pub part_crc32: Option<u32>,
    /// A header or trailer field said something the authoritative extents
    /// disprove; the field was discarded.
    pub contradictory_header: bool,
}

/// One decoded article and where its bytes belong.
///
/// `begin..end` is a 0-based half-open range, so a multipart article posted
/// with `=ypart begin=1 end=700` comes back as `begin = 0, end = 700`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decoded {
    pub begin: u64,
    pub end: u64,
    pub data: Bytes,
    /// `Some(true)` when a trailer checksum was present and matched.
    /// A mismatch is returned as [`ArticleError::Corrupt`] instead.
    pub crc_ok: Option<bool>,
    pub meta: YencMeta,
}

impl Decoded {
    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

/// Decode one article body, applying the extents-over-size rule.
///
/// `max_article_bytes` bounds a single article's decoded length. A larger
/// extent is refused before anything is allocated; it is never clamped.
pub fn decode_article(body: &[u8], max_article_bytes: u64) -> Result<Decoded, ArticleError> {
    let frame = ArticleFrame::parse(body, true)
        .ok_or_else(|| protocol("article has no usable yEnc frame"))?;
    let payload = without_dangling_escape(frame.payload(body));
    let multipart = frame.is_multipart();

    // The extents are authoritative, so the sanity bound is applied to them
    // before the payload is decoded: a lying `end=` can never make us
    // allocate, whatever the header's `size=` says.
    let extents = if multipart {
        let part = frame
            .part
            .as_ref()
            .ok_or_else(|| protocol("multipart yEnc has no =ypart extents"))?;
        let begin = required_number(part, "begin")?;
        let end = required_number(part, "end")?;
        if begin == 0 || end < begin {
            return Err(protocol(format!(
                "=ypart extent begin={begin} end={end} is not a valid range"
            )));
        }
        let extent = end - begin + 1;
        if extent > max_article_bytes {
            return Err(protocol(format!(
                "=ypart extent begin={begin} end={end} ({extent} bytes) exceeds the \
                 {max_article_bytes}-byte article bound"
            )));
        }
        Some((begin - 1, end))
    } else {
        None
    };

    let data = nntmux_yenc::decoder::decode(payload);
    let length = data.len() as u64;

    let (begin, end, part_crc, whole_crc) = match extents {
        Some((begin, end)) => (
            begin,
            end,
            checksum(&frame.trailer, "pcrc32")?,
            checksum(&frame.trailer, "crc32")?,
        ),
        None => {
            if length > max_article_bytes {
                return Err(protocol(format!(
                    "single-part yEnc payload ({length} bytes) exceeds the \
                 {max_article_bytes}-byte article bound"
                )));
            }
            (0, length, None, checksum(&frame.trailer, "crc32")?)
        }
    };

    let expected_len = end - begin;
    if length != expected_len {
        return Err(protocol(format!(
            "yEnc payload is {length} bytes but the authoritative extent is \
             {expected_len} bytes"
        )));
    }

    let got = crc32fast::hash(&data);
    let expected_crc = if multipart { part_crc } else { whole_crc };
    let crc_ok = match expected_crc {
        Some(expected) if expected != got => {
            return Err(ArticleError::Corrupt {
                crc_expected: expected,
                crc_got: got,
            });
        }
        Some(_) => Some(true),
        None => None,
    };

    let header_size = lenient_number(&frame.header, "size");
    let part = lenient_number(&frame.header, "part");
    let total = lenient_number(&frame.header, "total");
    let trailer_size = lenient_number(&frame.trailer, "size");
    let trailer_part = lenient_number(&frame.trailer, "part");
    let trailer_total = lenient_number(&frame.trailer, "total");

    let mut contradictory = false;
    contradictory |= header_size.is_some_and(|size| end > size);
    contradictory |= matches!((part, total), (Some(part), Some(total)) if part > total);
    contradictory |= matches!((part, trailer_part), (Some(a), Some(b)) if a != b);
    contradictory |= matches!((total, trailer_total), (Some(a), Some(b)) if a != b);
    contradictory |= trailer_size.is_some_and(|size| size != expected_len);
    if !multipart {
        contradictory |= header_size.is_some_and(|size| size != length);
    }

    let meta = YencMeta {
        name: frame
            .header
            .get("name")
            .map(|name| String::from_utf8_lossy(name).into_owned()),
        header_size,
        part,
        total,
        trailer_size,
        crc32: whole_crc,
        part_crc32: part_crc,
        contradictory_header: contradictory,
    };

    Ok(Decoded {
        begin,
        end,
        data: Bytes::from(data),
        crc_ok,
        meta,
    })
}

fn protocol(detail: impl Into<String>) -> ArticleError {
    ArticleError::Protocol {
        detail: detail.into(),
    }
}

fn required_number(fields: &Fields, key: &str) -> Result<u64, ArticleError> {
    let raw = fields
        .get(key)
        .ok_or_else(|| protocol(format!("=ypart has no {key}=")))?;
    parse_number(raw).ok_or_else(|| protocol(format!("=ypart {key}= value is not a number")))
}

fn lenient_number(fields: &Fields, key: &str) -> Option<u64> {
    fields.get(key).and_then(parse_number)
}

fn parse_number(raw: &[u8]) -> Option<u64> {
    let text = std::str::from_utf8(raw).ok()?.trim();
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse::<u64>().ok()
}

fn checksum(fields: &Fields, key: &str) -> Result<Option<u32>, ArticleError> {
    let Some(raw) = fields.get(key) else {
        return Ok(None);
    };
    let text = std::str::from_utf8(raw)
        .map_err(|_| protocol(format!("{key}= is not valid text")))?
        .trim();
    if text.is_empty() || text.len() > 8 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(protocol(format!("{key}={text:?} is not a CRC-32")));
    }
    u32::from_str_radix(text, 16)
        .map(Some)
        .map_err(|error| protocol(format!("{key}={text:?} is not a CRC-32: {error}")))
}

/// A final odd run of `=` markers leaves the last one with no value byte.
/// Drop that marker rather than hand the decoder a truncated escape.
fn without_dangling_escape(payload: &[u8]) -> &[u8] {
    let mut count = 0usize;
    for byte in payload.iter().rev() {
        match byte {
            b'=' => count += 1,
            b'\r' | b'\n' => {}
            _ => break,
        }
    }
    if count % 2 == 1
        && let Some(marker) = payload.iter().rposition(|byte| *byte == b'=')
    {
        return &payload[..marker];
    }
    payload
}

#[cfg(test)]
mod tests {
    use super::*;

    fn yenc_payload(data: &[u8]) -> Vec<u8> {
        data.iter().map(|byte| byte.wrapping_add(42)).collect()
    }

    fn multipart_body(header_size: u64, begin: u64, end: u64, data: &[u8], crc: u32) -> Vec<u8> {
        let mut body = format!(
            "=ybegin part=1 total=2 line=128 size={header_size} name=lie\r\n\
             =ypart begin={begin} end={end}\r\n"
        )
        .into_bytes();
        body.extend_from_slice(&yenc_payload(data));
        body.extend_from_slice(
            format!("\r\n=yend size={} part=1 pcrc32={crc:08x}\r\n", data.len()).as_bytes(),
        );
        body
    }

    #[test]
    fn extents_beat_a_contradictory_header() {
        let data = b"hello";
        let crc = crc32fast::hash(data);
        let body = multipart_body(3, 5, 9, data, crc);

        let decoded = decode_article(&body, 1024).unwrap();
        assert_eq!(decoded.begin, 4);
        assert_eq!(decoded.end, 9);
        assert_eq!(decoded.data.as_ref(), data);
        assert_eq!(decoded.crc_ok, Some(true));
        assert_eq!(decoded.meta.header_size, Some(3), "the lie is surfaced");
        assert!(decoded.meta.contradictory_header);
        assert_eq!(decoded.meta.part_crc32, Some(crc));
    }

    #[test]
    fn an_absurd_extent_is_refused_not_allocated() {
        let data = b"hello";
        let crc = crc32fast::hash(data);
        let body = multipart_body(9_000_000_000, 1, 9_000_000_000, data, crc);

        let error = decode_article(&body, 1024).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("exceeds the 1024-byte article bound"),
            "{error}"
        );
        assert!(matches!(error, ArticleError::Protocol { .. }));
    }

    #[test]
    fn a_crc_mismatch_is_corrupt_not_data() {
        let data = b"hello";
        let body = multipart_body(9, 5, 9, data, 0);

        let error = decode_article(&body, 1024).unwrap_err();
        assert_eq!(
            error,
            ArticleError::Corrupt {
                crc_expected: 0,
                crc_got: crc32fast::hash(data),
            }
        );
    }

    #[test]
    fn a_single_part_article_uses_its_payload_length() {
        let body = nntmux_yenc::encode(b"hello", b"file.bin", 128, true).unwrap();
        let decoded = decode_article(&body, 1024).unwrap();
        assert_eq!(decoded.begin, 0);
        assert_eq!(decoded.end, 5);
        assert_eq!(decoded.data.as_ref(), b"hello");
        assert_eq!(decoded.crc_ok, Some(true));
        assert_eq!(decoded.meta.name.as_deref(), Some("file.bin"));
        assert!(!decoded.meta.contradictory_header);
    }

    #[test]
    fn a_short_payload_for_the_extent_is_a_protocol_error() {
        let data = b"hello";
        let crc = crc32fast::hash(data);
        let body = multipart_body(100, 1, 10, data, crc);
        let error = decode_article(&body, 1024).unwrap_err();
        assert!(
            error.to_string().contains("authoritative extent"),
            "{error}"
        );
    }
}
