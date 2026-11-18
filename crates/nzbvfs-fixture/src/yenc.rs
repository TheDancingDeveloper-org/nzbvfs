//! Posting: split a file into articles, yEnc-encode each, and give it a
//! message-id and subject. Single-part articles use `nntmux-yenc`'s encoder;
//! multi-part framing uses the same escape set and is verified with its decoder.

use crate::article::Article;

/// How the generator posts a file.
#[derive(Clone, Debug)]
pub struct PostOptions {
    /// Payload bytes per article, before escaping.
    pub article_size: usize,
    /// yEnc `line=` value; the encoder caps it at 254.
    pub line_length: usize,
    /// The POC §6 case: `=ybegin size`, `name` and `total` contradict `=ypart`,
    /// while the part offsets stay truthful.
    pub randomise_ybegin: bool,
    pub from: String,
    pub groups: Vec<String>,
    pub date: String,
}

impl Default for PostOptions {
    fn default() -> Self {
        PostOptions {
            article_size: 64 * 1024,
            line_length: 128,
            randomise_ybegin: false,
            from: "fixture <fixture@nzbvfs.invalid>".into(),
            groups: vec!["alt.binaries.fixture".into()],
            date: "Wed, 18 Nov 2026 00:00:00 +0000".into(),
        }
    }
}

/// One article of a posted file.
#[derive(Clone, Debug)]
pub struct PostedArticle {
    pub message_id: String,
    /// Encoded body size; the NZB's `bytes` attribute.
    pub bytes: usize,
    pub subject: String,
}

/// A file posted as one or more articles.
#[derive(Clone, Debug)]
pub struct PostedFile {
    pub name: String,
    pub size: u64,
    pub articles: Vec<PostedArticle>,
}

impl PostedFile {
    pub fn message_ids(&self) -> impl Iterator<Item = &String> {
        self.articles.iter().map(|a| &a.message_id)
    }
}

/// Split `data` into articles, encode them, and insert them into `sink`.
///
/// Message-ids are deterministic from the file name, its CRC and the part
/// number, so two runs over the same media produce the same fixture.
pub fn post_file(
    name: &str,
    data: &[u8],
    opts: &PostOptions,
    sink: &mut impl FnMut(Article),
) -> PostedFile {
    let part_size = opts.article_size.max(1);
    let total = data.len().div_ceil(part_size).max(1);
    let whole_crc = crc32fast::hash(data);
    let stem = message_stem(name);
    let mut articles = Vec::with_capacity(total);

    for part in 1..=total {
        let begin = (part - 1) * part_size;
        let end = (begin + part_size).min(data.len());
        let chunk = data.get(begin..end).unwrap_or_default();
        let body = if total == 1 && !opts.randomise_ybegin {
            // The crate's single-part encoder: `=ybegin`, payload, `=yend crc32=`.
            nntmux_yenc::encode(chunk, name.as_bytes(), opts.line_length as i64, true)
                .expect("yEnc filename and line length are valid")
        } else {
            multipart_body(
                chunk,
                name,
                part,
                total,
                data.len(),
                begin,
                end,
                whole_crc,
                opts,
            )
        };
        let message_id = format!("<{stem}.{whole_crc:08x}.{part}.{total}@nzbvfs.fixture>");
        let subject = format!("[{part}/{total}] - \"{name}\" yEnc ({part}/{total})");
        sink(Article {
            message_id: message_id.clone(),
            subject: subject.clone(),
            from: opts.from.clone(),
            date: opts.date.clone(),
            groups: opts.groups.clone(),
            body: body.clone(),
        });
        articles.push(PostedArticle {
            message_id,
            bytes: body.len(),
            subject,
        });
    }

    PostedFile {
        name: name.to_string(),
        size: data.len() as u64,
        articles,
    }
}

#[allow(clippy::too_many_arguments)]
fn multipart_body(
    chunk: &[u8],
    name: &str,
    part: usize,
    total: usize,
    total_size: usize,
    begin: usize,
    end: usize,
    whole_crc: u32,
    opts: &PostOptions,
) -> Vec<u8> {
    let line_length = opts.line_length.clamp(1, 254);
    let (header_size, header_name, header_total) = if opts.randomise_ybegin {
        // POC §6: these three lie. A decoder that trusts them instead of the
        // `=ypart` extents gets the wrong bytes.
        let bogus_size = total_size.wrapping_add(0x1234 + part * 7919);
        let bogus_name = format!("{name}.wrong-{part}");
        (bogus_size, bogus_name, total + 3 + part)
    } else {
        (total_size, name.to_string(), total)
    };

    let mut out = format!(
        "=ybegin part={part} total={header_total} line={line_length} size={header_size} name={header_name}\r\n"
    )
    .into_bytes();
    out.extend_from_slice(format!("=ypart begin={} end={}\r\n", begin + 1, end).as_bytes());
    encode_payload(&mut out, chunk, line_length);
    let part_crc = crc32fast::hash(chunk);
    if part == total {
        out.extend_from_slice(
            format!(
                "\r\n=yend size={} part={part} pcrc32={part_crc:08x} crc32={whole_crc:08x}\r\n",
                chunk.len()
            )
            .as_bytes(),
        );
    } else {
        out.extend_from_slice(
            format!(
                "\r\n=yend size={} part={part} pcrc32={part_crc:08x}\r\n",
                chunk.len()
            )
            .as_bytes(),
        );
    }
    out
}

/// yEnc's byte translation with the same escapes `nntmux-yenc` emits:
/// NUL, TAB, LF, CR, space, `.` and `=`.
fn encode_payload(out: &mut Vec<u8>, data: &[u8], line_length: usize) {
    let mut column = 0usize;
    for &byte in data {
        let encoded = byte.wrapping_add(42);
        if column >= line_length {
            out.extend_from_slice(b"\r\n");
            column = 0;
        }
        if matches!(encoded, 0 | 9 | 10 | 13 | 32 | 46 | 61) {
            out.push(b'=');
            out.push(encoded.wrapping_add(64));
            column += 2;
        } else {
            out.push(encoded);
            column += 1;
        }
    }
}

fn message_stem(name: &str) -> String {
    let stem: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let stem = stem.trim_matches('.').trim_matches('_');
    if stem.is_empty() {
        "fixture".to_string()
    } else {
        stem.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_multipart_post_decodes_to_the_original_bytes() {
        let data: Vec<u8> = (0..50_000u32)
            .map(|n| n.wrapping_mul(2654435761) as u8)
            .collect();
        let opts = PostOptions {
            article_size: 4096,
            ..Default::default()
        };
        let mut posted = Vec::new();
        let file = post_file("episode.mkv", &data, &opts, &mut |a| posted.push(a));
        assert_eq!(file.articles.len(), data.len().div_ceil(4096));
        assert_eq!(posted.len(), file.articles.len());
        let mut decoded = Vec::new();
        for article in &posted {
            let part = nntmux_yenc::decode(&article.body).unwrap().unwrap();
            decoded.extend_from_slice(&part);
        }
        assert_eq!(decoded, data);
    }

    #[test]
    fn a_single_part_post_uses_the_crate_encoder() {
        let data = b"small file";
        let opts = PostOptions {
            article_size: 1 << 20,
            ..Default::default()
        };
        let mut posted = Vec::new();
        let file = post_file("small.bin", data, &opts, &mut |a| posted.push(a));
        assert_eq!(file.articles.len(), 1);
        assert!(posted[0].body.starts_with(b"=ybegin line="));
        assert_eq!(nntmux_yenc::decode(&posted[0].body).unwrap().unwrap(), data);
    }

    #[test]
    fn randomised_ybegin_keeps_the_truthful_ypart() {
        let data = vec![7u8; 10_000];
        let opts = PostOptions {
            article_size: 3000,
            randomise_ybegin: true,
            ..Default::default()
        };
        let mut posted = Vec::new();
        post_file("x.mkv", &data, &opts, &mut |a| posted.push(a));
        for (n, article) in posted.iter().enumerate() {
            let text = String::from_utf8_lossy(&article.body);
            let begin = n * 3000 + 1;
            let end = ((n + 1) * 3000).min(10_000);
            assert!(
                text.contains(&format!("=ypart begin={begin} end={end}")),
                "{text}"
            );
            assert!(
                text.contains("name=x.mkv.wrong-"),
                "ybegin name is deliberately wrong"
            );
        }
        let mut decoded = Vec::new();
        for article in &posted {
            decoded.extend_from_slice(&nntmux_yenc::decode(&article.body).unwrap().unwrap());
        }
        assert_eq!(decoded.len(), data.len());
        assert_eq!(
            decoded, data,
            "the payload still decodes with the truthful extents"
        );
    }
}
