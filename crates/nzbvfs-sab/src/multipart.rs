//! The multipart/form-data subset Sonarr sends for `mode=addfile`.

/// One part of a multipart body.
#[derive(Clone, Debug)]
pub struct Part {
    pub name: Option<String>,
    pub filename: Option<String>,
    pub body: Vec<u8>,
}

/// Parse a `multipart/form-data` body. The boundary comes from the
/// `Content-Type` header, which is what every client sets.
pub fn parse(content_type: &str, body: &[u8]) -> Result<Vec<Part>, String> {
    let boundary =
        boundary_of(content_type).ok_or_else(|| "multipart body has no boundary".to_string())?;
    let delimiter = format!("--{boundary}");
    let delimiter = delimiter.as_bytes();
    let mut parts = Vec::new();
    let mut cursor = 0usize;

    while let Some(start) = find_from(body, delimiter, cursor) {
        let mut part_start = start + delimiter.len();
        if body.get(part_start..part_start + 2) == Some(b"--") {
            break;
        }
        if body.get(part_start..part_start + 2) == Some(b"\r\n") {
            part_start += 2;
        }
        let Some(header_end) = find_from(body, b"\r\n\r\n", part_start) else {
            break;
        };
        let headers = std::str::from_utf8(&body[part_start..header_end])
            .map_err(|_| "multipart part headers are not UTF-8".to_string())?;
        let content_end = find_from(body, delimiter, header_end + 4)
            .ok_or_else(|| "multipart part has no closing boundary".to_string())?;
        let mut end = content_end;
        if end >= 2 && &body[end - 2..end] == b"\r\n" {
            end -= 2;
        }
        let content = body[header_end + 4..end].to_vec();

        let mut name = None;
        let mut filename = None;
        for line in headers.split("\r\n") {
            let Some((header, value)) = line.split_once(':') else {
                continue;
            };
            let header = header.trim().to_ascii_lowercase();
            let value = value.trim();
            if header == "content-disposition" {
                name = disposition_param(value, "name");
                filename = disposition_param(value, "filename");
            }
        }
        parts.push(Part {
            name,
            filename,
            body: content,
        });
        cursor = content_end + delimiter.len();
    }

    Ok(parts)
}

fn boundary_of(content_type: &str) -> Option<String> {
    content_type
        .split(';')
        .map(str::trim)
        .find_map(|part| part.strip_prefix("boundary="))
        .map(|value| value.trim_matches('"').to_string())
        .filter(|value| !value.is_empty())
}

fn disposition_param(value: &str, wanted: &str) -> Option<String> {
    for part in value.split(';').skip(1) {
        let part = part.trim();
        let Some((key, raw)) = part.split_once('=') else {
            continue;
        };
        if key.trim().eq_ignore_ascii_case(wanted) {
            return Some(raw.trim().trim_matches('"').to_string());
        }
    }
    None
}

fn find_from(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    if from >= haystack.len() || needle.is_empty() {
        return None;
    }
    haystack[from..]
        .windows(needle.len())
        .position(|window| window == needle)
        .map(|position| position + from)
}
