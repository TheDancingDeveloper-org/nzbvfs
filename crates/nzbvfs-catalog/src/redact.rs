//! Secret redaction for error text that is stored or shown.

const KEYS: [&str; 3] = ["apikey", "api_key", "token"];

/// Replace `apikey=`/`api_key=`/`token=` values and `X-Api-Key` header echoes
/// with `[redacted]`.
pub fn redact_secrets(text: &str) -> String {
    let lower = text.to_ascii_lowercase();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < text.len() {
        let rest = &lower[i..];
        let hit = KEYS
            .iter()
            .find(|k| rest.starts_with(**k) && rest[k.len()..].starts_with('='))
            .map(|k| (k.len() + 1, false))
            .or_else(|| {
                if let Some(tail) = rest.strip_prefix("x-api-key") {
                    let skip = tail.len() - tail.trim_start_matches([':', '=', ' ', '"']).len();
                    Some(("x-api-key".len() + skip, true))
                } else {
                    None
                }
            });
        match hit {
            Some((prefix, _)) => {
                out.push_str(&text[i..i + prefix]);
                let value_start = i + prefix;
                let value_len = text[value_start..]
                    .find(|c: char| c == '&' || c.is_whitespace() || c == '"' || c == '\'')
                    .unwrap_or(text.len() - value_start);
                out.push_str("[redacted]");
                i = value_start + value_len;
            }
            None => {
                let ch = text[i..].chars().next().unwrap_or(' ');
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::redact_secrets;

    #[test]
    fn strips_query_and_header_secrets() {
        let r = redact_secrets("GET /api/v3/system/status?apikey=SECRET&x=1 -> 500");
        assert!(!r.contains("SECRET"));
        assert!(r.contains("apikey=[redacted]&x=1"));
        let r = redact_secrets("sent X-Api-Key: SECRET2 failed; token=T0K api_key=K3");
        assert!(!r.contains("SECRET2") && !r.contains("T0K") && !r.contains("K3"));
        assert_eq!(redact_secrets("plain error"), "plain error");
    }
}
