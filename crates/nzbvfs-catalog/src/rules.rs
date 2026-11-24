//! Value rules shared by start-up config (env, config file) and the GUI's
//! settings writes (WI-4552), so one rule decides both. Each returns a
//! message that names the setting, never the value.

use std::net::SocketAddr;
use std::path::{Component, Path};

/// An http(s) URL with a host, no userinfo, no query or fragment.
pub fn check_url(name: &str, url: &str) -> Result<(), String> {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"));
    let Some(rest) = rest else {
        return Err(format!("{name} must be an http:// or https:// URL"));
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() {
        return Err(format!("{name} has no host"));
    }
    if authority.contains('@') {
        return Err(format!("{name} must not embed credentials"));
    }
    if url.contains('?') || url.contains('#') {
        return Err(format!("{name} must not carry a query or fragment"));
    }
    // Port: the text after the last `:` of the authority, unless it is part of
    // a bracketed IPv6 host.
    let host_end = authority.rfind(']').map_or(0, |i| i + 1);
    if let Some(i) = authority[host_end..].rfind(':') {
        let port = &authority[host_end + i + 1..];
        if port.parse::<u16>().is_err() || port == "0" {
            return Err(format!("{name} has an invalid port"));
        }
    }
    Ok(())
}

/// `complete_dir` is a path on the mount and SAB reports it rooted, so a
/// relative value is rooted (`complete` -> `/complete`) and then must pass
/// [`check_path`]. Returns the rooted value. One rule for the GUI and for
/// start-up config.
pub fn normalize_complete_dir(name: &str, dir: &str) -> Result<String, String> {
    let dir = dir.trim();
    let rooted = if dir.starts_with('/') || dir.is_empty() {
        dir.to_string()
    } else {
        format!("/{dir}")
    };
    check_path(name, &rooted)?;
    Ok(rooted)
}

/// An absolute path that is not `/` and has no `..` component.
pub fn check_path(name: &str, path: &str) -> Result<(), String> {
    let p = Path::new(path);
    if !p.is_absolute() {
        return Err(format!("{name} must be an absolute path"));
    }
    if p.components().all(|c| matches!(c, Component::RootDir)) {
        return Err(format!("{name} must not be the filesystem root"));
    }
    if p.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(format!("{name} must not contain `..`"));
    }
    Ok(())
}

/// A `host:port` socket address.
pub fn check_listen(name: &str, listen: &str) -> Result<(), String> {
    listen
        .parse::<SocketAddr>()
        .map(|_| ())
        .map_err(|_| format!("{name} must be an address like 0.0.0.0:8080"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        assert!(check_url("u", "http://a:8989/x").is_ok());
        assert!(check_url("u", "http://a/x").is_ok());
        assert!(check_url("u", "http://[::1]/x").is_ok());
        assert!(check_url("u", "https://[::1]:8989").is_ok());
        for bad in [
            "ftp://a",
            "http://",
            "http:///x",
            "http://u:p@a",
            "http://a?x=1",
            "http://a#f",
            "http://?x@a",
            "http://h:abc",
            "http://h:",
            "http://h:0",
            "http://h:99999",
            "http://[::1]:abc",
        ] {
            assert!(check_url("u", bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn paths() {
        assert!(check_path("p", "/mnt/x").is_ok());
        for bad in ["", "rel/x", "/", "//", "/a/../b", "/.."] {
            assert!(check_path("p", bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn complete_dir() {
        assert_eq!(
            normalize_complete_dir("c", "/mnt/nzbvfs/complete").unwrap(),
            "/mnt/nzbvfs/complete"
        );
        assert_eq!(
            normalize_complete_dir("c", "complete").unwrap(),
            "/complete"
        );
        for bad in ["", "/", "a/../b", "/a/.."] {
            assert!(normalize_complete_dir("c", bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn listen() {
        assert!(check_listen("l", "0.0.0.0:8080").is_ok());
        assert!(check_listen("l", "[::1]:80").is_ok());
        assert!(check_listen("l", "localhost").is_err());
        assert!(check_listen("l", "1.2.3.4:99999").is_err());
    }
}
