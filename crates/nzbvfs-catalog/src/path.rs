//! Path normalisation and the ancestor relation directories are derived from.

use crate::error::{CatalogError, Result};

/// Normalise a catalogue path to absolute form without `.`, `..`, repeated
/// slashes or a trailing slash. `/` is the root.
pub(crate) fn normalize(input: &str) -> Result<String> {
    if input.is_empty() {
        return Err(CatalogError::InvalidPath("empty path".into()));
    }
    if input.contains('\0') {
        return Err(CatalogError::InvalidPath("path contains NUL".into()));
    }
    let mut parts = Vec::new();
    for part in input.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                return Err(CatalogError::InvalidPath(
                    "path contains a '..' component".into(),
                ));
            }
            name => parts.push(name),
        }
    }
    if parts.is_empty() {
        return Ok("/".into());
    }
    Ok(format!("/{}", parts.join("/")))
}

/// The parent directory of a normalised path, or `None` for the root.
pub(crate) fn parent(path: &str) -> Option<&str> {
    if path == "/" {
        return None;
    }
    match path.rfind('/') {
        Some(0) => Some("/"),
        Some(index) => Some(&path[..index]),
        None => None,
    }
}

/// The final component of a normalised path, or `None` for the root.
pub(crate) fn name(path: &str) -> Option<&str> {
    if path == "/" {
        return None;
    }
    path.rsplit('/').next()
}

/// Every ancestor of `path`, deepest first, including `/` and excluding the
/// path itself. `path` must already be normalised.
pub(crate) fn ancestors(path: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = parent(path);
    while let Some(directory) = current {
        out.push(directory.to_string());
        current = parent(directory);
    }
    out
}

/// Whether `path` is `directory` or lies underneath it.
pub(crate) fn within(path: &str, directory: &str) -> bool {
    if directory == "/" {
        return path.starts_with('/');
    }
    if path == directory {
        return true;
    }
    path.starts_with(directory) && path.as_bytes().get(directory.len()) == Some(&b'/')
}

/// A `LIKE` pattern matching `directory` and everything under it, with the
/// path's own `%`, `_` and `\` escaped.
pub(crate) fn like_subtree(directory: &str) -> String {
    let mut pattern = String::with_capacity(directory.len() + 4);
    for character in directory.chars() {
        if matches!(character, '%' | '_' | '\\') {
            pattern.push('\\');
        }
        pattern.push(character);
    }
    pattern.push_str("/%");
    pattern
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_normalise_to_one_absolute_form() {
        assert_eq!(normalize("/").unwrap(), "/");
        assert_eq!(normalize(".").unwrap(), "/");
        assert_eq!(normalize("//tv//Show/").unwrap(), "/tv/Show");
        assert_eq!(normalize("/tv/./Show").unwrap(), "/tv/Show");
        assert!(normalize("/tv/../etc").is_err());
        assert!(normalize("").is_err());
    }

    #[test]
    fn ancestors_include_every_parent_and_root() {
        assert_eq!(
            ancestors("/tv/Show/S01/ep.mkv"),
            ["/tv/Show/S01", "/tv/Show", "/tv", "/"]
        );
        assert_eq!(ancestors("/a"), ["/"]);
    }

    #[test]
    fn within_respects_component_boundaries() {
        assert!(within("/tv/Show/ep.mkv", "/tv"));
        assert!(within("/tv", "/tv"));
        assert!(!within("/tvx/ep.mkv", "/tv"));
        assert!(within("/anything", "/"));
    }
}
