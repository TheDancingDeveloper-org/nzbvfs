//! Slot paths: the same layout Ether's `/ready` tree used, so a PMS library
//! keeps its paths across the cutover (design §3.3).
//!
//! - `/Movies/<Title> (<Year>)/<Title> (<Year>).<ext>`
//! - `/TV/<Show>/Season NN/<Show> - SxxEyy.<ext>`
//!
//! Names go through [`safe`], a port of Ether's `libpath.Safe`, and the
//! extension through [`ready_ext`], a port of Ether's `readyExt`.

use crate::api::ReadyItem;

/// One cross-platform path component from a title (Ether `libpath.Safe`).
pub fn safe(value: &str) -> String {
    let mapped: String = value
        .chars()
        .map(|c| {
            if c.is_control() || "<>:\"/\\|?*".contains(c) {
                ' '
            } else {
                c
            }
        })
        .collect();
    let trimmed = mapped.trim().trim_matches(|c| c == '.' || c == ' ');
    let value = trimmed.split_whitespace().collect::<Vec<_>>().join(" ");
    if value.is_empty() {
        return "Untitled".into();
    }
    let base = value
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    let reserved = matches!(base.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || (base.len() == 4
            && (base.starts_with("COM") || base.starts_with("LPT"))
            && matches!(base.as_bytes()[3], b'1'..=b'9'));
    if reserved { format!("_{value}") } else { value }
}

/// The lowercase extension for a container, `mkv` when empty or unsafe
/// (Ether `readyExt`).
pub fn ready_ext(container: &str) -> String {
    let c = container.trim();
    let c = c.strip_prefix('.').unwrap_or(c).trim().to_lowercase();
    if c.is_empty()
        || c.len() > 8
        || !c
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    {
        return "mkv".into();
    }
    c
}

/// Where a slot goes: its path, the top directory it names, and the key of
/// the title that directory belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotPath {
    pub path: String,
    /// `/Movies/<dir>` or `/TV/<show>`.
    pub top_dir: String,
    pub title_key: String,
}

/// The title a slot belongs to: nzbvault's title id, else its external ids,
/// else the slot itself.
pub fn title_key(item: &ReadyItem) -> String {
    if !item.title_id.is_empty() {
        return item.title_id.clone();
    }
    let prefix = if item.media_type == "tv" {
        "tv"
    } else {
        "movie"
    };
    if item.tmdb_id > 0 {
        return format!("{prefix}:tmdb:{}", item.tmdb_id);
    }
    if item.tvdb_id > 0 {
        return format!("{prefix}:tvdb:{}", item.tvdb_id);
    }
    if !item.imdb_id.is_empty() {
        return format!("{prefix}:imdb:{}", item.imdb_id);
    }
    format!("slot:{}", item.slot)
}

/// A short, path-safe tag that tells two same-named titles apart.
fn disambiguator(item: &ReadyItem) -> String {
    if item.tmdb_id > 0 {
        return format!("tmdb-{}", item.tmdb_id);
    }
    if item.tvdb_id > 0 {
        return format!("tvdb-{}", item.tvdb_id);
    }
    if !item.imdb_id.is_empty() {
        return safe(&item.imdb_id);
    }
    safe(&title_key(item))
}

/// The slot's path, or why it has none. `disambiguate` appends ` [<id>]` to
/// the title's directory (and a movie's file name) when another title
/// already owns the plain name.
pub fn slot_path(item: &ReadyItem, ext: &str, disambiguate: bool) -> Result<SlotPath, String> {
    if item.title.trim().is_empty() {
        return Err("item has no title".into());
    }
    let key = title_key(item);
    let suffix = |name: String| {
        if disambiguate {
            format!("{name} [{}]", disambiguator(item))
        } else {
            name
        }
    };
    match item.media_type.as_str() {
        "movie" => {
            let mut name = safe(&item.title);
            if item.year > 0 {
                name.push_str(&format!(" ({})", item.year));
            }
            let name = suffix(name);
            let top_dir = format!("/Movies/{name}");
            Ok(SlotPath {
                path: format!("{top_dir}/{name}.{ext}"),
                top_dir,
                title_key: key,
            })
        }
        "tv" => {
            if item.episode <= 0 || item.season < 0 {
                return Err(format!(
                    "episode slot without a usable number (S{}E{})",
                    item.season, item.episode
                ));
            }
            let show = suffix(safe(&item.title));
            let top_dir = format!("/TV/{show}");
            Ok(SlotPath {
                path: format!(
                    "{top_dir}/Season {:02}/{show} - S{:02}E{:02}.{ext}",
                    item.season, item.season, item.episode
                ),
                top_dir,
                title_key: key,
            })
        }
        other => Err(format!("unknown media type {other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn movie(title: &str, year: i64) -> ReadyItem {
        ReadyItem {
            slot: "m1".into(),
            media_type: "movie".into(),
            title: title.into(),
            year,
            tmdb_id: 949,
            ..Default::default()
        }
    }

    #[test]
    fn safe_matches_ethers_libpath() {
        assert_eq!(safe("Mission: Impossible"), "Mission Impossible");
        assert_eq!(safe("  a/b\\c  "), "a b c");
        assert_eq!(safe("...dots..."), "dots");
        assert_eq!(safe("tab\there"), "tab here");
        assert_eq!(safe(""), "Untitled");
        assert_eq!(safe("CON"), "_CON");
        assert_eq!(safe("com1.thing"), "_com1.thing");
        assert_eq!(safe("COM0"), "COM0");
        assert_eq!(safe("Amélie"), "Amélie");
    }

    #[test]
    fn extensions_match_ethers_ready_ext() {
        assert_eq!(ready_ext("MKV"), "mkv");
        assert_eq!(ready_ext(".mp4"), "mp4");
        assert_eq!(ready_ext(""), "mkv");
        assert_eq!(ready_ext("m2ts"), "m2ts");
        assert_eq!(ready_ext("waytoolongext"), "mkv");
        assert_eq!(ready_ext("../x"), "mkv");
    }

    #[test]
    fn movie_and_episode_paths_follow_the_ether_layout() {
        let path = slot_path(&movie("Heat", 1995), "mkv", false).unwrap();
        assert_eq!(path.path, "/Movies/Heat (1995)/Heat (1995).mkv");
        assert_eq!(path.top_dir, "/Movies/Heat (1995)");
        let path = slot_path(&movie("Heat", 0), "mp4", false).unwrap();
        assert_eq!(path.path, "/Movies/Heat/Heat.mp4");

        let episode = ReadyItem {
            slot: "t1".into(),
            media_type: "tv".into(),
            title: "The Office: US".into(),
            season: 2,
            episode: 7,
            tvdb_id: 73244,
            ..Default::default()
        };
        let path = slot_path(&episode, "mkv", false).unwrap();
        assert_eq!(
            path.path,
            "/TV/The Office US/Season 02/The Office US - S02E07.mkv"
        );
        assert_eq!(path.title_key, "tv:tvdb:73244");
        let path = slot_path(&episode, "mkv", true).unwrap();
        assert_eq!(
            path.path,
            "/TV/The Office US [tvdb-73244]/Season 02/The Office US [tvdb-73244] - S02E07.mkv"
        );
    }

    #[test]
    fn a_disambiguated_movie_names_its_dir_and_file_alike() {
        let path = slot_path(&movie("Heat", 1995), "mkv", true).unwrap();
        assert_eq!(
            path.path,
            "/Movies/Heat (1995) [tmdb-949]/Heat (1995) [tmdb-949].mkv"
        );
    }

    #[test]
    fn unusable_items_have_no_path() {
        assert!(slot_path(&movie("  ", 2000), "mkv", false).is_err());
        let mut episode = movie("Show", 0);
        episode.media_type = "tv".into();
        assert!(slot_path(&episode, "mkv", false).is_err());
        episode.media_type = "music".into();
        assert!(slot_path(&episode, "mkv", false).is_err());
    }
}
