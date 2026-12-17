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

/// Whether a title is clearly obfuscated or garbage (a hex hash, a UUID, a
/// random alphanumeric token, or nothing readable), as left by a failed
/// deobfuscation. Deliberately conservative: short, numeric and stylised
/// titles (`1917`, `M3GAN`, `F1`, `Se7en`, `WALL-E`, `9-1-1`) pass.
pub fn is_obfuscated_or_bad_name(title: &str) -> bool {
    let title = title.trim();
    if !title.chars().any(char::is_alphanumeric) {
        return true;
    }
    let is_sep = |c: char| c.is_whitespace() || matches!(c, '.' | '_' | '-');
    let tokens: Vec<&str> = title.split(is_sep).filter(|t| !t.is_empty()).collect();
    // A long hex (or all-digit) run is a hash, alone or inside a title.
    let long_hash = |t: &str| {
        t.len() >= 12
            && t.bytes().all(|b| b.is_ascii_hexdigit())
            && (t.bytes().all(|b| b.is_ascii_digit())
                || (t.bytes().any(|b| b.is_ascii_digit())
                    && t.bytes().any(|b| b.is_ascii_alphabetic())))
    };
    if tokens.iter().any(|t| long_hash(t)) {
        return true;
    }
    // A UUID, or a hash cut up with separators and nothing else.
    let compact: String = title.chars().filter(|c| !is_sep(*c)).collect();
    if !title.chars().any(char::is_whitespace)
        && compact.len() >= 20
        && compact.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return true;
    }
    // One long token with no separators: random mixed-case or alphanumeric.
    if let [token] = tokens.as_slice() {
        let chars: Vec<char> = token.chars().collect();
        if chars.iter().all(|c| c.is_alphabetic()) && is_consonant_salad(&chars) {
            return true;
        }
        if chars.len() >= 10 && chars.iter().all(char::is_ascii_alphanumeric) {
            let has_digit = chars.iter().any(char::is_ascii_digit);
            let has_alpha = chars.iter().any(char::is_ascii_alphabetic);
            let inner_upper = chars[1..].iter().filter(|c| c.is_ascii_uppercase()).count();
            let kind_changes = chars
                .windows(2)
                .filter(|w| w[0].is_ascii_digit() != w[1].is_ascii_digit())
                .count();
            let case_changes = chars
                .windows(2)
                .filter(|w| w[0].is_ascii_lowercase() && w[1].is_ascii_uppercase())
                .count();
            if has_digit && has_alpha && (kind_changes >= 3 || inner_upper >= 2) {
                return true;
            }
            if !has_digit && case_changes >= 3 {
                return true;
            }
        }
    }
    false
}

/// An unbroken all-letter token that cannot be a word: 20 or more letters, or
/// 12 or more with a vowel ratio under 20% or a run of 6 consonants.
fn is_consonant_salad(chars: &[char]) -> bool {
    if chars.len() >= 20 {
        return true;
    }
    if chars.len() < 12 {
        return false;
    }
    let is_vowel = |c: &char| matches!(c.to_ascii_lowercase(), 'a' | 'e' | 'i' | 'o' | 'u' | 'y');
    let vowels = chars.iter().filter(|c| is_vowel(c)).count();
    if vowels * 5 < chars.len() {
        return true;
    }
    let mut run = 0;
    for c in chars {
        run = if is_vowel(c) { 0 } else { run + 1 };
        if run >= 6 {
            return true;
        }
    }
    false
}

/// The title a ready slot path was built from: the top directory name with
/// its ` [id]` disambiguator and ` (year)` suffix removed.
pub fn title_of_slot_path(path: &str) -> &str {
    let dir = path.trim_start_matches('/').split('/').nth(1).unwrap_or("");
    let strip = |s: &str, open: char, close: char| -> usize {
        match (s.strip_suffix(close), s.rfind(open)) {
            (Some(_), Some(i)) if i > 0 => i,
            _ => s.len(),
        }
    };
    let dir = dir[..strip(dir, '[', ']')].trim_end();
    dir[..strip(dir, '(', ')')].trim_end()
}

/// The slot's path, or why it has none. `disambiguate` appends ` [<id>]` to
/// the title's directory (and a movie's file name) when another title
/// already owns the plain name.
pub fn slot_path(item: &ReadyItem, ext: &str, disambiguate: bool) -> Result<SlotPath, String> {
    if item.title.trim().is_empty() {
        return Err("item has no title".into());
    }
    if is_obfuscated_or_bad_name(&item.title) {
        return Err(format!("obfuscated or garbage title {:?}", item.title));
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

    #[test]
    fn obfuscated_names_are_rejected() {
        for bad in [
            "844b08cd1dd8ac7adaf919d93dd26c54",
            "03a6fa1134b8cc355f92a5877ccc24492a8d4066aaa711e1d45f0ca89a8c4974",
            "ZQwbfjr32DYzwcqh",
            "32esrdtfygi8ouij",
            "aB3kP9xQ2mR7nT4v",
            "aBcDeFgHiJkLmN",
            "123e4567-e89b-12d3-a456-426614174000",
            "Some Movie 844b08cd1dd8ac7adaf919d93dd26c54",
            "",
            "  ",
            "...---",
            "Nbtrretetnbmbtevcvbcwermtnbrwcqnrmtrbcwe",
            "BcccVczxvzxcrqrewRwerwrwetwtwetrwert",
            "Qwrtpsdfghjklz",
        ] {
            assert!(is_obfuscated_or_bad_name(bad), "{bad:?} should be rejected");
        }
    }

    #[test]
    fn legitimate_titles_are_kept() {
        for good in [
            "1917",
            "300",
            "2012",
            "9",
            "2001 A Space Odyssey",
            "28 Days Later",
            "M3GAN",
            "F1",
            "Se7en",
            "THX 1138",
            "District 9",
            "WALL-E",
            "30 Rock",
            "9-1-1",
            "Interstellar",
            "Fahrenheit451",
            "The.Lord.of.the.Rings",
            "Blade Runner 2049",
            "Mr. Robot",
            "Bad Boys II",
            "Overcompensating",
            "Oppenheimer",
            "Schwarzenegger",
        ] {
            assert!(!is_obfuscated_or_bad_name(good), "{good:?} should be kept");
        }
    }

    #[test]
    fn slot_path_titles_are_recovered() {
        assert_eq!(
            title_of_slot_path("/Movies/Heat (1995)/Heat (1995).mkv"),
            "Heat"
        );
        assert_eq!(
            title_of_slot_path("/TV/Show [ab12]/Season 01/x.mkv"),
            "Show"
        );
        assert_eq!(
            title_of_slot_path("/Movies/1917 (2019) [tmdb-1]/a.mkv"),
            "1917"
        );
        assert_eq!(title_of_slot_path("/Movies/(2019)/a.mkv"), "(2019)");
    }

    #[test]
    fn an_obfuscated_title_has_no_path() {
        let mut item = movie("ZQwbfjr32DYzwcqh", 2020);
        assert!(slot_path(&item, "mkv", false).is_err());
        item.title = "M3GAN".into();
        item.year = 2022;
        assert!(slot_path(&item, "mkv", false).is_ok());
    }
}
