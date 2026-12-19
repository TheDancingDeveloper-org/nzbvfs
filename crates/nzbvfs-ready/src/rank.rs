//! Which of a title's releases serves it (WI-5816, decision D1).
//!
//! A feed that lists releases (nzb-explorer) can offer several healthy
//! releases of one film or episode. The syncer keeps all of them as
//! candidates and binds the best one that opens cleanly; the rest are
//! standbys. "Opens cleanly" comes first and is the syncer's part: a release
//! that failed to open for good is never chosen. The rest of the order is
//! this module's, compared criterion by criterion:
//!
//! 1. `language`: English or untagged first; a language tag in the release
//!    name (`NORDiC`, `German`, `French`, `Multi`, ...) demotes it.
//! 2. `resolution`: 2160p, then 1080p, then 720p, then anything else.
//! 3. `source`: REMUX/BluRay, then WEB-DL (or plain `WEB`), then WEBRip, then
//!    anything else.
//! 4. `obfuscation`: a release posted under its real name before one posted
//!    under an obfuscated one.
//! 5. `size`: larger first.
//!
//! Ties go to the lower slot id, so the choice never depends on feed order.
//!
//! `NZBVFS_READY_RANK` changes the order: a comma-separated list of the
//! criterion names above, best-first, e.g. `resolution,language,size`.
//! Criteria left out are not compared. Unset or empty means the default,
//! `language,resolution,source,obfuscation,size`.

use std::cmp::Ordering;

use crate::api::ReadyItem;
use crate::paths::is_obfuscated_or_bad_name;

/// One ranking criterion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Criterion {
    Language,
    Resolution,
    Source,
    Obfuscation,
    Size,
}

impl Criterion {
    fn parse(name: &str) -> Option<Self> {
        Some(match name.trim().to_ascii_lowercase().as_str() {
            "language" | "lang" => Criterion::Language,
            "resolution" | "res" => Criterion::Resolution,
            "source" => Criterion::Source,
            "obfuscation" | "obfuscated" => Criterion::Obfuscation,
            "size" => Criterion::Size,
            _ => return None,
        })
    }
}

/// The ranking order (decision D1 by default).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankConfig {
    pub order: Vec<Criterion>,
}

impl Default for RankConfig {
    fn default() -> Self {
        RankConfig {
            order: vec![
                Criterion::Language,
                Criterion::Resolution,
                Criterion::Source,
                Criterion::Obfuscation,
                Criterion::Size,
            ],
        }
    }
}

impl RankConfig {
    /// A comma-separated criterion list; empty means the default.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let names: Vec<&str> = spec
            .split(',')
            .map(str::trim)
            .filter(|n| !n.is_empty())
            .collect();
        if names.is_empty() {
            return Ok(RankConfig::default());
        }
        let mut order = Vec::new();
        for name in names {
            let criterion = Criterion::parse(name)
                .ok_or_else(|| format!("NZBVFS_READY_RANK: unknown criterion {name:?}"))?;
            if !order.contains(&criterion) {
                order.push(criterion);
            }
        }
        Ok(RankConfig { order })
    }

    /// `NZBVFS_READY_RANK`, or the default.
    pub fn from_env() -> Result<Self, String> {
        RankConfig::parse(&std::env::var("NZBVFS_READY_RANK").unwrap_or_default())
    }

    /// `Less` when `a` is the better release.
    pub fn compare(&self, a: &ReadyItem, b: &ReadyItem) -> Ordering {
        let (ta, tb) = (Traits::of(a), Traits::of(b));
        for criterion in &self.order {
            let ordering = tb.score(*criterion).cmp(&ta.score(*criterion));
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        a.slot.cmp(&b.slot)
    }

    /// `items`, best first.
    pub fn sort(&self, items: &mut [ReadyItem]) {
        items.sort_by(|a, b| self.compare(a, b));
    }
}

/// What the ranking reads from one release.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Traits {
    /// No foreign language tag.
    pub english: bool,
    /// 3 = 2160p, 2 = 1080p, 1 = 720p, 0 = other or unknown.
    pub resolution: u8,
    /// 3 = REMUX/BluRay, 2 = WEB-DL, 1 = WEBRip, 0 = other or unknown.
    pub source: u8,
    pub obfuscated: bool,
    pub size: i64,
}

/// Language tags that mark a release as not (only) English.
const FOREIGN: &[&str] = &[
    "nordic",
    "german",
    "french",
    "truefrench",
    "vff",
    "vfq",
    "vostfr",
    "multi",
    "swedish",
    "danish",
    "norwegian",
    "finnish",
    "dutch",
    "flemish",
    "spanish",
    "castellano",
    "latino",
    "italian",
    "ita",
    "polish",
    "russian",
    "rus",
    "czech",
    "hungarian",
    "turkish",
    "portuguese",
    "japanese",
    "korean",
    "chinese",
    "hindi",
    "tamil",
    "telugu",
    "ukrainian",
    "hebrew",
    "arabic",
    "greek",
    "romanian",
    "thai",
    "vietnamese",
    "icelandic",
];

fn tokens(name: &str) -> Vec<String> {
    name.split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(str::to_lowercase)
        .collect()
}

impl Traits {
    pub fn of(item: &ReadyItem) -> Self {
        let name = [
            &item.release_name,
            &item.posted_name,
            &item.inner_name,
            &item.title,
        ]
        .into_iter()
        .map(|n| n.trim())
        .find(|n| !n.is_empty())
        .unwrap_or("");
        let words = tokens(name);
        let has = |w: &str| words.iter().any(|t| t == w);
        let pair = |a: &str, b: &str| words.windows(2).any(|p| p[0] == a && p[1] == b);
        let english = !words.iter().any(|t| FOREIGN.contains(&t.as_str()));
        let resolution = if has("2160p") || has("4k") || has("uhd") {
            3
        } else if has("1080p") || has("1080i") {
            2
        } else if has("720p") {
            1
        } else {
            0
        };
        let source = if has("remux")
            || has("bdremux")
            || has("bluray")
            || has("bdrip")
            || has("brrip")
            || pair("blu", "ray")
        {
            3
        } else if has("webrip") || pair("web", "rip") {
            1
        } else if has("webdl") || has("web") {
            2
        } else {
            0
        };
        let posted = [&item.posted_name, &item.release_name]
            .into_iter()
            .map(|n| n.trim())
            .find(|n| !n.is_empty())
            .unwrap_or("");
        let obfuscated = !posted.is_empty() && is_obfuscated_or_bad_name(posted);
        let size = if item.release_size > 0 {
            item.release_size
        } else {
            item.size
        };
        Traits {
            english,
            resolution,
            source,
            obfuscated,
            size,
        }
    }

    /// Higher is better.
    fn score(&self, criterion: Criterion) -> i64 {
        match criterion {
            Criterion::Language => i64::from(self.english),
            Criterion::Resolution => i64::from(self.resolution),
            Criterion::Source => i64::from(self.source),
            Criterion::Obfuscation => i64::from(!self.obfuscated),
            Criterion::Size => self.size,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn release(slot: &str, name: &str, size: i64) -> ReadyItem {
        ReadyItem {
            slot: slot.into(),
            release_name: name.into(),
            posted_name: name.into(),
            release_size: size,
            ..ReadyItem::default()
        }
    }

    fn order(config: &RankConfig, items: &[ReadyItem]) -> Vec<String> {
        let mut items = items.to_vec();
        config.sort(&mut items);
        items.into_iter().map(|i| i.slot).collect()
    }

    #[test]
    fn traits_read_the_release_name() {
        let t = Traits::of(&release(
            "a",
            "The.Bourne.Legacy.2012.NORDiC.1080p.WEB.H264-GRP",
            1,
        ));
        assert_eq!((t.english, t.resolution, t.source), (false, 2, 2));
        let t = Traits::of(&release(
            "a",
            "The.Bourne.Legacy.2012.2160p.UHD.BluRay.REMUX.HDR-DON",
            1,
        ));
        assert_eq!((t.english, t.resolution, t.source), (true, 3, 3));
        let t = Traits::of(&release("a", "Show.S01E02.720p.WEB-DL.x264", 1));
        assert_eq!((t.resolution, t.source), (1, 2));
        let t = Traits::of(&release("a", "Show.S01E02.720p.WEBRip.x264", 1));
        assert_eq!(t.source, 1);
        let t = Traits::of(&release("a", "Film.2001.German.DL.1080p.Blu-ray", 1));
        assert_eq!((t.english, t.source), (false, 3));
        let t = Traits::of(&release("a", "Film.2001.MULTi.1080p", 1));
        assert!(!t.english);
        let mut obf = release("a", "Heat.1995.1080p", 1);
        obf.posted_name = "844b08cd1dd8ac7adaf919d93dd26c54".into();
        assert!(Traits::of(&obf).obfuscated);
        assert!(!Traits::of(&release("a", "Heat.1995.1080p", 1)).obfuscated);
    }

    #[test]
    fn the_default_order_is_language_resolution_source_obfuscation_size() {
        let mut obfuscated = release("f", "Film.2020.1080p.BluRay.x264-B", 900);
        obfuscated.posted_name = "ZQwbfjr32DYzwcqh".into();
        let items = [
            release("a", "Film.2020.NORDiC.2160p.BluRay.REMUX-A", 9_000),
            release("b", "Film.2020.720p.BluRay.x264-B", 500),
            release("c", "Film.2020.1080p.WEBRip.x264-C", 800),
            release("d", "Film.2020.1080p.WEB-DL.x264-D", 700),
            release("e", "Film.2020.1080p.BluRay.x264-E", 600),
            obfuscated,
            release("g", "Film.2020.1080p.BluRay.x264-G", 650),
            release("h", "Film.2020.2160p.WEB-DL-H", 100),
        ];
        assert_eq!(
            order(&RankConfig::default(), &items),
            ["h", "g", "e", "f", "d", "c", "b", "a"]
        );
    }

    #[test]
    fn the_order_is_configurable() {
        let items = [
            release("a", "Film.2020.NORDiC.2160p.WEB", 10),
            release("b", "Film.2020.1080p.WEB", 20),
        ];
        assert_eq!(order(&RankConfig::default(), &items), ["b", "a"]);
        let config = RankConfig::parse("resolution, language").unwrap();
        assert_eq!(
            config.order,
            [Criterion::Resolution, Criterion::Language],
            "criteria keep their written order"
        );
        assert_eq!(order(&config, &items), ["a", "b"]);
        assert_eq!(
            order(&RankConfig::parse("size").unwrap(), &items),
            ["b", "a"]
        );
        assert_eq!(RankConfig::parse("").unwrap(), RankConfig::default());
        assert!(RankConfig::parse("language,colour").is_err());
    }

    #[test]
    fn ties_go_to_the_lower_slot() {
        let items = [
            release("z", "Film.2020.1080p.WEB", 10),
            release("y", "Film.2020.1080p.WEB", 10),
        ];
        assert_eq!(order(&RankConfig::default(), &items), ["y", "z"]);
    }
}
