//! Take a media file and produce posted releases: plain yEnc, RAR5 three
//! volumes, RAR4, and 7z, each with a PAR2 set, an NZB, and a shared article
//! store the mock server serves.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use crate::article::ArticleStore;
use crate::config::{self, ServerEndpoint, ServerSpec};
use crate::nzb::{self, NzbFile};
use crate::rar;
use crate::sevenz;
use crate::yenc::{self, PostOptions, PostedFile};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FixtureKind {
    Plain,
    Rar5,
    Rar4,
    Sevenz,
    /// A stored 7z set cut into three `.7z.NNN` volumes.
    SevenzMulti,
    /// A 7z archive with a compressed (LZMA2) folder; intake refuses it.
    SevenzCompressed,
}

impl FixtureKind {
    /// Every kind that opens; `SevenzCompressed` is refused at intake, so it is
    /// not listed.
    pub const ALL: [FixtureKind; 5] = [
        FixtureKind::Plain,
        FixtureKind::Rar5,
        FixtureKind::Rar4,
        FixtureKind::Sevenz,
        FixtureKind::SevenzMulti,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            FixtureKind::Plain => "plain",
            FixtureKind::Rar5 => "rar5",
            FixtureKind::Rar4 => "rar4",
            FixtureKind::Sevenz => "7z",
            FixtureKind::SevenzMulti => "7z-multi",
            FixtureKind::SevenzCompressed => "7z-compressed",
        }
    }
}

/// Pick an article by its position in the fixture's posting order, or by
/// message-id.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ArticleRef {
    Index(usize),
    MessageId(String),
}

impl ArticleRef {
    pub fn parse(value: &str) -> Result<Self> {
        if let Ok(index) = value.parse::<usize>() {
            return Ok(ArticleRef::Index(index));
        }
        let id = value.trim();
        if id.is_empty() {
            bail!("empty article reference");
        }
        let id = if id.starts_with('<') && id.ends_with('>') {
            id.to_string()
        } else {
            format!("<{id}>")
        };
        Ok(ArticleRef::MessageId(id))
    }
}

#[derive(Clone, Debug)]
pub struct FixtureOptions {
    pub post: PostOptions,
    pub slice_size: u64,
    pub recovery_blocks: u32,
    pub drop: Vec<ArticleRef>,
    pub corrupt: Vec<ArticleRef>,
    pub kinds: Vec<FixtureKind>,
    /// The servers the generated config and manifest describe.
    pub servers: Vec<ServerSpec>,
}

impl Default for FixtureOptions {
    fn default() -> Self {
        FixtureOptions {
            post: PostOptions::default(),
            slice_size: 4096,
            recovery_blocks: 2,
            drop: Vec::new(),
            corrupt: Vec::new(),
            kinds: FixtureKind::ALL.to_vec(),
            servers: vec![ServerSpec::default()],
        }
    }
}

#[derive(Clone, Debug)]
pub struct Release {
    pub kind: FixtureKind,
    pub name: String,
    pub dir: PathBuf,
    pub files: Vec<PathBuf>,
    pub nzb: PathBuf,
    pub posted: Vec<PostedFile>,
}

impl Release {
    pub fn posted_file(&self, name: &str) -> Option<&PostedFile> {
        self.posted.iter().find(|file| file.name == name)
    }
}

#[derive(Clone, Debug)]
pub struct Fixture {
    pub root: PathBuf,
    pub media: PathBuf,
    pub releases: Vec<Release>,
    pub store: ArticleStore,
    /// Every message-id in posting order.
    pub article_ids: Vec<String>,
    pub dropped: Vec<String>,
    pub corrupted: Vec<String>,
    pub config: PathBuf,
    pub servers: PathBuf,
}

impl Fixture {
    pub fn release(&self, kind: FixtureKind) -> Option<&Release> {
        self.releases.iter().find(|release| release.kind == kind)
    }

    /// Rewrite the nzbvfs config against live endpoints (ephemeral ports).
    pub fn write_config(&self, endpoints: Vec<ServerEndpoint>) -> std::io::Result<PathBuf> {
        config::write_nzbvfs_config(&self.root, endpoints)
    }
}

/// Build the fixture under `out` from `media`.
pub fn generate(media: &Path, out: &Path, opts: &FixtureOptions) -> Result<Fixture> {
    let data = fs::read(media).with_context(|| format!("read media {}", media.display()))?;
    let media_name = media
        .file_name()
        .and_then(|name| name.to_str())
        .context("media path has no UTF-8 file name")?
        .to_string();
    let stem = media
        .file_stem()
        .and_then(|name| name.to_str())
        .unwrap_or("fixture")
        .to_string();

    fs::create_dir_all(out).with_context(|| format!("create {}", out.display()))?;

    let store = ArticleStore::new();
    let mut article_ids = Vec::new();
    let mut releases = Vec::new();

    for &kind in &opts.kinds {
        let dir = out.join(kind.as_str());
        fs::create_dir_all(&dir)?;
        let artifacts = artifact_files(kind, &media_name, &stem, &data);
        for (name, bytes) in &artifacts {
            fs::write(dir.join(name), bytes)?;
        }

        let par2 = make_par2(kind, &dir, &stem, &artifacts, opts)?;

        let mut on_disk: Vec<(String, Vec<u8>)> = artifacts.clone();
        for path in &par2 {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .context("PAR2 file name is not UTF-8")?
                .to_string();
            let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
            on_disk.push((name, bytes));
        }

        let mut posted = Vec::new();
        let mut nzb_files = Vec::new();
        for (name, bytes) in on_disk {
            let file = yenc::post_file(
                &name,
                &bytes,
                &opts.post,
                &mut |article: crate::article::Article| {
                    article_ids.push(article.message_id.clone());
                    store.insert(article);
                },
            );
            nzb_files.push(NzbFile::from_posted(
                &opts.post.from,
                &opts.post.date,
                &file,
            ));
            posted.push(file);
        }

        let nzb_path = dir.join(format!("{stem}.nzb"));
        nzb::write(&nzb_path, &nzb_files)?;

        let mut files: Vec<PathBuf> = artifacts.iter().map(|(name, _)| dir.join(name)).collect();
        files.extend(par2);
        releases.push(Release {
            kind,
            name: format!("{stem}.{}", kind.as_str()),
            dir,
            files,
            nzb: nzb_path,
            posted,
        });
    }

    let (dropped, corrupted) = apply_damage(&store, &article_ids, opts)?;
    store.save(&ArticleStore::default_dir(out))?;
    fs::write(
        out.join("article-ids.json"),
        serde_json::to_vec_pretty(&article_ids)?,
    )?;

    config::write_servers(out, &opts.servers)?;
    let endpoints = opts
        .servers
        .iter()
        .enumerate()
        .map(|(i, server)| {
            let mut endpoint = ServerEndpoint::new(
                &server.host,
                server.port,
                &server.username,
                &server.password,
            );
            endpoint.priority = i as i64 + 1;
            endpoint
        })
        .collect();
    let config_path = config::write_nzbvfs_config(out, endpoints)?;

    Ok(Fixture {
        root: out.to_path_buf(),
        media: media.to_path_buf(),
        releases,
        store,
        article_ids,
        dropped,
        corrupted,
        config: config_path,
        servers: config::servers_path(out),
    })
}

fn artifact_files(
    kind: FixtureKind,
    media_name: &str,
    stem: &str,
    data: &[u8],
) -> Vec<(String, Vec<u8>)> {
    match kind {
        FixtureKind::Plain => vec![(media_name.to_string(), data.to_vec())],
        FixtureKind::Rar5 => rar::rar5_volumes(media_name, data, 3)
            .into_iter()
            .enumerate()
            .map(|(i, bytes)| (format!("{stem}.part{}.rar", i + 1), bytes))
            .collect(),
        FixtureKind::Rar4 => rar::rar4_volumes(media_name, data, 3)
            .into_iter()
            .enumerate()
            .map(|(i, bytes)| (format!("{stem}.part{}.rar", i + 1), bytes))
            .collect(),
        FixtureKind::Sevenz => vec![(
            format!("{stem}.7z"),
            sevenz::sevenz_stored(media_name, data),
        )],
        FixtureKind::SevenzMulti => sevenz::sevenz_volumes(media_name, data, 3)
            .into_iter()
            .enumerate()
            .map(|(i, bytes)| (format!("{stem}.7z.{:03}", i + 1), bytes))
            .collect(),
        FixtureKind::SevenzCompressed => vec![(
            format!("{stem}.7z"),
            sevenz::sevenz_compressed(media_name, data),
        )],
    }
}

fn make_par2(
    kind: FixtureKind,
    dir: &Path,
    stem: &str,
    artifacts: &[(String, Vec<u8>)],
    opts: &FixtureOptions,
) -> Result<Vec<PathBuf>> {
    let sources: Vec<par_rs::SourceFile> = artifacts
        .iter()
        .map(|(name, _)| par_rs::SourceFile::new(dir.join(name)))
        .collect();
    let base = format!("{stem}.{}", kind.as_str());
    let create = par_rs::CreateOptions {
        slice_size: opts.slice_size.max(4),
        recovery_blocks: opts.recovery_blocks,
        volumes: par_rs::VolumeScheme::Uniform(1),
        ..Default::default()
    };
    let mut progress = |_stage: par_rs::CreateStage, _done: u64, _total: u64| {};
    let report = par_rs::create(&sources, dir, &base, &create, None, &mut progress)
        .with_context(|| format!("create PAR2 set for {base}"))?;
    Ok(report.files)
}

fn apply_damage(
    store: &ArticleStore,
    article_ids: &[String],
    opts: &FixtureOptions,
) -> Result<(Vec<String>, Vec<String>)> {
    let resolve = |selector: &ArticleRef| -> Result<String> {
        match selector {
            ArticleRef::Index(index) => article_ids.get(*index).cloned().with_context(|| {
                format!(
                    "article index {index} is outside the fixture's {} articles",
                    article_ids.len()
                )
            }),
            ArticleRef::MessageId(id) => {
                if !article_ids.contains(id) {
                    bail!("article {id} is not part of this fixture");
                }
                Ok(id.clone())
            }
        }
    };

    let drop: BTreeSet<String> = opts.drop.iter().map(resolve).collect::<Result<_>>()?;
    let corrupt: BTreeSet<String> = opts.corrupt.iter().map(resolve).collect::<Result<_>>()?;

    for id in &corrupt {
        if drop.contains(id) {
            bail!("article {id} is both dropped and corrupted");
        }
        store.corrupt(id).with_context(|| format!("corrupt {id}"))?;
    }
    for id in &drop {
        store.remove(id);
    }
    Ok((drop.into_iter().collect(), corrupt.into_iter().collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn media(dir: &Path, size: usize) -> PathBuf {
        let path = dir.join("Episode.S01E01.mkv");
        let data: Vec<u8> = (0..size)
            .map(|n| (n.wrapping_mul(31) ^ (n >> 8)) as u8)
            .collect();
        fs::write(&path, data).unwrap();
        path
    }

    #[test]
    fn generate_emits_every_kind_with_par2_and_an_nzb() {
        let tmp = tempfile::tempdir().unwrap();
        let media = media(tmp.path(), 64 * 1024);
        let out = tmp.path().join("fixture");
        let fixture = generate(&media, &out, &FixtureOptions::default()).unwrap();
        assert_eq!(fixture.releases.len(), FixtureKind::ALL.len());
        for release in &fixture.releases {
            assert!(!release.files.is_empty());
            assert!(
                release.nzb.is_file(),
                "{} has an NZB",
                release.kind.as_str()
            );
            let par2 = release
                .files
                .iter()
                .filter(|p| p.to_string_lossy().ends_with(".par2"))
                .count();
            assert!(
                par2 >= 2,
                "{} has a PAR2 index and a volume",
                release.kind.as_str()
            );
            let nzb_text = fs::read_to_string(&release.nzb).unwrap();
            assert!(
                nzb_text.contains("<segment"),
                "{} lists segments",
                release.kind.as_str()
            );
        }
        assert!(fixture.config.is_file());
        assert!(fixture.servers.is_file());
        assert!(ArticleStore::default_dir(&out).join("index.json").is_file());
    }

    #[test]
    fn drop_and_corrupt_change_only_the_store() {
        let tmp = tempfile::tempdir().unwrap();
        let media = media(tmp.path(), 32 * 1024);
        let opts = FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            drop: vec![ArticleRef::Index(0)],
            corrupt: vec![ArticleRef::Index(1)],
            ..Default::default()
        };
        let fixture = generate(&media, &tmp.path().join("fixture"), &opts).unwrap();
        assert_eq!(fixture.dropped.len(), 1);
        assert_eq!(fixture.corrupted.len(), 1);
        assert!(!fixture.store.contains(&fixture.dropped[0]));
        assert!(fixture.store.contains(&fixture.corrupted[0]));
        let release = fixture.release(FixtureKind::Plain).unwrap();
        assert!(
            release
                .posted
                .iter()
                .flat_map(|file| file.message_ids())
                .any(|id| *id == fixture.corrupted[0])
        );
        // The NZB still lists the dropped article.
        let nzb_text = fs::read_to_string(&release.nzb).unwrap();
        assert!(nzb_text.contains(&fixture.dropped[0].replace('<', "&lt;").replace('>', "&gt;")));
    }

    #[test]
    fn randomised_ybegin_reaches_every_multipart_article() {
        let tmp = tempfile::tempdir().unwrap();
        let media = media(tmp.path(), 40 * 1024);
        let opts = FixtureOptions {
            kinds: vec![FixtureKind::Plain],
            post: PostOptions {
                article_size: 4096,
                randomise_ybegin: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let fixture = generate(&media, &tmp.path().join("fixture"), &opts).unwrap();
        let release = fixture.release(FixtureKind::Plain).unwrap();
        assert!(release.posted[0].articles.len() > 1);
        for article in &release.posted[0].articles {
            let body = fixture.store.get(&article.message_id).unwrap().body;
            let text = String::from_utf8_lossy(&body);
            assert!(
                text.contains("name=Episode.S01E01.mkv.wrong-"),
                "randomised ybegin"
            );
            assert!(text.contains("=ypart begin="));
        }
    }
}
