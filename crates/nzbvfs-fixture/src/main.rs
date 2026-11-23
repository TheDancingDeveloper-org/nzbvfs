//! `nzbvfs-fixture generate` builds a posted release under a directory;
//! `nzbvfs-fixture serve` runs the mock NNTP servers it wrote.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use nzbvfs_fixture::article::ArticleStore;
use nzbvfs_fixture::config;
use nzbvfs_fixture::fixture::{self, ArticleRef, FixtureKind, FixtureOptions};
use nzbvfs_fixture::nntp::{MockNntpServer, MockServerConfig};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("generate") => generate(&args[1..]),
        Some("serve") => serve(&args[1..]),
        Some("help" | "--help" | "-h") | None => {
            print_usage();
            return ExitCode::SUCCESS;
        }
        Some(other) => Err(anyhow::anyhow!("unknown command {other:?}")),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("nzbvfs-fixture: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn print_usage() {
    println!(
        "\
nzbvfs-fixture — no-network Usenet fixture

USAGE:
  nzbvfs-fixture generate --media <file> --out <dir> [options]
  nzbvfs-fixture serve --dir <dir> [--missing <refs>] [--port <port>]

GENERATE OPTIONS:
  --article-size <bytes>   payload per article (default 65536)
  --line-length <n>        yEnc line length (default 128)
  --randomise-ybegin       make =ybegin size/name/total contradict =ypart
  --drop <refs>            comma-separated article indices or message-ids to remove
  --corrupt <refs>         comma-separated article indices or message-ids to damage
  --recovery-blocks <n>    PAR2 recovery slices (default 2)
  --slice-size <bytes>     PAR2 slice size (default 4096)
  --port <port>            first mock server port in the config (default 11190)
  --server-count <n>       mock servers in the manifest (default 1)
  --kind <list>            plain,rar5,rar4,7z (default all)

SERVE OPTIONS:
  --missing <refs>         article indices or message-ids every server lacks
  --port <port>            override the first server's port

SERVE ENVIRONMENT:
  NZBVFS_FIXTURE_LATENCY_MS  delay before each article reply (default 0)
"
    );
}

fn generate(args: &[String]) -> Result<()> {
    let mut media: Option<PathBuf> = None;
    let mut out: Option<PathBuf> = None;
    let mut options = FixtureOptions::default();
    let mut port = 11190u16;
    let mut server_count = 1usize;

    let mut at = 0;
    while at < args.len() {
        let arg = &args[at];
        match arg.as_str() {
            "--media" => media = Some(PathBuf::from(take(args, &mut at, "--media")?)),
            "--out" => out = Some(PathBuf::from(take(args, &mut at, "--out")?)),
            "--article-size" => {
                options.post.article_size = take(args, &mut at, "--article-size")?.parse()?
            }
            "--line-length" => {
                options.post.line_length = take(args, &mut at, "--line-length")?.parse()?
            }
            "--randomise-ybegin" => options.post.randomise_ybegin = true,
            "--drop" => options.drop = parse_refs(&take(args, &mut at, "--drop")?)?,
            "--corrupt" => options.corrupt = parse_refs(&take(args, &mut at, "--corrupt")?)?,
            "--recovery-blocks" => {
                options.recovery_blocks = take(args, &mut at, "--recovery-blocks")?.parse()?
            }
            "--slice-size" => options.slice_size = take(args, &mut at, "--slice-size")?.parse()?,
            "--port" => port = take(args, &mut at, "--port")?.parse()?,
            "--server-count" => server_count = take(args, &mut at, "--server-count")?.parse()?,
            "--kind" => options.kinds = parse_kinds(&take(args, &mut at, "--kind")?)?,
            other => bail!("unknown generate option {other:?}"),
        }
        at += 1;
    }

    let media = media.context("--media is required")?;
    let out = out.context("--out is required")?;
    options.servers = (0..server_count)
        .map(|i| config::ServerSpec {
            port: port.saturating_add(i as u16),
            ..Default::default()
        })
        .collect();

    let fixture = fixture::generate(&media, &out, &options)?;
    println!("fixture {}", fixture.root.display());
    println!("articles {}", fixture.article_ids.len());
    for release in &fixture.releases {
        println!(
            "release {} -> {}",
            release.kind.as_str(),
            release.nzb.display()
        );
    }
    if !fixture.dropped.is_empty() {
        println!("dropped {}", fixture.dropped.join(", "));
    }
    if !fixture.corrupted.is_empty() {
        println!("corrupted {}", fixture.corrupted.join(", "));
    }
    println!("config {}", fixture.config.display());
    println!("servers {}", fixture.servers.display());
    Ok(())
}

fn parse_refs(value: &str) -> Result<Vec<ArticleRef>> {
    value
        .split(',')
        .filter(|part| !part.trim().is_empty())
        .map(ArticleRef::parse)
        .collect()
}

fn parse_kinds(value: &str) -> Result<Vec<FixtureKind>> {
    let mut kinds = Vec::new();
    for part in value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
    {
        kinds.push(match part {
            "plain" => FixtureKind::Plain,
            "rar5" => FixtureKind::Rar5,
            "rar4" => FixtureKind::Rar4,
            "7z" | "sevenz" => FixtureKind::Sevenz,
            "7z-multi" | "sevenz-multi" => FixtureKind::SevenzMulti,
            "7z-compressed" | "sevenz-compressed" => FixtureKind::SevenzCompressed,
            other => bail!("unknown kind {other:?}"),
        });
    }
    if kinds.is_empty() {
        bail!("--kind names no kind");
    }
    Ok(kinds)
}

fn serve(args: &[String]) -> Result<()> {
    let mut dir: Option<PathBuf> = None;
    let mut missing = Vec::new();
    let mut port: Option<u16> = None;

    let mut at = 0;
    while at < args.len() {
        let arg = &args[at];
        match arg.as_str() {
            "--dir" => dir = Some(PathBuf::from(take(args, &mut at, "--dir")?)),
            "--missing" => missing.extend(parse_refs(&take(args, &mut at, "--missing")?)?),
            "--port" => port = Some(take(args, &mut at, "--port")?.parse()?),
            other => bail!("unknown serve option {other:?}"),
        }
        at += 1;
    }

    let dir = dir.context("--dir is required")?;
    run_servers(&dir, &missing, port)
}

#[tokio::main]
async fn run_servers(dir: &Path, missing: &[ArticleRef], port: Option<u16>) -> Result<()> {
    let mut manifest = config::load_servers(dir)
        .with_context(|| format!("{} has no servers.json; run generate first", dir.display()))?;
    if let Some(port) = port {
        let first = manifest
            .servers
            .first_mut()
            .context("servers.json lists no servers")?;
        first.port = port;
    }
    let store = ArticleStore::load(&ArticleStore::default_dir(dir)).with_context(|| {
        format!(
            "{} has no saved articles; run generate first",
            dir.display()
        )
    })?;
    let order = load_article_order(dir).unwrap_or_default();

    let mut resolved = BTreeSet::new();
    for selector in missing {
        resolved.insert(match selector {
            ArticleRef::Index(index) => order.get(*index).cloned().with_context(|| {
                format!(
                    "article index {index} is outside the {} posted articles",
                    order.len()
                )
            })?,
            ArticleRef::MessageId(id) => id.clone(),
        });
    }

    let mut running = Vec::new();
    for spec in &manifest.servers {
        let mut lacking = spec.missing.iter().cloned().collect::<BTreeSet<_>>();
        lacking.extend(resolved.iter().cloned());
        let config = MockServerConfig {
            username: spec.username.clone(),
            password: spec.password.clone(),
            missing: lacking.clone(),
            latency: article_latency()?,
        };
        let address = format!("{}:{}", spec.host, spec.port);
        let server = MockNntpServer::bind(&address, store.clone(), config)
            .await
            .with_context(|| format!("bind {address}"))?;
        println!(
            "nntp://{}:{} user={} missing={}",
            spec.host,
            server.port(),
            if spec.username.is_empty() {
                "-"
            } else {
                &spec.username
            },
            lacking.len()
        );
        running.push(server);
    }

    println!("serving {} articles from {}", store.len(), dir.display());
    println!("ctrl-c to stop");
    tokio::signal::ctrl_c().await?;
    for server in running {
        server.stop().await;
    }
    Ok(())
}

/// Per-article reply delay for `serve`, from `NZBVFS_FIXTURE_LATENCY_MS`.
fn article_latency() -> Result<std::time::Duration> {
    match std::env::var("NZBVFS_FIXTURE_LATENCY_MS") {
        Ok(value) => {
            let ms: u64 = value
                .trim()
                .parse()
                .with_context(|| format!("NZBVFS_FIXTURE_LATENCY_MS={value:?}"))?;
            Ok(std::time::Duration::from_millis(ms))
        }
        Err(_) => Ok(std::time::Duration::ZERO),
    }
}

fn load_article_order(dir: &Path) -> Result<Vec<String>> {
    let raw = std::fs::read(dir.join("article-ids.json"))?;
    Ok(serde_json::from_slice(&raw)?)
}

fn take(args: &[String], at: &mut usize, name: &str) -> Result<String> {
    *at += 1;
    args.get(*at)
        .cloned()
        .with_context(|| format!("{name} needs a value"))
}
