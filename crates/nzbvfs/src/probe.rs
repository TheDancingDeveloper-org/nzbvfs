//! `nzbvfs probe` / `nzbvfs-probe` (WI-5513, ED-2): media facts for one
//! NZB, the drop-in replacement for Ether's `ether-plan-probe`.
//!
//! ```text
//! nzbvfs probe --providers <file> [--nzb <path> | <path>] [--timeout <dur>]
//!              [--head-hash[=true|false] | --no-head-hash] [--facts-version <n>]
//! nzbvfs-probe --providers <file> --nzb <path> --timeout 1m0s
//! ```
//!
//! nzbvault's verify-bridge runs the second form (no subcommand), so the
//! `nzbvfs-probe` binary takes the same flags as `nzbvfs probe`.
//!
//! - The NZB is a path, plain or gzip, or `-` for stdin.
//! - `--providers` is a JSON or YAML file: Ether's provider list (`[...]`,
//!   `{"providers": [...]}`, `{"usenet": {"providers": [...]}}`, entries
//!   `{host, port, tls, username, password, connections, enabled}`) or
//!   nzbvfs's own (`{"usenet": {"servers": [...]}}`, `ssl`, `priority`).
//! - `--timeout` is a Go duration (`30s`, `1m0s`, `1.5s`, `500ms`) or whole
//!   seconds; default `1m0s`.
//! - `--head-hash` (default on) hashes the first 64 KiB of a playable member.
//!
//! On exit 0, stdout is one JSON object, nzbvault's `ProbeFacts`
//! ([`nzbvfs_ready::facts::ProbeFacts`]). Exit 1 is transient (timeout,
//! provider, missing articles), exit 2 is bad input (flags, the providers
//! file, the NZB). Errors are one `nzbvfs-probe: ...` line on stderr. No
//! output, log line included, ever carries a provider username or password,
//! and errors about the providers file never quote it.

use std::fs;
use std::io::{self, Read, Write};
use std::sync::Arc;
use std::time::Duration;

use atlas::config::UsenetServer;
use nzbvfs_article::{AtlasArticleSource, RetryArticleSource, SourceConfig};
use nzbvfs_engine::Engine;
use nzbvfs_ready::facts::{self, Counted, FACTS_VERSION, ProbeFailure, ProbeOptions};
use serde_json::Value;

/// Exit status for a transient failure.
pub const EXIT_TRANSIENT: i32 = 1;
/// Exit status for bad input.
pub const EXIT_BAD_INPUT: i32 = 2;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

const USAGE: &str = "usage: nzbvfs probe --providers <file> [--nzb <path> | <path>] \
[--timeout <dur>] [--head-hash[=true|false] | --no-head-hash] [--facts-version <n>]";

/// A failed run: its exit status and a message safe to print.
#[derive(Debug, PartialEq, Eq)]
pub struct Failure {
    pub code: i32,
    pub message: String,
}

impl Failure {
    fn bad(message: impl Into<String>) -> Self {
        Failure {
            code: EXIT_BAD_INPUT,
            message: message.into(),
        }
    }

    fn transient(message: impl Into<String>) -> Self {
        Failure {
            code: EXIT_TRANSIENT,
            message: message.into(),
        }
    }
}

/// The parsed command line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Args {
    pub providers: String,
    pub nzb: String,
    pub timeout: Duration,
    pub head_hash: bool,
    pub facts_version: i64,
}

fn parse_bool(flag: &str, value: &str) -> Result<bool, Failure> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "t" | "yes" | "on" => Ok(true),
        "0" | "false" | "f" | "no" | "off" => Ok(false),
        _ => Err(Failure::bad(format!("{flag}: expected true or false"))),
    }
}

/// Parse the arguments after `probe` (or after the program name for
/// `nzbvfs-probe`). `Ok(None)` is `--help`.
pub fn parse_args(args: &[String]) -> Result<Option<Args>, Failure> {
    let mut providers = None;
    let mut nzb = None;
    let mut timeout = DEFAULT_TIMEOUT;
    let mut head_hash = true;
    let mut facts_version = FACTS_VERSION;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value.to_string())),
            _ => (arg.as_str(), None),
        };
        let mut value = |name: &str| -> Result<String, Failure> {
            match &inline {
                Some(value) => Ok(value.clone()),
                None => rest
                    .next()
                    .cloned()
                    .ok_or_else(|| Failure::bad(format!("{name} needs a value"))),
            }
        };
        match flag {
            "-h" | "--help" => return Ok(None),
            "--providers" | "-providers" => providers = Some(value("--providers")?),
            "--nzb" | "-nzb" => nzb = Some(value("--nzb")?),
            "--timeout" | "-timeout" => timeout = parse_duration(&value("--timeout")?)?,
            "--facts-version" | "-facts-version" => {
                facts_version = value("--facts-version")?
                    .trim()
                    .parse::<i64>()
                    .ok()
                    .filter(|n| *n >= 1)
                    .ok_or_else(|| Failure::bad("--facts-version: expected a number >= 1"))?;
            }
            "--head-hash" | "-head-hash" => {
                head_hash = match &inline {
                    Some(value) => parse_bool("--head-hash", value)?,
                    None => true,
                }
            }
            "--no-head-hash" => head_hash = false,
            "-" => {
                if nzb.replace("-".into()).is_some() {
                    return Err(Failure::bad("more than one NZB given"));
                }
            }
            other if other.starts_with('-') => {
                return Err(Failure::bad(format!("unknown flag {other:?}\n{USAGE}")));
            }
            path => {
                if nzb.replace(path.to_string()).is_some() {
                    return Err(Failure::bad("more than one NZB given"));
                }
            }
        }
    }
    let providers = providers
        .filter(|p| !p.trim().is_empty())
        .ok_or_else(|| Failure::bad(format!("--providers is required\n{USAGE}")))?;
    let nzb = nzb
        .filter(|p| !p.trim().is_empty())
        .ok_or_else(|| Failure::bad(format!("no NZB given\n{USAGE}")))?;
    Ok(Some(Args {
        providers,
        nzb,
        timeout,
        head_hash,
        facts_version,
    }))
}

/// A Go `time.Duration` string (`1h2m3.5s`, `500ms`, `1m0s`) or whole
/// seconds. Must be positive.
pub fn parse_duration(text: &str) -> Result<Duration, Failure> {
    let bad = || Failure::bad("--timeout: expected a duration such as 30s or 1m0s");
    let text = text.trim();
    if let Ok(secs) = text.parse::<u64>() {
        return (secs > 0)
            .then(|| Duration::from_secs(secs))
            .ok_or_else(bad);
    }
    let mut total = 0f64;
    let mut rest = text;
    if rest.is_empty() {
        return Err(bad());
    }
    while !rest.is_empty() {
        let digits = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .ok_or_else(bad)?;
        if digits == 0 {
            return Err(bad());
        }
        let number: f64 = rest[..digits].parse().map_err(|_| bad())?;
        rest = &rest[digits..];
        let unit_len = rest
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(rest.len());
        let scale = match &rest[..unit_len] {
            "ns" => 1e-9,
            "us" | "µs" | "μs" => 1e-6,
            "ms" => 1e-3,
            "s" => 1.0,
            "m" => 60.0,
            "h" => 3600.0,
            _ => return Err(bad()),
        };
        total += number * scale;
        rest = &rest[unit_len..];
    }
    if !total.is_finite() || total <= 0.0 || total > 7.0 * 24.0 * 3600.0 {
        return Err(bad());
    }
    Ok(Duration::from_secs_f64(total))
}

/// One provider from the providers file.
#[derive(Clone, PartialEq, Eq)]
pub struct Provider {
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: String,
    pub password: String,
    pub connections: u32,
    pub priority: i64,
}

impl std::fmt::Debug for Provider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Provider")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("tls", &self.tls)
            .field("connections", &self.connections)
            .field("priority", &self.priority)
            .finish_non_exhaustive()
    }
}

fn field<'a>(entry: &'a serde_json::Map<String, Value>, names: &[&str]) -> Option<&'a Value> {
    names
        .iter()
        .find_map(|name| entry.get(*name))
        .filter(|v| !v.is_null())
}

fn text_field(
    entry: &serde_json::Map<String, Value>,
    names: &[&str],
    what: &str,
    n: usize,
) -> Result<String, Failure> {
    match field(entry, names) {
        None => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(Value::Number(num)) => Ok(num.to_string()),
        Some(_) => Err(Failure::bad(format!(
            "providers file: provider {n}: {what} is not a string"
        ))),
    }
}

fn number_field(
    entry: &serde_json::Map<String, Value>,
    names: &[&str],
    what: &str,
    n: usize,
) -> Result<Option<i64>, Failure> {
    let bad = || {
        Failure::bad(format!(
            "providers file: provider {n}: {what} is not a number"
        ))
    };
    match field(entry, names) {
        None => Ok(None),
        Some(Value::Number(num)) => num.as_i64().map(Some).ok_or_else(bad),
        Some(Value::String(s)) if s.trim().is_empty() => Ok(None),
        Some(Value::String(s)) => s.trim().parse().map(Some).map_err(|_| bad()),
        Some(_) => Err(bad()),
    }
}

fn bool_field(
    entry: &serde_json::Map<String, Value>,
    names: &[&str],
    what: &str,
    n: usize,
) -> Result<Option<bool>, Failure> {
    match field(entry, names) {
        None => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(Value::Number(num)) => Ok(Some(num.as_i64() != Some(0))),
        Some(Value::String(s)) => parse_bool(what, s).map(Some).map_err(|_| {
            Failure::bad(format!(
                "providers file: provider {n}: {what} is not a boolean"
            ))
        }),
        Some(_) => Err(Failure::bad(format!(
            "providers file: provider {n}: {what} is not a boolean"
        ))),
    }
}

/// Parse a providers file. Errors name the provider by position and the
/// field by name; they never quote the file.
pub fn parse_providers(raw: &[u8]) -> Result<Vec<Provider>, Failure> {
    let doc: Value = match serde_json::from_slice(raw) {
        Ok(doc) => doc,
        Err(_) => serde_yaml::from_slice(raw)
            .map_err(|_| Failure::bad("providers file: not valid JSON or YAML"))?,
    };
    let list = match &doc {
        Value::Array(list) => list,
        Value::Object(top) => {
            let nested = top.get("usenet").and_then(Value::as_object);
            [top.get("providers"), top.get("servers")]
                .into_iter()
                .chain(nested.map_or([None, None], |u| [u.get("providers"), u.get("servers")]))
                .flatten()
                .find_map(Value::as_array)
                .ok_or_else(|| {
                    Failure::bad(
                        "providers file: no provider list (expected providers, servers, \
                         usenet.providers or usenet.servers)",
                    )
                })?
        }
        _ => return Err(Failure::bad("providers file: expected a list or an object")),
    };
    let mut out = Vec::new();
    for (i, entry) in list.iter().enumerate() {
        let n = i + 1;
        let entry = entry.as_object().ok_or_else(|| {
            Failure::bad(format!("providers file: provider {n} is not an object"))
        })?;
        if bool_field(entry, &["enabled"], "enabled", n)? == Some(false) {
            continue;
        }
        let host = text_field(entry, &["host", "hostname", "server"], "host", n)?;
        let host = host.trim().to_string();
        if host.is_empty() {
            return Err(Failure::bad(format!(
                "providers file: provider {n} has no host"
            )));
        }
        let port = number_field(entry, &["port"], "port", n)?;
        let tls = bool_field(entry, &["tls", "ssl", "use_tls", "use_ssl"], "tls", n)?
            .unwrap_or_else(|| port.is_none_or(|p| p == 563 || p == 443));
        let port = match port {
            Some(p) => u16::try_from(p).ok().filter(|p| *p > 0).ok_or_else(|| {
                Failure::bad(format!(
                    "providers file: provider {n}: port is out of range"
                ))
            })?,
            None if tls => 563,
            None => 119,
        };
        let connections =
            number_field(entry, &["connections", "max_connections"], "connections", n)?.map_or(
                Ok(4),
                |c| {
                    u32::try_from(c).ok().filter(|c| *c > 0).ok_or_else(|| {
                        Failure::bad(format!(
                            "providers file: provider {n}: connections must be positive"
                        ))
                    })
                },
            )?;
        let priority = number_field(entry, &["priority"], "priority", n)?.unwrap_or(1);
        out.push(Provider {
            host,
            port,
            tls,
            username: text_field(entry, &["username", "user"], "username", n)?,
            password: text_field(entry, &["password", "pass"], "password", n)?,
            connections,
            priority,
        });
    }
    if out.is_empty() {
        return Err(Failure::bad("providers file: no enabled provider"));
    }
    Ok(out)
}

/// Every username and password worth masking.
pub fn secrets_of(providers: &[Provider]) -> Vec<String> {
    let mut out: Vec<String> = providers
        .iter()
        .flat_map(|p| [p.username.clone(), p.password.clone()])
        .filter(|s| s.chars().count() >= 3)
        .collect();
    // Longest first, so a secret that contains another is masked whole.
    out.sort_by_key(|s| std::cmp::Reverse(s.len()));
    out.dedup();
    out
}

/// `text` with every secret replaced by `***`.
pub fn redact(text: &str, secrets: &[String]) -> String {
    let mut out = text.to_string();
    for secret in secrets {
        if out.contains(secret.as_str()) {
            out = out.replace(secret.as_str(), "***");
        }
    }
    out
}

/// Read the NZB at `path` (`-` is stdin), un-gzipping it when it is gzip.
pub fn read_nzb(path: &str) -> Result<nzbvfs_engine::nzbvfs_nzb::Nzb, Failure> {
    let mut raw = Vec::new();
    if path == "-" {
        io::stdin()
            .read_to_end(&mut raw)
            .map_err(|error| Failure::bad(format!("cannot read the NZB from stdin: {error}")))?;
    } else {
        raw = fs::read(path)
            .map_err(|error| Failure::bad(format!("cannot read the NZB {path:?}: {error}")))?;
    }
    if raw.starts_with(&[0x1f, 0x8b]) {
        let mut plain = Vec::new();
        flate2::read::MultiGzDecoder::new(&raw[..])
            .read_to_end(&mut plain)
            .map_err(|error| Failure::bad(format!("the NZB is not valid gzip: {error}")))?;
        raw = plain;
    }
    if raw.iter().all(u8::is_ascii_whitespace) {
        return Err(Failure::bad("the NZB is empty"));
    }
    let nzb = nzbvfs_engine::nzbvfs_nzb::Nzb::parse_bytes(&raw)
        .map_err(|error| Failure::bad(format!("the NZB is not valid: {error}")))?;
    if nzb.files.is_empty() {
        return Err(Failure::bad("the NZB lists no files"));
    }
    Ok(nzb)
}

fn atlas_servers(providers: &[Provider]) -> Vec<UsenetServer> {
    providers
        .iter()
        .map(|p| {
            let mut server = UsenetServer::new(&p.host, &p.username, &p.password, p.port);
            server.ssl = Some(p.tls);
            server.connections = Some(p.connections);
            server.priority = p.priority;
            server
        })
        .collect()
}

/// A logger that writes to stderr with every provider secret masked. The
/// level is `NZBVFS_LOG` when it names one (`error`, `warn`, `info`,
/// `debug`, `trace`, `off`), else `error`.
struct RedactingLogger {
    secrets: Vec<String>,
    level: log::LevelFilter,
}

impl log::Log for RedactingLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= self.level
    }

    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            let line = format!("{} {}: {}", record.level(), record.target(), record.args());
            let _ = writeln!(io::stderr(), "{}", redact(&line, &self.secrets));
        }
    }

    fn flush(&self) {}
}

fn install_logger(secrets: Vec<String>) {
    let level = std::env::var("NZBVFS_LOG")
        .ok()
        .and_then(|v| v.trim().parse::<log::LevelFilter>().ok())
        .unwrap_or(log::LevelFilter::Error);
    if log::set_boxed_logger(Box::new(RedactingLogger { secrets, level })).is_ok() {
        log::set_max_level(level);
    }
}

/// Probe as the command line says and return the facts JSON.
fn run(args: &Args, secrets: &mut Vec<String>) -> Result<String, Failure> {
    let raw = fs::read(&args.providers)
        .map_err(|error| Failure::bad(format!("cannot read the providers file: {error}")))?;
    let providers = parse_providers(&raw)?;
    drop(raw);
    *secrets = secrets_of(&providers);
    install_logger(secrets.clone());
    let nzb = read_nzb(&args.nzb)?;

    let servers = atlas_servers(&providers);
    let connections: usize = providers.iter().map(|p| p.connections as usize).sum();
    let counted = Counted::new(RetryArticleSource::new(AtlasArticleSource::with_config(
        &servers,
        SourceConfig::default(),
    )));
    let fetched = counted.counter();
    let engine = Arc::new(Engine::with_default_capacity(Arc::new(counted)));
    let options = ProbeOptions {
        head_hash: args.head_hash,
        facts_version: args.facts_version,
        intake_concurrency: connections.clamp(1, 32),
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|error| Failure::transient(format!("cannot start the runtime: {error}")))?;
    let timeout = args.timeout;
    let outcome = runtime.block_on(async {
        tokio::time::timeout(
            timeout,
            facts::probe(engine, "probe", nzb, &options, &fetched),
        )
        .await
    });
    // The runtime may hold provider connections or a stuck fetch: leave it
    // to process exit rather than wait for it here.
    std::mem::forget(runtime);
    match outcome {
        Err(_) => Err(Failure::transient(format!(
            "probe timed out after {timeout:?}"
        ))),
        Ok(Err(ProbeFailure::Transient(message))) => Err(Failure::transient(message)),
        Ok(Err(ProbeFailure::BadInput(message))) => Err(Failure::bad(message)),
        Ok(Ok(facts)) => serde_json::to_string(&facts)
            .map_err(|error| Failure::transient(format!("cannot write the facts: {error}"))),
    }
}

/// Run the probe with `args` (the arguments after `probe`) and return the
/// exit status, having written stdout and stderr.
pub fn run_cli(args: &[String]) -> i32 {
    let parsed = match parse_args(args) {
        Ok(Some(parsed)) => parsed,
        Ok(None) => {
            println!("{USAGE}");
            return 0;
        }
        Err(failure) => {
            eprintln!("nzbvfs-probe: {}", failure.message);
            return failure.code;
        }
    };
    let mut secrets = Vec::new();
    match run(&parsed, &mut secrets) {
        Ok(json) => {
            let mut stdout = io::stdout().lock();
            if writeln!(stdout, "{json}")
                .and_then(|()| stdout.flush())
                .is_err()
            {
                return EXIT_TRANSIENT;
            }
            0
        }
        Err(failure) => {
            eprintln!("nzbvfs-probe: {}", redact(&failure.message, &secrets));
            failure.code
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn the_bridge_command_line_parses() {
        let parsed = parse_args(&args(&[
            "--providers",
            "/p.json",
            "--nzb",
            "/x.nzb.gz",
            "--timeout",
            "1m0s",
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(parsed.providers, "/p.json");
        assert_eq!(parsed.nzb, "/x.nzb.gz");
        assert_eq!(parsed.timeout, Duration::from_secs(60));
        assert!(parsed.head_hash);
        assert_eq!(parsed.facts_version, 1);

        let parsed = parse_args(&args(&[
            "--providers=/p.yml",
            "x.nzb",
            "--head-hash=false",
            "--facts-version",
            "2",
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(
            (parsed.nzb.as_str(), parsed.head_hash, parsed.facts_version),
            ("x.nzb", false, 2)
        );
        assert_eq!(
            parse_args(&args(&["--providers", "p", "-"]))
                .unwrap()
                .unwrap()
                .nzb,
            "-"
        );
    }

    #[test]
    fn bad_command_lines_are_exit_2() {
        for bad in [
            &["--nzb", "x"][..],
            &["--providers", "p"],
            &["--providers", "p", "x", "y"],
            &["--providers", "p", "x", "--bogus"],
            &["--providers", "p", "x", "--timeout", "soon"],
            &["--providers", "p", "x", "--timeout", "0s"],
            &["--providers", "p", "x", "--facts-version", "0"],
            &["--providers"],
        ] {
            assert_eq!(
                parse_args(&args(bad)).unwrap_err().code,
                EXIT_BAD_INPUT,
                "{bad:?}"
            );
        }
    }

    #[test]
    fn go_durations_parse() {
        for (text, ms) in [
            ("30s", 30_000),
            ("1m0s", 60_000),
            ("1h2m3.5s", 3_723_500),
            ("500ms", 500),
            ("1.5s", 1_500),
            ("45", 45_000),
        ] {
            assert_eq!(
                parse_duration(text).unwrap(),
                Duration::from_millis(ms),
                "{text}"
            );
        }
        for bad in ["", "s", "1x", "-1s", "0", "1s2"] {
            assert!(parse_duration(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn every_provider_file_shape_parses() {
        let ether = br#"{"providers":[{"id":"wd1-1","host":"news.a","port":563,"tls":true,
            "username":"u1","password":"p1","connections":8,"enabled":true},
            {"id":"off","host":"news.off","enabled":false}]}"#;
        let p = parse_providers(ether).unwrap();
        assert_eq!(p.len(), 1);
        assert_eq!(
            (p[0].host.as_str(), p[0].port, p[0].tls, p[0].connections),
            ("news.a", 563, true, 8)
        );
        assert_eq!(
            (p[0].username.as_str(), p[0].password.as_str()),
            ("u1", "p1")
        );

        let bare = br#"[{"host":"news.b","port":119,"tls":false}]"#;
        let p = parse_providers(bare).unwrap();
        assert_eq!((p[0].port, p[0].tls, p[0].connections), (119, false, 4));

        let nested = br#"{"usenet":{"providers":[{"host":"news.c"}]}}"#;
        let p = parse_providers(nested).unwrap();
        assert_eq!((p[0].port, p[0].tls), (563, true));

        let own = br#"{"usenet":{"servers":[{"host":"news.d","port":443,"username":"u","password":"p","ssl":true,"priority":2}]}}"#;
        let p = parse_providers(own).unwrap();
        assert_eq!((p[0].port, p[0].tls, p[0].priority), (443, true, 2));

        let yaml = b"providers:\n  - host: news.e\n    port: \"8119\"\n    tls: false\n    username: u\n    password: p\n";
        let p = parse_providers(yaml).unwrap();
        assert_eq!(
            (p[0].host.as_str(), p[0].port, p[0].tls),
            ("news.e", 8119, false)
        );
    }

    #[test]
    fn provider_errors_never_quote_the_file() {
        let canary = "CANARY-SECRET-9f2c";
        for raw in [
            format!(r#"{{"providers":[{{"host":"h","port":"{canary}"}}]}}"#),
            format!(r#"{{"providers":[{{"host":"h","username":["{canary}"]}}]}}"#),
            format!(r#"{{"providers":[{{"password":"{canary}"}}]}}"#),
            format!(r#"{{"providers":"{canary}"}}"#),
            format!("{{ not json: [{canary}"),
            format!(r#"{{"providers":[{{"host":"h","enabled":"{canary}"}}]}}"#),
        ] {
            let error = parse_providers(raw.as_bytes()).unwrap_err();
            assert_eq!(error.code, EXIT_BAD_INPUT);
            assert!(!error.message.contains(canary), "{}", error.message);
        }
        let p = parse_providers(
            format!(r#"[{{"host":"h","username":"{canary}","password":"{canary}-pw"}}]"#)
                .as_bytes(),
        )
        .unwrap();
        assert!(!format!("{p:?}").contains(canary));
        let secrets = secrets_of(&p);
        assert_eq!(
            redact(&format!("login {canary}-pw as {canary} failed"), &secrets),
            "login *** as *** failed"
        );
    }
}
