//! The HTTP/1.1 and WebDAV server: `OPTIONS`, `PROPFIND` (depth 0 and 1),
//! `GET` and `HEAD` with single-range support, over a [`Library`].
//!
//! It is hand-rolled on `tokio::net` (like the SAB server) so the dependency
//! graph stays at the workspace pin, but unlike the SAB server it keeps
//! connections alive: rclone issues many small requests per file and a
//! connection per request would put a TCP handshake in front of each.
//!
//! Everything is read-only. A method that would write answers `405`.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::library::{Entry, FileReader, Kind, Library, LibraryError};
use crate::util::{
    base64_decode, constant_time_eq, content_type, decode_path, encode_path, http_date, xml_escape,
};

/// The most a request head (line plus headers) may total.
const MAX_HEAD: usize = 64 * 1024;
const MAX_HEADERS: usize = 100;
/// A `PROPFIND` body is read and ignored; anything larger is refused.
const MAX_BODY: usize = 1024 * 1024;
const ALLOW: &str = "OPTIONS, GET, HEAD, PROPFIND";

#[derive(Clone, Debug)]
pub struct HttpConfig {
    /// Shared secret. `Authorization: Bearer <token>` or HTTP Basic with the
    /// token as the password (any user name). With a token every request
    /// needs it, whatever the peer address. `None` serves without
    /// authentication; [`crate::start_from_env`] only allows that on a
    /// loopback listener.
    pub token: Option<String>,
    /// Bytes read from the engine and written to the socket per step.
    pub chunk_bytes: usize,
    /// Simultaneous connections; further ones wait in the accept queue.
    pub max_connections: usize,
    /// How long a connection may sit between requests.
    pub idle_timeout: Duration,
    /// The most one body read (including waiting out a repair) may take
    /// before the response is abandoned.
    pub read_timeout: Duration,
    /// The most one socket write may take before the connection is dropped.
    pub write_timeout: Duration,
    /// How long a body read may take before the status line and headers are
    /// sent without waiting for it. Within it a failing read is still a clean
    /// 502/503; past it the head goes out and a failure aborts the connection.
    /// Zero sends the head at once.
    pub head_grace: Duration,
}

impl Default for HttpConfig {
    fn default() -> Self {
        HttpConfig {
            token: None,
            chunk_bytes: 1024 * 1024,
            max_connections: 256,
            idle_timeout: Duration::from_secs(60),
            read_timeout: Duration::from_secs(30),
            write_timeout: Duration::from_secs(60),
            head_grace: Duration::from_secs(1),
        }
    }
}

/// Accept connections on `listener` until it fails. Each connection runs on
/// its own task.
pub async fn serve(
    listener: TcpListener,
    library: Arc<dyn Library>,
    config: HttpConfig,
) -> io::Result<()> {
    let config = Arc::new(config);
    let permits = Arc::new(Semaphore::new(config.max_connections.max(1)));
    loop {
        let permit = permits
            .clone()
            .acquire_owned()
            .await
            .map_err(io::Error::other)?;
        let (stream, peer) = listener.accept().await?;
        let library = library.clone();
        let config = config.clone();
        tokio::spawn(async move {
            let served = connection(stream, library, config);
            if let Err(error) = nzbvfs_article::stream::from_peer(peer.ip(), served).await {
                log::debug!("nzbvfs-http: {peer}: {error}");
            }
            drop(permit);
        });
    }
}

struct Request {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    http10: bool,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }
}

enum Parse {
    Closed,
    Bad(&'static str),
    TooLarge,
}

async fn read_request<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Result<Request, Parse> {
    let mut line = String::new();
    let mut total = 0usize;
    // Tolerate blank lines between pipelined requests (RFC 9112 2.2).
    let request_line = loop {
        line.clear();
        let n = reader
            .take(MAX_HEAD as u64)
            .read_line(&mut line)
            .await
            .map_err(|_| Parse::Closed)?;
        if n == 0 {
            return Err(Parse::Closed);
        }
        total += n;
        if !line.trim().is_empty() {
            break line.trim_end().to_string();
        }
        if total > MAX_HEAD {
            return Err(Parse::TooLarge);
        }
    };
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(target), Some(version)) = (parts.next(), parts.next(), parts.next())
    else {
        return Err(Parse::Bad("malformed request line"));
    };
    if !version.starts_with("HTTP/1.") {
        return Err(Parse::Bad("unsupported HTTP version"));
    }
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        let n = reader
            .take((MAX_HEAD - total.min(MAX_HEAD) + 1) as u64)
            .read_line(&mut line)
            .await
            .map_err(|_| Parse::Closed)?;
        if n == 0 {
            return Err(Parse::Closed);
        }
        total += n;
        if total > MAX_HEAD || headers.len() > MAX_HEADERS {
            return Err(Parse::TooLarge);
        }
        let text = line.trim_end();
        if text.is_empty() {
            break;
        }
        let Some((name, value)) = text.split_once(':') else {
            return Err(Parse::Bad("malformed header"));
        };
        headers
            .entry(name.trim().to_ascii_lowercase())
            .and_modify(|existing: &mut String| {
                existing.push_str(", ");
                existing.push_str(value.trim());
            })
            .or_insert_with(|| value.trim().to_string());
    }
    // Origin-form, or absolute-form from a proxy-minded client.
    let target = match target.split_once("://") {
        Some((_, rest)) => rest.find('/').map_or("/", |at| &rest[at..]),
        None => target,
    };
    let path = target.split(['?', '#']).next().unwrap_or("/").to_string();
    Ok(Request {
        method: method.to_ascii_uppercase(),
        path,
        headers,
        http10: version == "HTTP/1.0",
    })
}

async fn connection(
    stream: TcpStream,
    library: Arc<dyn Library>,
    config: Arc<HttpConfig>,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    loop {
        let request =
            match tokio::time::timeout(config.idle_timeout, read_request(&mut reader)).await {
                Ok(Ok(request)) => request,
                Ok(Err(Parse::Closed)) | Err(_) => return Ok(()),
                Ok(Err(Parse::Bad(why))) => {
                    return simple(&mut write, 400, &[], why.as_bytes(), false, false).await;
                }
                Ok(Err(Parse::TooLarge)) => {
                    return simple(
                        &mut write,
                        431,
                        &[],
                        b"request head too large",
                        false,
                        false,
                    )
                    .await;
                }
            };
        if request.header("transfer-encoding").is_some() {
            return simple(
                &mut write,
                501,
                &[],
                b"chunked requests are not supported",
                false,
                false,
            )
            .await;
        }
        let body_len = request
            .header("content-length")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        if body_len > MAX_BODY {
            return simple(
                &mut write,
                413,
                &[],
                b"request body too large",
                false,
                false,
            )
            .await;
        }
        if body_len > 0 {
            // Read and drop it so the next request on this connection parses.
            let mut sink = vec![0u8; body_len];
            reader.read_exact(&mut sink).await?;
        }
        let keep_alive = !request.http10
            && !request
                .header("connection")
                .is_some_and(|value| value.eq_ignore_ascii_case("close"));
        if !respond(&mut write, &request, &*library, &config, keep_alive).await? {
            return Ok(());
        }
        if !keep_alive {
            return Ok(());
        }
    }
}

/// Answer one request. `Ok(false)` closes the connection (a body stream that
/// failed part-way cannot be told apart from a short body otherwise).
async fn respond<W: AsyncWrite + Unpin>(
    w: &mut W,
    request: &Request,
    library: &dyn Library,
    config: &HttpConfig,
    keep_alive: bool,
) -> io::Result<bool> {
    let head_only = request.method == "HEAD";
    match authorize(config, request) {
        Auth::Ok => {}
        Auth::Unauthorized => {
            let challenge = [(
                "WWW-Authenticate",
                "Basic realm=\"nzbvfs\", charset=\"UTF-8\"".to_string(),
            )];
            simple(
                w,
                401,
                &challenge,
                b"authentication required",
                head_only,
                keep_alive,
            )
            .await?;
            return Ok(keep_alive);
        }
    }
    if request.method == "OPTIONS" {
        let headers = [
            ("Allow", ALLOW.to_string()),
            ("DAV", "1".to_string()),
            ("MS-Author-Via", "DAV".to_string()),
        ];
        simple(w, 200, &headers, b"", false, keep_alive).await?;
        return Ok(keep_alive);
    }
    if !matches!(request.method.as_str(), "GET" | "HEAD" | "PROPFIND") {
        let headers = [("Allow", ALLOW.to_string())];
        simple(w, 405, &headers, b"read-only", head_only, keep_alive).await?;
        return Ok(keep_alive);
    }
    let Some(path) = canonical_path(&request.path) else {
        simple(w, 400, &[], b"bad path", head_only, keep_alive).await?;
        return Ok(keep_alive);
    };
    let outcome = if request.method == "PROPFIND" {
        propfind(w, request, library, &path, keep_alive).await
    } else {
        get(w, request, library, &path, config, head_only, keep_alive).await
    };
    match outcome {
        Ok(keep) => Ok(keep),
        Err(Failure::Library(error)) => {
            let status = if error.retryable { 503 } else { 502 };
            log::debug!("nzbvfs-http: {} {path}: {error}", request.method);
            let mut headers = Vec::new();
            if error.retryable {
                headers.push(("Retry-After", "1".to_string()));
            }
            simple(
                w,
                status,
                &headers,
                error.message.as_bytes(),
                head_only,
                keep_alive,
            )
            .await?;
            Ok(keep_alive)
        }
        Err(Failure::Io(error)) => Err(error),
    }
}

enum Failure {
    Library(LibraryError),
    Io(io::Error),
}

impl From<LibraryError> for Failure {
    fn from(error: LibraryError) -> Self {
        Failure::Library(error)
    }
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Failure::Io(error)
    }
}

enum Auth {
    Ok,
    Unauthorized,
}

/// With a token every request must present it; there is no trust in the peer
/// address. Without one the request is served (the caller of `serve` decided
/// that is acceptable, see `start_from_env`).
fn authorize(config: &HttpConfig, request: &Request) -> Auth {
    let Some(token) = config.token.as_deref() else {
        return Auth::Ok;
    };
    let presented = request.header("authorization").and_then(|value| {
        let (scheme, rest) = value.split_once(' ')?;
        let rest = rest.trim();
        if scheme.eq_ignore_ascii_case("bearer") {
            Some(rest.as_bytes().to_vec())
        } else if scheme.eq_ignore_ascii_case("basic") {
            let decoded = base64_decode(rest)?;
            let at = decoded.iter().position(|&b| b == b':')?;
            Some(decoded[at + 1..].to_vec())
        } else {
            None
        }
    });
    match presented {
        Some(secret) if constant_time_eq(&secret, token.as_bytes()) => Auth::Ok,
        _ => Auth::Unauthorized,
    }
}

/// Percent-decode and normalise a request path to a catalogue path.
fn canonical_path(raw: &str) -> Option<String> {
    let decoded = decode_path(raw)?;
    if decoded.contains('\0') || !decoded.starts_with('/') {
        return None;
    }
    let mut parts = Vec::new();
    for part in decoded.split('/') {
        match part {
            "" | "." => {}
            ".." => return None,
            name => parts.push(name),
        }
    }
    Some(if parts.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", parts.join("/"))
    })
}

pub(crate) fn etag_of(entry: &Entry) -> String {
    format!("\"{:x}-{:x}\"", entry.size, entry.mtime)
}

// ---------------------------------------------------------------- PROPFIND

async fn propfind<W: AsyncWrite + Unpin>(
    w: &mut W,
    request: &Request,
    library: &dyn Library,
    path: &str,
    keep_alive: bool,
) -> Result<bool, Failure> {
    let depth = request.header("depth").map(str::trim);
    if !matches!(depth, Some("0" | "1")) {
        // An absent Depth means infinity. Walking the whole catalogue for one
        // request is exactly what the finite-depth precondition exists to refuse.
        let body = b"<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<D:error xmlns:D=\"DAV:\"><D:propfind-finite-depth/></D:error>";
        let headers = [("Content-Type", "application/xml; charset=utf-8".to_string())];
        simple(w, 403, &headers, body, false, keep_alive).await?;
        return Ok(keep_alive);
    }
    let Some(entry) = library.stat(path).await? else {
        simple(w, 404, &[], b"not found", false, keep_alive).await?;
        return Ok(keep_alive);
    };
    let mut entries = vec![entry.clone()];
    if depth == Some("1")
        && entry.kind == Kind::Dir
        && let Some(children) = library.list(path).await?
    {
        entries.extend(children);
    }
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<D:multistatus xmlns:D=\"DAV:\">\n",
    );
    for entry in &entries {
        write_response(&mut xml, entry);
    }
    xml.push_str("</D:multistatus>\n");
    let headers = [("Content-Type", "application/xml; charset=utf-8".to_string())];
    simple(w, 207, &headers, xml.as_bytes(), false, keep_alive).await?;
    Ok(keep_alive)
}

fn write_response(xml: &mut String, entry: &Entry) {
    let mut href = encode_path(&entry.path);
    if entry.kind == Kind::Dir && !href.ends_with('/') {
        href.push('/');
    }
    let name = if entry.path == "/" {
        ""
    } else {
        entry.name.as_str()
    };
    xml.push_str("<D:response><D:href>");
    xml.push_str(&href);
    xml.push_str("</D:href><D:propstat><D:prop>");
    xml.push_str("<D:displayname>");
    xml.push_str(&xml_escape(name));
    xml.push_str("</D:displayname>");
    xml.push_str("<D:getlastmodified>");
    xml.push_str(&http_date(entry.mtime));
    xml.push_str("</D:getlastmodified>");
    match entry.kind {
        Kind::Dir => xml.push_str("<D:resourcetype><D:collection/></D:resourcetype>"),
        Kind::File => {
            xml.push_str("<D:resourcetype/>");
            xml.push_str(&format!(
                "<D:getcontentlength>{}</D:getcontentlength>",
                entry.size
            ));
            xml.push_str(&format!(
                "<D:getcontenttype>{}</D:getcontenttype>",
                content_type(&entry.name)
            ));
            xml.push_str(&format!(
                "<D:getetag>{}</D:getetag>",
                xml_escape(&etag_of(entry))
            ));
        }
    }
    xml.push_str("</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>\n");
}

// --------------------------------------------------------------- GET / HEAD

/// What a `Range` header asks of a file of `size` bytes.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RangeSpec {
    /// No usable range: send the whole file with `200`.
    Full,
    /// Inclusive byte positions.
    Partial {
        start: u64,
        end: u64,
    },
    Unsatisfiable,
}

/// Parse one `bytes=` range. A syntactically invalid header, a unit other than
/// bytes, or several ranges are ignored (the whole file is sent), which RFC
/// 9110 14.2 allows; a range that starts past the end is unsatisfiable.
pub(crate) fn parse_range(header: Option<&str>, size: u64) -> RangeSpec {
    let Some(spec) = header.and_then(|value| value.trim().strip_prefix("bytes=")) else {
        return RangeSpec::Full;
    };
    if spec.contains(',') {
        return RangeSpec::Full;
    }
    let Some((first, last)) = spec.trim().split_once('-') else {
        return RangeSpec::Full;
    };
    let (first, last) = (first.trim(), last.trim());
    if first.is_empty() {
        // Suffix: the last N bytes.
        let Ok(n) = last.parse::<u64>() else {
            return RangeSpec::Full;
        };
        if n == 0 || size == 0 {
            return RangeSpec::Unsatisfiable;
        }
        return RangeSpec::Partial {
            start: size.saturating_sub(n),
            end: size - 1,
        };
    }
    let Ok(start) = first.parse::<u64>() else {
        return RangeSpec::Full;
    };
    let end = if last.is_empty() {
        u64::MAX
    } else {
        match last.parse::<u64>() {
            Ok(end) if end >= start => end,
            _ => return RangeSpec::Full,
        }
    };
    if start >= size {
        return RangeSpec::Unsatisfiable;
    }
    RangeSpec::Partial {
        start,
        end: end.min(size - 1),
    }
}

fn etag_matches(list: &str, etag: &str) -> bool {
    list.split(',').map(str::trim).any(|candidate| {
        candidate == "*" || candidate.strip_prefix("W/").unwrap_or(candidate) == etag
    })
}

async fn get<W: AsyncWrite + Unpin>(
    w: &mut W,
    request: &Request,
    library: &dyn Library,
    path: &str,
    config: &HttpConfig,
    head_only: bool,
    keep_alive: bool,
) -> Result<bool, Failure> {
    let Some(entry) = library.stat(path).await? else {
        simple(w, 404, &[], b"not found", head_only, keep_alive).await?;
        return Ok(keep_alive);
    };
    if entry.kind == Kind::Dir {
        let headers = [("Allow", ALLOW.to_string())];
        simple(
            w,
            405,
            &headers,
            b"a collection: use PROPFIND",
            head_only,
            keep_alive,
        )
        .await?;
        return Ok(keep_alive);
    }
    let etag = etag_of(&entry);
    let modified = http_date(entry.mtime);
    let validators = |extra: &mut Vec<(&'static str, String)>| {
        extra.push(("ETag", etag.clone()));
        extra.push(("Last-Modified", modified.clone()));
        extra.push(("Accept-Ranges", "bytes".to_string()));
    };
    if request
        .header("if-none-match")
        .is_some_and(|list| etag_matches(list, &etag))
    {
        let mut headers = Vec::new();
        validators(&mut headers);
        write_head(w, 304, &headers, None, keep_alive).await?;
        return Ok(keep_alive);
    }
    let size = entry.size;
    let mut range = parse_range(request.header("range"), size);
    if matches!(range, RangeSpec::Partial { .. })
        && let Some(condition) = request.header("if-range")
    {
        let current = if condition.starts_with('"') || condition.starts_with("W/") {
            !condition.starts_with("W/") && condition == etag
        } else {
            condition == modified
        };
        if !current {
            range = RangeSpec::Full;
        }
    }
    let (status, start, len) = match range {
        RangeSpec::Unsatisfiable => {
            let mut headers = vec![("Content-Range", format!("bytes */{size}"))];
            validators(&mut headers);
            simple(
                w,
                416,
                &headers,
                b"range not satisfiable",
                head_only,
                keep_alive,
            )
            .await?;
            return Ok(keep_alive);
        }
        RangeSpec::Partial { start, end } => (206, start, end - start + 1),
        RangeSpec::Full => (200, 0, size),
    };
    let mut headers = Vec::new();
    validators(&mut headers);
    headers.push(("Content-Type", content_type(&entry.name).to_string()));
    if status == 206 {
        headers.push((
            "Content-Range",
            format!("bytes {start}-{}/{size}", start + len - 1),
        ));
    }
    if head_only || len == 0 {
        write_head(w, status, &headers, Some(len), keep_alive).await?;
        return Ok(keep_alive);
    }
    let Some(reader) = library.open(path).await? else {
        simple(w, 404, &[], b"not found", head_only, keep_alive).await?;
        return Ok(keep_alive);
    };
    let chunk = config.chunk_bytes.max(4096);
    // Give the first chunk a short grace: a read that fails fast can still be
    // a clean 502/503. A cold first segment can take far longer than a client
    // waits for headers, so once the grace passes the head goes out anyway and
    // the body follows as segments arrive; a later failure aborts the
    // connection (the status can no longer change).
    let mut first_read = Box::pin(read_chunk(
        &*reader,
        start,
        len.min(chunk as u64),
        config.read_timeout,
        false,
    ));
    let first = match tokio::time::timeout(config.head_grace, &mut first_read).await {
        Ok(result) => {
            let first = result?;
            with_write_timeout(
                config,
                write_head(w, status, &headers, Some(len), keep_alive),
            )
            .await?;
            Ok(first)
        }
        Err(_) => {
            with_write_timeout(
                config,
                write_head(w, status, &headers, Some(len), keep_alive),
            )
            .await?;
            // Flush so the client sees the head before any body byte exists.
            with_write_timeout(config, w.flush()).await?;
            first_read.await
        }
    };
    let outcome = match first {
        Ok(first) => stream_body(w, &*reader, first, start, len, chunk, config).await,
        Err(error) => Err(Abort {
            class: if error.retryable {
                "retryable"
            } else {
                "unrecoverable"
            },
            reason: error.message,
        }),
    };
    match outcome {
        Ok(()) => Ok(keep_alive),
        Err(abort) => {
            // Once the head is out the status cannot change. Closing the
            // socket leaves the client a short body to retry; leaving it open
            // would stall it forever.
            log::warn!(
                "nzbvfs-http: aborted {path} range {start}+{len}: class={} reason={}",
                abort.class,
                abort.reason
            );
            Ok(false)
        }
    }
}

/// Why a response was abandoned after its head went out.
struct Abort {
    class: &'static str,
    reason: String,
}

async fn with_write_timeout<T>(
    config: &HttpConfig,
    write: impl std::future::Future<Output = io::Result<T>>,
) -> io::Result<T> {
    match tokio::time::timeout(config.write_timeout, write).await {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "write timed out: the client stopped reading",
        )),
    }
}

/// How long to wait before asking the engine again after a retryable error.
const RETRY_PAUSE: Duration = Duration::from_millis(100);

/// Read exactly `len` bytes at `offset`. No single `read_at` may outlast
/// `timeout`, and with `wait_for_repair` the whole read keeps retrying a
/// retryable error (a repair in progress) until `timeout` has passed in all,
/// as the FUSE path waits for one repair within one deadline.
async fn read_chunk(
    reader: &dyn FileReader,
    offset: u64,
    len: u64,
    timeout: Duration,
    wait_for_repair: bool,
) -> Result<Vec<u8>, LibraryError> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut buf = vec![0u8; len as usize];
    let mut filled = 0usize;
    while filled < buf.len() {
        let attempt = tokio::time::timeout_at(
            deadline,
            reader.read_at(offset + filled as u64, &mut buf[filled..]),
        )
        .await;
        let read = match attempt {
            Err(_) => {
                return Err(LibraryError::new(
                    true,
                    format!(
                        "read of {len} bytes at {offset} timed out after {}s",
                        timeout.as_secs_f32()
                    ),
                ));
            }
            Ok(Ok(read)) => read,
            Ok(Err(error))
                if wait_for_repair
                    && error.retryable
                    && tokio::time::Instant::now() + RETRY_PAUSE < deadline =>
            {
                tokio::time::sleep(RETRY_PAUSE).await;
                continue;
            }
            Ok(Err(error)) => return Err(error),
        };
        if read == 0 {
            return Err(LibraryError::new(
                false,
                format!("short read: wanted {len} bytes at {offset}, got {filled}"),
            ));
        }
        filled += read;
    }
    Ok(buf)
}

/// Write `len` bytes starting at `start`, already holding the first chunk. The
/// next chunk is read while the current one is written, so the socket and the
/// engine overlap instead of taking turns. Every read and write is bounded.
async fn stream_body<W: AsyncWrite + Unpin>(
    w: &mut W,
    reader: &dyn FileReader,
    first: Vec<u8>,
    start: u64,
    len: u64,
    chunk: usize,
    config: &HttpConfig,
) -> Result<(), Abort> {
    let end = start + len;
    let mut current = first;
    let mut next_at = start + current.len() as u64;
    loop {
        let want = (end - next_at).min(chunk as u64);
        let (written, next) =
            tokio::join!(with_write_timeout(config, w.write_all(&current)), async {
                if want == 0 {
                    None
                } else {
                    Some(read_chunk(reader, next_at, want, config.read_timeout, true).await)
                }
            });
        written.map_err(|error| Abort {
            class: "write",
            reason: error.to_string(),
        })?;
        match next {
            None => break,
            Some(Ok(buf)) => {
                next_at += buf.len() as u64;
                current = buf;
            }
            Some(Err(error)) => {
                return Err(Abort {
                    class: if error.retryable {
                        "retryable"
                    } else {
                        "unrecoverable"
                    },
                    reason: error.message,
                });
            }
        }
    }
    with_write_timeout(config, w.flush())
        .await
        .map_err(|error| Abort {
            class: "write",
            reason: error.to_string(),
        })
}

// ------------------------------------------------------------------ writing

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        206 => "Partial Content",
        207 => "Multi-Status",
        304 => "Not Modified",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Content Too Large",
        416 => "Range Not Satisfiable",
        431 => "Request Header Fields Too Large",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

async fn write_head<W: AsyncWrite + Unpin>(
    w: &mut W,
    status: u16,
    headers: &[(&str, String)],
    content_length: Option<u64>,
    keep_alive: bool,
) -> io::Result<()> {
    let mut head = format!("HTTP/1.1 {status} {}\r\nServer: nzbvfs\r\n", reason(status));
    for (name, value) in headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    if let Some(len) = content_length {
        head.push_str(&format!("Content-Length: {len}\r\n"));
    }
    head.push_str(if keep_alive {
        "Connection: keep-alive\r\n\r\n"
    } else {
        "Connection: close\r\n\r\n"
    });
    w.write_all(head.as_bytes()).await
}

/// A response with a small in-memory body. For `HEAD` the length is sent and
/// the body is not.
async fn simple<W: AsyncWrite + Unpin>(
    w: &mut W,
    status: u16,
    headers: &[(&str, String)],
    body: &[u8],
    head_only: bool,
    keep_alive: bool,
) -> io::Result<()> {
    let mut all: Vec<(&str, String)> = headers.to_vec();
    if !body.is_empty()
        && !all
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("content-type"))
    {
        all.push(("Content-Type", "text/plain; charset=utf-8".to_string()));
    }
    write_head(w, status, &all, Some(body.len() as u64), keep_alive).await?;
    if !head_only {
        w.write_all(body).await?;
    }
    w.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_forms() {
        let r = |h: &str| parse_range(Some(h), 1000);
        assert_eq!(r("bytes=0-99"), RangeSpec::Partial { start: 0, end: 99 });
        assert_eq!(
            r("bytes=900-"),
            RangeSpec::Partial {
                start: 900,
                end: 999
            }
        );
        assert_eq!(
            r("bytes=900-5000"),
            RangeSpec::Partial {
                start: 900,
                end: 999
            }
        );
        assert_eq!(
            r("bytes=-100"),
            RangeSpec::Partial {
                start: 900,
                end: 999
            }
        );
        assert_eq!(r("bytes=-5000"), RangeSpec::Partial { start: 0, end: 999 });
        assert_eq!(r("bytes=1000-"), RangeSpec::Unsatisfiable);
        assert_eq!(r("bytes=-0"), RangeSpec::Unsatisfiable);
        assert_eq!(r("bytes=5-2"), RangeSpec::Full, "inverted range is invalid");
        assert_eq!(
            r("bytes=0-1,5-6"),
            RangeSpec::Full,
            "multi-range is ignored"
        );
        assert_eq!(r("items=0-1"), RangeSpec::Full);
        assert_eq!(r("bytes=abc"), RangeSpec::Full);
        assert_eq!(parse_range(None, 10), RangeSpec::Full);
        assert_eq!(parse_range(Some("bytes=0-0"), 0), RangeSpec::Unsatisfiable);
    }

    #[test]
    fn paths_are_confined() {
        assert_eq!(canonical_path("/a//b/./c").as_deref(), Some("/a/b/c"));
        assert_eq!(canonical_path("/").as_deref(), Some("/"));
        assert_eq!(canonical_path("/a%20b/").as_deref(), Some("/a b"));
        assert_eq!(canonical_path("/a/../b"), None);
        assert_eq!(canonical_path("/a/%2e%2e/b"), None);
        assert_eq!(canonical_path("/a%00b"), None);
        assert_eq!(canonical_path("a/b"), None);
    }
}
