//! The embedded web UI (WI-4546, design `docs/design/gui-2026-11-24.md` §3).
//!
//! Pages are a static shell; each panel is an htmx fragment polled from
//! `/ui/p/<name>` and rendered here from the same data as the `/api/ui/` GET
//! endpoints. Every dynamic value (file names above all are untrusted) goes
//! through [`esc`]. Assets are compiled in; the page loads nothing from
//! another origin, and the CSP says so.

use super::ui::limit_of;
use super::*;

const HTMX: &[u8] = include_bytes!("../ui/htmx.min.js");
const APP_JS: &[u8] = include_bytes!("../ui/app.js");
const STYLE: &[u8] = include_bytes!("../ui/style.css");

const CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

const PAGES: [(&str, &str); 8] = [
    ("setup", "Setup"),
    ("queue", "Queue and history"),
    ("attention", "Attention"),
    ("streams", "Streams"),
    ("library", "Library"),
    ("sync", "Sync"),
    ("providers", "Providers"),
    ("settings", "Settings"),
];

/// HTML-escape untrusted text for element content and quoted attributes.
pub fn esc(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            '`' => out.push_str("&#96;"),
            _ => out.push(c),
        }
    }
    out
}

fn html(status: u16, body: String) -> Response {
    let mut response = Response::new(status, "text/html; charset=utf-8", body);
    response
        .headers
        .push(("Content-Security-Policy".into(), CSP.into()));
    response
        .headers
        .push(("X-Content-Type-Options".into(), "nosniff".into()));
    response
        .headers
        .push(("Referrer-Policy".into(), "no-referrer".into()));
    response
}

fn asset(content_type: &str, body: &'static [u8]) -> Response {
    let mut response = Response::new(200, content_type, body.to_vec());
    response
        .headers
        .push(("X-Content-Type-Options".into(), "nosniff".into()));
    response
}

fn human_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// `YYYY-MM-DD HH:MM` UTC from epoch seconds.
fn when(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}",
        rem / 3600,
        rem % 3600 / 60
    )
}

fn text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn tag(class: &str, label: &str) -> String {
    format!("<span class=\"tag {}\">{}</span>", esc(class), esc(label))
}

/// What each status badge means; shown as a legend and as badge tooltips.
const HEALTH_LEGEND: [(&str, &str); 6] = [
    ("healthy", "Last audit found every article readable."),
    ("unchecked", "Not audited yet."),
    (
        "degraded",
        "Some articles are missing but PAR2 can still repair the title.",
    ),
    (
        "suspect",
        "Marked suspect because a read suggests damage: either PAR2 does not cover a missing article, or a read found an article missing on every server. A full re-check is queued or has run.",
    ),
    (
        "unplayable",
        "Failed: articles are missing and the title cannot be played right now.",
    ),
    (
        "unrecoverable",
        "Failed: missing articles exceed what PAR2 can repair.",
    ),
];
const JOB_LEGEND: [(&str, &str); 4] = [
    ("queued", "Waiting for the intake lane."),
    ("active", "Being checked now."),
    (
        "completed",
        "Intake finished and the title is in the library.",
    ),
    (
        "failed",
        "Intake gave up; the reason is shown under the name.",
    ),
];

fn legend(entries: &[(&str, &str)]) -> String {
    let items: String = entries
        .iter()
        .map(|(k, v)| format!("<dt>{}</dt><dd>{}</dd>", esc(k), esc(v)))
        .collect();
    format!("<details class=\"legend\"><summary>Legend</summary><dl>{items}</dl></details>")
}

fn health_tag(class: &str, health: &str, audited: Option<i64>) -> String {
    let base = HEALTH_LEGEND
        .iter()
        .find(|(k, _)| *k == health)
        .map_or("", |(_, v)| *v);
    let title = if health == "suspect" {
        match audited {
            Some(at) => format!("{base} Last audit: {} UTC.", when(at)),
            None => format!("{base} Not audited yet."),
        }
    } else {
        base.to_string()
    };
    format!(
        "<span class=\"tag {}\" title=\"{}\">{}</span>",
        esc(class),
        esc(&title),
        esc(health)
    )
}

fn table(headers: &[&str], rows: Vec<String>, empty: &str) -> String {
    if rows.is_empty() {
        return format!("<div class=\"empty\">{}</div>", esc(empty));
    }
    let head: String = headers
        .iter()
        .map(|h| format!("<th>{}</th>", esc(h)))
        .collect();
    format!(
        "<div class=\"tablewrap\"><table><thead><tr>{head}</tr></thead><tbody>{}</tbody></table></div>",
        rows.concat()
    )
}

/// A "newer / older" pager over `{items,total}` lists.
fn pager(page: &str, request: &Request, total: u64, shown: usize, extra: &str) -> String {
    let limit = limit_of(request);
    let offset = unsigned_param(request, "offset");
    let mut out = String::from("<div class=\"pager\">");
    out.push_str(&format!("<span>{total} total</span>"));
    // Pager links reload the whole page, not the fragment.
    if offset > 0 {
        let prev = offset.saturating_sub(limit);
        out.push_str(&format!(
            "<a href=\"/ui/{page}?offset={prev}{extra}\">&larr; newer</a>"
        ));
    }
    if (offset + shown) as u64 > 0 && ((offset + shown) as u64) < total {
        out.push_str(&format!(
            "<a href=\"/ui/{page}?offset={}{extra}\">older &rarr;</a>",
            offset + limit
        ));
    }
    out.push_str("</div>");
    out
}

fn filters(page: &str, param: &str, options: &[&str], current: &str) -> String {
    let mut out = String::from("<div class=\"filters\">");
    let mut push = |value: &str, label: &str| {
        let on = if value == current { " on" } else { "" };
        let href = if value.is_empty() {
            format!("/ui/{page}")
        } else {
            format!("/ui/{page}?{param}={}", esc(value))
        };
        out.push_str(&format!(
            "<a class=\"{}\" href=\"{href}\">{}</a>",
            on.trim(),
            esc(label)
        ));
    };
    push("", "all");
    for option in options {
        push(option, option);
    }
    out.push_str("</div>");
    out
}

fn body_json(response: &Response) -> Value {
    serde_json::from_slice(&response.body).unwrap_or(Value::Null)
}

/// Whitelist for values that are echoed into a link.
fn clean_param(value: &str, allowed: &[&str]) -> String {
    allowed
        .iter()
        .find(|a| **a == value)
        .map_or_else(String::new, |a| (*a).to_string())
}

impl<S: ByteSource + 'static> SabService<S> {
    /// Route `/`, `/ui/...`. `None` means the request is not a UI page.
    pub(super) async fn web(&self, request: &Request) -> Option<Response> {
        let method = request.method.to_ascii_uppercase();
        let path = request.path.trim_end_matches('/');
        let page = match path {
            "" if request.path == "/" && !request.has("mode") && !request.has("apikey") => "queue",
            "/ui" => "queue",
            _ => path.strip_prefix("/ui/")?,
        };
        if method != "GET" && method != "HEAD" {
            return Some(Response::json(405, &json!({"error": "use GET"})));
        }
        if let Some(name) = page.strip_prefix("assets/") {
            return Some(match name {
                "htmx.min.js" => asset("application/javascript; charset=utf-8", HTMX),
                "app.js" => asset("application/javascript; charset=utf-8", APP_JS),
                "style.css" => asset("text/css; charset=utf-8", STYLE),
                _ => Response::json(404, &json!({"error": "not found"})),
            });
        }
        if let Some(name) = page.strip_prefix("p/") {
            return Some(self.panel(name, request).await);
        }
        if page == "sync" && !self.sync_enabled_pub() {
            return Some(Response::json(404, &json!({"error": "not found"})));
        }
        if PAGES.iter().any(|(slug, _)| *slug == page) {
            return Some(self.shell(page, request));
        }
        Some(Response::json(404, &json!({"error": "not found"})))
    }

    fn shell(&self, page: &str, request: &Request) -> Response {
        let title = PAGES
            .iter()
            .find(|(s, _)| *s == page)
            .map_or("", |(_, t)| *t);
        let sync_on = self.sync_enabled_pub();
        let nav: String = PAGES
            .iter()
            .filter(|(slug, _)| *slug != "sync" || sync_on)
            .map(|(slug, label)| {
                let class = if *slug == page {
                    " class=\"active\""
                } else {
                    ""
                };
                format!("<a{class} href=\"/ui/{slug}\">{}</a>", esc(label))
            })
            .collect();
        // Panel query: only whitelisted values are carried into the URL.
        let mut query = String::new();
        let state = clean_param(
            request.param("state").unwrap_or(""),
            &["queued", "active", "completed", "failed"],
        );
        let health = clean_param(
            request.param("health").unwrap_or(""),
            &[
                "healthy",
                "degraded",
                "unplayable",
                "unrecoverable",
                "suspect",
                "unchecked",
            ],
        );
        let offset = unsigned_param(request, "offset");
        let mut add = |k: &str, v: String| {
            if !v.is_empty() && v != "0" {
                query.push(if query.is_empty() { '?' } else { '&' });
                query.push_str(&format!("{k}={v}"));
            }
        };
        match page {
            "queue" => add("state", state),
            "library" => add("health", health),
            _ => {}
        }
        if matches!(page, "queue" | "library") {
            add("offset", offset.to_string());
        }
        // The settings form is not polled: a refresh would drop what is being typed.
        let trigger = if matches!(page, "settings" | "setup") {
            "load, refresh from:body".to_string()
        } else {
            format!(
                "load, every {}s, refresh from:body",
                if page == "providers" { 5 } else { 3 }
            )
        };
        let body = format!(
            "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
<meta name=\"htmx-config\" content='{{\"allowEval\":false,\"includeIndicatorStyles\":false,\"allowScriptTags\":false}}'>\
<title>{title} - nzbvfs</title><link rel=\"stylesheet\" href=\"/ui/assets/style.css\">\
<script src=\"/ui/assets/htmx.min.js\" defer></script></head><body>\
<div class=\"layout\"><nav class=\"side\"><div class=\"brand\">nzbvfs</div>{nav}</nav>\
<main><h1>{title}</h1>\
<div id=\"strip\" hx-get=\"/ui/p/strip\" hx-trigger=\"load, every 3s, refresh from:body\" hx-swap=\"innerHTML\"></div>\
<div id=\"panel\" hx-get=\"/ui/p/{page}{query}\" hx-trigger=\"{trigger}\" hx-swap=\"innerHTML\"></div>\
<div id=\"flash\"></div></main></div>\
<div id=\"keybox\"><form id=\"keyform\"><label for=\"keyinput\">API key</label>\
<input id=\"keyinput\" type=\"password\" autocomplete=\"off\" required>\
<div id=\"keymsg\"></div><button type=\"submit\">Unlock actions</button> \
<button type=\"button\" id=\"keycancel\">Cancel</button></form></div>\
<script src=\"/ui/assets/app.js\" defer></script></body></html>",
            title = esc(title),
        );
        html(200, body)
    }

    async fn panel(&self, name: &str, request: &Request) -> Response {
        if name == "sync" && !self.sync_enabled_pub() {
            return Response::json(404, &json!({"error": "not found"}));
        }
        let fragment = match name {
            "sync" => self.sync_panel(),
            "strip" => self.strip().await,
            "queue" => self.queue_panel(request),
            "attention" => self.attention_panel(),
            "streams" => self.streams_panel(),
            "library" => self.library_panel(request),
            "providers" => self.providers_panel().await,
            "settings" => self.settings_panel(),
            "setup" => self.setup_panel(),
            "setupcheck" => self.setup_check_panel().await,
            _ => return Response::json(404, &json!({"error": "not found"})),
        };
        html(200, fragment)
    }

    /// The Settings form: grouped, one row per key with its source. Locked
    /// keys are read-only; secrets show only "set" or "not set".
    fn settings_panel(&self) -> String {
        let list = self.settings_list();
        // The library import settings (caps, follow-new) show only with sync on.
        let sync_on = self.sync_enabled_pub();
        let mut out = String::from(
            "<form hx-post=\"/api/ui/settings\" hx-swap=\"none\" hx-disabled-elt=\"find button\">\
<p class=\"dim\">Changes are stored in the database and take effect on restart. \
A value set by environment variable or config file wins and is locked.</p>",
        );
        for group in crate::settings::GROUPS {
            let mut rows = String::new();
            for item in list.iter().filter(|i| i["group"] == group) {
                let key = text(&item["key"]);
                if !sync_on && key.starts_with("sync.import_") {
                    continue;
                }
                let locked = item["locked"] == true;
                let secret = item["secret"] == true;
                let source = text(&item["source"]);
                let value = if secret {
                    String::new()
                } else {
                    text(&item["value"])
                };
                let shown = if secret {
                    if item["set"] == true {
                        "set".to_string()
                    } else {
                        "not set".to_string()
                    }
                } else {
                    value.clone()
                };
                let input = if locked {
                    format!("<span class=\"locked\">{}</span>", esc(&shown))
                } else {
                    format!(
                        "<input name=\"{k}\" type=\"{t}\" value=\"{v}\" placeholder=\"{p}\" autocomplete=\"off\">",
                        k = esc(&key),
                        t = if secret { "password" } else { "text" },
                        v = esc(&value),
                        p = if secret {
                            esc(&format!("{shown} (leave blank to keep)"))
                        } else {
                            String::new()
                        },
                    )
                };
                let state = if locked {
                    tag("warn", &format!("locked: {source}"))
                } else {
                    tag("info", &source)
                };
                rows.push_str(&format!(
                    "<tr><td>{}</td><td>{input}</td><td>{state}</td></tr>",
                    esc(&text(&item["label"]))
                ));
            }
            out.push_str(&format!(
                "<h2>{}</h2><table><thead><tr><th>Setting</th><th>Value</th><th>Source</th></tr></thead><tbody>{rows}</tbody></table>",
                esc(group)
            ));
        }
        out.push_str("<p><button type=\"submit\">Save</button></p></form>");
        out
    }

    async fn strip(&self) -> String {
        let status = body_json(&self.ui_status().await);
        let mount = text(&status["mount"]["state"]);
        let provider = text(&status["provider"]["state"]);
        let intake = &status["intake"];
        let paused = intake["state"] == "paused";
        let attention = status["attention_count"].as_u64().unwrap_or(0);
        let (action, label) = if paused {
            ("resume", "Resume intake")
        } else {
            ("pause", "Pause intake")
        };
        let mut out = String::new();
        out.push_str(&format!(
            "<div class=\"strip\"><a class=\"chip\" href=\"/ui/providers\"><b>Mount</b>{}</a>\
<a class=\"chip\" href=\"/ui/providers\"><b>Provider</b>{} ({}/{} conn)</a>\
<a class=\"chip\" href=\"/ui/queue\"><b>Intake</b>{} &middot; {} active, {} pending</a>\
<a class=\"chip\" href=\"/ui/attention\"><b>Attention</b>{}</a>\
<button hx-post=\"/api/ui/intake/{action}\" hx-swap=\"none\">{}</button></div>",
            tag(if mount == "mounted" { "good" } else { "bad" }, &mount),
            esc(&provider),
            status["provider"]["connections_in_use"]
                .as_u64()
                .unwrap_or(0),
            status["provider"]["connections_max"].as_u64().unwrap_or(0),
            tag(
                if paused { "warn" } else { "good" },
                &text(&intake["state"])
            ),
            intake["active"].as_u64().unwrap_or(0),
            intake["pending"].as_u64().unwrap_or(0),
            tag(
                if attention > 0 { "warn" } else { "good" },
                &attention.to_string()
            ),
            esc(label),
        ));
        out
    }

    fn queue_panel(&self, request: &Request) -> String {
        let response = self.ui_queue(request);
        if response.status != 200 {
            return format!("<div class=\"empty\">{}</div>", esc("Invalid filter."));
        }
        let data = body_json(&response);
        let items = data["items"].as_array().cloned().unwrap_or_default();
        let current = request.param("state").unwrap_or("");
        let rows: Vec<String> = items
            .iter()
            .map(|job| {
                let state = text(&job["state"]);
                let class = match state.as_str() {
                    "failed" => "bad",
                    "active" => "info",
                    "completed" => "good",
                    _ => "warn",
                };
                let reason = if state == "failed" {
                    let why = text(&job["reason"]);
                    let why = if why.is_empty() { "no reason recorded" } else { &why };
                    format!("<span class=\"reason\">{}</span>", esc(why))
                } else {
                    String::new()
                };
                format!(
                    "<tr><td class=\"wrap\">{}{reason}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                    esc(&text(&job["name"])),
                    esc(&text(&job["category"])),
                    tag(class, &state),
                    esc(&text(&job["stage"])),
                    esc(&job["updated_at"].as_i64().map(when).unwrap_or_default()),
                )
            })
            .collect();
        let extra = if current.is_empty() {
            String::new()
        } else {
            format!(
                "&state={}",
                esc(&clean_param(
                    current,
                    &["queued", "active", "completed", "failed"]
                ))
            )
        };
        format!(
            "{}{}{}{}",
            filters(
                "queue",
                "state",
                &["queued", "active", "completed", "failed"],
                current
            ),
            legend(&JOB_LEGEND),
            table(
                &["Name", "Category", "State", "Stage", "Updated"],
                rows,
                "No jobs."
            ),
            pager(
                "queue",
                request,
                data["total"].as_u64().unwrap_or(0),
                items.len(),
                &extra
            ),
        )
    }

    /// Every item needing attention, with why and the safe action.
    fn attention_panel(&self) -> String {
        let data = Value::Array(self.attention());
        let rows: Vec<String> = data
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .map(|item| {
                let kind = text(&item["kind"]);
                let (why, class) = match kind.as_str() {
                    "suspect" => ("Marked suspect because a read suggests damage: either PAR2 does not cover a missing article, or a read found an article missing on every server. A full re-check is queued or has run.", "warn"),
                    "degraded" => ("Some articles are missing; PAR2 may repair them.", "warn"),
                    "unplayable" => ("Articles are missing and the title cannot be played.", "bad"),
                    "unrecoverable" => ("Missing articles exceed what PAR2 can repair.", "bad"),
                    "repairing" => ("A PAR2 repair is running.", "info"),
                    "stuck" => ("Intake has been pending for over an hour.", "warn"),
                    "failed" => ("Intake failed (see detail).", "bad"),
                    _ => ("Needs a look.", "warn"),
                };
                let id = text(&item["link"])
                    .strip_prefix("/library?id=")
                    .and_then(|n| n.parse::<i64>().ok());
                let action = match id {
                    Some(id) => format!(
                        "<button hx-post=\"/api/ui/library/{id}/recheck\" hx-swap=\"none\">Re-check</button>"
                    ),
                    None => String::new(),
                };
                format!(
                    "<tr><td>{}</td><td class=\"wrap\">{}</td><td class=\"wrap\">{}<span class=\"reason\">{}</span></td><td>{}</td><td>{action}</td></tr>",
                    tag(class, &kind),
                    esc(&text(&item["title"])),
                    esc(why),
                    esc(&text(&item["detail"])),
                    esc(&item["since"].as_i64().map(when).unwrap_or_default()),
                )
            })
            .collect();
        table(
            &["Kind", "Title", "Why", "Since", "Action"],
            rows,
            "Nothing needs attention.",
        )
    }

    /// The Sync page: read-only. Settings live on the Settings page.
    fn sync_panel(&self) -> String {
        let d = self.sync_json();
        let list = |k: &str| d[k].as_array().cloned().unwrap_or_default();
        let arrs = table(
            &["Arr", "Version"],
            list("arrs")
                .iter()
                .map(|a| {
                    format!(
                        "<tr><td>{}</td><td>{}</td></tr>",
                        esc(&text(&a["name"])),
                        esc(&text(&a["version"]))
                    )
                })
                .collect(),
            "No arr versions known yet.",
        );
        let owners = table(
            &["Series", "Episode", "Owner", "Reason"],
            list("owners")
                .iter()
                .map(|o| {
                    format!(
                        "<tr><td class=\"wrap\">{}</td><td>S{:02}E{:02}</td><td>{}</td><td class=\"wrap\">{}</td></tr>",
                        esc(&text(&o["series"])),
                        o["season"].as_u64().unwrap_or(0),
                        o["episode"].as_u64().unwrap_or(0),
                        esc(&text(&o["owner"])),
                        esc(&text(&o["reason"])),
                    )
                })
                .collect(),
            "No episode owners recorded.",
        );
        let swaps = table(
            &["Series", "Episode", "Direction", "Last step", "Last error", "Updated"],
            list("swaps")
                .iter()
                .map(|w| {
                    format!(
                        "<tr><td class=\"wrap\">{}</td><td>S{:02}E{:02}</td><td>{}</td><td>{}</td><td class=\"wrap\">{}</td><td>{}</td></tr>",
                        esc(&text(&w["series"])),
                        w["season"].as_u64().unwrap_or(0),
                        w["episode"].as_u64().unwrap_or(0),
                        esc(&text(&w["direction"])),
                        esc(&text(&w["step"])),
                        esc(&text(&w["last_error"])),
                        esc(&w["updated_at"].as_i64().map(when).unwrap_or_default()),
                    )
                })
                .collect(),
            "No swaps in progress.",
        );
        let step = if d["step"].is_null() {
            "unknown".to_string()
        } else {
            text(&d["step"])
        };
        format!(
            "<p>Ladder step: <strong>{}</strong> <span class=\"dim\">(read-only; change it on the Settings page)</span></p>\
<h2>Arr versions</h2>{arrs}<h2>Episode owners</h2>{owners}<h2>Swaps in progress</h2>{swaps}{}",
            esc(&step),
            self.import_panel(),
        )
    }

    /// The library import panel (WI-4947, design `library-import-2026-11-29.md`
    /// §3): preview, start, progress counts, blocked titles and removal from
    /// the mirror set. Adds nothing by itself; Start asks first.
    fn import_panel(&self) -> String {
        let progress = body_json(&self.sync_import_progress());
        let arr_row = |name: &str, label: &str| {
            let a = &progress["arrs"][name];
            format!(
                "<tr><td>{label}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                a["pending"].as_u64().unwrap_or(0),
                a["searched_today"].as_u64().unwrap_or(0),
                a["cap"].as_u64().unwrap_or(0),
                a["room"].as_u64().unwrap_or(0),
            )
        };
        let counts = table(
            &[
                "Arr",
                "Waiting for search",
                "Searched today",
                "Daily cap",
                "Room today",
            ],
            vec![arr_row("sonarr", "Sonarr"), arr_row("radarr", "Radarr")],
            "No import counts yet.",
        );
        let blocked = table(
            &["Title", "Why it was held back"],
            progress["blocked"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .iter()
                .map(|b| {
                    format!(
                        "<tr><td class=\"wrap\">{}</td><td class=\"wrap\">{}</td></tr>",
                        esc(&text(&b["title"])),
                        esc(&text(&b["reason"])),
                    )
                })
                .collect(),
            "No titles held back.",
        );
        // Only titles still waiting for a search can be listed: the catalogue
        // has no list of searched ones (see the note on the panel).
        let mut mirror_rows = Vec::new();
        for (arr, name) in [(MirrorArr::Sonarr, "sonarr"), (MirrorArr::Radarr, "radarr")] {
            if let Ok(items) = self.inner.catalog.pending_mirror_items(arr, 200) {
                for item in items {
                    mirror_rows.push(format!(
                        "<tr><td>{name}</td><td>{}</td><td>{}</td><td>{}</td>\
<td><button hx-delete=\"/api/ui/sync/import/mirror/{name}/{}\" hx-swap=\"none\" \
hx-confirm=\"Remove this title from the mirror set? It goes back to normal ownership on the next cycle.\">Remove</button></td></tr>",
                        item.external_source.as_str(),
                        item.external_id,
                        esc(&when(item.added_at)),
                        item.external_id,
                    ));
                }
            }
        }
        let mirror = table(
            &["Arr", "Source", "Id", "Added", ""],
            mirror_rows,
            "No mirror titles waiting for a search.",
        );
        format!(
            "<h2>Import library</h2>\
<p class=\"dim\">Mirrors the disk library onto the nzb arrs: titles are added monitored, without a search. \
Searches run up to the daily cap per arr. Preview changes nothing.</p>\
<p><button hx-post=\"/api/ui/sync/import\" hx-swap=\"none\" hx-disabled-elt=\"this\">Preview</button> \
<button hx-post=\"/api/ui/sync/import?dry_run=false\" hx-swap=\"none\" hx-disabled-elt=\"this\" \
hx-confirm=\"Add the disk library to the nzb arrs now? Titles are added without a search.\">Start import</button></p>\
{counts}<h2>Held back</h2>{blocked}\
<h2>Mirror titles waiting for search</h2>{mirror}\
<p class=\"dim\">Only titles not yet searched are listed.</p>"
        )
    }

    fn streams_panel(&self) -> String {
        let data = body_json(&self.ui_streams());
        let rows: Vec<String> = data
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .map(|s| {
                let client = &s["client"];
                let who = match client["name"].as_str() {
                    Some(name) => name.to_string(),
                    None => format!("pid {}", client["pid"]),
                };
                let state = if s["stalled"] == true {
                    tag("bad", "stalled")
                } else {
                    tag("good", &text(&s["phase"]))
                };
                format!(
                    "<tr><td class=\"wrap\">{}</td><td>{}</td><td>{}/s</td><td>{}</td><td>{}</td></tr>",
                    esc(&text(&s["title"])),
                    esc(&who),
                    human_bytes(s["speed_bps"].as_f64().unwrap_or(0.0) as u64),
                    human_bytes(s["bytes_served"].as_u64().unwrap_or(0)),
                    state,
                )
            })
            .collect();
        table(
            &["Title", "Client", "Speed", "Served", "State"],
            rows,
            "No active streams.",
        )
    }

    fn library_panel(&self, request: &Request) -> String {
        let response = self.ui_library(request);
        if response.status != 200 {
            return format!(
                "<div class=\"empty\">{}</div>",
                esc(&text(&body_json(&response)["error"]))
            );
        }
        let data = body_json(&response);
        let items = data["items"].as_array().cloned().unwrap_or_default();
        let current = request.param("health").unwrap_or("");
        let rows: Vec<String> = items
            .iter()
            .map(|row| {
                let health = text(&row["health"]);
                let class = match health.as_str() {
                    "healthy" => "good",
                    "unchecked" => "info",
                    "degraded" | "suspect" => "warn",
                    _ => "bad",
                };
                let id = row["id"].as_i64().unwrap_or(0);
                format!(
                    "<tr><td class=\"wrap\">{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td>\
<td><button hx-post=\"/api/ui/library/{id}/recheck\" hx-swap=\"none\">Re-check</button></td></tr>",
                    esc(&text(&row["path"])),
                    human_bytes(row["size"].as_u64().unwrap_or(0)),
                    health_tag(class, &health, row["last_audit_at"].as_i64()),
                    esc(&row["last_audit_at"].as_i64().map(when).unwrap_or_default()),
                    esc(&text(&row["repair_state"])),
                )
            })
            .collect();
        let options = [
            "healthy",
            "degraded",
            "unplayable",
            "unrecoverable",
            "suspect",
            "unchecked",
        ];
        let extra = if current.is_empty() {
            String::new()
        } else {
            format!("&health={}", esc(&clean_param(current, &options)))
        };
        format!(
            "{}{}{}{}",
            filters("library", "health", &options, current),
            legend(&HEALTH_LEGEND),
            table(
                &["Path", "Size", "Health", "Last audit", "Repair", ""],
                rows,
                "No titles.",
            ),
            pager(
                "library",
                request,
                data["total"].as_u64().unwrap_or(0),
                items.len(),
                &extra
            ),
        )
    }

    /// The Setup page: provider test, the SAB URL and key for Sonarr (shown
    /// only after key auth), and the live connection check. Static: the key
    /// is never in this fragment, and a re-render would drop what was revealed.
    fn setup_panel(&self) -> String {
        let resolver = self.resolver_for_web();
        let stored = self.inner.catalog.settings_all().unwrap_or_default();
        let show = |key: &str| -> String {
            let Some(def) = crate::settings::find(key) else {
                return String::new();
            };
            let value = resolver.effective(def, &stored).1;
            match (def.secret, value) {
                (true, Some(_)) => "set".into(),
                (true, None) => "not set".into(),
                (false, Some(v)) => v,
                (false, None) => "not set".into(),
            }
        };
        let rows: String = [
            "provider.host",
            "provider.port",
            "provider.username",
            "provider.password",
            "provider.ssl",
        ]
        .iter()
        .filter_map(|key| crate::settings::find(key))
        .map(|def| {
            format!(
                "<tr><td>{}</td><td>{}</td></tr>",
                esc(def.label),
                esc(&show(def.key))
            )
        })
        .collect();
        format!(
            "<h2>1. Usenet provider</h2>\
<p class=\"dim\">Enter the provider on the <a href=\"/ui/settings\">Settings</a> page, then test it here. \
The test connects and signs in; it needs the API key.</p>\
<table><tbody>{rows}</tbody></table>\
<p><button hx-post=\"/api/ui/setup/provider-test\" hx-target=\"#provider-result\" hx-swap=\"innerHTML\" hx-disabled-elt=\"this\">Test provider</button></p>\
<div id=\"provider-result\"></div>\
<h2>2. Sonarr and Radarr</h2>\
<p class=\"dim\">Add nzbvfs as a SABnzbd download client. Showing the key needs the API key itself.</p>\
<p><button hx-post=\"/api/ui/setup/reveal\" hx-target=\"#sab-reveal\" hx-swap=\"innerHTML\">Show SAB URL and API key</button></p>\
<div id=\"sab-reveal\"></div>\
<h2>3. Checks</h2>\
<div id=\"setupcheck\" hx-get=\"/ui/p/setupcheck\" hx-trigger=\"load, every 5s\" hx-swap=\"innerHTML\"></div>"
        )
    }

    fn resolver_for_web(&self) -> crate::settings::SettingsResolver {
        self.inner
            .settings
            .get()
            .cloned()
            .unwrap_or_else(|| crate::settings::SettingsResolver::new(Value::Null))
    }

    async fn setup_check_panel(&self) -> String {
        let check = body_json(&self.ui_setup_check().await);
        let mount = &check["mount"];
        let mounted = mount["state"] == "mounted";
        let provider = &check["provider"];
        let provider_line = if provider["tested_at"].is_null() {
            if provider["configured"] == true {
                tag("warn", "not tested yet")
            } else {
                tag("warn", "provider not set")
            }
        } else if provider["ok"] == true {
            format!(
                "{} {}",
                tag("good", "tested"),
                esc(&when(provider["tested_at"].as_i64().unwrap_or(0)))
            )
        } else {
            format!(
                "{} {}",
                tag("bad", "test failed"),
                esc(&text(&provider["message"]))
            )
        };
        let arr = &check["arr"];
        let arr_line = if arr["connected"] == true {
            format!(
                "{} {} {}",
                tag("good", "connected"),
                esc(&text(&arr["client"])),
                esc(&when(arr["last_seen"].as_i64().unwrap_or(0)))
            )
        } else {
            tag("warn", "waiting for Sonarr or Radarr")
        };
        format!(
            "<table><tbody>\
<tr><td>Provider</td><td>{provider_line}</td></tr>\
<tr><td>Mount</td><td>{} <code>{}</code></td></tr>\
<tr><td>Sonarr / Radarr</td><td>{arr_line}</td></tr></tbody></table>",
            if mounted {
                tag("good", "mounted")
            } else {
                tag("bad", "not mounted")
            },
            esc(&text(&mount["path"])),
        )
    }

    pub(super) fn provider_test_html(&self, ok: bool, message: &str) -> Response {
        html(
            200,
            format!(
                "{} {}",
                if ok {
                    tag("good", "ok")
                } else {
                    tag("bad", "failed")
                },
                esc(message)
            ),
        )
    }

    pub(super) fn reveal_html(&self, url: &str, key: &str) -> Response {
        let field = |label: &str, value: &str| {
            format!(
                "<tr><td>{}</td><td><input readonly value=\"{v}\" size=\"44\" autocomplete=\"off\"> \
<button type=\"button\" data-copy=\"{v}\">Copy</button></td></tr>",
                esc(label),
                v = esc(value)
            )
        };
        let mut response = html(
            200,
            format!(
                "<table><tbody>{}{}</tbody></table>\
<p class=\"dim\">In Sonarr or Radarr: Settings, Download Clients, add SABnzbd, paste the host and port from the URL and the key.</p>",
                field("URL", url),
                field("API key", key)
            ),
        );
        response
            .headers
            .push(("Cache-Control".into(), "no-store".into()));
        response
    }

    async fn providers_panel(&self) -> String {
        let status = body_json(&self.ui_status().await);
        let provider = &status["provider"];
        let rows: Vec<String> = provider["providers"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .map(|p| {
                format!(
                    "<tr><td>{}</td><td>{}</td><td>{}</td></tr>",
                    esc(&text(&p["name"])),
                    p["connections_in_use"].as_u64().unwrap_or(0),
                    p["connections_max"].as_u64().unwrap_or(0),
                )
            })
            .collect();
        let error = text(&provider["last_error"]);
        let last = if error.is_empty() {
            String::new()
        } else {
            format!("<div class=\"empty\">Last error: {}</div>", esc(&error))
        };
        format!(
            "<div class=\"strip\"><span class=\"chip\"><b>State</b>{}</span>\
<span class=\"chip\"><b>Servers</b>{}</span></div>{}{last}",
            esc(&text(&provider["state"])),
            provider["servers"].as_u64().unwrap_or(0),
            table(
                &["Provider", "Connections in use", "Connections max"],
                rows,
                "No provider connections are open yet.",
            ),
        )
    }
}
