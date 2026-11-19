//! SABnzbd's XML rendering, for the `output=xml` callers.
//!
//! SAB's own `XmlOutputFactory` names a list's elements after the list:
//! `slots` becomes `<slot>`, `categories` becomes `<category>`, and anything
//! unmapped falls back to `<item>` for scalars and `<slot>` for objects. The
//! JSON body is the authority; this only changes the framing.

use serde_json::Value;

/// Render one root element. `value` is the payload SAB puts *inside* the root
/// (`report(keyword=..., data=...)`), which is why `version` is a bare scalar.
pub fn render(root: &str, value: &Value) -> String {
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\" ?>\n");
    out.push_str(&element(root, value));
    out.push('\n');
    out
}

fn element(name: &str, value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut inner = String::new();
            for (key, value) in map {
                inner.push_str(&element(key, value));
            }
            format!("<{name}>{inner}</{name}>\n")
        }
        Value::Array(items) => {
            let child = if items.iter().all(Value::is_object) {
                plural_to_single(name, "slot")
            } else {
                plural_to_single(name, "item")
            };
            let mut inner = String::new();
            for item in items {
                inner.push_str(&element(&child, item));
            }
            format!("<{name}>{inner}</{name}>\n")
        }
        Value::Null => format!("<{name}></{name}>\n"),
        Value::Bool(value) => format!(
            "<{name}>{}</{name}>\n",
            if *value { "True" } else { "False" }
        ),
        Value::Number(value) => format!("<{name}>{value}</{name}>\n"),
        Value::String(value) => format!("<{name}>{}</{name}>\n", escape(value)),
    }
}

fn plural_to_single(name: &str, fallback: &str) -> String {
    match name {
        "categories" => "category".into(),
        "servers" => "server".into(),
        "rss" => "feed".into(),
        "scripts" => "script".into(),
        "warnings" => "warning".into(),
        "files" => "file".into(),
        "jobs" => "job".into(),
        _ => fallback.into(),
    }
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}
