//! Counter registry rendered as Prometheus text. Names match the arr-sync
//! sidecar's (`episodes_resolved_total`, `shared_series_total`, ...).

use std::collections::BTreeMap;
use std::sync::Mutex;

pub const PREFIX: &str = "arr_sync_";

type Labels = Vec<(String, String)>;

#[derive(Default)]
pub struct Metrics {
    counters: Mutex<BTreeMap<String, BTreeMap<Labels, f64>>>,
}

fn key(labels: &[(&str, &str)]) -> Labels {
    let mut k: Labels = labels
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect();
    k.sort();
    k
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn increment(&self, name: &str, labels: &[(&str, &str)]) {
        if let Ok(mut g) = self.counters.lock() {
            *g.entry(name.to_string())
                .or_default()
                .entry(key(labels))
                .or_insert(0.0) += 1.0;
        }
    }

    pub fn get(&self, name: &str, labels: &[(&str, &str)]) -> f64 {
        self.counters
            .lock()
            .ok()
            .and_then(|g| g.get(name).and_then(|m| m.get(&key(labels)).copied()))
            .unwrap_or(0.0)
    }

    pub fn render(&self) -> String {
        let mut out = String::new();
        let Ok(g) = self.counters.lock() else {
            return out;
        };
        for (name, series) in g.iter() {
            out.push_str(&format!("# TYPE {PREFIX}{name} counter\n"));
            for (labels, v) in series {
                let suffix = if labels.is_empty() {
                    String::new()
                } else {
                    let r: Vec<String> = labels
                        .iter()
                        .map(|(k, v)| {
                            let v = v.replace('\\', "\\\\").replace('"', "\\\"");
                            format!("{k}=\"{v}\"")
                        })
                        .collect();
                    format!("{{{}}}", r.join(","))
                };
                out.push_str(&format!("{PREFIX}{name}{suffix} {v}\n"));
            }
        }
        out
    }
}
