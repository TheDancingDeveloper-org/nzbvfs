//! NZB 1.1 writer for generated fixtures.

use std::fs;
use std::io;
use std::path::Path;

use crate::yenc::PostedFile;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NzbSegment {
    pub bytes: usize,
    pub number: usize,
    pub message_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NzbFile {
    pub poster: String,
    pub date: String,
    pub subject: String,
    pub segments: Vec<NzbSegment>,
}

impl NzbFile {
    pub fn from_posted(poster: &str, date: &str, posted: &PostedFile) -> Self {
        NzbFile {
            poster: poster.to_string(),
            date: date.to_string(),
            subject: posted.name.clone(),
            segments: posted
                .articles
                .iter()
                .enumerate()
                .map(|(i, article)| NzbSegment {
                    bytes: article.bytes,
                    number: i + 1,
                    message_id: article.message_id.clone(),
                })
                .collect(),
        }
    }
}

/// Render an NZB document.
pub fn render(files: &[NzbFile]) -> String {
    let mut xml = String::new();
    xml.push_str("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n");
    xml.push_str(
        "<!DOCTYPE nzb PUBLIC \"-//newzBin//DTD NZB 1.1//EN\" \"http://www.newzbin.com/DTD/nzb/nzb-1.1.dtd\">\n",
    );
    xml.push_str("<nzb xmlns=\"http://www.newzbin.com/DTD/2003/nzb\">\n");
    for file in files {
        xml.push_str(&format!(
            "  <file poster=\"{}\" date=\"{}\" subject=\"{}\">\n",
            escape_attr(&file.poster),
            escape_attr(&file.date),
            escape_attr(&file.subject)
        ));
        xml.push_str("    <groups>\n      <group>alt.binaries.fixture</group>\n    </groups>\n");
        xml.push_str("    <segments>\n");
        for segment in &file.segments {
            xml.push_str(&format!(
                "      <segment bytes=\"{}\" number=\"{}\">{}</segment>\n",
                segment.bytes,
                segment.number,
                escape_text(&segment.message_id)
            ));
        }
        xml.push_str("    </segments>\n  </file>\n");
    }
    xml.push_str("</nzb>\n");
    xml
}

pub fn write(path: &Path, files: &[NzbFile]) -> io::Result<()> {
    fs::write(path, render(files))
}

fn escape_text(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn escape_attr(value: &str) -> String {
    escape_text(value)
        .replace('"', "&quot;")
        .replace('\n', "&#10;")
        .replace('\r', "&#13;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_nzb_round_trips_through_quick_xml() {
        let files = vec![NzbFile {
            poster: "p & q".into(),
            date: "now".into(),
            subject: "name <x>.mkv".into(),
            segments: vec![NzbSegment {
                bytes: 700,
                number: 1,
                message_id: "<a&b@x>".into(),
            }],
        }];
        let xml = render(&files);
        assert!(xml.contains("poster=\"p &amp; q\""));
        assert!(xml.contains("name &lt;x&gt;.mkv"));
        assert!(xml.contains("&lt;a&amp;b@x&gt;"));
    }
}
