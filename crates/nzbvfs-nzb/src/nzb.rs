use std::fs;
use std::path::Path;

use chrono::{DateTime, Utc};
use quick_xml::Reader;
use quick_xml::XmlVersion;
use quick_xml::events::{BytesRef, BytesStart, Event};

use crate::date::parse_date;
use crate::error::NzbError;
use crate::message_id::MessageId;

/// A parsed NZB document.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Nzb {
    pub files: Vec<NzbFile>,
    /// The head's `<meta type="password">` value, trimmed; `None` when absent
    /// or empty. Indexers put the archive password here.
    pub password: Option<String>,
}

impl Nzb {
    pub fn parse_str(text: &str) -> Result<Self, NzbError> {
        Parser::new().parse(text)
    }

    pub fn parse_bytes(bytes: &[u8]) -> Result<Self, NzbError> {
        let text = std::str::from_utf8(bytes)
            .map_err(|error| NzbError::Invalid(format!("document is not valid UTF-8: {error}")))?;
        Self::parse_str(text)
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self, NzbError> {
        Self::parse_bytes(&fs::read(path)?)
    }

    /// The archive password the NZB head carries, if any.
    pub fn password(&self) -> Option<&str> {
        self.password.as_deref()
    }

    /// Sum of the encoded `bytes` attributes over every segment.
    pub fn total_bytes(&self) -> u64 {
        self.files
            .iter()
            .fold(0u64, |total, file| total.saturating_add(file.total_bytes()))
    }
}

/// One `<file>`: the posted file's identity and its ordered segments.
#[derive(Clone, Debug, PartialEq)]
pub struct NzbFile {
    pub poster: String,
    /// The raw `date` attribute, kept even when it does not parse.
    pub date: String,
    pub posted_at: Option<DateTime<Utc>>,
    pub subject: String,
    pub groups: Vec<String>,
    /// Segments in `number` order.
    pub segments: Vec<NzbSegment>,
}

impl NzbFile {
    /// Sum of the segments' encoded sizes.
    pub fn total_bytes(&self) -> u64 {
        self.segments
            .iter()
            .fold(0u64, |total, segment| total.saturating_add(segment.bytes))
    }
}

/// One `<segment>`: a message-id, its part number and its encoded size.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NzbSegment {
    pub bytes: u64,
    pub number: u32,
    pub message_id: MessageId,
}

struct Parser {
    files: Vec<NzbFile>,
    current: Option<FileBuilder>,
    target: Option<Target>,
    text: String,
    saw_nzb: bool,
    password: Option<String>,
}

enum Target {
    Group,
    Password,
    Segment(SegmentStart),
}

struct SegmentStart {
    bytes: u64,
    number: u32,
}

struct FileBuilder {
    poster: String,
    date: String,
    subject: String,
    groups: Vec<String>,
    segments: Vec<NzbSegment>,
}

impl Parser {
    fn new() -> Self {
        Parser {
            files: Vec::new(),
            current: None,
            target: None,
            text: String::new(),
            saw_nzb: false,
            password: None,
        }
    }

    fn parse(mut self, text: &str) -> Result<Nzb, NzbError> {
        let mut reader = Reader::from_str(text);
        loop {
            match reader.read_event()? {
                Event::Start(event) => self.start(&event)?,
                Event::Empty(event) => self.empty(&event)?,
                Event::End(event) => self.end(event.local_name().as_ref())?,
                Event::Text(value) => {
                    if self.target.is_some() {
                        self.text.push_str(&value.xml10_content());
                    }
                }
                Event::CData(value) => {
                    if self.target.is_some() {
                        self.text.push_str(&value.xml10_content());
                    }
                }
                Event::GeneralRef(value) => {
                    if self.target.is_some() {
                        push_reference(&mut self.text, &value)?;
                    }
                }
                Event::Eof => break,
                _ => {}
            }
        }
        if !self.saw_nzb {
            return Err(NzbError::Invalid("missing <nzb> root element".into()));
        }
        if self.current.is_some() {
            return Err(NzbError::Invalid("unclosed <file> element".into()));
        }
        if self.files.is_empty() {
            return Err(NzbError::Invalid("document contains no files".into()));
        }
        Ok(Nzb {
            files: self.files,
            password: self.password,
        })
    }

    fn start(&mut self, event: &BytesStart<'_>) -> Result<(), NzbError> {
        match event.local_name().as_ref() {
            "nzb" => {
                if self.saw_nzb {
                    return Err(NzbError::Invalid("nested <nzb> element".into()));
                }
                self.saw_nzb = true;
            }
            "file" => {
                if self.current.is_some() {
                    return Err(NzbError::Invalid("nested <file> element".into()));
                }
                self.current = Some(FileBuilder::start(event)?);
            }
            "group" => {
                self.target = Some(Target::Group);
                self.text.clear();
            }
            "segment" => {
                self.target = Some(Target::Segment(SegmentStart::start(event)?));
                self.text.clear();
            }
            "meta" => {
                let password = attribute(event, "type")?
                    .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("password"));
                if password && self.current.is_none() {
                    self.target = Some(Target::Password);
                    self.text.clear();
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn empty(&mut self, event: &BytesStart<'_>) -> Result<(), NzbError> {
        match event.local_name().as_ref() {
            "file" => {
                if self.current.is_some() {
                    return Err(NzbError::Invalid("nested <file> element".into()));
                }
                self.files.push(FileBuilder::start(event)?.finish()?);
            }
            "segment" => {
                return Err(NzbError::Invalid("<segment> has no message-id text".into()));
            }
            _ => {}
        }
        Ok(())
    }

    fn end(&mut self, name: &str) -> Result<(), NzbError> {
        match name {
            "group" => {
                if matches!(self.target, Some(Target::Group)) {
                    let group = self.text.trim().to_string();
                    if !group.is_empty() {
                        let file = self
                            .current
                            .as_mut()
                            .ok_or_else(|| NzbError::Invalid("<group> outside <file>".into()))?;
                        file.groups.push(group);
                    }
                }
                self.target = None;
                self.text.clear();
            }
            "meta" => {
                if matches!(self.target, Some(Target::Password)) {
                    let password = self.text.trim();
                    if !password.is_empty() && self.password.is_none() {
                        self.password = Some(password.to_string());
                    }
                    self.target = None;
                    self.text.clear();
                }
            }
            "segment" => {
                let Some(Target::Segment(start)) = self.target.take() else {
                    return Err(NzbError::Invalid("unmatched </segment>".into()));
                };
                let message_id = MessageId::parse(self.text.trim())?;
                let file = self
                    .current
                    .as_mut()
                    .ok_or_else(|| NzbError::Invalid("<segment> outside <file>".into()))?;
                file.segments.push(NzbSegment {
                    bytes: start.bytes,
                    number: start.number,
                    message_id,
                });
                self.text.clear();
            }
            "file" => {
                let file = self
                    .current
                    .take()
                    .ok_or_else(|| NzbError::Invalid("unmatched </file>".into()))?;
                self.files.push(file.finish()?);
            }
            _ => {}
        }
        Ok(())
    }
}

impl SegmentStart {
    fn start(event: &BytesStart<'_>) -> Result<Self, NzbError> {
        let bytes = attribute(event, "bytes")?
            .ok_or_else(|| NzbError::Invalid("<segment> has no bytes attribute".into()))?;
        let bytes = bytes.parse::<u64>().map_err(|error| {
            NzbError::Invalid(format!("segment bytes {bytes:?} is not a number: {error}"))
        })?;
        let number = attribute(event, "number")?
            .ok_or_else(|| NzbError::Invalid("<segment> has no number attribute".into()))?;
        let number = number.parse::<u32>().map_err(|error| {
            NzbError::Invalid(format!(
                "segment number {number:?} is not a number: {error}"
            ))
        })?;
        if number == 0 {
            return Err(NzbError::Invalid("segment number 0 is not valid".into()));
        }
        Ok(SegmentStart { bytes, number })
    }
}

impl FileBuilder {
    fn start(event: &BytesStart<'_>) -> Result<Self, NzbError> {
        Ok(FileBuilder {
            poster: attribute(event, "poster")?.unwrap_or_default(),
            date: attribute(event, "date")?.unwrap_or_default(),
            subject: attribute(event, "subject")?.unwrap_or_default(),
            groups: Vec::new(),
            segments: Vec::new(),
        })
    }

    fn finish(mut self) -> Result<NzbFile, NzbError> {
        if self.segments.is_empty() {
            return Err(NzbError::Invalid(format!(
                "file {:?} has no segments",
                self.subject
            )));
        }
        // Real indexer NZBs occasionally repeat the same `<segment number="N">`
        // inside a `<file>` (often on an unused `.par2`, or a re-posted RAR
        // segment). Ether and SABnzbd open these cleanly, so keep the first
        // occurrence of each number rather than failing the whole NZB.
        self.segments.sort_by_key(|segment| segment.number);
        self.segments.dedup_by_key(|segment| segment.number);
        let posted_at = parse_date(&self.date);
        Ok(NzbFile {
            poster: self.poster,
            date: self.date,
            posted_at,
            subject: self.subject,
            groups: self.groups,
            segments: self.segments,
        })
    }
}

fn attribute(event: &BytesStart<'_>, wanted: &str) -> Result<Option<String>, NzbError> {
    for attribute in event.attributes() {
        let attribute = attribute.map_err(quick_xml::Error::from)?;
        if attribute.key.local_name().as_ref() == wanted {
            return Ok(Some(
                attribute
                    .normalized_value(XmlVersion::Implicit1_0)?
                    .into_owned(),
            ));
        }
    }
    Ok(None)
}

fn push_reference(out: &mut String, reference: &BytesRef<'_>) -> Result<(), NzbError> {
    if let Some(value) = reference.resolve_char_ref()? {
        out.push(value);
        return Ok(());
    }
    let name = reference.xml10_content();
    let value = match name.as_ref() {
        "amp" => '&',
        "lt" => '<',
        "gt" => '>',
        "quot" => '"',
        "apos" => '\'',
        _ => {
            return Err(NzbError::Invalid(format!("unknown XML entity &{name};")));
        }
    };
    out.push(value);
    Ok(())
}
