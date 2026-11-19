use nzbvfs_article::MessageId;

/// The window a fresh, or freshly seeked, reader starts with.
pub const READAHEAD_MIN_BYTES: u64 = 4 * 1024 * 1024;
/// The window sequential reads grow to.
pub const READAHEAD_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// One decoded segment in member order. `volume` says which archive or media
/// file the segment came from; the scheduler ignores it, which is what lets a
/// window cross a volume boundary without a special case.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentSpan {
    pub volume: u32,
    pub message_id: MessageId,
    pub begin: u64,
    pub end: u64,
}

impl SegmentSpan {
    pub fn new(volume: u32, message_id: MessageId, begin: u64, end: u64) -> Self {
        SegmentSpan {
            volume,
            message_id,
            begin,
            end,
        }
    }

    pub fn len(&self) -> u64 {
        self.end.saturating_sub(self.begin)
    }

    pub fn is_empty(&self) -> bool {
        self.end <= self.begin
    }
}

/// What to fetch next: window-sized, and indices into the flat span list.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadaheadPlan {
    pub window: u64,
    pub segments: Vec<usize>,
}

/// Grows while reads stay sequential, resets on a seek, and plans against a
/// flat list of spans in member order.
pub struct Readahead {
    segments: Vec<SegmentSpan>,
    window: u64,
    expected: Option<u64>,
}

impl Readahead {
    /// `segments` is the engine's flat (volume, segment) list in member order.
    pub fn new(mut segments: Vec<SegmentSpan>) -> Self {
        segments.sort_by_key(|span| (span.begin, span.end));
        Readahead {
            segments,
            window: READAHEAD_MIN_BYTES,
            expected: None,
        }
    }

    pub fn window(&self) -> u64 {
        self.window
    }

    pub fn segments(&self) -> &[SegmentSpan] {
        &self.segments
    }

    /// Call after serving a read at member offset `offset` of `len` bytes.
    /// Plans the segments covering `[offset+len, offset+len+window)`.
    pub fn after_read(&mut self, offset: u64, len: u64) -> ReadaheadPlan {
        let sequential = self.expected == Some(offset);
        self.window = if sequential {
            self.window.saturating_mul(2).min(READAHEAD_MAX_BYTES)
        } else {
            READAHEAD_MIN_BYTES
        };
        self.expected = Some(offset.saturating_add(len));

        let start = offset.saturating_add(len);
        let end = start.saturating_add(self.window);
        let first = self.segments.partition_point(|span| span.end <= start);
        let count = self.segments[first..].partition_point(|span| span.begin < end);
        ReadaheadPlan {
            window: self.window,
            segments: (first..first + count).collect(),
        }
    }
}
