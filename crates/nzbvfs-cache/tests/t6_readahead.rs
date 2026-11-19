use nzbvfs_article::MessageId;
use nzbvfs_cache::{READAHEAD_MAX_BYTES, READAHEAD_MIN_BYTES, Readahead, SegmentSpan};

const MIB: u64 = 1024 * 1024;
const SEGMENT: u64 = MIB;

fn id(index: u64) -> MessageId {
    MessageId::new(format!("seg-{index}@cache.test"))
}

/// Forty 1 MiB segments in volume 0, then forty more in volume 1, in member
/// order. Volume 1 starts at 40 MiB.
fn flat_list() -> Vec<SegmentSpan> {
    (0..80)
        .map(|index| {
            SegmentSpan::new(
                u32::try_from(index / 40).unwrap(),
                id(index),
                index * SEGMENT,
                (index + 1) * SEGMENT,
            )
        })
        .collect()
}

fn covered(
    plan: &nzbvfs_cache::ReadaheadPlan,
    spans: &[SegmentSpan],
    start: u64,
    end: u64,
) -> bool {
    plan.segments.iter().all(|&index| {
        let span = &spans[index];
        span.begin < end && span.end > start
    })
}

#[test]
fn sequential_reads_grow_the_window_to_the_cap() {
    let spans = flat_list();
    let mut readahead = Readahead::new(spans.clone());

    let first = readahead.after_read(0, SEGMENT);
    assert_eq!(first.window, READAHEAD_MIN_BYTES);
    assert!(covered(&first, &spans, SEGMENT, SEGMENT + first.window));
    assert_eq!(first.segments, vec![1, 2, 3, 4]);

    let mut windows = vec![first.window];
    let mut offset = SEGMENT;
    for _ in 0..6 {
        let plan = readahead.after_read(offset, SEGMENT);
        windows.push(plan.window);
        offset += SEGMENT;
    }
    assert_eq!(
        windows,
        vec![
            READAHEAD_MIN_BYTES,
            8 * MIB,
            16 * MIB,
            32 * MIB,
            READAHEAD_MAX_BYTES,
            READAHEAD_MAX_BYTES,
            READAHEAD_MAX_BYTES,
        ],
        "the window doubles on each sequential read and stops at 64 MiB"
    );
}

#[test]
fn a_seek_resets_the_window() {
    let spans = flat_list();
    let mut readahead = Readahead::new(spans);
    for offset in [0, SEGMENT, 2 * SEGMENT, 3 * SEGMENT] {
        readahead.after_read(offset, SEGMENT);
    }
    assert!(readahead.window() > READAHEAD_MIN_BYTES);

    let plan = readahead.after_read(60 * MIB, SEGMENT);
    assert_eq!(plan.window, READAHEAD_MIN_BYTES, "a seek resets the window");
}

#[test]
fn the_window_spans_a_volume_boundary() {
    let spans = flat_list();
    let mut readahead = Readahead::new(spans.clone());

    // A read at 38 MiB: 39 MiB..43 MiB must cover volume 0's last segment and
    // volume 1's first three.
    let plan = readahead.after_read(38 * MIB, SEGMENT);
    assert_eq!(plan.window, READAHEAD_MIN_BYTES);
    assert_eq!(plan.segments, vec![39, 40, 41, 42]);
    let volumes: Vec<u32> = plan
        .segments
        .iter()
        .map(|&index| spans[index].volume)
        .collect();
    assert!(
        volumes.contains(&0) && volumes.contains(&1),
        "spans volumes"
    );

    // And the plan never reaches back into the read that caused it.
    assert!(!plan.segments.contains(&38));
}

#[test]
fn segments_are_ordered_by_member_offset() {
    let mut spans = flat_list();
    spans.reverse();
    let readahead = Readahead::new(spans);
    assert!(
        readahead
            .segments()
            .windows(2)
            .all(|pair| pair[0].begin <= pair[1].begin)
    );
}
