"""Player logic on a virtual clock: T1 to T5 (design section 3.10).

Every assertion is about outcomes (underrun times, errno counts, seek targets). None of
them depends on how long the test took in real time.
"""

from __future__ import annotations

import errno
from typing import Any

import pytest

from fakes import ScriptedReader
from nzbvfs_bench.player import MountLost, PlayConfig, StreamPlayer, StreamResult, VirtualClock

# 1000 content bytes per second, 1000-byte chunks: one chunk is exactly one second of content.
BITRATE = 1000.0
CHUNK = 1000


def make_config(**overrides: Any) -> PlayConfig:
    values: dict[str, Any] = {
        "bitrate_bps": BITRATE,
        "duration_s": 60.0,
        "chunk_bytes": CHUNK,
        "buffer_ahead_s": 30.0,
        "startup_s": 4.0,
        "resume_s": 2.0,
        "seek": "none",
        "seed": 1,
    }
    values.update(overrides)
    return PlayConfig(**values)


def play(reader: ScriptedReader, config: PlayConfig, clock: VirtualClock) -> StreamResult:
    return StreamPlayer(reader, "fake.mkv", config, clock=clock).run()


def test_t1_ample_bandwidth_has_no_underrun_and_startup_matches_arithmetic() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9, latency=0.1)
    result = play(reader, make_config(), clock)
    # Four seconds of content is four one-second chunks, each 0.1 s away: startup is 0.4 s.
    assert result.startup_s == pytest.approx(0.4)
    assert result.ttfb_s == pytest.approx(0.1)
    assert result.underruns == []
    assert result.verdict == "pass"
    assert result.seeks == []
    # The last read may finish up to one read latency past the duration.
    assert result.elapsed_s == pytest.approx(60.0, abs=0.2)


def test_t2_half_rate_reader_underruns_at_computed_times() -> None:
    clock = VirtualClock()
    # Each read takes 2.5 s and delivers one second of content, so the reader is slower
    # than playback. Startup ends at t=10 with 4 s buffered. The read starting at t=12.5
    # begins with 2.5 s buffered (5 s fetched, 2.5 s played), so the buffer runs out at
    # 12.5 + 2.5 = 15.0. The read completing at 15 adds 1 s, which is below the 2 s resume
    # point; the read completing at 17.5 brings the buffer to 2 s. The stall is 2.5 s long.
    reader = ScriptedReader(clock, size=10**9, latency=2.5)
    result = play(reader, make_config(), clock)
    assert result.startup_s == pytest.approx(10.0)
    assert result.underruns[0].at_s == pytest.approx(15.0)
    assert result.underruns[0].duration_s == pytest.approx(2.5)
    assert result.verdict == "fail"
    # Exact accounting: after startup, every second is either played or stalled.
    assert result.played_s + result.underrun_s == pytest.approx(60.0 - 10.0)


def test_t3_one_slow_read_gives_one_underrun_of_computed_length() -> None:
    clock = VirtualClock()
    # Reads 0 to 4 fill the 5 s startup burst at no cost. Read 5 is the first steady-state
    # read, starts with exactly 5 s buffered, and takes 10 s.
    reader = ScriptedReader(clock, size=10**9, latency=lambda i: 10.0 if i == 5 else 0.0)
    config = make_config(duration_s=30.0, buffer_ahead_s=5.0, startup_s=5.0, resume_s=2.0)
    result = play(reader, config, clock)
    slow_start = reader.log[5][0]
    assert slow_start == pytest.approx(0.0)
    assert len(result.underruns) == 1
    stall = result.underruns[0]
    # The 5 s buffer runs out 5 s after the slow read starts. The read ends at t=10 with
    # 1 s buffered; the next fast read gives 2 s, so the stall ends at t=10. Length: 5 s.
    assert stall.at_s == pytest.approx(slow_start + 5.0)
    assert stall.duration_s == pytest.approx(5.0)


def test_t4_eagain_is_retried_once_and_then_succeeds() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9, faults={0: errno.EAGAIN})
    result = play(reader, make_config(duration_s=5.0), clock)
    assert result.errors == {"EAGAIN": 1}
    assert reader.log[0][1] == reader.log[1][1] == 0  # the retry asks for the same offset
    assert result.failure is None
    assert result.reads > 0


def test_t4_eio_is_counted_and_the_chunk_is_skipped() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9, faults={0: errno.EIO})
    result = play(reader, make_config(duration_s=5.0), clock)
    assert result.errors == {"EIO": 1}
    assert reader.log[1][1] == CHUNK  # the next read starts past the lost chunk
    assert result.failure is None


def test_t4_eagain_twice_counts_twice_then_skips() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9, faults={0: errno.EAGAIN, 1: errno.EAGAIN})
    result = play(reader, make_config(duration_s=5.0), clock)
    assert result.errors == {"EAGAIN": 2}
    assert reader.log[2][1] == CHUNK


def test_t4_five_failed_reads_in_a_row_fail_the_stream() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9, faults={i: errno.EIO for i in range(5)})
    result = play(reader, make_config(), clock)
    assert result.verdict == "fail"
    assert result.failure is not None
    assert result.errors == {"EIO": 5}
    assert len(reader.log) == 5  # the stream stops reading once it has failed


def test_t4_enotconn_aborts_the_run_as_mount_lost() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9, faults={0: errno.ENOTCONN})
    player = StreamPlayer(reader, "fake.mkv", make_config(), clock=clock)
    with pytest.raises(MountLost):
        player.run()
    assert player.result.aborted
    assert player.result.errors == {"ENOTCONN": 1}


def test_t5_back_seek_rewinds_thirty_seconds_and_measures_startup_again() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9)
    result = play(reader, make_config(seek="back"), clock)
    (seek,) = result.seeks
    assert seek.kind == "back"
    assert seek.at_s == pytest.approx(30.0)
    assert seek.from_offset > 30_000
    assert seek.to_offset == seek.from_offset - 30_000
    assert seek.latency_s == pytest.approx(0.0)


def test_t5_scrub_seeks_are_seeded_and_repeatable() -> None:
    def run_once() -> list[tuple[float, int]]:
        clock = VirtualClock()
        reader = ScriptedReader(clock, size=10**9)
        seeks = play(reader, make_config(seek="scrub", seed=7), clock).seeks
        assert {seek.kind for seek in seeks} == {"scrub"}
        assert all(seek.to_offset % CHUNK == 0 for seek in seeks)
        assert all(seek.latency_s is not None for seek in seeks)
        return [(seek.at_s, seek.to_offset) for seek in seeks]

    first = run_once()
    assert 2 <= len(first) <= 3
    assert run_once() == first


def test_a_stop_request_ends_the_stream_as_aborted() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9)
    player = StreamPlayer(reader, "fake.mkv", make_config(), clock=clock, stop=lambda: True)
    result = player.run()
    assert result.aborted
    assert result.reads == 0
    assert result.verdict == "aborted"


def test_playconfig_rejects_values_the_model_cannot_run() -> None:
    with pytest.raises(ValueError, match="bitrate"):
        PlayConfig(bitrate_bps=0, duration_s=1)
    with pytest.raises(ValueError, match="buffer-ahead"):
        PlayConfig(bitrate_bps=1, duration_s=1, buffer_ahead_s=2, resume_s=2)
    with pytest.raises(ValueError, match="seek"):
        PlayConfig(bitrate_bps=1, duration_s=1, seek="jump")
    with pytest.raises(ValueError, match="chunk"):
        PlayConfig(bitrate_bps=1, duration_s=1, chunk_bytes=17 * 1024 * 1024)


# ----- back-random: the cold rewind (WI-4444) --------------------------------------------


def _back_random(**overrides: Any) -> PlayConfig:
    values: dict[str, Any] = {
        "seek": "back-random",
        "duration_s": 100.0,
        "back_min_s": 10.0,
        "back_max_s": 40.0,
        "buffer_ahead_s": 10.0,
        "seed": 3,
    }
    values.update(overrides)
    return make_config(**values)


def test_back_random_lead_bytes_only_for_that_mode() -> None:
    assert _back_random().lead_bytes_for(BITRATE) == 40_000
    assert make_config(seek="back").lead_bytes_for(BITRATE) == 0


def test_back_random_config_rejects_bad_distances() -> None:
    with pytest.raises(ValueError, match="back_min_s"):
        _back_random(back_min_s=50.0)


def test_back_random_starts_after_the_lead_and_jumps_into_unread_bytes() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9, latency=0.1)
    player = StreamPlayer(
        reader, "f.mkv", _back_random(), clock=clock, window=(1_000_000, 1_300_000)
    )
    result = player.run()
    assert result.start_offset == 1_040_000
    seeks = [s for s in result.seeks if s.kind == "back-random"]
    assert 2 <= len(seeks) <= 3
    first_read = reader.log[0][1]
    assert first_read == 1_040_000
    for seek in seeks:
        # Every target is in the unread lead, chunk aligned, behind the origin.
        assert 1_000_000 <= seek.to_offset < 1_040_000
        assert (seek.to_offset - 1_000_000) % CHUNK == 0
        assert seek.to_offset < seek.from_offset
        assert seek.distance_s == pytest.approx((seek.from_offset - seek.to_offset) / BITRATE)
        assert seek.latency_s is not None
    # Targets are distinct: no seek re-reads a chunk an earlier jump already fetched.
    assert len({s.to_offset for s in seeks}) == len(seeks)


def test_back_random_never_reads_outside_the_window() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9)
    result = StreamPlayer(
        reader, "f.mkv", _back_random(), clock=clock, window=(500_000, 900_000)
    ).run()
    assert all(off >= 500_000 and off + size <= 900_000 for _, off, size in reader.log)
    assert result.window == (500_000, 900_000)


def test_back_random_is_seeded() -> None:
    def targets(seed: int) -> list[int]:
        clock = VirtualClock()
        reader = ScriptedReader(clock, size=10**9, latency=0.1)
        res = StreamPlayer(
            reader, "f", _back_random(seed=seed), clock=clock, window=(0, 400_000)
        ).run()
        return [s.to_offset for s in res.seeks]

    assert targets(5) == targets(5)
    assert targets(5) != targets(6)


def test_back_random_short_window_halves_the_lead() -> None:
    clock = VirtualClock()
    reader = ScriptedReader(clock, size=10**9)
    result = StreamPlayer(reader, "f", _back_random(), clock=clock, window=(0, 20_000)).run()
    assert result.start_offset == 10_000
    assert all(s.to_offset < 10_000 for s in result.seeks)


def test_back_random_attributes_stalls_to_the_seek_they_follow() -> None:
    clock = VirtualClock()
    # Reads after the first 12 take 3 s each for one second of content: stalls follow.
    reader = ScriptedReader(clock, size=10**9, latency=lambda i: 3.0 if i >= 12 else 0.0)
    result = StreamPlayer(reader, "f", _back_random(), clock=clock, window=(0, 400_000)).run()
    assert result.seeks
    assert sum(s.underruns_after for s in result.seeks) <= len(result.underruns)
    for seek in result.seeks:
        assert seek.underrun_s_after >= 0
    # Stalls before the first seek belong to no seek.
    before = [u for u in result.underruns if u.at_s < result.seeks[0].at_s]
    assert sum(s.underruns_after for s in result.seeks) == len(result.underruns) - len(before)
