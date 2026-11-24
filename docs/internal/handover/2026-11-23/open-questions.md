# Open questions for the maintainer, in priority order

1. **Scheduling for 12 concurrent streams.**
   - The old scheduler gives each stream `min(stream_inflight, capacity/streams)` in flight with a 64 MiB window.
   - Two fair-share designs (WI-4497) were fairer on paper but halved real throughput.
   - How does RustyGet / NZBGet share connections across many concurrent downloads? Is there a design you'd recommend for many on-demand readers, where latency per article is about 1–1.8 s and fixed?
   - Evidence: performance-history.md; code: `crates/nzbvfs-engine/src/prefetch.rs`, `volume.rs`.
2. **Atlas for on-demand reads.**
   - Is `background_read(Raw)` with zero patience the intended entry point for many concurrent, latency-sensitive readers?
   - Is there a foreground raw-article API that keeps the `=ypart` extents? Atlas was the slowest of the three clients at 12 readers.
3. **a4f-nntp / RustyGet.**
   - a4f has the lowest per-article latency.
   - Would you take scheduling changes upstream (in RustyGet), so one pool serves 12+ readers fairly?
   - Is our async wrapper around the RustyGet code in a4f-nntp acceptable to you as a long-term home (see its `UPSTREAM.md`)?
4. **Provider latency.** Cold articles take about 1.0–1.8 s to first byte on every path; cached ones about 0.4–0.6 s.
   - Is that normal for Frugal?
   - Is there a way to get closer to the cached figure, such as server choice or keep-alive behaviour?
5. **nntp-proxy.**
   - Is hybrid the right mode for a client that only sends ARTICLE/BODY by message-id over long-lived connections?
   - Would you take automatic per-backend weighting by measured delivered rate, with failover tiers for articles the fast servers lack?
   - Would you take a per-backend total-transfer-time metric?
6. **Pipelining.** Do any Frugal servers serve pipelined commands concurrently? We saw time per article grow linearly with depth.
7. **HTTP/WebDAV plus rclone for the AIO app** (`docs/design/http-serving.md`). Any concerns with this serving model, or rclone defaults you'd recommend?
