//! WI-4531 design step 1: benchmark spike for streamed PAR2 repair.
//!
//! Drives par-rs's `StreamingSliceAssembler` / `SyndromeBank` (the pinned rev) over a synthetic
//! PAR2 set that is generated on the fly (nothing the size of the release is ever held in
//! memory), with some blocks missing, and checks:
//!
//! * the repaired bytes equal the original bytes,
//! * peak RSS of the streamed repair stays under the design budget `(t + W + G) * B`,
//! * CPU time per GiB and throughput of the fold (the single-threaded `fold_verified` path),
//! * how the fold scales when the tracked exponents are sharded over 1..=4 threads (what a
//!   `fold_verified_par` in par-rs would do).
//!
//! Test and bench code only. It is `#[ignore]`d; run it in release mode:
//!
//! ```text
//! CARGO_TARGET_DIR=$HOME/target cargo test --release -p nzbvfs-engine \
//!     --test streamed_repair_bench -- --ignored --nocapture
//! ```
//!
//! Knobs (environment): `BENCH_GIB` (data size, default 2), `BENCH_BLOCK_KIB` (PAR2 block size,
//! default 1024), `BENCH_MISSING` (damaged blocks, default 50), `BENCH_ARTICLE` (decoded article
//! bytes, default 716800), `BENCH_TMP` (directory for the recovery file, default the system
//! temp dir), `BENCH_SCALE_SLICES` (slices folded in the thread-scaling run, default 256).

use md5::{Digest, Md5};
use par_rs::gf16::input_constant_logs;
use par_rs::gf16::simd::Kernel;
use par_rs::packet::SliceChecksum;
use par_rs::reed_solomon::{Engine, EngineConfig, InputKind, InputReader, InputSpec};
use par_rs::stream::{FileLayout, StreamingSliceAssembler, SyndromeBank};
use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::os::unix::fs::FileExt;
use std::time::Instant;

const GIB: f64 = (1u64 << 30) as f64;
const MIB: usize = 1 << 20;
/// Fetch window assumed by the design (in-flight articles / staged slices).
const WINDOW: usize = 16;
/// Slices solved per `solve_selected_slices` call (bounds the output buffers).
const SOLVE_GROUP: usize = 16;
const NFILES: usize = 4;

fn env_f64(name: &str, default: f64) -> f64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Counter-based generator, so any byte range of any slice can be produced independently.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Bytes `[offset, offset + buf.len())` of slice `idx` of file `file`; zero from `valid` on.
fn fill(file: usize, idx: usize, valid: usize, offset: usize, buf: &mut [u8]) {
    let seed = ((file as u64 + 1) << 48) ^ ((idx as u64) << 8);
    for (i, b) in buf.iter_mut().enumerate() {
        let pos = offset + i;
        *b = if pos < valid {
            (mix(seed ^ (pos as u64 >> 3)) >> ((pos & 7) * 8)) as u8
        } else {
            0
        };
    }
}

/// Faster fill for whole 8-byte-aligned runs (the checksum pass touches every byte).
fn fill_fast(file: usize, idx: usize, valid: usize, buf: &mut [u8]) {
    let seed = ((file as u64 + 1) << 48) ^ ((idx as u64) << 8);
    let full = valid.min(buf.len()) / 8;
    for (w, chunk) in buf.as_chunks_mut::<8>().0.iter_mut().take(full).enumerate() {
        *chunk = mix(seed ^ w as u64).to_le_bytes();
    }
    let done = full * 8;
    fill(file, idx, valid, done, &mut buf[done..]);
}

struct Geometry {
    block: usize,
    sizes: [u64; NFILES],
    /// First global slice of each file (files are in id order).
    first: [usize; NFILES],
    total: usize,
}

impl Geometry {
    fn new(gib: f64, block: usize) -> Self {
        let per = (gib * GIB / NFILES as f64) as u64;
        // Ragged tails so the zero-padded last slice of a file is exercised.
        let sizes = [per, per, per - 123_457, per - 300_001];
        let mut first = [0usize; NFILES];
        let mut total = 0usize;
        for (f, &s) in sizes.iter().enumerate() {
            first[f] = total;
            total += s.div_ceil(block as u64) as usize;
        }
        Self {
            block,
            sizes,
            first,
            total,
        }
    }

    fn slices(&self, f: usize) -> usize {
        self.sizes[f].div_ceil(self.block as u64) as usize
    }

    fn locate(&self, global: usize) -> (usize, usize) {
        let f = (0..NFILES)
            .rev()
            .find(|&f| global >= self.first[f])
            .unwrap();
        (f, global - self.first[f])
    }

    fn valid(&self, f: usize, idx: usize) -> usize {
        (self.sizes[f] - (idx * self.block) as u64).min(self.block as u64) as usize
    }

    fn data_bytes(&self) -> u64 {
        self.sizes.iter().sum()
    }
}

struct Synthetic<'a>(&'a Geometry);

impl InputReader for Synthetic<'_> {
    fn read_input(&self, source: usize, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let (f, idx) = self.0.locate(source);
        fill(f, idx, self.0.valid(f, idx), offset as usize, buf);
        Ok(())
    }
}

fn proc_kib(key: &str) -> u64 {
    let s = fs::read_to_string("/proc/self/status").unwrap();
    s.lines()
        .find(|l| l.starts_with(key))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// Reset the kernel's RSS high-water mark so `VmHWM` measures one phase.
fn reset_hwm() {
    fs::write("/proc/self/clear_refs", "5")
        .expect("cannot reset VmHWM via /proc/self/clear_refs; peak RSS cannot be measured");
}

/// Process CPU seconds (user + system) from `/proc/self/stat`.
fn cpu_secs() -> f64 {
    let s = fs::read_to_string("/proc/self/stat").unwrap();
    let rest = &s[s.rfind(')').unwrap() + 2..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    // After the comm field: state is f[0]; utime and stime are fields 14 and 15 overall.
    let (u, k): (f64, f64) = (f[11].parse().unwrap(), f[12].parse().unwrap());
    (u + k) / 100.0
}

fn checksums(geo: &Geometry, f: usize) -> Vec<SliceChecksum> {
    let mut buf = vec![0u8; geo.block];
    (0..geo.slices(f))
        .map(|i| {
            fill_fast(f, i, geo.valid(f, i), &mut buf);
            SliceChecksum {
                md5: Md5::digest(&buf).into(),
                crc32: crc32fast::hash(&buf),
            }
        })
        .collect()
}

/// `count` distinct damaged global slices, spread over the set.
fn damaged_set(geo: &Geometry, count: usize) -> BTreeSet<usize> {
    let mut set = BTreeSet::new();
    let mut k = 0usize;
    while set.len() < count {
        let g = (k * geo.total / count + (k * 13) % 5 + k / count).min(geo.total - 1);
        set.insert(g);
        k += 1;
    }
    set
}

#[test]
#[ignore = "benchmark; run with --release -- --ignored --nocapture"]
fn streamed_repair_memory_and_throughput() {
    let gib = env_f64("BENCH_GIB", 2.0);
    let block = env_f64("BENCH_BLOCK_KIB", 1024.0) as usize * 1024;
    let missing = env_f64("BENCH_MISSING", 50.0) as usize;
    let article = env_f64("BENCH_ARTICLE", 716_800.0) as usize;
    let kernel = Kernel::detect();
    let geo = Geometry::new(gib, block);
    assert!(geo.total <= 32768, "PAR2 allows at most 32768 slices");
    // Exponents tracked: the design's t = unknown estimate + 8.
    let t = missing + 8;
    let exps: Vec<u32> = (0..t as u32).collect();
    let damaged = damaged_set(&geo, missing);
    println!(
        "set: {:.2} GiB in {NFILES} files, {} slices of {} KiB, {} damaged, t={t} exponents, \
         article {article} B, {} CPUs",
        geo.data_bytes() as f64 / GIB,
        geo.total,
        block / 1024,
        damaged.len(),
        std::thread::available_parallelism().map_or(1, usize::from),
    );

    // ---- Setup (not measured): IFSC checksums and recovery blocks, from synthetic data. ----
    let t0 = Instant::now();
    let layouts: Vec<FileLayout> = std::thread::scope(|s| {
        let hs: Vec<_> = (0..NFILES)
            .map(|f| {
                let geo = &geo;
                s.spawn(move || FileLayout {
                    file_id: [f as u8 + 1; 16],
                    size: geo.sizes[f],
                    slices: checksums(geo, f),
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    println!("setup: checksums {:.1}s", t0.elapsed().as_secs_f64());

    let t0 = Instant::now();
    let dir = match std::env::var("BENCH_TMP") {
        Ok(d) => tempfile::tempdir_in(d).unwrap(),
        Err(_) => tempfile::tempdir().unwrap(),
    };
    let rec_path = dir.path().join("recovery.bin");
    let rec_file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&rec_path)
        .unwrap();
    rec_file.set_len((t * block) as u64).unwrap();
    {
        let logs = input_constant_logs(geo.total).unwrap();
        let specs: Vec<InputSpec> = logs
            .iter()
            .enumerate()
            .map(|(i, &l)| InputSpec {
                kind: InputKind::Data { logbase: l },
                source: i,
            })
            .collect();
        let engine = Engine {
            slice_size: block as u64,
            inputs: &specs,
            output_exponents: &exps,
            post_transform: None,
            config: EngineConfig::default(),
            kernel,
        };
        let mut sink = |out: usize, off: u64, data: &[u8]| -> io::Result<()> {
            rec_file.write_all_at(data, (out * block) as u64 + off)
        };
        engine
            .run(&Synthetic(&geo), &mut sink, None, &mut |_, _, _, _| {})
            .expect("generate recovery blocks");
    }
    println!("setup: recovery blocks {:.1}s", t0.elapsed().as_secs_f64());

    // ---- Measured: the streamed repair. ----
    let mut asm = StreamingSliceAssembler::new(block, layouts, &exps, kernel, WINDOW * block)
        .expect("assembler");
    for (f, l) in asm.files().iter().enumerate() {
        assert_eq!(
            l.file_id,
            [f as u8 + 1; 16],
            "file-id order differs from the harness"
        );
    }
    reset_hwm();
    let rss_before = proc_kib("VmRSS:") * 1024;
    let cpu0 = cpu_secs();
    let wall0 = Instant::now();
    let (mut t_push, mut t_gen) = (0f64, 0f64);

    // Recovery first, one block at a time.
    let mut rbuf = vec![0u8; block];
    let t1 = Instant::now();
    for e in 0..t {
        rec_file
            .read_exact_at(&mut rbuf, (e * block) as u64)
            .unwrap();
        asm.push_recovery(e as u32, &rbuf).unwrap();
    }
    t_push += t1.elapsed().as_secs_f64();
    drop(rbuf);

    // Data: articles of `article` bytes in file order, minus the damaged slices' ranges.
    let mut abuf = vec![0u8; article];
    let mut pushed = 0u64;
    for f in 0..NFILES {
        let id = [f as u8 + 1; 16];
        let size = geo.sizes[f];
        let mut off = 0u64;
        while off < size {
            let end = (off + article as u64).min(size);
            let mut cursor = off;
            let first = (off / block as u64) as usize;
            let last = ((end - 1) / block as u64) as usize;
            for si in first..=last {
                if !damaged.contains(&(geo.first[f] + si)) {
                    continue;
                }
                let (ds, de) = ((si * block) as u64, (((si + 1) * block) as u64).min(size));
                let (a, b) = (ds.max(off), de.min(end));
                if cursor < a {
                    push_range(
                        &geo,
                        &mut asm,
                        &mut abuf,
                        f,
                        &id,
                        cursor,
                        a,
                        &mut t_gen,
                        &mut t_push,
                    );
                    pushed += a - cursor;
                }
                asm.mark_range_damaged(&id, a, b - a);
                cursor = b;
            }
            if cursor < end {
                push_range(
                    &geo,
                    &mut asm,
                    &mut abuf,
                    f,
                    &id,
                    cursor,
                    end,
                    &mut t_gen,
                    &mut t_push,
                );
                pushed += end - cursor;
            }
            off = end;
        }
    }
    drop(abuf);
    assert!(asm.can_solve_now(), "damage exceeds the tracked parity");
    let want: BTreeSet<usize> = asm.damaged_slices().into_iter().collect();
    assert_eq!(
        want, damaged,
        "assembler damaged set differs from the injected one"
    );
    assert!(asm.pending_slices().is_empty(), "slices left pending");

    // Solve in groups and verify every repaired byte against the generator.
    let t1 = Instant::now();
    let mut repaired = 0usize;
    let list: Vec<usize> = want.iter().copied().collect();
    for group in list.chunks(SOLVE_GROUP) {
        let solved = asm.solve_selected_slices(group).expect("solve");
        assert_eq!(solved.len(), group.len());
        let mut expect = vec![0u8; block];
        for (g, data) in &solved {
            let (f, idx) = geo.locate(*g);
            fill_fast(f, idx, geo.valid(f, idx), &mut expect);
            assert!(
                *data == expect,
                "repaired slice {g} (file {f}, slice {idx}) differs"
            );
            repaired += 1;
        }
    }
    let t_solve = t1.elapsed().as_secs_f64();
    let wall = wall0.elapsed().as_secs_f64();
    let cpu = cpu_secs() - cpu0;
    let peak = proc_kib("VmHWM:") * 1024;
    assert_eq!(repaired, missing);

    let folded_gib = (geo.data_bytes() - (missing * block) as u64) as f64 / GIB;
    let budget = ((t + WINDOW + SOLVE_GROUP) * block) as f64;
    let growth = peak.saturating_sub(rss_before) as f64;
    println!("--- streamed repair (single-threaded fold_verified) ---");
    println!("repaired {repaired}/{missing} slices, bytes verified");
    println!(
        "peak RSS {:.0} MiB (RSS before {:.0} MiB, growth {:.0} MiB); design budget (t+W+G)*B = {:.0} MiB",
        peak as f64 / MIB as f64,
        rss_before as f64 / MIB as f64,
        growth / MIB as f64,
        budget / MIB as f64
    );
    println!(
        "wall {wall:.1}s, process CPU {cpu:.1}s; assembler push {t_push:.1}s, data generation {t_gen:.1}s, solve {t_solve:.2}s",
    );
    println!(
        "fold: {:.2} CPU-s/GiB, {:.2} GiB/s over {:.2} GiB folded x {t} exponents ({:.2} GiB/s per exponent)",
        t_push / folded_gib,
        folded_gib / t_push,
        folded_gib,
        folded_gib / t_push * t as f64,
    );
    println!("data pushed {:.2} GiB", pushed as f64 / GIB);
    println!(
        "scale to 20 GiB at this t: fold {:.1} min on one thread",
        20.0 / (folded_gib / t_push) / 60.0
    );
    assert!(
        growth <= budget * 1.10 + (16 * MIB) as f64,
        "streamed repair grew RSS by {:.0} MiB, over the {:.0} MiB budget (+10% +16 MiB)",
        growth / MIB as f64,
        budget / MIB as f64
    );

    // ---- Fold scaling: exponents sharded over threads (what `fold_verified_par` would do). ----
    let n = env_f64("BENCH_SCALE_SLICES", 256.0) as usize;
    let n = n.min(geo.total);
    let distinct = 16.min(n);
    let bufs: Vec<Vec<u8>> = (0..distinct)
        .map(|i| {
            let mut b = vec![0u8; block];
            fill_fast(0, i, block, &mut b);
            b
        })
        .collect();
    println!("--- fold scaling: {n} slices x {t} exponents, exponents sharded over T threads ---");
    for threads in 1..=4usize {
        let mut banks: Vec<SyndromeBank> = (0..threads)
            .map(|k| {
                let shard: Vec<u32> = exps.iter().copied().skip(k).step_by(threads).collect();
                SyndromeBank::new(block, n, &shard, kernel).unwrap()
            })
            .collect();
        let cpu0 = cpu_secs();
        let t1 = Instant::now();
        std::thread::scope(|s| {
            for bank in banks.iter_mut() {
                let bufs = &bufs;
                s.spawn(move || {
                    for g in 0..n {
                        bank.fold_verified(g, &bufs[g % bufs.len()]).unwrap();
                    }
                });
            }
        });
        let wall = t1.elapsed().as_secs_f64();
        let cpu = cpu_secs() - cpu0;
        let g = n as f64 * block as f64 / GIB;
        println!(
            "threads={threads}: {:.2} GiB/s ({wall:.2}s wall, {cpu:.2} CPU-s, {:.2} CPU-s/GiB)",
            g / wall,
            cpu / g
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn push_range(
    geo: &Geometry,
    asm: &mut StreamingSliceAssembler,
    abuf: &mut [u8],
    f: usize,
    id: &[u8; 16],
    start: u64,
    end: u64,
    t_gen: &mut f64,
    t_push: &mut f64,
) {
    let len = (end - start) as usize;
    let t = Instant::now();
    // Fill slice by slice so the bytes are exactly those the checksums were computed over.
    let mut pos = start;
    while pos < end {
        let idx = (pos / geo.block as u64) as usize;
        let slice_start = (idx * geo.block) as u64;
        let seg_end = (slice_start + geo.block as u64).min(end);
        let in_slice = (pos - slice_start) as usize;
        let n = (seg_end - pos) as usize;
        let o = (pos - start) as usize;
        fill(f, idx, geo.valid(f, idx), in_slice, &mut abuf[o..o + n]);
        pos = seg_end;
    }
    *t_gen += t.elapsed().as_secs_f64();
    let t = Instant::now();
    asm.push_chunk(id, start, &abuf[..len]).unwrap();
    *t_push += t.elapsed().as_secs_f64();
}
