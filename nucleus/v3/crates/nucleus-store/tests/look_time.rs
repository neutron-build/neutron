//! Card A-7d-W2: how long the look behind the valid end takes over 128 MiB through
//! `StdEnv`, by hand and in the card's Acceptance:
//! `cargo test --release -p nucleus-store --test look_time -- --ignored --nocapture`.
//! The files are in the page cache. A number counts only from a machine that does
//! nothing else, so the load average is printed beside it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

mod recover_support;

use std::time::{Duration, Instant};

use nucleus_env::{Env, File, OpenMode, StdEnv};
use nucleus_store::recover::look::{Looked, look};
use nucleus_store::wal::segment::segment_path;
use recover_support::{FILE, KEY, Rng, dir, reseal};

const SEG: u64 = 64 << 20;
/// The first LSN of the two segments. The low half of an `lsn` is small in both, so a
/// stamp that is made of the bytes of one passes for a distance.
const FIRST: u64 = 1 << 32;
const BOOT: u32 = 0;
const HEAD: usize = 57;

fn load() -> String {
    let all = std::fs::read_to_string("/proc/loadavg").unwrap_or_default();
    all.split(' ').take(3).collect::<Vec<_>>().join(" ")
}

/// The two segments in a new directory.
fn write(name: &str, segments: [Vec<u8>; 2]) -> StdEnv {
    let root = std::env::temp_dir().join(format!("look-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let env = StdEnv::new(&root).unwrap();
    env.create_dir(&dir().path()).unwrap();
    for (i, bytes) in (0..).zip(segments) {
        let path = segment_path(dir(), FIRST + i * SEG);
        let file = env.open(&path, OpenMode::CreateNew).unwrap();
        file.write_at(0, &bytes).unwrap();
        file.sync_all().unwrap();
    }
    env
}

fn remove(name: &str) {
    let root = std::env::temp_dir().join(format!("look-{name}-{}", std::process::id()));
    std::fs::remove_dir_all(root).unwrap();
}

/// The median of `n` looks from `end`, and what the last one said.
fn median(env: &StdEnv, end: u64, n: usize) -> (Duration, Looked) {
    let mut out = Looked::default();
    let mut times: Vec<Duration> = (0..n)
        .map(|_| {
            let t = Instant::now();
            out = look(env, dir(), SEG, end, BOOT, u64::MAX).unwrap();
            t.elapsed()
        })
        .collect();
    times.sort();
    (times[n / 2], out)
}

fn record(lsn: u64, len: usize, stamp: u32) -> Vec<u8> {
    let mut b = vec![0x5A; len];
    b[4..8].copy_from_slice(&(len as u32).to_le_bytes());
    b[12..20].copy_from_slice(&lsn.to_le_bytes());
    b[32..36].copy_from_slice(&stamp.to_le_bytes());
    b[36] = 1;
    b[37..41].copy_from_slice(&BOOT.to_le_bytes());
    reseal(&mut b, &FILE);
    b
}

/// Whole records of about 200 bytes, as a recycled segment holds them.
fn stale(first: u64) -> Vec<u8> {
    let mut r = Rng(first);
    let (old, mut out) = (first - 8 * SEG, Vec::with_capacity(SEG as usize));
    while out.len() + 260 < SEG as usize {
        let lsn = old + out.len() as u64;
        out.extend(record(lsn, 150 + r.below(100) as usize, 0));
    }
    out.resize(SEG as usize, 0);
    out
}

/// A header of its own place every `step` bytes, with a CRC that is wrong; the last
/// record of the segment is whole and a witness if `end`.
fn crafted(first: u64, step: u64, longest: bool, magic: bool, end: bool) -> Vec<u8> {
    let mut r = Rng(first);
    let mut b = vec![0; SEG as usize];
    for at in (0..SEG - 200).step_by(step as usize) {
        let (i, lsn) = (at as usize, first + at);
        b[i..i + 4].copy_from_slice(&KEY.marks(lsn).magic);
        b[i] ^= u8::from(!magic);
        let most = (SEG / 4).min(SEG - at);
        let len = if longest {
            most
        } else {
            HEAD as u64 + r.below(most - HEAD as u64 + 1)
        };
        b[i + 4..i + 8].copy_from_slice(&(len as u32).to_le_bytes());
        b[i + 12..i + 20].copy_from_slice(&lsn.to_le_bytes());
    }
    if end {
        let at = SEG as usize - 100;
        b[at..].copy_from_slice(&record(first + at as u64, 100, 0));
    }
    b
}

#[test]
// By hand: a measurement: in release, alone on the machine.
#[ignore]
fn the_time_of_a_look() {
    let mut wrong = Vec::new();
    let mut within = |name: &str, took: Duration, most: u64| {
        let ok = took <= Duration::from_millis(most);
        let word = if ok { "ok" } else { "TOO LONG" };
        println!("{name}: {word}, {took:?} of {most} ms, load {}", load());
        if !ok {
            wrong.push(name.to_string());
        }
    };

    let env = write("stale", [stale(FIRST), stale(FIRST + SEG)]);
    let (took, l) = median(&env, FIRST, 15);
    assert_eq!((l.witness, l.crc_bytes, l.held), (None, 0, 0));
    within("look over 128 MiB", took, 250);
    remove("stale");

    let zeros = || vec![0; SEG as usize];
    let env = write("zeros", [zeros(), zeros()]);
    let (took, _) = median(&env, FIRST, 15);
    println!("over 128 MiB of zeros: {took:?}, load {}", load());
    remove("zeros");

    // Without the key.
    let one = |first| crafted(first, 20, true, false, false);
    let env = write("keyless", [one(FIRST), one(FIRST + SEG)]);
    let (took, l) = median(&env, FIRST, 15);
    assert_eq!((l.witness, l.crc_bytes, l.held), (None, 0, 0));
    within("look over keyless 128 MiB", took, 500);
    remove("keyless");

    // With it. A witness at each segment's end makes the look ask after every header,
    // not only after those that a witness could have; so each segment has a look of
    // its own, and the two are added.
    let mut worst = Duration::ZERO;
    for (step, longest) in [(20, true), (20, false), (41, true), (41, false)] {
        let one = |first| crafted(first, step, longest, true, true);
        let env = write("crafted", [one(FIRST), one(FIRST + SEG)]);
        let mut sum = Duration::ZERO;
        let mut said = Looked::default();
        for first in [FIRST, FIRST + SEG] {
            let (took, l) = median(&env, first, 3);
            assert_eq!(l.witness.unwrap().lsn, first + SEG - 100);
            sum += took;
            said = l;
        }
        println!(
            "every {step} bytes, the longest len {longest}: {sum:?}, {} CRC bytes and {} held for \
             one segment, load {}",
            said.crc_bytes,
            said.held,
            load()
        );
        worst = worst.max(sum);
        remove("crafted");
    }
    within("look over crafted 128 MiB", worst, 3000);
    assert!(wrong.is_empty(), "{wrong:?}");
}
