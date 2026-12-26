#![allow(dead_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
//! Shared helpers of card A-7c-A's tests: the environment that logs every call
//! ([`disk::LogEnv`]) and the crash states a log allows ([`disk::Crash`]); the
//! independent open ([`judge`]); and the workload ([`work`]), a tree under
//! checkpoints whose state at every commit ts is known in advance.
//!
//! The judge is written from S-STORE alone. Of the crate it uses the merged open
//! rule, the merged WAL walk, the page check of §3.3 and the free set's reader;
//! it calls nothing of `nucleus_store::ckpt` or of the pool.

use nucleus_store::StoreError;
use nucleus_store::ckpt::{CommitSide, WalCut};
use nucleus_store::key::WalKey;
use nucleus_store::meta::{CHECKSUM_CRC32C, FORMAT_VERSION, Identity, Meta, Ref};

pub mod disk;
pub mod judge;
pub mod known;
pub mod work;

/// An error as text.
pub fn said<E: std::fmt::Debug>(e: E) -> String {
    format!("{e:?}")
}

/// Lock a test's mutex, recovering from poison.
pub fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Run `n` jobs on up to 8 threads and collect what they say.
pub fn in_parallel<T: Send>(n: usize, job: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    let out = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for _ in 0..n.min(8) {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if i >= n {
                        break;
                    }
                    let got = job(i);
                    lock(&out).push((i, got));
                }
            });
        }
    });
    let mut out = out.into_inner().unwrap();
    out.sort_by_key(|(i, _)| *i);
    out.into_iter().map(|(_, t)| t).collect()
}

/// A commit side with no commit.
pub struct Idle;

impl CommitSide for Idle {
    fn applied(&self) -> Result<u64, StoreError> {
        Ok(0)
    }
    fn cut(&self, _: u64) -> Result<WalCut, StoreError> {
        Ok(WalCut {
            ckpt_end: 0,
            ts_hi: 0,
            start: 0,
            start_prev: u64::MAX,
            start_prev_crc: 0,
        })
    }
    fn make_durable(&self, _: &WalCut) -> Result<u64, StoreError> {
        Ok(0)
    }
    fn recycle_below(&self, _: u64) -> Result<(), StoreError> {
        Ok(())
    }
}

/// A meta 0, for a checkpointer over a pool that no creation made.
pub fn meta_0() -> Meta {
    Meta {
        identity: Identity {
            format_version: FORMAT_VERSION,
            page_size: 4096,
            checksum_alg: CHECKSUM_CRC32C,
            wal_seg_size: 8 << 20,
            creation_uuid: [1; 16],
            key_check: WalKey::new([2; 16]).check(),
            wal_key: WalKey::new([2; 16]),
        },
        ckpt_id: 0,
        t: 0,
        gc_w: 0,
        epoch: 0,
        map_root: Ref {
            slot: 3,
            epoch: 0,
            crc: 0,
        },
        map_level: 1,
        free_root: Ref {
            slot: 4,
            epoch: 0,
            crc: 0,
        },
        dir_root: 1,
        next_lpid: 2,
        slot_count: 300,
        wal_start_lsn: 0,
        wal_start_prev: u64::MAX,
        wal_start_prev_crc: 0,
        wal_ckpt_end: 0,
        ts_ckpt_hi: 0,
        boot_id: 0,
    }
}
