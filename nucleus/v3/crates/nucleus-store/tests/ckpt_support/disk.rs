//! The store's tests' logging disk: the testkit's
//! [`nucleus_store_testkit::disk`] (S-STORE §15, "Crash runs with more than one
//! thread"), with the notes of these tests. Card B-1c-F moved the disk there
//! from this file, so that the tests of another crate use the same one.
//!
//! What stays here, and why: [`Note`] names `CkptPoint` and `Meta`, types of
//! the store's `test-hooks` feature, which the testkit may not name; so do
//! the names the tests use, each the testkit's item with these notes; and the
//! rule that the tests depend on for [`Note::Began`] (card FLAKE-3): the
//! testkit asks whether the store has stopped and makes the note from
//! [`Began`] before the log's lock is taken.

use std::thread::ThreadId;

use nucleus_store::ckpt::CkptPoint;
use nucleus_store::meta::Meta;
use nucleus_store_testkit::disk;

// Each test binary takes what it needs of these; the rest is unused there.
#[allow(unused_imports)]
pub use disk::{Crash, Files, Keep, When};

/// What the workload says between two calls.
#[derive(Debug, Clone, PartialEq)]
pub enum Note {
    /// `create` returned: meta 1.
    Created(Meta),
    /// The checkpoint reached a point, with the meta as it stands.
    Point(CkptPoint, Meta),
    /// `checkpoint` returned this `ckpt_id`.
    Returned(u64),
    /// Commit `ts` is being appended: a crash may keep it.
    Appended(u64),
    /// The commits up to `ts` were reported durable.
    Acked(u64),
    /// A call that acts began ([`disk::LogEnv::begins`]): its name, whether
    /// the store had stopped then, and the thread that made it.
    Began(&'static str, bool, ThreadId),
}

impl From<disk::Began> for Note {
    fn from(b: disk::Began) -> Note {
        Note::Began(b.op, b.stopped, b.thread)
    }
}

pub type Op = disk::Op<Note>;
pub type LogEnv = disk::LogEnv<Note>;
pub type LogFile = disk::LogFile<Note>;

/// [`disk::disk`], with these notes.
pub fn disk(files: &Files) -> LogEnv {
    disk::disk(files)
}
