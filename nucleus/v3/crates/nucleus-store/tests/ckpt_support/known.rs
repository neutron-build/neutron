//! What a log says about a cut, and what a crash there must leave (S-STORE §13,
//! §2.2, §4.4, §9.1).

use std::collections::BTreeMap;

use nucleus_store::ckpt::{CkptPoint, PAGE_FILE};
use nucleus_store::meta::Meta;

use super::disk::{Crash, Files, Keep, Note, Op};
use super::judge::{self, Tree};
use super::work::{BOOT, FANOUT, puts, replay};

/// What the log says about a cut: which metas an open may give, which commits
/// it must, and where in the checkpoint the cut lies.
#[derive(Debug, Clone, Default)]
pub struct Known {
    /// Every meta written so far, or being written.
    pub metas: BTreeMap<u64, Meta>,
    /// The newest meta an open must find, if the store exists.
    pub sure: Option<u64>,
    /// Whether a byte of the meta after it was written.
    pub begun: bool,
    /// The highest commit reported durable (two committers' reports may come in
    /// either order), and the last one appended.
    pub acked: u64,
    pub appended: u64,
    /// The last point passed.
    pub at: Option<CkptPoint>,
}

/// The place of a meta's copy (§2.2, §2.4), at 4096-byte pages.
fn is_meta_place(off: u64) -> bool {
    [4096, 8192, 1_048_576, 1_052_672].contains(&off)
}

impl Known {
    /// The next operation of the log happened.
    pub fn step(&mut self, op: &Op) {
        match op {
            Op::Write(1, off, _) if is_meta_place(*off) => self.begun = true,
            Op::Note(Note::Created(m)) => {
                self.metas.insert(m.ckpt_id, m.clone());
                self.sure = Some(m.ckpt_id);
                self.begun = false;
            }
            Op::Note(Note::Point(at, m)) => {
                self.at = Some(*at);
                match at {
                    CkptPoint::ImageSynced => {
                        self.metas.insert(m.ckpt_id, m.clone());
                    }
                    CkptPoint::MetaSynced => {
                        self.sure = Some(m.ckpt_id);
                        self.begun = false;
                    }
                    _ => {}
                }
            }
            Op::Note(Note::Returned(_)) => self.at = None,
            Op::Note(Note::Appended(ts)) => self.appended = *ts,
            Op::Note(Note::Acked(ts)) => self.acked = self.acked.max(*ts),
            _ => {}
        }
    }

    /// Open `files` and hold it to what is known. `whole` asks for the image
    /// before the opened one too, which no step may touch (§4.4).
    pub fn check(&self, files: &Files, oracle: &[Tree]) -> Result<(), String> {
        let (meta, previous) = match (judge::select(files), self.sure) {
            (Ok(open), _) => open,
            // I-CREATE-WHOLE: a page file that has its name opens.
            (Err(_), None) if !files.contains_key(PAGE_FILE) => return Ok(()),
            (Err(e), None) => return Err(format!("no open under the name: {e}")),
            (Err(e), Some(k)) => return Err(format!("no open, where meta {k} is durable: {e}")),
        };
        let k = meta.ckpt_id;
        let ok = match self.sure {
            Some(sure) => k == sure || (self.begun && k == sure + 1),
            None => self.begun && k <= 1,
        };
        if !ok {
            return Err(format!(
                "meta {k} opens, where {:?} is durable (begun: {})",
                self.sure, self.begun
            ));
        }
        if self.sure.is_some() && self.metas.get(&k) != Some(&meta) {
            return Err(format!("meta {k} is not the one written: {meta:?}"));
        }
        if self.sure == Some(k) && !self.begun {
            judge::both_copies(files, k)?;
        }
        if meta.boot_id != if k == 0 { 0 } else { BOOT } {
            return Err(format!("meta {k} is of boot {}", meta.boot_id));
        }
        self.recovers(files, &meta, oracle)?;
        // One generation behind: the image and the WAL of the meta before the
        // opened one are whole as well.
        // The creation's meta 0 is in no note.
        let known = k.checked_sub(1).and_then(|b| self.metas.get(&b));
        if let Some(before) = known.or(previous.as_ref()) {
            self.recovers(files, before, oracle)
                .map_err(|e| format!("the generation before: {e}"))?;
        }
        Ok(())
    }

    /// Meta `m`'s image and WAL give a state that lost no acknowledged commit.
    fn recovers(&self, files: &Files, m: &Meta, oracle: &[Tree]) -> Result<(), String> {
        let k = m.ckpt_id;
        let image = judge::image(files, m, FANOUT).map_err(|e| format!("image {k}: {e}"))?;
        let commits = judge::commits(files, m).map_err(|e| format!("meta {k}'s WAL: {e}"))?;
        // Commits at or below T are in the image; the others follow it.
        let after: Vec<u64> = commits.iter().copied().filter(|ts| *ts > m.t).collect();
        let end = m.t + after.len() as u64;
        if after != (m.t + 1..=end).collect::<Vec<_>>() {
            return Err(format!("after T = {} the WAL gives {after:?}", m.t));
        }
        if end < self.acked || end > self.appended {
            return Err(format!(
                "the recovery of meta {k} ends at {end}: {} was acknowledged, {} appended",
                self.acked, self.appended
            ));
        }
        // The image, with those replayed, is the state at the end: nothing of a
        // commit at or below T lacks in it, and nothing lies above the end.
        let mut tree = image.tree;
        after.iter().for_each(|ts| replay(&mut tree, *ts));
        if oracle.get(end as usize) != Some(&tree) {
            // Which commits' entries are too many, and which lack.
            let want = oracle.get(end as usize).ok_or("past the oracle")?;
            let of = |a: &Tree, b: &Tree| {
                (1..oracle.len() as u64)
                    .filter(|ts| {
                        puts(*ts)
                            .iter()
                            .any(|(k, v)| a.get(k) == Some(v) && b.get(k) != Some(v))
                    })
                    .collect::<Vec<_>>()
            };
            return Err(format!(
                "meta {k}, T = {}: not the state at {end}: too many of commits {:?}, too few of {:?}",
                m.t,
                of(&tree, want),
                of(want, &tree)
            ));
        }
        if m.ts_ckpt_hi < m.t || m.ts_ckpt_hi > end {
            return Err(format!("ts_ckpt_hi {} of meta {k}", m.ts_ckpt_hi));
        }
        Ok(())
    }
}

/// Hold a log to what is known at each cut that `at` picks and at its end, with
/// the unsynced operations all lost and, but at an ack, all kept: more on the
/// disk than an ack needs proves nothing about it.
pub fn check_log(
    ops: &[Op],
    oracle: &[Tree],
    at: impl Fn(usize, &Op) -> bool,
) -> Result<(), String> {
    let (mut crash, mut known) = (Crash::default(), Known::default());
    for (i, op) in ops.iter().enumerate() {
        crash.step(op);
        known.step(op);
        if i + 1 < ops.len() && !at(i, op) {
            continue;
        }
        let both = [Keep::None, Keep::All];
        let ack = matches!(op, Op::Note(Note::Acked(_))) && i + 1 < ops.len();
        for keep in both.into_iter().take(if ack { 1 } else { 2 }) {
            known
                .check(&crash.files(keep), oracle)
                .map_err(|e| format!("after {i}, {op:?}, {keep:?}: {e}"))?;
        }
    }
    Ok(())
}
