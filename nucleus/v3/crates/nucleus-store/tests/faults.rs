//! The fail-stop sweep (card A-4a-D, Work 3; S-STORE §9.2 I-FAIL-STOP). It
//! replaces the seed's T-ATOMIC fault sweep (`tests/faults.rs` of cards X-0-F2
//! and A-0): under §9.2 a failed operation is not undone, it stops the
//! store, so the oracle is no longer "the tree is as it was" but "the mark is
//! made, every later call answers it and nothing more is written".
//!
//! Workload W runs on a fresh store (4096 bytes, 34 frames, fanout 4): 192
//! inserts in a shuffled order, of entries whose user keys share a 300-byte
//! prefix (so separators are long and an inner page holds about eleven) with
//! 300–600-byte values, and a `get` of an earlier entry after every second
//! insert. The tree outgrows the pool in the second half of W, where the
//! pool is full and most operations read a cold page or write a dirty victim.
//! W is card A-4a-D Work 3's workload with four times its inserts. The
//! card's own W (48 inserts; `card_workload`) reaches height 3 there too, but
//! makes no device call in this build: its 17 pages and 5 MapLeafs all stay
//! resident in 34 frames, so `R = Wc = 0` and a sweep over it would be
//! empty. Every sweep first runs the card's W and asserts the height the
//! card asserts; this is reported to the card's author, who re-pins W.
//! A clean run counts W's `read_at` calls `R` and `write_at` calls `Wc`. Then:
//!
//! - `fault_sweep_read_error`: a run of W for every `N` in `1..=R` whose
//!   `N`-th `read_at` fails (58030). The operation it fails in answers `Env`.
//!   An insert's read is a restart's load (of a cold page or MapLeaf, or the
//!   allocation arm's), made inside the gated operation: the store is
//!   poisoned, the next insert, `get` and `seek_ge` each answer `Stopped`, and
//!   `write_at` is never called again. A `get` is a client read: nothing is
//!   poisoned, the rest of W runs to the clean run's answers, and the walk,
//!   `check()` and `leak_check` pass at the end.
//! - `fault_sweep_read_corrupt`: the same with byte 100 of the `N`-th read
//!   flipped, which fails §3.3 (`Corrupt`, XX001), classified alike.
//! - `fault_sweep_write_error`: a run for every `N` in `1..=Wc` whose `N`-th
//!   `write_at` fails. Every write is a dirty eviction, a gated operation
//!   whatever operation it runs in (§5.6, §9.2): the store is poisoned in
//!   every case, the operation answers `Env`, and nothing more is written.
//! - `no_lpid_leak_small_values`: the seed's leak oracle (X-0-F2) on a long
//!   small-value run, without the seed's flush-and-reopen leg, which has no
//!   counterpart before card A-7d's open.
//!
//! Mutants: INSERT-ERR-NO-POISON and RESTART-ERR-NO-POISON (an `N` in an
//! insert), READ-POISONS (an `N` in a `get`: both read sweeps), EVICT-WRITE-
//! ERR-UNMARKED (the write sweep), RESERVE-OVER (`no_lpid_leak_small_values`,
//! through `leak_check`). The seed's `fault_sweep_allocate` is retired: LPID
//! allocation reads and writes no device (card A-3c Work 5), so the read and
//! write sweeps cover every device fault a split meets. The seed's
//! `faults_pool_starved_mid_split` is retired: at or above §5.4's minimum a
//! pool never starves, and below it the open is refused (`t_pool_minimum`,
//! card A-3b). `fault_sweep_read` and `fault_sweep_write` are succeeded by
//! the two read sweeps and the write sweep. Every insert passes `w = 0`.

mod btree_support;

use std::collections::BTreeMap;

use btree_support::{FANOUT, TreeFile, f_min, leak_check, live, store, tomb, walk};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::btree::Inserted;
use nucleus_store::buf::Pool;
use nucleus_store::entry;
use nucleus_store::poison::Sqlstate;

/// The page size of every store here.
const PS: u32 = 4096;

/// The frames of every store: `F_min(1)` at the build's height floor.
const FRAMES: u32 = 34;

/// The inserts of W, the workload the sweeps run: card A-4a-D Work 3's 48
/// make no device call at all in this build (17 pages and 5 MapLeafs, all
/// resident in 34 frames), so W has four times as many, the count at which
/// the pool is full from the second half of W on and most operations there
/// read or write.
const INSERTS: u64 = 192;

/// The inserts of the card's W (card A-4a-D Work 3), whose height the card
/// asserts and whose device calls it expects and this build does not make.
const CARD_INSERTS: u64 = 48;

/// The prefix every user key of W shares.
const PREFIX: usize = 300;

/// The ts of every entry.
const TS: u64 = 2;

/// W's values: `VALUE_MIN..VALUE_MIN + VALUE_SPAN` bytes.
const VALUE_MIN: u64 = 300;
const VALUE_SPAN: u64 = 301;

/// The seeds of the generators: fixed, so a failure replays.
const SEED: u64 = 0x4A4D_F00D_0000_0001;
const SMALL_SEED: u64 = 0x5EED_0C2A;

/// The small-value run: its inserts, their user keys' and values' bytes.
const SMALL_INSERTS: u64 = 12_000;
const SMALL_KEY: usize = 16;
const SMALL_VALUE: usize = 16;

/// Deterministic splitmix64.
struct Sm(u64);

impl Sm {
    /// A new stream from a seed.
    fn new(seed: u64) -> Self {
        Sm(seed)
    }

    /// The next value in the stream.
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `n`.
    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }

    /// `len` random bytes.
    fn bytes(&mut self, len: u64) -> Vec<u8> {
        (0..len).map(|_| self.next_u64() as u8).collect()
    }
}

/// Fisher–Yates with the stream.
fn shuffle(keys: &mut [u64], rng: &mut Sm) {
    for i in (1..keys.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        keys.swap(i, j);
    }
}

/// An `Invalid` error with `what`: the form a fixture's own refusals take.
fn invalid(what: &str) -> StoreError {
    StoreError::Invalid(what.to_string())
}

/// An error as text.
fn said<E: std::fmt::Debug>(e: E) -> String {
    format!("{e:?}")
}

/// One operation of W.
#[derive(Debug, Clone)]
enum Op {
    /// An insert of an entry new to the tree.
    Insert {
        /// The entry key.
        key: Vec<u8>,
        /// The entry value.
        value: Vec<u8>,
    },
    /// A `get` of an entry an earlier insert wrote.
    Get {
        /// The entry key.
        key: Vec<u8>,
        /// The value the insert wrote.
        value: Vec<u8>,
    },
}

/// What one call answered.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Answer {
    /// An insert: `Ok(Inserted::New)`.
    New,
    /// A `get`: `Ok(Some(value))`.
    Found(Vec<u8>),
    /// A `seek_ge`: an entry.
    Sought,
    /// The call's own error: its class and its text.
    Failed(Sqlstate, String),
    /// `Stopped(class)`.
    Stopped(Sqlstate),
}

/// How a call's result reached its caller.
fn answered(result: Result<Answer, StoreError>) -> Answer {
    match result {
        Ok(answer) => answer,
        Err(StoreError::Stopped(class)) => Answer::Stopped(class),
        Err(e) => Answer::Failed(e.sqlstate(), said(e)),
    }
}

/// W: `inserts` inserts in the generator's order, and a `get` of an entry
/// inserted before it after every second insert.
fn workload(inserts: u64) -> Result<Vec<Op>, StoreError> {
    let mut rng = Sm::new(SEED);
    let mut order: Vec<u64> = (0..inserts).collect();
    shuffle(&mut order, &mut rng);
    let mut ops: Vec<Op> = Vec::with_capacity(inserts as usize * 3 / 2);
    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(inserts as usize);
    for (i, n) in order.into_iter().enumerate() {
        let mut user = vec![0x41; PREFIX];
        user.extend_from_slice(&n.to_be_bytes());
        let len = VALUE_MIN + rng.below(VALUE_SPAN);
        let value = live(&rng.bytes(len))?;
        let key = entry::entry_key(&user, TS);
        ops.push(Op::Insert {
            key: key.clone(),
            value: value.clone(),
        });
        if i.is_multiple_of(2) && i > 0 {
            // After the second, fourth, ... insert: an entry written before.
            let (key, value) = entries
                .get(rng.below(entries.len() as u64) as usize)
                .ok_or_else(|| invalid("an entry of W"))?
                .clone();
            ops.push(Op::Get { key, value });
        }
        entries.push((key, value));
    }
    Ok(ops)
}

/// The model of W after its last op: every entry key to its value.
fn model_of(ops: &[Op]) -> BTreeMap<Vec<u8>, Vec<u8>> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Insert { key, value } => Some((key.clone(), value.clone())),
            Op::Get { .. } => None,
        })
        .collect()
}

/// What a run of W recorded, op by op.
#[derive(Debug, Default)]
struct Record {
    /// Each op's answer.
    answers: Vec<Answer>,
    /// For each op, W's `read_at` calls before and after it.
    reads: Vec<(u64, u64)>,
    /// For each op, W's `write_at` calls before and after it.
    writes: Vec<(u64, u64)>,
    /// The poison class after each op.
    marks: Vec<Option<Sqlstate>>,
    /// The first `seek_ge` made after the store was marked, if it was.
    seek: Option<Answer>,
}

impl Record {
    /// W's `read_at` and `write_at` calls in all.
    fn totals(&self) -> (u64, u64) {
        let last = self.reads.len().saturating_sub(1);
        (
            self.reads.get(last).map_or(0, |r| r.1),
            self.writes.get(last).map_or(0, |w| w.1),
        )
    }

    /// The op during which W's `n`-th `read_at` was made, and the op during
    /// which its `n`-th `write_at` was made.
    fn op_of(&self, n: u64) -> (Option<usize>, Option<usize>) {
        let within = |spans: &[(u64, u64)]| {
            spans
                .iter()
                .position(|(before, after)| *before < n && n <= *after)
        };
        (within(&self.reads), within(&self.writes))
    }

    /// How many `read_at` calls the inserts made, and the gets.
    fn reads_by_kind(&self, ops: &[Op]) -> (u64, u64) {
        let mut by = (0u64, 0u64);
        for (op, (before, after)) in ops.iter().zip(&self.reads) {
            match op {
                Op::Insert { .. } => by.0 += after - before,
                Op::Get { .. } => by.1 += after - before,
            }
        }
        by
    }
}

/// One run of W: its store and what it recorded.
struct Run {
    /// The pool.
    pool: Pool<TreeFile>,
    /// The tree's root LPID.
    root: u64,
    /// The file's `read_at` and `write_at` counts before W's first op.
    base: (u64, u64),
    /// What the run recorded.
    record: Record,
}

/// W's ops on a fresh store, with `arm` to arm a fault on the file before
/// the first op. After an op that leaves the store marked, one `seek_ge` is
/// made and recorded, as the next read a caller would make.
fn run(ops: &[Op], arm: impl FnOnce(&TreeFile)) -> Result<Run, StoreError> {
    let (file, pool) = store(PS, FRAMES, FANOUT, 1)?;
    let tree = BTree::create(&pool)?;
    let root = tree.root();
    arm(&file);
    let base = (file.reads(), file.writes());
    let mut record = Record::default();
    for op in ops {
        let before = (file.reads() - base.0, file.writes() - base.1);
        let answer = match op {
            Op::Insert { key, value } => answered(tree.insert(key, value, 0).map(|_| Answer::New)),
            Op::Get { key, .. } => answered(tree.get(key).and_then(|found| match found {
                Some(value) => Ok(Answer::Found(value)),
                None => Err(invalid("a get of an inserted entry found none")),
            })),
        };
        if pool.poison().class().is_some() && record.seek.is_none() {
            record.seek = Some(answered(tree.seek_ge(&[]).map(|_| Answer::Sought)));
        }
        record.answers.push(answer);
        record.marks.push(pool.poison().class());
        record.reads.push((before.0, file.reads() - base.0));
        record.writes.push((before.1, file.writes() - base.1));
    }
    Ok(Run {
        pool,
        root,
        base,
        record,
    })
}

/// The end-of-run oracle of a run whose store is not marked: the walk equals
/// the model, `check()` passes, `leak_check` passes and nothing is marked.
fn intact(run: &Run, model: &BTreeMap<Vec<u8>, Vec<u8>>) -> Result<(), String> {
    let tree = BTree::at(&run.pool, run.root);
    let got = walk(&tree, model.len() + 1).map_err(said)?;
    let want: Vec<(Vec<u8>, Vec<u8>)> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    if got != want {
        return Err(format!(
            "the walk holds {} entries where the model holds {}",
            got.len(),
            want.len()
        ));
    }
    tree.check().map_err(|e| format!("check(): {e}"))?;
    leak_check(&run.pool, std::slice::from_ref(&tree)).map_err(said)?;
    if let Some(class) = run.pool.poison().class() {
        return Err(format!("the store is marked {class:?}"));
    }
    Ok(())
}

/// A clean run of W with the tree's height after it: every op answered as
/// the model says, nothing was marked and the end-of-run oracle holds.
struct Clean {
    /// The run.
    run: Run,
    /// The tree's height after W.
    height: usize,
    /// The tree's pages after W.
    pages: usize,
}

/// The clean run of W.
fn clean(ops: &[Op], model: &BTreeMap<Vec<u8>, Vec<u8>>) -> Result<Clean, String> {
    let run = run(ops, |_| {}).map_err(said)?;
    for (i, (op, answer)) in ops.iter().zip(&run.record.answers).enumerate() {
        let want = match op {
            Op::Insert { .. } => Answer::New,
            Op::Get { value, .. } => Answer::Found(value.clone()),
        };
        if *answer != want {
            return Err(format!(
                "op {i}: {answer:?} where the clean run answers {want:?}"
            ));
        }
    }
    if run.record.marks.iter().any(Option::is_some) || run.record.seek.is_some() {
        return Err("the clean run marked the store".to_string());
    }
    intact(&run, model).map_err(|e| format!("the clean run: {e}"))?;
    let stats = BTree::at(&run.pool, run.root)
        .check()
        .map_err(|e| format!("check() after W: {e}"))?;
    Ok(Clean {
        run,
        height: stats.height,
        pages: stats.pages,
    })
}

/// The shape the sweeps need of the clean run: the tree is three levels high,
/// W reads and writes, and both kinds of op read. Answers W's `read_at` and
/// `write_at` counts.
fn clean_shape(clean: &Clean, ops: &[Op]) -> Result<(u64, u64), String> {
    if clean.height != 3 {
        return Err(format!(
            "the clean run's tree is {} levels high, not 3",
            clean.height
        ));
    }
    let (reads, writes) = clean.run.record.totals();
    if reads == 0 || writes == 0 {
        return Err(format!(
            "W made {reads} read_at and {writes} write_at calls"
        ));
    }
    let (in_inserts, in_gets) = clean.run.record.reads_by_kind(ops);
    if in_inserts == 0 || in_gets == 0 {
        return Err(format!(
            "W's reads: {in_inserts} in inserts and {in_gets} in gets, and the sweeps need both"
        ));
    }
    eprintln!(
        "W ({INSERTS} inserts): height {}, {} pages, R = {reads} ({in_inserts} in inserts, \
         {in_gets} in gets), Wc = {writes}",
        clean.height, clean.pages
    );
    Ok((reads, writes))
}

/// The oracle of a run whose fault landed in op `at` with class `class`:
/// every op before it answered as the clean run's, and it answered the
/// fault's own error.
fn fault_landed(
    clean: &Run,
    run: &Run,
    at: usize,
    class: Sqlstate,
    text: &str,
) -> Result<(), String> {
    for i in 0..at {
        if run.record.answers.get(i) != clean.record.answers.get(i) {
            return Err(format!(
                "op {i} before the fault answered {:?} where the clean run answers {:?}",
                run.record.answers.get(i),
                clean.record.answers.get(i)
            ));
        }
    }
    match run.record.answers.get(at) {
        Some(Answer::Failed(found, message)) if *found == class && message.starts_with(text) => {}
        other => {
            return Err(format!(
                "op {at} answered {other:?} where the fault's own error {text} was due"
            ));
        }
    }
    Ok(())
}

/// The oracle of a poisoned run from op `at` on: every later op answers
/// `Stopped(class)`, the `seek_ge` after the mark answers `Stopped(class)`,
/// the mark stays, and `write_at` is never called again.
fn stopped_from(run: &Run, at: usize, class: Sqlstate) -> Result<(), String> {
    let writes_at = run.record.writes.get(at).map(|w| w.1);
    for i in at..run.record.answers.len() {
        if i > at && run.record.answers.get(i) != Some(&Answer::Stopped(class)) {
            return Err(format!(
                "op {i} after the mark answered {:?} where Stopped({class:?}) was due",
                run.record.answers.get(i)
            ));
        }
        if run.record.marks.get(i) != Some(&Some(class)) {
            return Err(format!(
                "after op {i} the store is {:?} where the mark {class:?} was due",
                run.record.marks.get(i)
            ));
        }
        if run.record.writes.get(i).map(|w| w.1) != writes_at {
            return Err(format!(
                "write_at was called again in op {i}: {:?}",
                run.record.writes.get(i)
            ));
        }
    }
    if run.record.seek != Some(Answer::Stopped(class)) {
        return Err(format!(
            "the seek_ge after the mark answered {:?}",
            run.record.seek
        ));
    }
    Ok(())
}

/// The oracle of a run whose read fault landed in a `get`: nothing is
/// marked, every later op answers as the clean run's, no `seek_ge` was due,
/// and the end-of-run oracle holds.
fn read_fault_in_get(
    clean: &Run,
    run: &Run,
    model: &BTreeMap<Vec<u8>, Vec<u8>>,
    at: usize,
) -> Result<(), String> {
    for i in at..clean.record.answers.len() {
        if run.record.marks.get(i) != Some(&None) {
            return Err(format!(
                "a get's read fault marked the store: after op {i} it is {:?}",
                run.record.marks.get(i)
            ));
        }
        if i > at && run.record.answers.get(i) != clean.record.answers.get(i) {
            return Err(format!(
                "op {i} after the get's fault answered {:?} where the clean run answers {:?}",
                run.record.answers.get(i),
                clean.record.answers.get(i)
            ));
        }
    }
    if run.record.seek.is_some() {
        return Err(format!(
            "a seek_ge was made after a get's fault: {:?}",
            run.record.seek
        ));
    }
    intact(run, model)
}

/// The card's W (card A-4a-D Work 3: 48 inserts) on a clean run: every op
/// answered as the model says, the end-of-run oracle holds, and the tree is
/// three levels high, the height the card asserts (a build that gives
/// another height is the card's ESCALATE). The card also expects this W to
/// evict on most ops; in this build it makes no device call, which is
/// reported to the card's author, and is why the sweeps run on their own W.
fn card_workload() -> Result<(), String> {
    let ops = workload(CARD_INSERTS).map_err(said)?;
    let model = model_of(&ops);
    let clean = clean(&ops, &model).map_err(|e| format!("the card's W: {e}"))?;
    if clean.height != 3 {
        return Err(format!(
            "the card's W grows a tree {} levels high, where the card asserts 3",
            clean.height
        ));
    }
    let (reads, writes) = clean.run.record.totals();
    eprintln!(
        "the card's W ({CARD_INSERTS} inserts): height {}, {} pages, R = {reads}, Wc = {writes}",
        clean.height, clean.pages
    );
    Ok(())
}

/// The sweep of a fault on W's `n`-th `read_at` for every `n` in `1..=R`: a
/// failed read (58030), or a read whose byte 100 is flipped (XX001).
fn sweep_reads(
    ops: &[Op],
    model: &BTreeMap<Vec<u8>, Vec<u8>>,
    corrupt: bool,
) -> Result<(), String> {
    card_workload()?;
    let clean = clean(ops, model)?;
    let (reads, _) = clean_shape(&clean, ops)?;
    let (class, text, what) = if corrupt {
        (Sqlstate::DataCorrupted, "Corrupt(", "a flipped")
    } else {
        (Sqlstate::IoError, "Env(", "a failed")
    };
    for n in 1..=reads {
        let (at, _) = clean.run.record.op_of(n);
        let at = at.ok_or_else(|| format!("no op of W made read_at number {n}"))?;
        let run = run(ops, |file| {
            if corrupt {
                file.flip_read_at(clean.run.base.0 + n);
            } else {
                file.fail_read_at(clean.run.base.0 + n);
            }
        })
        .map_err(|e| format!("read {n}: the run: {e:?}"))?;
        let judged =
            fault_landed(&clean.run, &run, at, class, text).and_then(|()| match ops.get(at) {
                Some(Op::Insert { .. }) => stopped_from(&run, at, class),
                Some(Op::Get { .. }) => read_fault_in_get(&clean.run, &run, model, at),
                None => Err(format!("no op {at}")),
            });
        judged.map_err(|e| format!("{what} read_at number {n}, in op {at}: {e}"))?;
    }
    Ok(())
}

/// The sweep of a fault on W's `n`-th `write_at` for every `n` in `1..=Wc`:
/// a failed write, wherever it lands.
fn sweep_writes(ops: &[Op], model: &BTreeMap<Vec<u8>, Vec<u8>>) -> Result<(), String> {
    card_workload()?;
    let clean = clean(ops, model)?;
    let (_, writes) = clean_shape(&clean, ops)?;
    for n in 1..=writes {
        let (_, at) = clean.run.record.op_of(n);
        let at = at.ok_or_else(|| format!("no op of W made write_at number {n}"))?;
        let run = run(ops, |file| file.fail_write_at(clean.run.base.1 + n))
            .map_err(|e| format!("write {n}: the run: {e:?}"))?;
        fault_landed(&clean.run, &run, at, Sqlstate::IoError, "Env(")
            .and_then(|()| stopped_from(&run, at, Sqlstate::IoError))
            .map_err(|e| format!("a failed write_at number {n}, in op {at}: {e}"))?;
    }
    Ok(())
}

/// §9.2 over W's reads (card A-4a-D, Work 3): for every `N` in `1..=R`, a
/// run whose `N`-th `read_at` fails with 58030. Mutants INSERT-ERR-NO-POISON,
/// RESTART-ERR-NO-POISON and READ-POISONS.
#[test]
fn fault_sweep_read_error() {
    let ops = workload(INSERTS).expect("W");
    let model = model_of(&ops);
    sweep_reads(&ops, &model, false).expect("the read-error sweep");
}

/// §9.2 over W's reads (card A-4a-D, Work 3): for every `N` in `1..=R`, a
/// run whose `N`-th `read_at` has byte 100 flipped, which fails §3.3 with
/// XX001. Mutant READ-POISONS.
#[test]
fn fault_sweep_read_corrupt() {
    let ops = workload(INSERTS).expect("W");
    let model = model_of(&ops);
    sweep_reads(&ops, &model, true).expect("the read-corrupt sweep");
}

/// §9.2 over W's writes (card A-4a-D, Work 3): for every `N` in `1..=Wc`, a
/// run whose `N`-th `write_at` fails. Mutant EVICT-WRITE-ERR-UNMARKED.
#[test]
fn fault_sweep_write_error() {
    let ops = workload(INSERTS).expect("W");
    let model = model_of(&ops);
    sweep_writes(&ops, &model).expect("the write-error sweep");
}

/// A user key of the small-value run: its number as 2 big-endian bytes,
/// padded with a constant byte to 16 bytes, so the key holds no zero.
fn small_key(n: u64) -> Result<Vec<u8>, StoreError> {
    let n = u16::try_from(n).map_err(|_| invalid("a user key number"))?;
    let mut k = n.to_be_bytes().to_vec();
    k.resize(SMALL_KEY, 0xA5);
    Ok(k)
}

/// A user key of the small-value run, read back as its number.
fn small_number(user: &[u8]) -> Result<u64, StoreError> {
    let bytes: [u8; 2] = user
        .get(..2)
        .ok_or_else(|| invalid("a user key shorter than its number"))?
        .try_into()
        .map_err(|_| invalid("a user key number"))?;
    Ok(u64::from(u16::from_be_bytes(bytes)))
}

/// The seed's leak oracle on the tree (card A-4a-D, Work 3; X-0-F2's gate
/// rework): 12,000 sequential 16-byte user keys with 16-byte values, a new
/// version of an earlier key after every fifth insert and a tombstone of an
/// earlier key after every seventh, each at the counter's next ts, on 34
/// frames at 4096 bytes and fanout 4, so the tree of some 250 pages evicts
/// constantly. Then `check()`, the walk reduced to each key's newest version
/// equals the model, and `leak_check`: the LPIDs allocated are exactly the
/// pages reached. The seed's flush-and-reopen leg has no counterpart before
/// card A-7d's open. Mutant RESERVE-OVER.
#[test]
fn no_lpid_leak_small_values() {
    assert_eq!(f_min(1, 5), 34);
    let (_file, pool) = store(PS, FRAMES, FANOUT, 1).expect("a store");
    let tree = BTree::create(&pool).expect("a tree");
    let mut rng = Sm::new(SMALL_SEED);
    let mut model: BTreeMap<u64, Option<Vec<u8>>> = BTreeMap::new();
    let mut ts = 1u64;
    let mut entries = 0usize;
    for i in 0..SMALL_INSERTS {
        let v = rng.bytes(SMALL_VALUE as u64);
        let key = entry::entry_key(&small_key(i).expect("a user key"), ts);
        assert_eq!(
            tree.insert(&key, &live(&v).expect("a live value"), 0)
                .expect("the insert"),
            Inserted::New,
            "insert {i}"
        );
        model.insert(i, Some(v));
        ts += 1;
        entries += 1;
        let made = i + 1;
        if made.is_multiple_of(5) {
            // A new version of an earlier key: a same-size replacement.
            let k = rng.below(made);
            let v = rng.bytes(SMALL_VALUE as u64);
            let key = entry::entry_key(&small_key(k).expect("a user key"), ts);
            assert_eq!(
                tree.insert(&key, &live(&v).expect("a live value"), 0)
                    .expect("the new version"),
                Inserted::New,
                "the new version of key {k} at insert {i}"
            );
            model.insert(k, Some(v));
            ts += 1;
            entries += 1;
        }
        if made.is_multiple_of(7) {
            // A tombstone of an earlier key.
            let k = rng.below(made);
            let key = entry::entry_key(&small_key(k).expect("a user key"), ts);
            assert_eq!(
                tree.insert(&key, &tomb().expect("a tombstone"), 0)
                    .expect("the tombstone"),
                Inserted::New,
                "the tombstone of key {k} at insert {i}"
            );
            model.insert(k, None);
            ts += 1;
            entries += 1;
        }
    }
    let stats = tree.check().expect("check() after the run");
    assert!(
        stats.height >= 2,
        "the run must grow the tree past a lone root (height {})",
        stats.height
    );
    // The walk reduced to each key's newest version equals the model; the
    // first entry of a group is its newest (§7.2).
    let mut view: BTreeMap<u64, Option<Vec<u8>>> = BTreeMap::new();
    let walked = walk(&tree, entries + 1).expect("the walk");
    assert_eq!(walked.len(), entries, "the walk holds every version");
    for (k, v) in &walked {
        let (user, _ts) = entry::decode_key(k).expect("an entry key");
        let u = small_number(&user).expect("a user key number");
        if view.contains_key(&u) {
            continue;
        }
        let value = entry::decode_value(v).expect("an entry value");
        view.insert(u, value.is_live().then(|| value.body.to_vec()));
    }
    assert_eq!(view, model, "the walk's newest-per-key view");
    leak_check(&pool, std::slice::from_ref(&tree)).expect("no leak");
}
