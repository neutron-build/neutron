//! What the two integration tests of card B-1c-C share (`tests/ops.rs`, `tests/milestone.rs`):
//! a store with two relation trees, how a transaction is begun there, the files of such a store
//! for the crash states, and a few words. Public names of the crate only.
#![allow(dead_code)]

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use nucleus_env::{Env, MemEnv};
use nucleus_mem::{Account, Capped};
use nucleus_store::btree::TreeKind;
use nucleus_store::ckpt::{CreateOptions, create};
use nucleus_store::recover::open::OpenOptions;
use nucleus_store::sync::{Primitives, StdPrimitives};
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId, max_record_len};
use nucleus_store_testkit::disk::{Files, LogEnv};
use nucleus_txn::TxnError;
use nucleus_txn::commit::{Txn, Txns};
use nucleus_txn::ops::{Done, How, Isolation, Write};
use nucleus_txn::wait::Session;
use nucleus_txn::write_set::Limits;

pub type Std = StdPrimitives;

/// What the crash test of `tests/milestone.rs` notes between two calls of the disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Note {
    /// The store is open: the cuts begin here.
    Opened,
    /// A transaction was told committed at `ts`.
    Committed(u64),
    /// A statement took the snapshot `ts`.
    Seen(u64),
}

/// A disk that logs, with the milestone's notes.
pub type Disk = LogEnv<Note>;

/// The least segment that `create` takes, and the least buffer for it: one record of the
/// largest size and its hop.
pub const SEG: u32 = 8 << 20;

/// The two trees of the store, and the five keys the tests work on: the empty one, `a` and
/// `a\0` (two keys), `b` and `c`.
pub const KEYS: [&[u8]; 5] = [b"", b"a", b"a\0", b"b", b"c"];

pub fn opts() -> OpenOptions {
    OpenOptions {
        frames: 128,
        callers: 4,
        recovery_bytes: 8 << 20,
        table_bytes: 1 << 20,
        wal_buffer: u64::from(SEG / 4 + 57),
    }
}

/// What a small transaction may hold.
pub fn limits() -> Limits {
    Limits {
        page_size: 4096,
        rows: 1000,
        bytes: 1 << 20,
        record: max_record_len(u64::from(SEG)),
    }
}

/// An account with room for a test's transactions; its `used()` says what is charged.
pub fn account() -> Arc<Capped> {
    Capped::new(1 << 24, None)
}

/// A session's memory, more than any test here needs.
pub fn mem() -> Arc<dyn Account> {
    account()
}

/// How a transaction is begun: the isolation given, `On`, no `lock_timeout`, a deadlock search
/// at the first wait (card B-1c-C, rule 9: in the tests time stands still), these limits.
pub fn how(isolation: Isolation, ws_mem: &Arc<dyn Account>, lock_mem: &Arc<dyn Account>) -> How {
    how_with(isolation, limits(), ws_mem, lock_mem)
}

/// [`how`] with other limits.
pub fn how_with(
    isolation: Isolation,
    limits: Limits,
    ws_mem: &Arc<dyn Account>,
    lock_mem: &Arc<dyn Account>,
) -> How {
    How {
        isolation,
        mode: CommitMode::On,
        lock_timeout: None,
        deadlock_timeout: Duration::ZERO,
        limits,
        ws_mem: Arc::clone(ws_mem),
        lock_mem: Arc::clone(lock_mem),
    }
}

/// [`how`] on two accounts that the test keeps, to read what they hold.
pub fn how_on(isolation: Isolation, ws_mem: &Arc<Capped>, lock_mem: &Arc<Capped>) -> How {
    how_with(
        isolation,
        limits(),
        &(Arc::clone(ws_mem) as Arc<dyn Account>),
        &(Arc::clone(lock_mem) as Arc<dyn Account>),
    )
}

/// [`how`] on two fresh accounts.
pub fn simple(isolation: Isolation) -> How {
    how(isolation, &mem(), &mem())
}

/// Whether the isolation is REPEATABLE READ: the tests choose by a coin.
pub fn isolation(rr: bool) -> Isolation {
    if rr {
        Isolation::RepeatableRead
    } else {
        Isolation::ReadCommitted
    }
}

/// A store with two relation trees, 1 and 2, on a fresh `MemEnv`: made by a commit at the
/// first ts, whose transaction is `n` 1000, which no test's transaction reaches. No
/// checkpoint: what a directed test begins from.
pub fn store(sessions: u32, places: u32) -> Arc<Txns<MemEnv, Std>> {
    let env = Arc::new(MemEnv::new(7));
    two_trees(&env, sessions, places)
}

/// A store created on `env`, opened, with the two trees committed at the first ts.
pub fn two_trees<E, P>(env: &Arc<E>, sessions: u32, places: u32) -> Arc<Txns<E, P>>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    create::<E, P>(
        &**env,
        &CreateOptions {
            page_size: 4096,
            wal_seg_size: SEG,
            frames: 128,
            callers: 4,
        },
    )
    .unwrap();
    opened(env, sessions, places).unwrap()
}

/// An open of `Txns` on an environment that holds a created store, and then the two trees,
/// committed at the first ts and left to the caller to checkpoint.
pub fn opened<E, P>(env: &Arc<E>, sessions: u32, places: u32) -> Result<Arc<Txns<E, P>>, String>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let t = Txns::<E, P>::open(env, &opts(), sessions, places).map_err(text)?;
    let mut s = t.session().map_err(text)?;
    let owner = Arc::clone(s.begin().map_err(text)?);
    let ops = [1, 2]
        .map(|tree_id| Op::CreateTree {
            tree_id,
            kind: TreeKind::Relation as u8,
        })
        .to_vec();
    let wal = t.store().checkpointer.side();
    let rec = Record {
        txn: TxnId {
            boot: t.store().report.boot,
            n: 1000,
        },
        body: Body::Commit { commit_ts: 1, ops },
    };
    let section = t.timeline().section(()).map_err(text)?;
    let (appended, _ts, section) = wal
        .append_commit(wal.admit(&rec).map_err(text)?, section, |s| s.next_ts())
        .map_err(text)?;
    let (ticket, ()) = section.committed(&owner).map_err(text)?;
    for id in [1, 2] {
        t.store()
            .directory
            .create_tree(&t.store().pool, id, TreeKind::Relation)
            .map_err(text)?;
    }
    wal.commit(appended.end, CommitMode::On).map_err(text)?;
    ticket.done(&mut s).map_err(text)?;
    s.end().map_err(text)?;
    drop(s);
    Ok(t)
}

/// The files of a store with its two trees, all durable, after a checkpoint: what every crash
/// state is made from, and what the run of a seed opens.
pub fn base() -> &'static Files {
    static BASE: OnceLock<Files> = OnceLock::new();
    BASE.get_or_init(|| {
        let env = Arc::new(Disk::new(None));
        let t = two_trees::<Disk, Std>(&env, 4, 2);
        t.store().checkpointer.checkpoint().unwrap();
        drop(t);
        env.now_there()
    })
}

/// An opened base store: its disk and its transactions.
pub type Opened<P = Std> = (Arc<Disk>, Arc<Txns<Disk, P>>);

/// The base store, open on a logging disk: the run of a seed, or a crash state's reopen.
pub fn open(files: &Files) -> Result<Opened, String> {
    let env = Arc::new(nucleus_store_testkit::disk::disk::<Note>(files));
    let t = Txns::<Disk, Std>::open(&env, &opts(), 4, 2).map_err(|e| e.to_string())?;
    Ok((env, t))
}

/// The base store, open under the harness's primitives on a logging disk: the PCT tests.
pub fn open_under<P: Primitives>(files: &Files) -> Result<Opened<P>, String> {
    let env = Arc::new(nucleus_store_testkit::disk::disk::<Note>(files));
    let t = Txns::<Disk, P>::open(&env, &opts(), 4, 2).map_err(|e| e.to_string())?;
    Ok((env, t))
}

/// A transaction of `session` at the isolation `rr` chooses, begun.
pub fn begin<'s, E, P>(
    t: &Arc<Txns<E, P>>,
    session: &'s mut Session<E, P>,
    rr: bool,
) -> Txn<'s, E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    t.begin(session, &simple(isolation(rr))).unwrap()
}

/// A failure's text.
pub fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// An autocommit statement of `session`: a transaction at READ COMMITTED that writes `key`
/// of tree 1 with `write`, and commits.
pub fn put1<E, P>(t: &Arc<Txns<E, P>>, session: &mut Session<E, P>, key: &[u8], write: Write<'_>)
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let mut x = begin(t, session, false);
    let st = x.statement().unwrap();
    assert_eq!(x.write(&st, 1, key, write).unwrap(), Done::Applied);
    x.commit().unwrap();
}

/// A plain put of a short value.
pub const V: Write<'static> = Write::Put {
    value: b"v",
    key_changed: false,
};

/// The error of an answer that had to be one; a failure says what was expected.
pub fn refused<T>(r: Result<T, TxnError>, what: &str) -> TxnError {
    match r {
        Ok(_) => panic!("{what}"),
        Err(e) => e,
    }
}

/// The SQLSTATE of an answer's error.
pub fn code<T>(r: Result<T, TxnError>) -> &'static str {
    refused(r, "an error").sqlstate()
}
