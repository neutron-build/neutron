//! Backend-generic conformance checks for `nucleus-env` (card A-1a
//! Work 6; strengthened in card A-1b-0 Work 2 after verdict A-1a's
//! finding 2: the expected error variant is part of every check).
//!
//! Each check runs on a fresh, empty namespace and uses only the root
//! and one subdirectory named `wal` — S-STORE §2's layout — so A-1b's
//! SimEnv, whose namespace is that layout, can run the same checks.
//!
//! The helpers return `Result<(), String>` rather than panicking: they
//! run outside `#[test]` functions, where the workspace's test lint
//! exemptions do not reach. Each test binary (`mem_env`, `std_env`)
//! uses a subset of these checks, so unused ones are allowed below.

#![allow(dead_code)]
// Each test binary uses a subset of the checks in this module.

use nucleus_env::{Env, EnvError, File, OpenMode};
use std::time::Duration;

/// The path-carrying `EnvError` variants a check can require (A-1a-F2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Want {
    /// [`EnvError::NotFound`].
    NotFound,
    /// [`EnvError::AlreadyExists`].
    AlreadyExists,
    /// [`EnvError::Locked`].
    Locked,
    /// [`EnvError::ReadOnly`].
    ReadOnly,
    /// [`EnvError::InvalidPath`].
    InvalidPath,
}

/// Requires `got` to be `Err` of the wanted variant with `want_path`
/// (A-1a-F2: the variant is part of the contract, not only the path).
fn err_is(
    got: Result<(), EnvError>,
    want: Want,
    want_path: &str,
    line: &str,
) -> Result<(), String> {
    let matched = match &got {
        Err(EnvError::NotFound { path }) if want == Want::NotFound => path == want_path,
        Err(EnvError::AlreadyExists { path }) if want == Want::AlreadyExists => path == want_path,
        Err(EnvError::Locked { path }) if want == Want::Locked => path == want_path,
        Err(EnvError::ReadOnly { path }) if want == Want::ReadOnly => path == want_path,
        Err(EnvError::InvalidPath { path, .. }) if want == Want::InvalidPath => path == want_path,
        _ => false,
    };
    if matched {
        Ok(())
    } else {
        Err(format!(
            "{line}: expected {want:?} for {want_path:?}, got {got:?}"
        ))
    }
}

/// Requires `got` to be `Err(EnvError::Io { kind, .. })` with exactly
/// `kind`, whose `path` equals `want_path` (E-KIND's refusals;
/// A-1a-F3; A-1b-0-F4: each refusal's `path` names the path the
/// refusal is about).
fn io_kind_is(
    got: Result<(), EnvError>,
    kind: std::io::ErrorKind,
    want_path: &str,
    line: &str,
) -> Result<(), String> {
    match got {
        Err(EnvError::Io { kind: k, path, .. }) if k == kind && path == want_path => Ok(()),
        other => Err(format!(
            "{line}: expected Io {{ kind: {kind:?} }} for {want_path:?}, got {other:?}"
        )),
    }
}

/// **E-OPEN.** `CreateNew` on an existing file gives `AlreadyExists`;
/// `Read` and `ReadWrite` on a missing file, and `CreateNew` under a
/// missing `wal/`, give `NotFound`.
pub fn open_modes<E: Env>(env: &E) -> Result<(), String> {
    let f = env
        .open("page", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew page: {e:?}"))?;
    if f.is_empty()
        .map_err(|e| format!("is_empty on a fresh file: {e:?}"))?
    {
        drop(f);
    } else {
        return Err("a fresh CreateNew file is not empty".to_string());
    }
    err_is(
        env.open("page", OpenMode::CreateNew).map(|_| ()),
        Want::AlreadyExists,
        "page",
        "CreateNew on an existing file",
    )?;
    err_is(
        env.open("missing", OpenMode::Read).map(|_| ()),
        Want::NotFound,
        "missing",
        "Read on a missing file",
    )?;
    err_is(
        env.open("missing", OpenMode::ReadWrite).map(|_| ()),
        Want::NotFound,
        "missing",
        "ReadWrite on a missing file",
    )?;
    err_is(
        env.open("wal/seg", OpenMode::CreateNew).map(|_| ()),
        Want::NotFound,
        "wal/seg",
        "CreateNew under a missing wal/",
    )?;
    Ok(())
}

/// **E-IO.** Bytes written read back; a read crossing end-of-file is
/// short and counts only real bytes, and a read past it returns 0; a
/// write past the end extends `len`; `set_len` grows with zeros and
/// shrinks; `is_empty` follows `len`.
pub fn read_write_roundtrip<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    let f = env
        .open("wal/data", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew wal/data: {e:?}"))?;

    f.write_at(0, b"hello world")
        .map_err(|e| format!("write_at 0: {e:?}"))?;
    let mut buf = [0u8; 5];
    let n = f
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at 0: {e:?}"))?;
    if n != 5 || buf != *b"hello" {
        return Err(format!(
            "read back wrote {n} bytes {buf:?}, wanted b\"hello\""
        ));
    }

    // Crossing end-of-file: short, and only the real bytes.
    let mut buf = [0xFFu8; 20];
    let n = f
        .read_at(6, &mut buf)
        .map_err(|e| format!("read_at 6: {e:?}"))?;
    if n != 5 || buf[..5] != *b"world" || buf[5..] != [0xFF; 15] {
        return Err(format!(
            "cross-EOF read gave {n} bytes {buf:?}, wanted b\"world\" and the tail untouched"
        ));
    }
    // At and past end-of-file: 0.
    for off in [11, 100] {
        let n = f
            .read_at(off, &mut buf)
            .map_err(|e| format!("read_at {off}: {e:?}"))?;
        if n != 0 {
            return Err(format!("read_at {off} past EOF gave {n}, wanted 0"));
        }
    }

    // A write past the end extends the file; the gap reads as zeros.
    f.write_at(20, b"XY")
        .map_err(|e| format!("write_at 20: {e:?}"))?;
    let len = f.len().map_err(|e| format!("len: {e:?}"))?;
    if len != 22 {
        return Err(format!(
            "len after a write past the end is {len}, wanted 22"
        ));
    }
    let mut gap = [1u8; 9];
    let n = f
        .read_at(11, &mut gap)
        .map_err(|e| format!("read_at gap: {e:?}"))?;
    if n != 9 || gap != [0u8; 9] {
        return Err(format!("the gap reads as {n} bytes {gap:?}, wanted zeros"));
    }

    // set_len grows with zeros, and shrinks.
    f.set_len(30).map_err(|e| format!("set_len 30: {e:?}"))?;
    let mut tail = [1u8; 1];
    let n = f
        .read_at(29, &mut tail)
        .map_err(|e| format!("read_at 29: {e:?}"))?;
    if n != 1 || tail != [0u8; 1] {
        return Err("grown bytes are not zero".to_string());
    }
    f.set_len(4).map_err(|e| format!("set_len 4: {e:?}"))?;
    let len = f.len().map_err(|e| format!("len: {e:?}"))?;
    if len != 4 {
        return Err(format!("len after set_len(4) is {len}, wanted 4"));
    }
    let mut buf = [0u8; 8];
    let n = f
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at 0: {e:?}"))?;
    if n != 4 || buf[..4] != *b"hell" {
        return Err(format!(
            "after set_len(4) the file reads {n} bytes {buf:?}, wanted b\"hell\""
        ));
    }

    // is_empty follows len.
    f.set_len(0).map_err(|e| format!("set_len 0: {e:?}"))?;
    if !f.is_empty().map_err(|e| format!("is_empty: {e:?}"))? {
        return Err("is_empty is false at len 0".to_string());
    }
    Ok(())
}

/// **E-OPEN.** On a `Read` handle, `write_at`, `set_len`, `sync_data`
/// and `sync_all` each give `ReadOnly`, and the content is unchanged.
pub fn read_handle_refuses_writes<E: Env>(env: &E) -> Result<(), String> {
    let w = env
        .open("page", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew page: {e:?}"))?;
    w.write_at(0, b"abc")
        .map_err(|e| format!("write_at: {e:?}"))?;
    drop(w);

    let r = env
        .open("page", OpenMode::Read)
        .map_err(|e| format!("Read page: {e:?}"))?;
    err_is(
        r.write_at(0, b"x"),
        Want::ReadOnly,
        "page",
        "write_at on a Read handle",
    )?;
    err_is(
        r.set_len(0),
        Want::ReadOnly,
        "page",
        "set_len on a Read handle",
    )?;
    err_is(
        r.sync_data(),
        Want::ReadOnly,
        "page",
        "sync_data on a Read handle",
    )?;
    err_is(
        r.sync_all(),
        Want::ReadOnly,
        "page",
        "sync_all on a Read handle",
    )?;
    drop(r);

    let w = env
        .open("page", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite page: {e:?}"))?;
    let len = w.len().map_err(|e| format!("len: {e:?}"))?;
    let mut buf = [0u8; 3];
    let n = w
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at: {e:?}"))?;
    if len != 3 || n != 3 || buf != *b"abc" {
        return Err(format!(
            "after refused writes the file is {len} bytes, read {buf:?}, wanted b\"abc\""
        ));
    }
    Ok(())
}

/// **E-NAMESPACE.** `create_dir` twice; `exists` for files and the
/// directory; `list_dir` sorted and including `wal`; rename inside
/// `wal/`; rename onto an existing name; cross-directory rename; a
/// missing source; `remove`.
pub fn namespace_ops<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    err_is(
        env.create_dir("wal"),
        Want::AlreadyExists,
        "wal",
        "create_dir twice",
    )?;

    let f = env
        .open("page", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew page: {e:?}"))?;
    drop(f);
    for (path, want) in [("page", true), ("wal", true), ("missing", false)] {
        let got = env
            .exists(path)
            .map_err(|e| format!("exists {path}: {e:?}"))?;
        if got != want {
            return Err(format!("exists({path:?}) is {got}, wanted {want}"));
        }
    }

    let f = env
        .open("wal/000.log", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew wal/000.log: {e:?}"))?;
    drop(f);
    let root = env
        .list_dir("")
        .map_err(|e| format!("list_dir '': {e:?}"))?;
    if root != ["page", "wal"] {
        return Err(format!(
            "list_dir('') is {root:?}, wanted [\"page\", \"wal\"]"
        ));
    }
    let wal = env
        .list_dir("wal")
        .map_err(|e| format!("list_dir wal: {e:?}"))?;
    if wal != ["000.log"] {
        return Err(format!("list_dir(wal) is {wal:?}, wanted [\"000.log\"]"));
    }

    // Rename inside wal/ (S-STORE §12.1's recycling rename).
    env.rename("wal/000.log", "wal/001.log")
        .map_err(|e| format!("rename in wal/: {e:?}"))?;
    let (old, new) = (
        env.exists("wal/000.log")
            .map_err(|e| format!("exists: {e:?}"))?,
        env.exists("wal/001.log")
            .map_err(|e| format!("exists: {e:?}"))?,
    );
    if old || !new {
        return Err(format!(
            "after the rename, old exists {old}, new exists {new}"
        ));
    }

    // Rename onto an existing name is AlreadyExists, never a replace.
    for (path, bytes) in [("wal/a", b"AAA"), ("wal/b", b"BBB")] {
        let f = env
            .open(path, OpenMode::CreateNew)
            .map_err(|e| format!("CreateNew {path}: {e:?}"))?;
        f.write_at(0, bytes)
            .map_err(|e| format!("write_at {path}: {e:?}"))?;
        drop(f);
    }
    err_is(
        env.rename("wal/a", "wal/b"),
        Want::AlreadyExists,
        "wal/b",
        "rename onto an existing name",
    )?;
    for (path, want) in [("wal/a", b"AAA".as_slice()), ("wal/b", b"BBB".as_slice())] {
        let f = env
            .open(path, OpenMode::Read)
            .map_err(|e| format!("Read {path}: {e:?}"))?;
        let mut buf = [0u8; 3];
        let n = f
            .read_at(0, &mut buf)
            .map_err(|e| format!("read_at {path}: {e:?}"))?;
        if n != 3 || buf.as_slice() != want {
            return Err(format!(
                "{path} reads {buf:?} after the refused rename, wanted {want:?}"
            ));
        }
    }

    // A cross-directory rename is InvalidPath.
    match env.rename("page", "wal/page") {
        Err(EnvError::InvalidPath { .. }) => {}
        other => {
            return Err(format!(
                "cross-directory rename gave {other:?}, wanted InvalidPath"
            ));
        }
    }
    // A missing source is NotFound.
    err_is(
        env.rename("wal/ghost", "wal/x"),
        Want::NotFound,
        "wal/ghost",
        "rename from a missing source",
    )?;

    // remove, then exists is false.
    env.remove("wal/a")
        .map_err(|e| format!("remove wal/a: {e:?}"))?;
    if env
        .exists("wal/a")
        .map_err(|e| format!("exists wal/a: {e:?}"))?
    {
        return Err("wal/a still exists after remove".to_string());
    }
    Ok(())
}

/// **E-PATH.** `""` for `open`, plus `"/abs"`, `"a//b"`, `"../x"`,
/// `"wal/./x"`, `"a\b"` and `"a\0b"`: each gives `InvalidPath` from
/// `open`, `exists`, `remove`, `rename` and `create_dir`. `""` is
/// accepted by `sync_dir` and `list_dir`.
pub fn invalid_paths_rejected<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    let bad = ["", "/abs", "a//b", "../x", "wal/./x", "a\\b", "a\0b"];
    for p in bad {
        let ctx = format!("path {p:?}");
        let is_invalid = |got: Result<(), EnvError>| match got {
            Err(EnvError::InvalidPath { .. }) => Ok(()),
            other => Err(format!("{ctx}: got {other:?}, wanted InvalidPath")),
        };
        is_invalid(env.open(p, OpenMode::Read).map(|_| ()))?;
        is_invalid(env.open(p, OpenMode::ReadWrite).map(|_| ()))?;
        is_invalid(env.open(p, OpenMode::CreateNew).map(|_| ()))?;
        is_invalid(env.exists(p).map(|_| ()))?;
        is_invalid(env.remove(p))?;
        is_invalid(env.create_dir(p))?;
        is_invalid(env.rename(p, "wal/x"))?;
        is_invalid(env.rename("wal/x", p))?;
        if !p.is_empty() {
            // Only the root is accepted by the directory-only methods.
            is_invalid(env.sync_dir(p))?;
            is_invalid(env.list_dir(p).map(|_| ()))?;
        }
    }
    // "" names the root, and sync_dir and list_dir accept it (E-PATH).
    env.sync_dir("")
        .map_err(|e| format!("sync_dir root: {e:?}"))?;
    env.list_dir("")
        .map_err(|e| format!("list_dir root: {e:?}"))?;
    Ok(())
}

/// **E-DURABLE's directory half** (S-2-F2-F1; S-STORE §12.5: "its
/// `wal/` directory entry synced through `Env`"). `sync_dir("")` and
/// `sync_dir("wal")` are `Ok` after a create and a rename;
/// `sync_dir("missing")` is `NotFound`. The durability effect is
/// A-1b's to test: only SimEnv has a power cut.
pub fn sync_dir_root_and_subdir<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    let f = env
        .open("wal/000.log", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew wal/000.log: {e:?}"))?;
    drop(f);
    env.rename("wal/000.log", "wal/001.log")
        .map_err(|e| format!("rename: {e:?}"))?;
    env.sync_dir("")
        .map_err(|e| format!("sync_dir root after a create and a rename: {e:?}"))?;
    env.sync_dir("wal")
        .map_err(|e| format!("sync_dir wal after a create and a rename: {e:?}"))?;
    err_is(
        env.sync_dir("missing"),
        Want::NotFound,
        "missing",
        "sync_dir of a missing directory",
    )?;
    Ok(())
}

/// **E-DURABLE's calls on writable handles** (A-1a-F2, mutant G4's
/// substrate). `sync_data`, `sync_all` and `sync_dir` are `Ok` on a
/// `CreateNew` and a `ReadWrite` handle, around a `set_len` and a
/// further write. Their durability effect is A-1b's to test, because
/// only SimEnv has a power cut; here the check is that they succeed.
pub fn sync_on_writable_handles<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    let f = env
        .open("wal/seg", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew wal/seg: {e:?}"))?;
    f.write_at(0, b"abc")
        .map_err(|e| format!("write_at wal/seg: {e:?}"))?;
    f.sync_data()
        .map_err(|e| format!("sync_data on a CreateNew handle: {e:?}"))?;
    f.sync_all()
        .map_err(|e| format!("sync_all on a CreateNew handle: {e:?}"))?;
    f.set_len(8).map_err(|e| format!("set_len 8: {e:?}"))?;
    f.sync_all()
        .map_err(|e| format!("sync_all after set_len: {e:?}"))?;
    drop(f);

    let f = env
        .open("wal/seg", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite wal/seg: {e:?}"))?;
    f.write_at(8, b"d")
        .map_err(|e| format!("write_at 8: {e:?}"))?;
    f.sync_data()
        .map_err(|e| format!("sync_data on a ReadWrite handle: {e:?}"))?;
    f.sync_all()
        .map_err(|e| format!("sync_all on a ReadWrite handle: {e:?}"))?;
    drop(f);

    env.sync_dir("wal")
        .map_err(|e| format!("sync_dir wal: {e:?}"))?;
    env.sync_dir("")
        .map_err(|e| format!("sync_dir root: {e:?}"))?;

    let r = env
        .open("wal/seg", OpenMode::Read)
        .map_err(|e| format!("Read wal/seg: {e:?}"))?;
    let mut buf = [0u8; 9];
    let n = r
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at wal/seg: {e:?}"))?;
    if n != 9 || buf != *b"abc\0\0\0\0\0d" {
        return Err(format!(
            "wal/seg reads {n} bytes {buf:?}, wanted b\"abc\\0\\0\\0\\0\\0d\""
        ));
    }
    Ok(())
}

/// **E-LOCK.** A `ReadWrite` handle holds the exclusive lock; a second
/// handle's `lock_exclusive` and a third, `Read`, handle's
/// `lock_shared` both give `Locked` at once.
pub fn locks_exclusive_excludes_all<E: Env>(env: &E) -> Result<(), String> {
    let f = env
        .open("page", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew page: {e:?}"))?;
    drop(f);
    let w1 = env
        .open("page", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite page: {e:?}"))?;
    w1.lock_exclusive()
        .map_err(|e| format!("lock_exclusive: {e:?}"))?;
    let w2 = env
        .open("page", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite page: {e:?}"))?;
    err_is(
        w2.lock_exclusive(),
        Want::Locked,
        "page",
        "lock_exclusive beside an exclusive holder",
    )?;
    let r = env
        .open("page", OpenMode::Read)
        .map_err(|e| format!("Read page: {e:?}"))?;
    err_is(
        r.lock_shared(),
        Want::Locked,
        "page",
        "lock_shared beside an exclusive holder",
    )?;
    Ok(())
}

/// **E-LOCK, the several-readers choice.** Two `Read` handles both
/// take `lock_shared` (flock semantics; S-STORE §14.1 leaves this to
/// the lock mode's choice).
pub fn locks_shared_readers_coexist<E: Env>(env: &E) -> Result<(), String> {
    let f = env
        .open("page", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew page: {e:?}"))?;
    drop(f);
    let r1 = env
        .open("page", OpenMode::Read)
        .map_err(|e| format!("Read page: {e:?}"))?;
    r1.lock_shared()
        .map_err(|e| format!("first lock_shared: {e:?}"))?;
    let r2 = env
        .open("page", OpenMode::Read)
        .map_err(|e| format!("Read page: {e:?}"))?;
    r2.lock_shared()
        .map_err(|e| format!("second lock_shared: {e:?}"))?;
    Ok(())
}

/// **E-LOCK; S-STORE §14.1's "No writer", in both directions.** A
/// `Read` handle holding the shared lock makes a writer's
/// `lock_exclusive` give `Locked`. After it unlocks and a writer holds
/// the exclusive lock, a new `Read` handle's `lock_shared` gives
/// `Locked`.
pub fn locks_shared_excludes_writer<E: Env>(env: &E) -> Result<(), String> {
    let f = env
        .open("page", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew page: {e:?}"))?;
    drop(f);
    // A shared holder excludes a writer.
    let r = env
        .open("page", OpenMode::Read)
        .map_err(|e| format!("Read page: {e:?}"))?;
    r.lock_shared().map_err(|e| format!("lock_shared: {e:?}"))?;
    let w = env
        .open("page", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite page: {e:?}"))?;
    err_is(
        w.lock_exclusive(),
        Want::Locked,
        "page",
        "lock_exclusive beside a shared holder",
    )?;
    // Released by `unlock` — not by dropping the reader (A-1a-F2: the
    // unlock of a shared lock is the thing under test; `r` stays alive
    // to the end of the check) — the writer takes it; a new reader is
    // then excluded.
    r.unlock()
        .map_err(|e| format!("unlock of a shared lock: {e:?}"))?;
    w.lock_exclusive()
        .map_err(|e| format!("lock_exclusive after the reader unlocked: {e:?}"))?;
    let r2 = env
        .open("page", OpenMode::Read)
        .map_err(|e| format!("Read page: {e:?}"))?;
    err_is(
        r2.lock_shared(),
        Want::Locked,
        "page",
        "lock_shared beside an exclusive holder",
    )?;
    Ok(())
}

/// **E-LOCK.** After `unlock`, and separately after dropping the
/// holder, another handle's `lock_exclusive` succeeds.
pub fn lock_released_on_unlock_and_drop<E: Env>(env: &E) -> Result<(), String> {
    let f = env
        .open("page", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew page: {e:?}"))?;
    drop(f);
    // unlock releases, and is Ok when the handle holds none.
    let w1 = env
        .open("page", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite page: {e:?}"))?;
    w1.lock_exclusive()
        .map_err(|e| format!("lock_exclusive: {e:?}"))?;
    w1.unlock().map_err(|e| format!("unlock: {e:?}"))?;
    w1.unlock()
        .map_err(|e| format!("unlock with no lock held: {e:?}"))?;
    let w2 = env
        .open("page", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite page: {e:?}"))?;
    w2.lock_exclusive()
        .map_err(|e| format!("lock_exclusive after unlock: {e:?}"))?;
    drop(w2);
    // Dropping the holder releases its lock.
    let w3 = env
        .open("page", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite page: {e:?}"))?;
    w3.lock_exclusive()
        .map_err(|e| format!("lock_exclusive: {e:?}"))?;
    drop(w3);
    let w4 = env
        .open("page", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite page: {e:?}"))?;
    w4.lock_exclusive()
        .map_err(|e| format!("lock_exclusive after the holder dropped: {e:?}"))?;
    Ok(())
}

/// **E-LOCK; mutant RO-LOCK-FILE's substrate.** `list_dir("")` and
/// `list_dir("wal")` are identical before and after each lock mode:
/// S-STORE §14.1's "the lock creates and writes no file".
pub fn lock_creates_no_file<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    for path in ["page", "wal/seg"] {
        let f = env
            .open(path, OpenMode::CreateNew)
            .map_err(|e| format!("CreateNew {path}: {e:?}"))?;
        drop(f);
    }
    let before_root = env
        .list_dir("")
        .map_err(|e| format!("list_dir '': {e:?}"))?;
    let before_wal = env
        .list_dir("wal")
        .map_err(|e| format!("list_dir wal: {e:?}"))?;
    let r = env
        .open("page", OpenMode::Read)
        .map_err(|e| format!("Read page: {e:?}"))?;
    r.lock_shared().map_err(|e| format!("lock_shared: {e:?}"))?;
    let after_shared_root = env
        .list_dir("")
        .map_err(|e| format!("list_dir '': {e:?}"))?;
    let after_shared_wal = env
        .list_dir("wal")
        .map_err(|e| format!("list_dir wal: {e:?}"))?;
    let w = env
        .open("wal/seg", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite wal/seg: {e:?}"))?;
    w.lock_exclusive()
        .map_err(|e| format!("lock_exclusive: {e:?}"))?;
    let after_excl_root = env
        .list_dir("")
        .map_err(|e| format!("list_dir '': {e:?}"))?;
    let after_excl_wal = env
        .list_dir("wal")
        .map_err(|e| format!("list_dir wal: {e:?}"))?;
    if after_shared_root != before_root
        || after_shared_wal != before_wal
        || after_excl_root != before_root
        || after_excl_wal != before_wal
    {
        return Err(format!(
            "a lock changed the namespace: root {before_root:?} -> shared {after_shared_root:?} / exclusive {after_excl_root:?}; wal {before_wal:?} -> shared {after_shared_wal:?} / exclusive {after_excl_wal:?}"
        ));
    }
    Ok(())
}

/// **E-HANDLE.** A handle keeps reaching its file across a rename: the
/// write after the rename is visible under the new name, the old name
/// is free, and the directory lists only the new name.
pub fn handle_survives_rename<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    let h = env
        .open("wal/a", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew wal/a: {e:?}"))?;
    h.write_at(0, b"AAA")
        .map_err(|e| format!("write_at wal/a: {e:?}"))?;
    env.rename("wal/a", "wal/b")
        .map_err(|e| format!("rename wal/a -> wal/b: {e:?}"))?;

    h.write_at(3, b"BBB")
        .map_err(|e| format!("write_at through the renamed handle: {e:?}"))?;
    let len = h.len().map_err(|e| format!("len: {e:?}"))?;
    if len != 6 {
        return Err(format!(
            "len after the write past the old end is {len}, wanted 6"
        ));
    }
    let mut buf = [0u8; 6];
    let n = h
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at through the renamed handle: {e:?}"))?;
    if n != 6 || buf != *b"AAABBB" {
        return Err(format!(
            "the renamed handle reads {n} bytes {buf:?}, wanted b\"AAABBB\""
        ));
    }
    h.sync_data()
        .map_err(|e| format!("sync_data through the renamed handle: {e:?}"))?;
    drop(h);

    let r = env
        .open("wal/b", OpenMode::Read)
        .map_err(|e| format!("Read wal/b: {e:?}"))?;
    let mut buf = [0u8; 6];
    let n = r
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at wal/b: {e:?}"))?;
    if n != 6 || buf != *b"AAABBB" {
        return Err(format!("wal/b reads {n} bytes {buf:?}, wanted b\"AAABBB\""));
    }
    drop(r);

    if env
        .exists("wal/a")
        .map_err(|e| format!("exists wal/a: {e:?}"))?
    {
        return Err("wal/a still exists after the rename".to_string());
    }
    let wal = env
        .list_dir("wal")
        .map_err(|e| format!("list_dir wal: {e:?}"))?;
    if wal != ["b"] {
        return Err(format!("list_dir(wal) is {wal:?}, wanted [\"b\"]"));
    }
    Ok(())
}

/// **E-HANDLE and E-LOCK.** The lock moves with a rename and is
/// released only by `unlock` or by dropping the holding handle,
/// whatever name the file has by then (verdict A-1a's lock-leak case:
/// a new handle on the new name is `Locked` until the old handle
/// drops). `unlock` releases it under the new name too (A-1b-0-F4,
/// the gate's O1): a handle unlocked after the rename no longer
/// excludes anyone.
pub fn lock_moves_with_rename_until_drop<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    let f = env
        .open("wal/a", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew wal/a: {e:?}"))?;
    drop(f);

    let h = env
        .open("wal/a", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite wal/a: {e:?}"))?;
    h.lock_exclusive()
        .map_err(|e| format!("lock_exclusive wal/a: {e:?}"))?;
    env.rename("wal/a", "wal/b")
        .map_err(|e| format!("rename wal/a -> wal/b: {e:?}"))?;

    let x = env
        .open("wal/b", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite wal/b: {e:?}"))?;
    err_is(
        x.lock_exclusive(),
        Want::Locked,
        "wal/b",
        "lock_exclusive beside the renamed holder",
    )?;
    let r = env
        .open("wal/b", OpenMode::Read)
        .map_err(|e| format!("Read wal/b: {e:?}"))?;
    err_is(
        r.lock_shared(),
        Want::Locked,
        "wal/b",
        "lock_shared beside the renamed holder",
    )?;
    drop(r);
    drop(x);

    // A-1b-0-F4 (the gate's O1): `unlock` releases the lock under the
    // renamed file's new name, so a fresh handle can take it; the old
    // handle takes it back afterwards.
    h.unlock()
        .map_err(|e| format!("unlock after rename: {e:?}"))?;
    let u = env
        .open("wal/b", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite wal/b again: {e:?}"))?;
    u.lock_exclusive()
        .map_err(|e| format!("lock_exclusive after the unlock: {e:?}"))?;
    drop(u);
    h.lock_exclusive()
        .map_err(|e| format!("lock_exclusive retaken by the old handle: {e:?}"))?;

    // Dropping the holder releases the lock, under the new name.
    drop(h);
    let w = env
        .open("wal/b", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite wal/b after the drop: {e:?}"))?;
    w.lock_exclusive()
        .map_err(|e| format!("lock_exclusive after the holder dropped: {e:?}"))?;
    Ok(())
}

/// **E-HANDLE.** After a remove and a recreate of the same name, the
/// old handle still reaches the old, now unnamed file, and never the
/// new one (verdict A-1a's silent cross-file write): their writes and
/// their locks stay on two different files.
pub fn handle_survives_remove_and_recreate<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    let u = env
        .open("wal/c", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew wal/c: {e:?}"))?;
    u.write_at(0, b"old")
        .map_err(|e| format!("write_at wal/c: {e:?}"))?;

    env.remove("wal/c")
        .map_err(|e| format!("remove wal/c: {e:?}"))?;
    if env
        .exists("wal/c")
        .map_err(|e| format!("exists wal/c: {e:?}"))?
    {
        return Err("wal/c still exists after remove".to_string());
    }

    // The removed file still reads and writes through its handle.
    u.write_at(3, b"!")
        .map_err(|e| format!("write_at through the removed handle: {e:?}"))?;
    let mut buf = [0u8; 4];
    let n = u
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at through the removed handle: {e:?}"))?;
    let len = u.len().map_err(|e| format!("len: {e:?}"))?;
    if n != 4 || buf != *b"old!" || len != 4 {
        return Err(format!(
            "the removed handle reads {n} bytes {buf:?} at len {len}, wanted b\"old!\" at 4"
        ));
    }

    // A CreateNew of the same name makes a different file.
    let new_handle = env
        .open("wal/c", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew wal/c again: {e:?}"))?;
    new_handle
        .write_at(0, b"new")
        .map_err(|e| format!("write_at new wal/c: {e:?}"))?;
    u.write_at(0, b"ZZZ")
        .map_err(|e| format!("write_at through the old handle: {e:?}"))?;

    let r = env
        .open("wal/c", OpenMode::Read)
        .map_err(|e| format!("Read wal/c: {e:?}"))?;
    let mut buf = [0u8; 4];
    let read = r
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at wal/c: {e:?}"))?;
    let len = r.len().map_err(|e| format!("len wal/c: {e:?}"))?;
    if read != 3 || len != 3 || buf[..3] != *b"new" {
        return Err(format!(
            "the new file reads {read} bytes {buf:?} at len {len}, wanted exactly b\"new\""
        ));
    }
    drop(r);

    let mut buf = [0u8; 4];
    let n = u
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at through the old handle: {e:?}"))?;
    if n != 4 || buf != *b"ZZZ!" {
        return Err(format!(
            "the old handle reads {n} bytes {buf:?}, wanted b\"ZZZ!\""
        ));
    }

    // Two different files: both take the exclusive lock at once.
    u.lock_exclusive()
        .map_err(|e| format!("lock_exclusive on the old handle: {e:?}"))?;
    new_handle
        .lock_exclusive()
        .map_err(|e| format!("lock_exclusive on the new handle: {e:?}"))?;
    let wal = env
        .list_dir("wal")
        .map_err(|e| format!("list_dir wal: {e:?}"))?;
    if wal != ["c"] {
        return Err(format!("list_dir(wal) is {wal:?}, wanted [\"c\"]"));
    }
    Ok(())
}

/// **E-KIND.** File/directory mismatches agree on every backend: a
/// directory where a file is required (`open`, `remove`, `rename`'s
/// source) is `Io { IsADirectory }`; a file where a directory is
/// required (`sync_dir`, `list_dir`) is `Io { NotADirectory }`; a path
/// under a file names nothing (`exists` is `Ok(false)`, the rest
/// `NotFound`); and `rename` checks its source before its target.
/// Nothing in the namespace changes. (StdEnv `remove`'s metadata check
/// — the A-1b-0 gate's mutant O3 — is caught only where the platform's
/// errno differs: Linux maps EISDIR to the same kind, macOS gives
/// EPERM, which surfaces as `Io { Uncategorized }` naming `wal`.)
pub fn kind_mismatches<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    let page = env
        .open("page", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew page: {e:?}"))?;
    page.write_at(0, b"p")
        .map_err(|e| format!("write_at page: {e:?}"))?;
    drop(page);
    let seg = env
        .open("wal/seg", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew wal/seg: {e:?}"))?;
    drop(seg);

    // A directory as a file.
    io_kind_is(
        env.open("wal", OpenMode::Read).map(|_| ()),
        std::io::ErrorKind::IsADirectory,
        "wal",
        "open(wal, Read)",
    )?;
    io_kind_is(
        env.open("wal", OpenMode::ReadWrite).map(|_| ()),
        std::io::ErrorKind::IsADirectory,
        "wal",
        "open(wal, ReadWrite)",
    )?;
    err_is(
        env.open("wal", OpenMode::CreateNew).map(|_| ()),
        Want::AlreadyExists,
        "wal",
        "CreateNew on a directory's taken name",
    )?;
    io_kind_is(
        env.remove("wal"),
        std::io::ErrorKind::IsADirectory,
        "wal",
        "remove(wal)",
    )?;
    io_kind_is(
        env.rename("wal", "wal2"),
        std::io::ErrorKind::IsADirectory,
        "wal",
        "rename(wal, wal2)",
    )?;
    for (path, want) in [("wal", true), ("wal2", false)] {
        let got = env
            .exists(path)
            .map_err(|e| format!("exists {path}: {e:?}"))?;
        if got != want {
            return Err(format!("exists({path:?}) is {got}, wanted {want}"));
        }
    }

    // A file as a directory.
    io_kind_is(
        env.sync_dir("page"),
        std::io::ErrorKind::NotADirectory,
        "page",
        "sync_dir(page)",
    )?;
    io_kind_is(
        env.sync_dir("wal/seg"),
        std::io::ErrorKind::NotADirectory,
        "wal/seg",
        "sync_dir(wal/seg)",
    )?;
    io_kind_is(
        env.list_dir("page").map(|_| ()),
        std::io::ErrorKind::NotADirectory,
        "page",
        "list_dir(page)",
    )?;
    err_is(
        env.create_dir("page"),
        Want::AlreadyExists,
        "page",
        "create_dir over a file",
    )?;

    // A path under a file names nothing.
    match env.exists("page/x") {
        Ok(false) => {}
        other => return Err(format!("exists(page/x) gave {other:?}, wanted Ok(false)")),
    }
    err_is(
        env.open("page/x", OpenMode::Read).map(|_| ()),
        Want::NotFound,
        "page/x",
        "Read under a file",
    )?;
    err_is(
        env.open("page/x", OpenMode::ReadWrite).map(|_| ()),
        Want::NotFound,
        "page/x",
        "ReadWrite under a file",
    )?;
    err_is(
        env.open("page/x", OpenMode::CreateNew).map(|_| ()),
        Want::NotFound,
        "page/x",
        "CreateNew under a file",
    )?;
    err_is(
        env.create_dir("page/x"),
        Want::NotFound,
        "page/x",
        "create_dir under a file",
    )?;
    err_is(
        env.remove("page/x"),
        Want::NotFound,
        "page/x",
        "remove under a file",
    )?;
    err_is(
        env.rename("page/x", "page/y"),
        Want::NotFound,
        "page/x",
        "rename from under a file",
    )?;
    err_is(
        env.sync_dir("page/x"),
        Want::NotFound,
        "page/x",
        "sync_dir under a file",
    )?;
    err_is(
        env.list_dir("page/x").map(|_| ()),
        Want::NotFound,
        "page/x",
        "list_dir under a file",
    )?;

    // Check order: the source is checked before the target, so a
    // missing source is NotFound even when the target exists.
    err_is(
        env.rename("wal/ghost", "wal/seg"),
        Want::NotFound,
        "wal/ghost",
        "rename from a missing source onto an existing target",
    )?;

    // Nothing changed.
    let root = env
        .list_dir("")
        .map_err(|e| format!("list_dir '': {e:?}"))?;
    if root != ["page", "wal"] {
        return Err(format!(
            "list_dir('') is {root:?}, wanted [\"page\", \"wal\"]"
        ));
    }
    let wal = env
        .list_dir("wal")
        .map_err(|e| format!("list_dir wal: {e:?}"))?;
    if wal != ["seg"] {
        return Err(format!("list_dir(wal) is {wal:?}, wanted [\"seg\"]"));
    }
    let r = env
        .open("page", OpenMode::Read)
        .map_err(|e| format!("Read page: {e:?}"))?;
    let mut buf = [0u8; 1];
    let n = r
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at page: {e:?}"))?;
    if n != 1 || buf != *b"p" {
        return Err(format!("page reads {n} bytes {buf:?}, wanted b\"p\""));
    }
    Ok(())
}

/// **E-IO's edges.** A zero-length `write_at` changes nothing at any
/// offset and returns `Ok` — after the `Read` handle's refusal, which
/// still comes first; `read_at` returns 0 at offsets no platform file
/// can reach, past `i64::MAX`; a write whose end passes `i64::MAX` —
/// u64 overflow included — and a `set_len` past it, are
/// `Io { InvalidInput }` on every backend (A-1b-0-F2).
pub fn io_edges<E: Env>(env: &E) -> Result<(), String> {
    let f = env
        .open("page", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew page: {e:?}"))?;
    f.write_at(0, b"abc")
        .map_err(|e| format!("write_at page: {e:?}"))?;

    // A zero-length write at any offset: no extension, Ok.
    f.write_at(100, b"")
        .map_err(|e| format!("write_at(100, b\"\"): {e:?}"))?;
    f.write_at(3, b"")
        .map_err(|e| format!("write_at(3, b\"\"): {e:?}"))?;
    let len = f.len().map_err(|e| format!("len: {e:?}"))?;
    if len != 3 {
        return Err(format!("len after the empty writes is {len}, wanted 3"));
    }

    // Offsets no platform file can reach still read 0, not an error:
    // at `i64::MAX - 1` and `i64::MAX` (where the count is capped,
    // A-1b-0-F1), past `i64::MAX`, and past `usize` on any target.
    let mut buf = [0u8; 4];
    for off in [i64::MAX as u64 - 1, i64::MAX as u64, 1u64 << 63, u64::MAX] {
        let n = f
            .read_at(off, &mut buf)
            .map_err(|e| format!("read_at({off}): {e:?}"))?;
        if n != 0 {
            return Err(format!("read_at({off}) gave {n}, wanted 0"));
        }
    }

    // E-IO's length bound (A-1b-0-F2): a write whose end passes
    // `i64::MAX` — u64 overflow included — and a `set_len` past it, are
    // `Io { InvalidInput }` on every backend, checked after the
    // empty-write no-op.
    io_kind_is(
        f.write_at(1u64 << 63, b"x"),
        std::io::ErrorKind::InvalidInput,
        "page",
        "write_at(1<<63, b\"x\")",
    )?;
    io_kind_is(
        f.write_at(i64::MAX as u64, b"xy"),
        std::io::ErrorKind::InvalidInput,
        "page",
        "write_at(i64::MAX, b\"xy\")",
    )?;
    io_kind_is(
        f.write_at(u64::MAX, b"x"),
        std::io::ErrorKind::InvalidInput,
        "page",
        "write_at(u64::MAX, b\"x\")",
    )?;
    io_kind_is(
        f.set_len(1u64 << 63),
        std::io::ErrorKind::InvalidInput,
        "page",
        "set_len(1<<63)",
    )?;
    // An empty write stays Ok at any offset, the bound included.
    f.write_at(1u64 << 63, b"")
        .map_err(|e| format!("write_at(1<<63, b\"\"): {e:?}"))?;
    // Nothing changed, and the refusal poisoned no backend state.
    let len = f.len().map_err(|e| format!("len: {e:?}"))?;
    if len != 3 {
        return Err(format!("len after the huge refusals is {len}, wanted 3"));
    }
    if !env
        .exists("page")
        .map_err(|e| format!("exists page: {e:?}"))?
    {
        return Err("page is gone after the huge refusals".to_string());
    }
    drop(f);

    // The refusal comes before the empty-write no-op.
    let r = env
        .open("page", OpenMode::Read)
        .map_err(|e| format!("Read page: {e:?}"))?;
    err_is(
        r.write_at(0, b""),
        Want::ReadOnly,
        "page",
        "write_at(b\"\") on a Read handle",
    )?;
    drop(r);

    let r = env
        .open("page", OpenMode::Read)
        .map_err(|e| format!("Read page: {e:?}"))?;
    let mut buf = [0u8; 3];
    let n = r
        .read_at(0, &mut buf)
        .map_err(|e| format!("read_at page: {e:?}"))?;
    if n != 3 || buf != *b"abc" {
        return Err(format!("page reads {n} bytes {buf:?}, wanted b\"abc\""));
    }
    Ok(())
}

/// **E-LOCK's same-handle rule (A-1b-0-F3).** On one handle: taking
/// the mode it holds again is `Ok`; taking the other mode is `Locked`
/// and the handle keeps the lock it holds (no backend converts a
/// lock, so a refused upgrade must not drop the shared lock).
pub fn lock_mode_on_same_handle<E: Env>(env: &E) -> Result<(), String> {
    env.create_dir("wal")
        .map_err(|e| format!("create_dir wal: {e:?}"))?;
    let f = env
        .open("wal/l", OpenMode::CreateNew)
        .map_err(|e| format!("CreateNew wal/l: {e:?}"))?;
    drop(f);
    let h = env
        .open("wal/l", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite wal/l: {e:?}"))?;
    let o = env
        .open("wal/l", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite wal/l: {e:?}"))?;
    let w = env
        .open("wal/l", OpenMode::ReadWrite)
        .map_err(|e| format!("ReadWrite wal/l: {e:?}"))?;

    // 1. The exclusive mode: again Ok; the shared mode on the same
    //    handle is Locked, and another handle stays excluded, so the
    //    exclusive lock is still held.
    h.lock_exclusive()
        .map_err(|e| format!("lock_exclusive: {e:?}"))?;
    h.lock_exclusive()
        .map_err(|e| format!("lock_exclusive again: {e:?}"))?;
    err_is(
        h.lock_shared(),
        Want::Locked,
        "wal/l",
        "lock_shared on the exclusive holder",
    )?;
    err_is(
        o.lock_shared(),
        Want::Locked,
        "wal/l",
        "lock_shared beside the exclusive holder",
    )?;
    h.unlock().map_err(|e| format!("unlock: {e:?}"))?;

    // 2. The shared mode: again Ok; the exclusive mode on the same
    //    handle is Locked, and another handle stays excluded, so the
    //    failed upgrade kept the shared lock.
    h.lock_shared().map_err(|e| format!("lock_shared: {e:?}"))?;
    h.lock_shared()
        .map_err(|e| format!("lock_shared again: {e:?}"))?;
    err_is(
        h.lock_exclusive(),
        Want::Locked,
        "wal/l",
        "lock_exclusive on the shared holder",
    )?;
    err_is(
        w.lock_exclusive(),
        Want::Locked,
        "wal/l",
        "lock_exclusive beside the shared holder",
    )?;

    // 3. Verdict A-1b-0 finding 3's sequence: on Linux, flock dropped
    //    `h`'s shared lock at `h`'s refused upgrade, so `w`'s
    //    `lock_exclusive` here succeeded.
    o.lock_shared()
        .map_err(|e| format!("second lock_shared: {e:?}"))?;
    err_is(
        h.lock_exclusive(),
        Want::Locked,
        "wal/l",
        "lock_exclusive beside two shared holders",
    )?;
    o.unlock().map_err(|e| format!("unlock o: {e:?}"))?;
    err_is(
        w.lock_exclusive(),
        Want::Locked,
        "wal/l",
        "lock_exclusive while the refused upgrader still holds shared",
    )?;

    // 4. Released at last.
    h.unlock().map_err(|e| format!("unlock h: {e:?}"))?;
    w.lock_exclusive()
        .map_err(|e| format!("lock_exclusive after every release: {e:?}"))?;
    Ok(())
}

/// **E-CLOCK/RAND.** `now` never decreases; after `sleep(1 ms)`, `now`
/// has grown by at least 1 ms; two `rand` calls differ.
pub fn clock_and_rand<E: Env>(env: &E) -> Result<(), String> {
    let t0 = env.now();
    let t1 = env.now();
    if t1 < t0 {
        return Err(format!("now went backwards: {t0:?} then {t1:?}"));
    }
    env.sleep(Duration::from_millis(1));
    let t2 = env.now();
    if t2.saturating_sub(t1) < Duration::from_millis(1) {
        return Err(format!(
            "sleep(1ms) advanced now by only {:?}",
            t2.saturating_sub(t1)
        ));
    }
    let (a, b) = (env.rand(), env.rand());
    if a == b {
        return Err(format!("two rand calls both returned {a}"));
    }
    Ok(())
}

/// **E-SECRET.** Every byte asked for is filled, at any length; no two draws
/// agree, and none gives a value of `rand`'s.
pub fn secrets<E: Env>(env: &E) -> Result<(), String> {
    let mut seen = Vec::new();
    for _ in 0..64 {
        seen.push(env.rand());
    }
    for _ in 0..64 {
        let mut buf = [0u8; 16];
        env.secret(&mut buf).map_err(|e| format!("secret: {e:?}"))?;
        let n = u128::from_le_bytes(buf);
        seen.extend([n as u64, (n >> 64) as u64]);
    }
    let drawn = seen.len();
    seen.sort_unstable();
    seen.dedup();
    if seen.len() != drawn {
        return Err(format!("{} of {drawn} values repeat", drawn - seen.len()));
    }
    for len in [0usize, 1, 7, 9, 100] {
        // A byte that is zero in each of 32 draws was not filled.
        let mut any = vec![0u8; len];
        for _ in 0..32 {
            let mut buf = vec![0u8; len];
            env.secret(&mut buf).map_err(|e| format!("secret: {e:?}"))?;
            any.iter_mut().zip(buf).for_each(|(a, b)| *a |= b);
        }
        if any.contains(&0) {
            return Err(format!("a byte of {len} is never filled"));
        }
    }
    Ok(())
}
