# C-T0: Transaction protocol (normative)

Status: draft 8.18 (card S-2a-8, 2026-12-28: an error with no savepoint ends the transaction and its locks at once; when RR takes its snapshot; 23505 without a wait only on a visible version; KEY SHARE's rule at RC; what the apply would refuse is refused before the append; what a crash may take from an `off` commit that was seen; what is refused until B-2d) on draft 8.17 (card S-2a-7, 2026-12-27: what a client reads when the outcome of its COMMIT is unknown; from the append to the release, a thread that leaves the pipeline stops the store; an `off` commit is acked once its record is written; undo-acquire leaves an escalated run as it is; crash runs of concurrent commits on the logging disk) on draft 8.16 (card S-2a-6, 2026-12-27: a lock-table entry records when each of its modes was first held, so that `ROLLBACK TO` needs no layer to know what stays; undo-acquire keeps a lock that was used since; one partition for each tree for now; what a sampled and an exhaustive test must show) on draft 8.15 (card S-2a-5, 2026-12-26: a queued request clears its woken flag before it looks at its request; a `ROLLBACK TO` that cannot read a spilled layer aborts the txn and does not poison the store) on draft 8.14 (card S-2a-4, 2026-12-26: of two holders that ask for what the other's lock forbids, the second gets 40P01 at once, as in PostgreSQL; a commit that holds room in the WAL's buffer waits for no transaction and asks for no second room; the write set's account covers the record's length; an own read answers a value or an error; and a release of a relation or advisory lock walks the queue once and wakes only those it grants, with one record for each request and one deadlock search for each acquire) on draft 8.13 (card S-2a-3, 2026-12-26: the deadlock search falls due once for each acquire and not for each wait, so a waiter that keeps being woken still searches; the poison's broadcast walks a fixed set of parking places and needs nothing that a mutex guards; a commit's record gets its room in the WAL's buffer before the commit takes a short mutex; and the queues of relation and advisory locks are decided, §12 O7) on draft 8.12 (card S-OMEGA-3, 2026-12-26: S-STORE's `Close` record has `n = 0` too, words only) on draft 8.11 (card S-OMEGA, 2026-12-26: the creating session's boot id is 1, words only) on draft 8.10 (card S-2a-1, 2026-11-27: increment S-2a, part 1: §5.5, §6.1 and §6.3 are full v8 text, so B-2a, B-2b and B-2e need nothing from v7.8; `ROLLBACK TO` restores layers and entries, releases every shared row, relation and advisory lock first acquired since and keeps those first acquired before, closes cursors through the store's close call and wakes waiters iff it released something, and `RELEASE SAVEPOINT` releases nothing; the row-lock, relation-lock and advisory conflict tables, each operation's requested mode and the `lock_mem` account are written out; one wait-for graph, with the generation read under the mutex that saw the conflict and re-checked under the graph mutex, a park whose timed terms use the sync layer's timed wait (S-STORE §15 "Timed waits"), waking after the change and its bump, a deadlock search that breaks each cycle with exactly one 40P01, NOWAIT, SKIP LOCKED, a per-acquire `lock_timeout`, a cancel with its cause, and the poison mark in every wait; relation-lock and advisory requests queue as PostgreSQL 17's do, pending the owner until draft 8.13 (§12 O7); a counter's mutex in §2.6 (C-T6-rehost §13.2); I-LIVE restated, rows I-MODES, I-SAVEPOINT and I-QUEUE, and tests for B-2a, B-2b and B-2e, B-2e's commit-free) on draft 8.9 (card S-IOTA, 2026-11-21: the storage error classes name XX000, which S-STORE draft 7.20 gives an engine invariant violation, this file's fatal ones in §2.4 and §4 among them; no rule, invariant, test or mutant changes) on draft 8.8 (card R-1-SPEC, 2026-11-17: the numeric defaults R-1 owns point to the new `docs/R-1-memory.md`, which sets them per mode (§2.1, §3.2, §6.2, §12 O2 and O6); no rule, invariant, test or mutant changes) on draft 8.7 (card S-DELTA, 2026-11-16: §3.2 says that the gate covers a materialization's page mutations, not its `Chunk`'s reservation, which is not a gated operation and may be made inside the gated operation or outside it, and points to S-STORE draft 7.14 §12.4, where the store's append takes neither the gate nor, for a `Chunk`, the sequencer critical section (S-GAMMA-F6)) on draft 8.6 (card S-GAMMA, 2026-11-15: a mutant pins the restart floor's drop term, W-FLOOR-META-ONLY (§3.7 step 3, I-W-FLOOR), and §9.1 says that a logged DropTree's mark raises `gc_w_used` to the watermark its op carries, as S-STORE draft 7.13 §12.3 has it (S-BETA-F3 R7, S-BETA-O1)) on draft 8.5 (card S-BETA, 2026-11-15: the restart floor counts DropTree marks: `W` restarts at the store's `gc_w_used` as recovery leaves it, and a DropTree's mark raises `gc_w_used` to the published `W` (§3.7 step 3, §9.1, I-W-FLOOR), as S-STORE draft 7.12 §10.5 "Drops" has it (S-1-F4)) on draft 8.4 (card S-1-F7-F2-F3, 2026-11-08: §2.4 (c) and §9.2 limit the page-local prune to dead tags 6–7, as S-STORE §10.3 has it) on draft 8.3 (card S-1-F3, 2026-11-03: pointer clauses to S-STORE I-ACK-PREFIX, I-WAL-COVER, the ordered and fresh boot ids, and the poisoned store in every wait; draft 8.2 was card S-2-F2 and its rework, 2026-10-24; draft 8.1 was card S-2-F1, draft 8.0 was card S-2, increment 1 of 4). This is a P-authored spec edit and needs a P gate before it is normative. Every `nucleus-txn` card implements against this file. A change to an invariant (`I-*`, §11) is made here first, then in the tests and mutants that pin it (and in G0), and only then in code.

**What v8 is.** v8 is C-T0 draft 7.8 (`nucleus/v2/docs/C-T0-txn-protocol.md` at 8095500b) re-hosted on:
- **N2**: a private write set and an in-memory lock table, with no write intents, no resolver and no status table;
- **N3 = (b)**: timestamp-in-key versions, specified in `docs/S-STORE.md`.

PLAN-v3 §3.4 requires that v8 keep every behaviour clause of v7.8 and replace its physical clauses (§2.2 key layout, intents, resolver, status table, compaction GC). §0 says, for every v7.8 section, whether it is kept, kept with substitutions, replaced or retired.

**Increments.** This draft is increment 1 (card S-2). It specifies normatively:
- every new mechanism, including all of X-4's directives to S-2 (PLAN-v3 §4, "E1′ decision"; §8.1 re-gate item 2);
- the full section skeleton;
- the rule (§0) that makes the kept v7.8 clauses normative in v8 terms;
- the invariant table and its test list (§11).

S-2a, S-2b and S-2c replace the by-reference clauses with full text (§0.3). Until each lands, §0 is how its clauses read.

**Precedence.** This file refines PLAN-v3 §3.4, N2 and N5. If the plan disagrees with this file, this file wins, and §13 lists the refinements for PL-1. `docs/S-STORE.md` owns storage. This file owns transaction semantics. The boundary is S-STORE §17. The provisional-entry encoding, its read rule and its recovery treatment are edits of S-STORE made in the same commit as this draft (S-STORE §7.3, §8, §12.7, §13, §14).

**Scope.** Single node. Isolation levels: RC (PostgreSQL semantics), RR = SI, SERIALIZABLE = SSI. 2PC (`PREPARE TRANSACTION`) is refused with 0A000 in 2.0. The target behaviour is PostgreSQL 17, and every deliberate divergence is listed in §12.

**Error classes** (PostgreSQL SQLSTATEs): 40001 serialization failure, 40P01 deadlock, 55P03 lock not available, 23505 unique violation, 23503 FK violation, 21000 cardinality violation, 27000 triggered data change violation, 72000 snapshot too old (AS OF only), 53200 out of memory (N16), 54000 program limit exceeded, 0A000 feature not supported. Storage errors are S-STORE's (XX001, XX000, 58030, 53100).

---

## 0. Reading v8

### 0.1 Clause status

| v7.8 | v8 | Status |
|---|---|---|
| §1 Vocabulary | §1 | Replaced. Unchanged terms keep their meaning |
| §2.1 Intent layers | §2.1 | **Layer semantics kept verbatim**; the container is the write set |
| §2.2 Version layout | §2.3 | Replaced by S-STORE §7 (tag mapping in §2.3) |
| §2.3 Persisted system keys | §2.5 | Replaced: no system keys |
| §3 Commit pipeline | §3.1–§3.5 | Replaced |
| §3.1 Snapshot and view registration | §3.6 | Replaced (view counters retire). The lifetime rules are kept |
| §3.2 Commit-visibility window | §3.4 | Kept: committed-not-released counts as a live holder |
| §4 Read path | §4 | Replaced. The AS OF, relation storage-id and `built_at` paragraphs are kept with §0.2 |
| §5.0 Operations and latch keys | §5.0 | Kept with §0.2 |
| §5.1 The loop | §5.1 | Replaced |
| §5.2 RC EvalPlanQual | §5.2 | Kept with §0.2 and the §5.2 changes (S-2a) |
| §5.3 Unique, primary key and FK | §5.3 | Kept with §0.2 and the §5.3 changes (S-2a) |
| §5.3.1 ON CONFLICT arbiter protocol | §5.3.1 | Kept with §0.2 and the §5.3.1 changes (S-2a) |
| §5.4 Own-row rules | §5.4 | Kept verbatim with §0.2 |
| §5.5 Savepoints and cursors | §5.5 | Replaced: full v8 text (S-2a-1) |
| §6 Locks and waiting | §6 | Replaced: §6.1–§6.3 are full v8 text (S-2, S-2a-1) |
| §7.1 Abort | §7.1 | Replaced |
| §7.2 Crash, §7.3 Intent removal, §7.4 Status truncation | §7.2 | **Retired** |
| §8 SSI | §8 | Kept with §0.2, plus the no-intent rules (§8.1–§8.3; S-2b) |
| §9.1 Watermark | §9.1 | Replaced |
| §9.2 GC rules | §9.2–§9.3 | Replaced by S-STORE §10 and the DDL retirement rule |
| §9.3 Background jobs | §9.4 | Replaced |
| §10 Other rules | §10 | Kept with §0.2, except bulk ingest (replaced) |
| §11 Invariants and G0 | §11 | Replaced. G0 models: S-2c |
| §12 Open questions and divergences | §12 | Updated |

### 0.2 Substitutions
Every clause marked "kept with §0.2" reads with these substitutions. A kept clause that cannot be read through them is a spec defect: a worker reports it (ESCALATE), and does not resolve it by choice.

| v7.8 text | Reads in v8 as |
|---|---|
| `k@INTENT` of T; "T's intent on k" | T's lock-table entry covering k (§2.2) together with T's write-set entry for k (§2.1) |
| a foreign intent's top-layer `data` / `lock` | that entry's data flag / mode (§2.2) |
| placing or writing an intent | the write step of §5.1: hold the entry, then push or modify the write-set layer |
| `latch(latch_key(k))`; "under the latch" | **holding** an exclusive lock-table entry covering k (§5.1). The lock table gives the check-and-place atomicity; C-COMMIT-ORDER (§3.3) gives the stability of committed state |
| `latch_key(k)` = a deferrable unique prefix | a lock-table range entry on the prefix `[p, succ(p))` |
| `status(T)`: Pending / Committed(c) not visible / visible commit / Aborted | owner state (§2.2): Open / Committed(c), not yet released / Released / Aborted |
| removing a foreign visible-committed or aborted intent (§7.3 steps 2–4) | nothing: an ended owner's entry is already free and the acquirer replaces it (§2.2) |
| a missing status for a remembered TxnId | cannot happen: references are counted handles (§2.2) |
| a view; a fresh view of the latest state | a tree read at a registered ts (§3.6); a latest-state read registers `visible_ts` |
| resolution; a resolved version | apply (§3.1) or flip and finalize (§3.2) |
| the write-set log | the key log (§2.1) |
| `intent_count`, `last_removal_counter`, `sweep_counter`, `view_counter` | nothing (retired with §7.2–§7.4) |
| storage id; storage prefix | tree id (S-STORE §6.8) |
| `DeleteRange` of a retired prefix | `DropTree` (S-STORE §6.8), when §9.3 allows |
| `/sys/catalog/…` rows | catalog trees (S-3) |
| the commit thread; its channel | the commit pipeline (§3); its order is ts order |
| unlatch; "unlatch and skip" (v7.8 §5.2, §5.3.1 step 3) | undo-acquire (§5.1): restore or remove `W`'s entry on `k`, and wake if that released anything |
| a failed KV write is fail-stop | a store poison (S-STORE §9.2) |

### 0.3 Increments
| Card | Content | Must land before |
|---|---|---|
| **S-2** (this) | §0–§13 as here; the S-STORE co-edits | P0 re-gate (PLAN-v3 §8.1 item 2), S-3 |
| **S-2a** | Full text of §5.2–§5.5 and §6.3 on the lock table and write set (EPQ, unique/PK/FK including the deferrable prefix, ON CONFLICT, own-row rules, savepoints, waiting, deadlock, cancel, relation and advisory locks, `wait_for_lockers`) | B-2a, B-2b, B-2d, B-2e |
| **S-2b** | Full text of §8 (SIREADs, edges, dangerous structure, pre-commit, writer map, retention) and §8.3's argument as a proof checked by G0-ssi's scope | B-2c |
| **S-2c** | §11.5: the G0 models (commit, write, ssi, gc) re-scoped to v8, the seed table, and the list of retired v7.8 seeds | B-7, B-5's retired-test list |

---

## 1. Vocabulary

| Term | Meaning |
|---|---|
| `Ts` | `u64` commit timestamp from the sequencer. `0` and `u64::MAX` are never commit timestamps (S-STORE §7.1). |
| `TxnId` | `(boot u32, n u64)`: the boot id (§2.5) and a counter dense per boot. |
| `S` | A snapshot ts. A read at `S` sees, per key, the newest committed version with ts `≤ S`. |
| `seq` | The per-txn command counter (PostgreSQL command id), `u32`. Incremented per statement and per savepoint; never decreases, including across `ROLLBACK TO`. |
| write set | A txn's private record of its own writes (§2.1). |
| layer | One entry of a key's own-state stack, v7.8 §2.1. |
| key log | The `(seq, tree, key)` record of every layer change (§2.1). |
| lock table | The in-memory table of row locks, per tree (§2.2). |
| entry (lock) | One lock-table record: a key or range, an owner, a mode and a data flag (§2.2). |
| owner state | `Open`, `Committed(c)`, `Released(c)`, `Released(⊥)` (a commit that took no ts, §3.1 step 0) or `Aborted`, in the owner's shared state (§2.2). |
| live holder | An owner that is `Open` or `Committed(c)` (not yet released). |
| ended | `Released(c)`, `Released(⊥)` or `Aborted`. An ended owner's entries conflict with nothing. |
| small / large txn | Below / above the pre-apply threshold (§2.1). Only large txns write provisional entries. |
| provisional entry | A large txn's own data for one key, materialised in the tree at the head of the key's group (§2.4; S-STORE §7.3 tags 6–8). |
| dead | A provisional entry from a previous boot: its `txn.boot` is not the current boot id (§2.4). |
| settle | Turning a provisional entry of an ended owner into its final form (§2.4). |
| flip | A large txn's commit step that makes all its provisional entries versions at once (§3.2). |
| finalize | A large txn's post-commit conversion of its provisional entries into ordinary versions (§3.2). |
| `visible_ts` | The largest ts `t` such that every commit `≤ t` is visible: applied (small) or flipped (large), and synced if `synchronous_commit=on` (§3.5). |
| `M` | The materialized frontier (§3.5): every commit `≤ M` has its versions as ordinary entries. `M ≤ visible_ts`. It is the store's apply frontier (S-STORE §1). |
| `W` | The GC watermark (§9.1): `W ≤` every registered ts, `W ≤ M`, monotonic. |
| snapshot registry | The one mutex that holds every registered ts and publishes `W` (§3.6). |
| live-txn registry | The in-memory map `TxnId → owner handle` of every large txn of the current boot whose provisional entries may still exist. A txn registers when it becomes large, before it writes its first provisional entry, and deregisters after its finalize or cleanup has deleted the last one (§2.4). It is a leaf lock (§2.6). Distinct from the snapshot registry. |
| boot checkpoint | The checkpoint every read-write open runs after recovery; its meta is durable before the first txn starts (§2.5, §3.7). |
| boot id | The id of a read-write boot: the newest of its boot checkpoint's `ckpt_id` low 32 bits, one above the opened meta's `boot_id`, and one above every boot id its recovery walk accepted (§2.5, S-STORE §14 step 8). Not S-STORE's checkpoint epoch `e`, which is one higher after the boot checkpoint's flip. |
| key column | As v7.8: a column of any non-partial, non-expression unique index of the relation. |

---

## 2. Data

### 2.1 Write set (N2)
**Content.** Per txn and per tree, an ordered map from user key to that key's **layer stack**.
- **The layer semantics are v7.8 §2.1, verbatim**, with "intent" read as "the txn's write-set entry for the key". They cover `Layer {seq, data_seq, data, lock}`, `Write {value, key_changed} | Delete {moved} | Absent`, the `key_changed` stickiness relative to the newest committed version, lock-only requests that never replace own data, `s = max(seq, top.seq)`, and shared modes never stored in layers.
- **`key_changed`** is decided against the newest committed version, read with the newest probe (S-STORE §8.2, with §4's provisional rule). It may be said too often, never too seldom: too often only locks more, and refuses a KEY SHARE that could have gone on. So a write after the txn's own delete has it (v7.8 §2.1) also where the delete was of the txn's own insert and no committed version lies below.
- **Widths.** `seq` and `data_seq` are `u32`. A txn that needs more than `2^32 − 2` commands gets 54000, as in PostgreSQL.

**The key log.** One `(seq, tree, key)` record per layer pushed or modified, appended **before** the change (v7.8's write-set log). It serves:
- `ROLLBACK TO` (§5.5);
- apply (§3.1);
- materialization and finalize (§3.2);
- abort cleanup (§7.1);
- the purge of released entries (§3.3).

**Size check.** A write whose entry key would exceed `K_MAX` is refused with 54000 when it enters the write set (S-STORE §3.2, I-KEY-SIZE).

**Small and large.** A txn becomes **large** when its write set holds more than `preapply_rows` data layers or more than `preapply_bytes` of write-set memory, each set per mode by R-1-memory §6.1 and §7.1. Write-set memory counts **every** layer, top and non-top (savepoints keep non-top layers, v7.8 §5.5), and the key log. It stays large until it ends.
- **Record fit.** `preapply_bytes` must be `≤ wal_seg_size / 4`. A small txn's `Commit` ops are its top layers, which are part of its write-set memory, and that account counts each op with at least the length it has in the record, the record's fixed parts included, so they fit in one `Commit` record (S-STORE §12.2). A write that would pass the bound is refused, or makes the txn large, at the write. No client input reaches the append's error for a record that is too long, since that error stops the store.
  - *The longest write.* A `Chunk` has 4 bytes, its `seq`, that a `Commit` has not (S-STORE §12.3). A write that no `Chunk` can hold alone is refused with 54000 when it enters the write set, in a small txn too, so every write that is taken fits whichever record carries it.
  - *Other ops.* What a record carries besides the top layers (a `RequireCkpt`, `CreateTree`, `DropTree`, `Ddl`, a before-image; S-STORE §12.3) counts in the account by the same rule, from when the txn takes it on; the card that first puts such an op into a txn's record adds it to the count. The commit path compares the whole record's length with the bound before it asks for room (§3.1 step 1); a record past it fails the COMMIT with 54000 and aborts the txn, with nothing appended, so a slip in the count costs one txn and not the store.
  - Test `t_record_fit` (§11.4). Mutants **ENCODED-LENGTH-UNCOUNTED** (the account counts the values without the ops' own bytes, so many tiny rows pass the bound) and **CHUNK-SEQ-UNCOUNTED** (the longest write is measured against a `Commit`, so one within 4 bytes of the bound is taken and fits no `Chunk`).
- **Chunking.** A txn is chunked in the WAL **iff** it is large (§3.2).
- **Bounded apply.** A small txn applies at most `preapply_rows` entries at commit, which bounds the stall of later commits (§3.1).
- **Who sets the numbers.** R-1 owns the numeric defaults (R-1-memory §6.1, §7.1), and B-1d measures the stall against them (§12 O2).

**Representation.**
- **Small txns** keep the whole write set in memory. The configuration must give `ws_mem ≥ preapply_bytes`. Since the large threshold counts all write-set memory, a small txn never spills.
- **Large txns** materialise top layers as provisional entries (§2.4, §3.2). A materialised top layer **is** its provisional entry: no second copy of its data is kept. Non-top layers that are still needed (v7.8 §5.5's layer-compaction rule) and the key log stay in memory up to `ws_mem` (R-1-memory §6.1 and §7.1 set it per mode). Beyond that they spill to sorted runs in a temp file through `Env`. Temp files are deleted at open and are never WAL or tree content.
- **Equivalence.** Every representation answers the same layer-stack queries (I-WS-SPILL). Spilled runs are immutable, and `ROLLBACK TO` marks dead seq intervals in them (§5.5).
- **N16.** Write-set memory is a per-txn account. When nothing can spill and the account is exceeded, the write fails with 53200. W6 measured 117 B/key for an all-in-memory write set (`spikes/e1-bench/README.md` §W6).

**Own reads (I-HALLOWEEN).** A statement with start `seq0` reads, per key, the newest own layer with `seq < seq0` (v7.8 §4 step 1, own case): `Write` gives its value, `Delete` gives absent, and `Absent` or no such layer falls through to the committed read (§4). A large txn's own provisional entry is one of its own layers (it carries `seq` and `data_seq`), never committed data. **I-HALLOWEEN** (kept): a statement never sees its own writes with `seq ≥ seq0`. An own read answers a value, no own layer, or an error: a spilled layer is read from a temp file, and that read can fail (58030). The error fails its statement and does not poison the store, as a temp-file write's does (R-1-memory §6.6). It is never taken for "no such layer", which would fall through to the committed read and hide the txn's own write (mutant SPILL-ERROR-AS-ABSENT, `t_ws_spill_halloween`).

### 2.2 Lock table (N2)
**Shape.** In memory, per tree, ordered by user key.
- **An entry** is `{key | range [lo, hi], owner handle, modes, data flag}`, with the seq at which each mode, and the data flag, was first held (§5.5). It holds no values: it is v7.8 §2.1's intent reduced to mode, top-layer `Absent`-ness and owner (PLAN-v3 N2).
- **Modes.** KEY SHARE and SHARE (shared); NO KEY UPDATE and UPDATE (exclusive). The conflict matrix and the requested mode of each operation are §6.1's. Shared modes now live in this table as well (v7.8 kept them in a separate one). Several holders may share a key under compatible modes.
- **Data flag.** True iff the owner's top layer for the key has data (it is not `Absent`). For a range, it is true if that holds for any key in the range. It is set **before** the owner's SSI writer-side check (§8.2), as a store made **under the entry's partition mutex**, which every lock-table check (§8.1 step 2) also takes. So a check that follows the store observes it (§8.3, event `F`; mutant **FLAG-RELAXED**: a relaxed store outside the mutex). `ROLLBACK TO` recomputes it (§5.5); a range may keep it conservatively.
- **Ranges** arise only from escalation (§6.2) and from deferrable-prefix locks (§0.2). The effective mode of txn `T` on key `k` is the strongest mode among `T`'s entries covering `k`.

**The owner handle.** An entry refers to its owner through a counted handle to the owner's **shared state**:
- `TxnId`, isolation level and owner state;
- the wake generation (§6.3);
- the SSI link (§8).

The shared state outlives every handle, so a lookup through a handle never misses. This replaces v7.8's status table, its truncation and the "missing status means ended" rules.

**Owner states.** The transitions are `Open → Committed(c) → Released(c)`, `Open → Released(⊥)` (a commit with no ts, §3.1 step 0) and `Open → Aborted`.
- **Committed(c)** is set before `visible_ts` reaches `c` (I-VIS).
- **Released(c)** is set only after `visible_ts ≥ c` (§3.3).

**Ended owners are free.** An entry whose owner has ended **conflicts with nothing**, and an acquirer replaces it. This extends v7.8 §6's "conflict checks ignore ended holders" to every entry, and it is what makes release O(1) (§3.3).

**Rules.**
- **Every key-existence and row operation locks its key**, including keys that do not exist yet (N2).
- **A committed owner that is not yet released is a live holder** for every writer-side decision: the writer waits, and release wakes it (v7.8 §3.2).
- **I-LOCK.** No two live holders hold conflicting modes on one key, counting ranges.
- **Budget.** Entry memory is a per-txn N16 account (`lock_mem`, R-1). Escalation (§6.2) keeps it bounded. A txn that still exceeds it after escalation gets 53200.
- **Concurrency (PLAN-v3 §4 decision block, "Contended writes"; S-STORE §19 T3).** An acquire or a release touches one partition of one tree's table, and there is no global mutex on those paths. For ranges this holds only because a range entry never crosses a partition boundary: escalation runs (§6.2) and deferrable-prefix ranges are split at partition boundaries, and a range request is acquired partition by partition in key order. B-1b must honour that. Coalescing (§6.2) must be atomic against concurrent acquires inside the runs it creates (I-LOCK). For now each tree's table is one partition, behind the one function that picks it, so no range is split; B-7 measures a hot table and may split it. B-1b designs how; `spikes/e1-mvcc/src/common/lock_table.rs` (the owner-word handshake) is the reference for the whole-table case.

### 2.3 Versions in trees
Committed versions are S-STORE §7 entries. v7.8 §2.2's value headers map onto tags as follows:

| v7.8 header | Tag |
|---|---|
| 0x00 live | 0 (4 in an overflow chain) |
| 0x01 live, `key_changed` | 2 (5 in an overflow chain) |
| 0x02 tombstone | 1 |
| 0x03 moved-tombstone | 3 |

Apply maps `Write {key_changed}` and `Delete {moved}` accordingly. The payload bytes are opaque here (C-T6 and S-3 own them).

### 2.4 Provisional entries (large txns)
**Encoding** (S-STORE §7.1, §7.3, edited with this draft).
- **Key.** The entry key is `entry_key(k, u64::MAX)`, which is the head of k's group and equals `seek_newest(k)`. A tree therefore holds at most one provisional entry per user key.
- **Tags 6–8:**
  - **6, provisional live:** `txn (u32 boot, u64 n)`, `seq u32`, `data_seq u32`, `flags u8` (bit 0 = `key_changed`), then the value bytes;
  - **7, provisional tombstone:** `txn`, `seq`, `data_seq`, `flags` (bit 0 = `moved`);
  - **8, provisional live in an overflow chain:** `txn`, `seq`, `data_seq`, `flags`, then the chain's reference: `len u64`, `first LPID u64`, `value_check u32` (S-STORE §6.7, §7.3; card S-OMEGA-7). A conversion copies the reference whole.

**Meaning.** A provisional entry of owner `T` on `k` is `T`'s current top data layer for `k`.
- **To `T`** it is an own layer (§2.1).
- **To every other reader** it is invisible while `T` is `Open` or `Aborted`. Once `T` is `Committed(c)` or `Released(c)`, it is **a version of `k` at ts `c`**, exactly as `k@c` would be (§4).

**Writing.** Only `T` writes its provisional entries, only while `T` is large, and only while `T` holds an exclusive lock covering `k`.
- **I-PROV-LOCK.** Every provisional entry whose owner is `Open` has its owner holding an exclusive lock-table entry that covers its key.
- **Before writing,** `T` settles any provisional entry already at `k`'s head (rule (b) below). Under I-PROV-LOCK that entry's owner has ended or is dead.
- `T` may replace or delete its own provisional entry, for example on a rewrite or a `ROLLBACK TO` (§5.5). Replacing or deleting a tag-8 entry frees its overflow chain in the same gated operation (S-STORE §6.7), unless the new value is that same chain.

**Dead entries.** A provisional entry whose `txn.boot` differs from the current boot id (§2.5) is **dead**. A read-only open has no boot id, so every provisional entry is dead to it.
- Nobody ever reads a dead entry as data, and that is decided from its bytes alone, with no lookup.
- Every provisional entry in a recovered store is dead, because recovery takes committed data only from the WAL (S-STORE §14).

**Owner lookup (I-PROV-LOOKUP).** A reader that meets a current-boot provisional entry resolves its owner through the **live-txn registry** (§1; `TxnId → handle`), **while still holding the latch of the leaf it read the entry from**.
- The registry is a **leaf lock** (§2.6): it is taken under a page latch, and nothing is acquired while it is held. A lookup is a map read; it never waits on the owner (I-NOBLOCK; mutant **LOOKUP-WAITS**).
- An owner registers when it becomes large, before its first provisional entry, and deregisters only after every one of its provisional entries is gone (§3.2 finalize, §7.1 cleanup).
- Every deletion of a provisional entry holds that leaf's exclusive latch.
- So the lookup never misses. A miss on a current-boot entry is a fatal invariant violation: the engine poisons the store.

**Settle.** `settle(e)` acts on the provisional entry `e` of owner `T` on key `k`, according to `T`'s state:

| T's state | Settle |
|---|---|
| `Committed(c)` or `Released(c)` | **Convert.** Insert `k@c` with the ordinary tag (6 → 0 or 2, 7 → 1 or 3, 8 → 4 or 5, by the flags). Then delete `e` if it is still `T`'s. For tag 8, the chain moves to the new entry and the delete does not free it |
| `Aborted`, or `e` is dead | **Delete** `e` if it is still the same entry (for tag 8, freeing the chain) |
| `Open` | Never settled |
| `Released(⊥)` | **Never present.** `T` reaches `Released(⊥)` only with no data layers, after `ROLLBACK TO` has deleted every provisional entry it had (§3.1 step 0, §5.5), and an entry is deleted under its leaf's exclusive latch before that store. A settler resolves an entry's owner under that leaf's latch (I-PROV-LOOKUP), so it cannot see `⊥` while the entry exists. A settler that finds one has hit an invariant violation: the engine poisons the store |

- **Conversion is one gated operation** (S-STORE §5.6): the insert first, then the delete. So no image ever holds both entries (I-CKPT-AT-T), and a reader that misses `e` finds `k@c` (**I-PROV-CONVERT-ORDER**; §4's head-first rule).
- **The settle stripe.** A conversion holds the **settle stripe** of `(tree, k)` for its whole duration: a striped mutex. It is **not** a leaf: it sits above the epoch gate and page latches and below lock-table entries and txn waits (§2.6). A settler takes it while holding no page latch and no lock-table partition mutex (settler (b) may hold its lock-table *entry* on `k`), and never waits on a txn while holding it. Two settlers of one entry therefore serialise, and the second finds `e` gone and does nothing. Mutant **STRIPE-UNDER-LATCH**: a settler takes the stripe while holding a page latch, which can deadlock against a settler that holds the stripe and descends.
- **Idempotence.** An identical re-insert of `k@c` is a no-op (S-STORE §9.1). A delete is conditional on the entry's identity, checked under the exclusive latch.

**Who settles.** There are exactly three settlers:
- **(a)** `T` itself: finalize (§3.2) or abort cleanup (§7.1);
- **(b)** inline: a txn that holds an exclusive lock covering `k` and is about to write its own provisional entry on `k`;
- **(c)** for dead entries only: the GC sweep, the page-local prune (dead inline entries, tags 6–7, only; never tag 8, S-STORE §10.3), or any writer on `k`. Each is a single conditional delete, with no stripe.

There is **no resolver job**, nothing is persisted about `T` beyond its WAL records, and no state about `T` outlives its own finalize or cleanup.

### 2.5 Txn identity, boot id, no system keys
- **TxnId** is S-STORE §12.2's `txn` field. `n` is a counter dense per boot, kept in memory, starting at 1 (S-STORE §12.2: `n = 0` is that of a `SegmentEnd` or a `Close`, which belong to no transaction).
- **The boot id** is the newest, in serial-number order (S-STORE §12.5), of three values (S-STORE §14 step 8): the low 32 bits of the `ckpt_id` of the **boot checkpoint**, the checkpoint every read-write open runs after recovery (§3.7); one above the opened meta's `boot_id`; and one above the newest boot id the recovery walk accepted, that of a `Close` at which it ended included. It is not S-STORE's checkpoint epoch `e`: after the boot checkpoint's flip, `e` is one higher (S-STORE §1). v8 draft 8.0 called it the "boot epoch".
  - **The boot checkpoint is durable before the first txn.** No txn starts (and so no `TxnId` is issued and no `Chunk` is appended) until the boot checkpoint's meta is synced (S-STORE §13 step 5). Mutant **BOOT-CKPT-NOT-DURABLE**: txns start after step 0; a crash before step 5 leaves the previous meta durable, and the next boot's checkpoint gets the same `ckpt_id`.
  - **It always writes a new meta**, with `ckpt_id` one above the recovered meta's, even when no page is dirty. Mutant **BOOT-CKPT-SKIP-CLEAN**: a clean open skips the checkpoint and reuses the recovered meta's `ckpt_id`, which the previous boot already used.
  - **Why boot ids do not repeat where it matters.** With both rules and S-STORE §14 step 8, each boot's id is newer than the opened meta's and than every record its recovery accepted, so no two boots whose records one walk can reach share an id (this file compares them for equality only; S-STORE §12.5 also orders them in serial-number order, sound while fewer than `2^31` checkpoints separate two compared boots; a repeat would need `2^32` checkpoints). Id 0 is meta 0's alone (S-STORE §2.2), and no transaction has it: the creating session goes on with boot id 1, from the boot checkpoint that ends the creation (S-STORE §2.3 step 6). A meta lost after its sync can still repeat the id of a boot none of whose records any walk reached; those records lie past the valid end.
  - **Why the boot checkpoint is needed.** Without it, a boot that crashes before its first checkpoint is followed by a boot with the same id. Its counter restarts, and its `TxnId`s collide with the dead chunks of the crashed boot that still lie in the replay span. Recovery would then attach those chunks to the new txn's marker (mutant **BOOT-ID-REUSE**, draft 8.0's EPOCH-REUSE).
  - The boot checkpoint also places `wal_start_lsn` past the crashed boot's unmarked chunks (S-STORE §12.6: a transaction aborted before the flip does not count).
  - **Read-only opens (N11)** run no boot checkpoint and have no boot id. They start no write txn and write no provisional entry, so every provisional entry is dead to them (§2.4). Every txn in a read-only open is READ ONLY, and any data write, DDL or sequence advance gets 25006. S-STORE §14.1 specifies what such an open replays and what it refuses.
- **No system keys.** v7.8 §2.3's `/sys/txn`, `/sys/epoch`, `/sys/ts_hwm` and `/sys/gc_w` are gone:
  - committed state is the WAL plus the trees;
  - the boot id comes from the boot checkpoint;
  - ts restarts from the recovered frontier (§3.7);
  - `gc_w` lives in the meta (S-STORE §10.5).

  `/sys/ts_clock` (the AS OF wall-clock samples) is held in memory and restarts empty (§9.1).

### 2.6 Lock order
Outermost first. A thread holding a lock acquires only locks further down the list.
1. **Lock-table entries** (held logically, across operations) and **txn waits** (`wait_for`, §6.3). **A counter's mutex** (C-T6-rehost §6) splits this level: it sits below the lock-table entries its caller holds, and above the reservation txn's own lock-table entry and txn waits, everything at levels 2–5, and every short internal mutex. A thread holds at most one counter mutex, and a reservation txn allocates nothing.
2. **The settle stripe** (§2.4).
3. **The epoch gate**, shared (S-STORE §5.6).
4. **Page latches**, in S-STORE §5.3's order (top-down, left to right).
5. **Leaf locks:** the live-txn registry (§2.4). Nothing is acquired while a leaf lock is held.

**Short internal mutexes** (lock-table partition mutexes, the relation-lock and advisory-lock tables' mutexes, which also guard the places of their waiting requests, the wait-for graph's mutex and each waiter's parker mutex (§6.3), the SSI mutex, the sequencer critical section and the snapshot registry) are never held while acquiring a stripe, the epoch gate or a page latch, nor while waiting on a txn. Among themselves, the SSI mutex precedes the sequencer critical section (§8.4), none of them is held while taking another partition mutex, and the graph mutex and every parker mutex are leaves: nothing is taken while one is held. An object with a queue has its holders and its queue changed only under its table's mutex and the graph mutex together, so whoever holds either may read them (§6.3 "Queueing"). And none of them is held while a record waits for room in the WAL's buffer (§3.1 step 1; mutant ADMIT-UNDER-SSI, §8.4). In this order the room that a commit holds stands just above them: its holder takes nothing of levels 1 to 5 and asks for no second room (I-COMMIT-ROOM, §3.1 step 1).

**Who takes what.** A reader takes page latches, then the live-txn registry under the leaf latch (I-PROV-LOOKUP). A converter (settlers (a) and (b)) takes the stripe, then the gate, then latches. Settler (b) already holds its lock-table entry on `k`. Settler (c) takes no stripe. Writers take their lock-table entry before any stripe, gate or latch (§5.1), and never take a stripe while waiting.

---

## 3. Commit pipeline and visibility

### 3.1 Small txn commit
The order below is binding (**C-COMMIT-ORDER**).
0. **Pre-commit.**
   - Run the deferred constraint checks (v7.8 §5.3), the WITH HOLD materialisation and deferred-trigger fixpoint (v7.8 §3.1), and, for a SERIALIZABLE txn, the SSI pre-commit (§8.4).
   - A txn with no data layers takes no ts and writes no `Commit` or `CommitMarker`. Its owner state goes `Open → Released(⊥)` in one store: ended, so its entries are free, and committed, so SSI treats it as a committed txn with no writes (v7.8 §8). It then wakes its waiters and releases its relation and advisory locks (§3.3 steps 2–4), and acks.
   - A large txn can reach commit with no data layers after `ROLLBACK TO` (§5.5 deleted its provisional entries). It commits as above. Its unmarked chunks are ignored by recovery and count as aborted for S-STORE §12.6, and its cleanup continuation deregisters it (§7.1).
1. **Sequence and append.** In **one critical section**: assign `c` = the next ts, set the owner state to `Committed(c)`, insert `c → TxnId` into the SSI writer map for SER txns (§8.5), and append the `Commit` record to the WAL queue. The record carries the top data layers in key order per tree (S-STORE §12.3). It is encoded, and admitted to the room of the WAL's buffer (S-STORE §12.4, "A full buffer"), **before** the critical section, which so waits for no room, no write and no sync; a `CommitMarker` likewise (§3.2). It is admitted after every part of step 0 that can wait for a lock or a transaction, and from then until its append the commit waits for nothing but short internal mutexes, so no commit that holds room waits for a transaction that waits for room. A commit that fails between the two gives the room back.
   - **What the apply would refuse is refused before the append.** The write set's bounds on a key and on a record come from the opened store's own page size and segment size, not from a caller. Before the record is admitted, each tree that the write set names, those of its entry deletes included, is looked up, unless the record itself creates it. An error here aborts the txn, and the store goes on. If the apply found it, the store would stop, and once the record is durable each later open would fail at the same write.
   - I-WAL-TS-ORDER (S-STORE §12.4); mutant TS-AFTER-APPEND.
   - **The room's holder (I-COMMIT-ROOM).** From its admission until it appends or gives the room back, a commit waits for no transaction, takes no lock-table entry, stripe, gate or latch, and asks for no second room. The mutexes it does wait for are held by nobody who waits for room (§2.6). So every holder reaches its append or gives up, and either wakes those who wait for room. The gate is on the list because a `Chunk` may wait for room inside a gated operation (§3.2) while a checkpoint's flip waits for that operation: a holder that then asked for the gate would wait behind the flip. No code finds a breach, and the wait-for graph does not show one, so a test judges it: `t_commit_room` (B-1c, harness), with a WAL buffer as long as one commit's record. (a) `T1`'s step 0 waits until `T2` has ended (a test's stand-in for a deferred check that waits), while `T2` commits; (b) two txns commit at once. Under every schedule explored, all the commits return within the step budget. Mutants **ROOM-ACROSS-WAIT** (the record is admitted before step 0's checks: in (a) `T1` holds the room that `T2` waits for) and **ROOM-TWICE** (a commit asks for its room in two halves: in (b) each holds one and waits for the other's).
2. **Apply.** Insert one entry per top data layer at ts `c` (S-STORE §9.1).
   - It starts after the append (S-STORE §12.4) and runs concurrently with other commits' applies and with the group sync.
   - A physical error is fail-stop (S-STORE §9.2, I-FAIL-STOP).
3. **Make visible.** Once applied, and for `synchronous_commit=on` once durable (`durable_end ≥` the end of its record, S-STORE I-ACK-PREFIX, §12.4), mark `c` visible. `visible_ts` advances over the contiguous visible prefix (C-VISIBLE-PREFIX, `spikes/e1-mvcc/src/common/sequencer.rs`).
   - An `off` commit is marked after its append and apply. It still cannot become visible before an earlier `on` commit's sync, because the prefix is contiguous (v7.8 §3 step 4). It can become visible before its own record is written, so a crash may take a commit that a snapshot has seen. What a snapshot saw is there after a crash for `on` commits only.
4. **Release** (§3.3), only once `visible_ts ≥ c`.
5. **Ack** (§3.4), only once `visible_ts ≥ c`, and once S-STORE I-ACK-PREFIX holds for its record: for `on` once `durable_end ≥` its end, for `off` once `written_end ≥` its end (S-STORE §12.4).

**No abort, no skipping.** After step 1 the pipeline never aborts a txn. A physical failure is fail-stop, and the pipeline never fills a ts hole by skipping. From the call that appends until the release (step 4), a thread that leaves the pipeline, by an error or by a panic, stops the store: it makes the poison mark (S-STORE §9.2), if none is made, before the txn's state changes or a lock of its goes. Otherwise others would go on as if the txn had never been, while its record may be in the WAL, and `visible_ts` would wait for `c` for ever.

**The stall is bounded.** A later commit's visibility waits for each earlier in-flight commit's apply. For a small txn that is at most `preapply_rows` inserts, and large txns flip in O(1) (§3.2).

### 3.2 Large txn: pre-apply, flip, finalize
A large txn materialises its data before commit, so that its commit makes it visible in O(1). This is X-4's "Large-txn head-of-line" item: the PLAN-v3 §3.4 trigger is fired.

**Materialize(k)** writes `k`'s current top data layer as two things:
1. an op in a `Chunk` record (S-STORE §12.3);
2. `T`'s provisional entry on `k` (§2.4): inserted, replaced, or deleted. It is deleted if the top layer no longer has data, and the chunk op is then `Delete{revert}` (S-STORE §12.3).

Rules:
- **Settle first.** Before writing its own provisional entry, `T` settles any foreign provisional entry on `k` (§2.4 (b)).
- **When.** Materialization runs whenever the write set would exceed `ws_mem`, as the large txn's way of spilling top layers, and at commit step 1′ for every top layer not yet materialised. The implementation may also run it earlier.
- **Gate holds.** Each materialization is a gated operation, or a bounded batch of them. A checkpoint flip never waits on more than one bounded batch. The gate covers the materialization's page mutations, not its `Chunk`'s reservation, which may be made inside the gated operation or outside it: a reservation is not a gated operation, and the store's append takes neither the gate nor, for a `Chunk`, the sequencer critical section (S-STORE §12.4).
- **WAL head-of-line.** `Chunk` records share the WAL queue with every other commit, and an `on` commit's ack waits for every byte appended before it to be durable (S-STORE I-ACK-PREFIX, §12.4). So a large txn keeps at most **one batch** of **unsynced** chunks in the queue: it appends its next batch only after the previous one is synced. A batch is at most `chunk_batch` bytes (R-1-memory §6.1 and §7.1 set it per mode), **or one `Chunk` record** if that record alone is larger. A record is indivisible and may be up to `wal_seg_size / 4` (S-STORE §12.2), for example one op with a large value, so the bound per large txn is `max(chunk_batch, its largest Chunk record)`. A small `on` commit's group sync then covers at most one batch per active large txn, in every phase (materialisation, step 1′, the marker). The marker's own sync covers at most one batch plus the marker, so conflicting waiters resume promptly after the flip (`t_w6_shape_hol`). Mutant **CHUNK-QUEUE-UNBOUNDED**: chunks are appended without waiting for the previous batch's sync. Its deterministic catcher is `t_chunk_queue_bound` (§11.4); `t_w6_shape_hol` catches it only as a perf regression.
- **Supersede.** A later chunk op on the same `(tree, key)` of the same txn supersedes the earlier one. That happens on a rewrite of the key and on `ROLLBACK TO` (§5.5). Recovery applies the last op per key (S-STORE §14).
- **I-PROV-WAL.** Each provisional entry equals the last chunk op appended for its key.

**Commit of a large txn T.**
0. **Pre-commit**, as in §3.1.
1′. **Materialise** every remaining top layer. `T` is still `Open` and still holds its locks, so nobody waits on `T` longer than they would wait for any open txn.
1. In **one critical section**: assign `c`, set `Committed(c)`, insert the writer-map entry (SER only), and append `CommitMarker{nchunks}` (I-WAL-TS-ORDER). The marker is admitted to the WAL's buffer after step 1′ has appended the last `Chunk`, since each `Chunk` asks for room of its own (I-COMMIT-ROOM, §3.1 step 1).
2. **Flip.** The state store of step 1 is the flip. From then on, every provisional entry of `T` reads as a version at `c` (§2.4), so all of `T`'s writes become versions at once (**I-PROV-ATOMIC**). Mark `c` visible: for `on`, once durable (S-STORE I-ACK-PREFIX). This is a large txn's "apply", and it is O(1).
3. **Release** (§3.3) and 4. **Ack** (§3.4), as in §3.1.
5. **Finalize.** Settle (convert) each provisional entry of `T`: walk `T`'s key log in key order per tree, one gated operation per conversion. Then mark `T` finalized, which may advance `M` (§3.5), and deregister `T` from the live-txn registry.
   - **Where it runs.** Finalize is `T`'s continuation: on a job thread in server mode; in embedded and wasm mode, in bounded steps run cooperatively at later commits and checkpoints (N10).
   - **Nobody waits on it.** Readers do not (I-NOBLOCK). Writers of `T`'s keys do not, because `T`'s locks are already released. Unrelated commits do not, because `visible_ts` does not wait for it.

**Cost.** A large txn writes each key to the tree twice (provisional, then converted) and once to the WAL, plus any supersedes. This is accepted. Applying at commit instead would put O(keys) on the ack path of every later commit, once acks wait for visibility (§3.4). The revisit trigger is §12 O3.

### 3.3 Release
- **When.** Only once `visible_ts ≥ c` (C-COMMIT-ORDER; mutant **RELEASE-BEFORE-VISIBLE**). For an aborted txn, see §7.1.
- **What.**
  1. Set the owner state to `Released(c)`, one store.
  2. Bump the wake generation.
  3. Wake every waiter registered on the txn, removing their wait-for edges first (§6.3, "Waking").
  4. Release relation locks and advisory locks, each with the walk of its object's queue (§6.3 "Queueing"), and end deferrable-prefix waits (v7.8 §3 step 5).
- **Cost (I-RELEASE-O1).** O(1) plus O(waiters), and one walk for each relation or advisory lock whose object has a queue; independent of how many keys and ranges the txn holds: its entries are free from step 1 on (§2.2).
  - W6 measured 325,680 (b) and 437,257 (c) one-row txns slipping through an O(keys) release tail (`spikes/e1-bench/README.md` §W6).
  - Mutant **RELEASE-OKEYS**: release visits the txn's entries before waking its waiters.
- **Purge.** The released txn's entries are removed from the table afterwards, to return memory: by its continuation for a large txn, or inline after the wake for a small one.
  - A purge changes no conflict outcome, because an ended owner's entry is already free.
  - An acquirer may replace an ended entry before the purge reaches it. The purge removes only entries that still point at its own handle.

### 3.4 Ack and commit visibility
**The rule (I-ACK).** COMMIT returns only once `visible_ts ≥ c`, and for `on` once S-STORE I-ACK-PREFIX holds for its record (§12.4: the contiguous written-and-synced prefix through its record); for `off`, once `written_end` is at or above its record's end. This settles the X-3 gate observation, which X-4 assigned here (decision block, "Commit visibility").
- **Read-your-commit.** The session's next snapshot is `S = visible_ts ≥ c`, so it sees its commit.
- **No 40001 against your own delete.** An RR txn that puts a key after the session's own committed delete of it finds the newest version to be that tombstone at `c ≤ S`. The §5.1 RR check therefore does not raise 40001.
- **Across sessions.** Every snapshot taken after the ack sees the commit (v7.8 I-ACK).

**Why not a session floor.** A floor `F > visible_ts` would give the session snapshots that include commits still being applied. A read at such an `S` must then either wait for those applies, which breaks I-NOBLOCK, or miss them, which breaks the guarantee. Waiting for `visible_ts ≥ c` costs at most one bounded apply of an earlier small commit (§3.1), because large txns flip in O(1).

**A COMMIT whose outcome is unknown.** From the call that appends its `Commit` or `CommitMarker` on, a COMMIT that does not succeed returns the poison's error, and its outcome is unknown (§3.1; S-STORE §9.2 item 4): after the next open the txn is there whole, or not at all. This holds for every error from there on, also where the txn is in fact durable. After the release (§3.1 step 4) no mark is asked for, so a COMMIT that fails there may leave none, as after a panic; to its client it is unknown all the same. The client reads the error with its class unchanged (58030 or XX001, say), at severity FATAL, with a message that says that the transaction may have committed, and the server ends the connection. The class is not 08007. An error before that call is not of this kind: the txn is aborted (§7.1).

**Tests (B-1c).**
- `t_ack_after_visible`: the apply gate holds a lower commit. The higher COMMIT must not return until the gate is released, and a read-back right after it returns sees it (1,000 of 1,000).
- `t_rr_put_after_own_delete`: no 40001 in 10,000 rounds, with a lower commit held pending at random.
- Mutant **ACK-BEFORE-VISIBLE**: the spike's `commit_with`, which runs `mark_applied` and returns (`spikes/e1-mvcc/src/common/commit.rs`).

**The commit-visibility window is kept (v7.8 §3.2).** Between `Committed(c)` and `Released(c)`, every writer-side decision treats the owner as a live holder. Readers need no rule, because `S ≤ visible_ts`.

### 3.5 Frontiers
- **`visible_ts`**: the largest `t` such that every commit `≤ t` is applied (small) or flipped (large), and durable if `on` (`durable_end ≥` its record's end, S-STORE I-ACK-PREFIX). So an `on` commit never becomes visible over an unwritten earlier batch (PG parity).
- **`M`**, the materialized frontier: `M = min(visible_ts, min{c(T) − 1 : T large, committed, not finalized})`.
  - `M` is monotonic: a new flip has `c > visible_ts ≥ M`.
  - Every commit `≤ M` has its versions as ordinary entries in the trees.
- **The store's apply frontier is `M`** (S-STORE §1; §13 step 0 takes `T := M`).
  - So no checkpoint image depends on a provisional entry. Image `k` holds every commit `≤ T` as ordinary entries (I-CKPT-AT-T (a)).
  - A finalizing txn has `c > T`, so after a crash it is replayed from its chunks, which S-STORE §12.6 retains because its marker is not below `T`.
  - Mutant **CKPT-T-VISIBLE**: the checkpoint takes `T := visible_ts` while a large txn finalizes. A crash after that meta loses the txn's unconverted keys, because their provisional entries are dead and replay skips commits `≤ T`.
- **`W ≤ M`** (§9.1). GC never runs at or above an unfinalized large commit. That makes S-STORE A-GC-STABLE (2) hold: conversions insert at `c > M ≥ W`. It also keeps S-STORE §10.5's `gc_w ≤ T`.
  - Mutant **W-ABOVE-M**. Large `T` commits at `c` while its finalize is parked. A later txn deletes `k` at `ct > c`. A sweep at `w ≥ ct` elides that tombstone together with the older versions. The conversion then inserts `k@c` live, and a read at `S ≥ ct` resurrects `k` (a G-RESURRECT variant).
- **Lag.** `M` lags `visible_ts` only while a large txn finalizes. During that time, checkpoints have `T < c` (longer replay, with WAL retained from the txn's first chunk), and GC does not prune at or above `c`.

### 3.6 Snapshots and the snapshot registry
One **snapshot registry** mutex holds every registered ts and publishes `W` (§9.1). It is not the live-txn registry (§1, §2.4).
- **Taking a snapshot:** under the snapshot registry mutex, read `S = visible_ts` and register it, in one step. This is v7.8's I-SNAP-ORDER without views. Mutant **SNAP-TWO-STEP** (v7.8 seed 21).
- **A caller-chosen ts** (AS OF, a bulk-load pin, a segment build): under the mutex, check `W ≤ t ≤ visible_ts`, then register `t`. Otherwise AS OF gets 72000. S-3's bulk-load pin registers first and picks its load ts above the pin (`verdicts/S-1.md`, S-1-F1 item 2).
- **Lifetime: v7.8 §3.1, kept.**
  - RR and SER: until the txn ends. The snapshot is taken at the txn's first statement that needs one, not at `BEGIN`, as in PostgreSQL. RC: one for each statement, until the statement ends.
  - Cursors and portals: until they close.
  - WITH HOLD cursors are materialised at commit, before the SSI pre-commit, in the deferred-trigger fixpoint loop.
- **Latest-state reads** (deferred constraint scans, FK parent-side checks, the deferrable-prefix check) register `S = visible_ts` for the read's duration. v7.8's view counters and `vts` retire: nothing is truncated, and pages are read under latches, so a registered ts is all a read needs.
- **Stability.** A tree read at a registered `S` is stable. Entries `≤ S` change only through GC with `w ≤ W ≤ S` (S-STORE I-GC-READEQ), through settle (read-equivalent by §2.4) and through S-3's loads into unpublished trees.

### 3.7 Boot
1. Run recovery (S-STORE §14), then the **boot checkpoint** (§2.5; S-STORE §14 step 8). It always writes a new meta, and no txn starts until that meta is synced. A read-only open (N11) skips it (§2.5). It still replays S-STORE §14 steps 1–4, in memory, and writes nothing (S-STORE §14.1). Steps 2–3 below set its frontiers and `W`, which then never advance.
2. `next ts` = the recovered apply frontier + 1, and `visible_ts = M` = the recovered apply frontier. Replay inserts ordinary entries only, so every recovered commit is materialised.
3. **The watermark floor (I-W-FLOOR).** `W` = the store's `gc_w_used` when recovery's pass 2 ends: the recovered meta's `gc_w`, raised by every DropTree mark that pass 2 replays (S-STORE §10.5 "Drops", §14 step 4). The store's `gc_w_used` starts at the recovered meta's `gc_w` (S-STORE §10.5). The recovered pages were pruned up to `gc_w`, and the recovered directory holds every drop `gc_w_used` counts, so no registration may be admitted below it.
   - Mutant **W-FLOOR-ZERO**: `W` restarts at 0, so an AS OF at `t < gc_w` is admitted and reads a pruned state.
   - Mutant **W-FLOOR-META-ONLY**: `W` restarts at the recovered meta's `gc_w`, not at `gc_w_used` as pass 2 leaves it, so after a replayed drop an AS OF below the retiring DDL is admitted (S-STORE `t_drop_restart_floor` (d), B-6).
   - Test `t_w_floor_after_restart`: prune at `w`, checkpoint, crash, reopen; AS OF at `w − 1` must give 72000.
4. **Reused ts values.** The ts of commits lost in a crash may be reused. Nothing durable references them: every entry above `T` in an image has durable records and is replayed (I-CKPT-AT-T (b)); and a store whose image holds an entry above the recovered frontier, because those records no longer read back, never opens read-write (S-STORE I-WAL-COVER, §14 step 3a).
5. **No boot sweep.** Provisional entries from the previous boot are dead (§2.4), and no sweep exists for them (§12 O1).

### 3.8 Scalability requirements
These are not correctness rules. E7 and B-7 measure them; they address S-STORE §19 T3.
- The per-commit serial sections are §3.1 step 1 and the visible-prefix advance. Neither does per-key work.
- Lock acquire and release touch one partition (§2.2).
- The SSI mutex is taken only on SER paths, as in v7.8.

---

## 4. Read path (readers never block)
To read key `k` (or a range) at snapshot `S`, with statement start `seq0`, inside txn `R`:
1. **Own layer.** Apply §2.1's own-read rule. If it decides the key, stop.
2. **Committed data.** Use S-STORE §8.1 (point) or §8.3 (scan), with the provisional rule (S-STORE §8, as edited):
   - **The head.** The group's head may be a provisional entry `e` of owner `T`:
     - `e` is dead: ignore it;
     - `T = R`: ignore it, because step 1 already used it;
     - otherwise, resolve `T` under the leaf latch (I-PROV-LOOKUP). If `T` is `Committed(c)` or `Released(c)` with `c ≤ S`, `e` is a **candidate version at `c`**.
     - If `T` is `Committed(c)` or `Released(c)` with `c > S`, `e` is a version above `S`: it is skipped, and under SER it gives the edge `R → T` (§8.1 step 3), exactly as a skipped ordinary version would. Release does not end this: a released large txn's entry stays a version at `c` until its finalize converts it, and then the converted `k@c` gives the edge through the writer map. Mutant **RELEASED-EDGE-DROPPED**: only a `Committed(c > S)` owner gives the edge.
     - Otherwise (`Open` or `Aborted`), ignore it. An `Open` owner holds `k`'s lock (I-PROV-LOCK), so a SER reader's §8.1 step 2 already sees it.
     - `Released(⊥)` is never present (§2.4's settle table). While the reader holds the latch of a leaf that contains `e`, `e`'s deletion (which needs that leaf's exclusive latch) has not happened, and `T` stores `Released(⊥)` only after deleting every one of its entries. A hit is an invariant violation, and the engine poisons the store; it is never read as a version, since `⊥` has no ts to compare with `S`.
   - **The result** is the newer of the candidate and the newest ordinary entry `≤ S`. Both may exist while a finalize or a later small commit is in flight. If both are at `c`, they are the same version. A tombstone reads as absent.
   - **Head first.** The head is examined **before** the ordinary entries of its group. With I-PROV-CONVERT-ORDER, that is sufficient. Mutant **ORDINARY-FIRST**: the ordinary entries are read first, so a conversion that lands between the two reads makes the version vanish.
   - **Fast path.** Each tree keeps a count of registered owners that have provisional entries in it.
     - The count is incremented before an owner's first provisional entry in the tree, and decremented (release ordering) after its finalize or cleanup has deleted its last one there.
     - A point read that reads 0 (acquire ordering) may skip the head check, so S-STORE §8.1's single descent is unchanged when no large txn is active in the tree.
     - **When the count is read.** After `S` is registered (§3.6), and for a SER read after §8.1 step 2. A count of 0 read after `S` means every large txn that flipped at `c ≤ S` has already finalized in this tree (its versions are ordinary entries), and every later one flips at `c > S`. Read before `S`, a large txn could flip at `c ≤ S` between the two and its version would be missed. For SER, a large `W` that is released at `L` incremented the count before `L`, so a count read after `L` sees it unless `W` has finalized, and then the writer map gives the edge (§8.3).
     - Mutants: **COUNT-BEFORE-SNAPSHOT** (the count is read before `S` is registered), **COUNT-DEC-EARLY** (the count is decremented before the last conversion or delete), **COUNT-BEFORE-LOCKTABLE** (a SER read reads the count before §8.1 step 2).
     - Dead entries never affect a point read at `S < u64::MAX`, because `seek(k, S)` lands after them.
   - **Scans** apply the same rule per group.
     - Under SER, each skipped version with ts `> S` records `R → writer(ts)` (v7.8 §4 step 2; §8.5).
     - So a SER scan steps through the entries above `S`, instead of seeking over them. S-STORE §8.3's version-skipping seeks serve non-SER reads, and the part of a group at or below `S`.
3. **Kept clauses.** AS OF reads, the RR/SER relation storage-id rule (40001), the catalog at `t`, and index `built_at`: v7.8 §4's paragraphs are kept with §0.2.

**I-NOBLOCK** (kept). No step waits on another txn. The owner lookup is a live-txn registry read under a latch, never a wait (mutant LOOKUP-WAITS). A SER read also checks the lock table first (§8.1), which is a read, never a wait.

---

## 5. Write path

### 5.0 Operations
v7.8 §5.0 is kept with §0.2: row ops, key-existence ops and entry deletes. The lock target of an operation is `k`, or the prefix range for a deferrable unique entry.

### 5.1 The loop
An operation on key `k` by txn `W`, at snapshot `S`, with current command `seq`, statement start `seq0`, and requested mode `m` (§6.1):
```
loop:
  acquire(k, m)                                                     # §6.1
    for every live holder H ≠ W whose mode conflicts with m:
      key-existence op, every such H has data = false, and newest(k) is a live
        committed version of another row, at a
        ts ≤ visible_ts                         → 23505, or the §5.3.1 arbiter path  # no wait on lock-only
      NOWAIT → 55P03;  SKIP LOCKED → skip the row
      otherwise wait_for(W → H, gen(H) read where the conflict was seen); continue      # §6.3
    ended entries are replaced; W now holds an entry covering k in mode ≥ m

  # W holds k. No other txn can write k (exclusive modes), and no apply of k is in flight:
  # earlier holders released only after visible_ts ≥ their c (C-COMMIT-ORDER).
  # A conversion in flight is invisible to newest(k), by the head-first rule (§4).

  if W has an own data layer on k: own-row rules (§5.4); skip the newer-version rule
  elif row op (not an entry delete, §5.0):
    base = S, or the EPQ version's ts (§5.2), or v_r.ts (§5.3.1)
    n = newest(k)                       # S-STORE §8.2 with §4's provisional rule (I-NEWEST)
    if n is a data version with n.ts > base:   # KEY SHARE, at RC too: only if a version above base
                                               # is a tombstone, a moved-tombstone or key_changed
      RR/SER: undo-acquire; raise 40001
      RC:     EPQ (§5.2), still holding k
  key-existence op: unique check (§5.3) on the own top layer, else newest(k); never 40001 from n alone; never EPQ
  shared lock: done (the acquire has recorded its seq, as for every mode: §5.5)
  append (seq, tree, k) to the key log; push or modify the layer (§2.1)
  if the layer has data: set the entry's data flag; then the SSI writer-side check (§8.2)
  large W: materialise k per §3.2 (now or later)
```
**23505 without a wait** needs `ts ≤ visible_ts`. A holder's data flag is read before `newest(k)`, and in between that holder may write `k`, append and apply. The version found is then not visible yet and may not be durable, and a refusal that rests on it would have no reason if a crash took it. With a version above `visible_ts` the op waits, and the check after the lock decides.

**Undo-acquire.** An op that acquired or strengthened `W`'s entry on `k`, and then ends with no write and no lock (40001, 23505, 21000, 27000, an EPQ skip), restores `W`'s previous entry on `k`, or removes the entry if there was none. If `W` has used `k` since that acquire, as a trigger's command may, the entry stays as it is: the previous one would drop what that use needs. It also stays as it is if it has become part of an escalated run since that acquire (§6.2): the run is one entry for many keys, and undoing it would drop or weaken the locks of all of them (mutant UNDO-DROPS-RUN, §6.2). If the undo released anything, it bumps `W`'s wake generation and wakes `W`'s waiters (§5.5, §6.3). Mutant **ACQUIRE-LEAK**: an EPQ skip keeps the lock, so a later writer waits for the whole txn (I-LIVE).

**Early exits leave nothing behind.** The write set is private, and nothing reaches a tree before commit (or before materialisation, which only a large txn's own reads and §2.4's rules see). So an early exit leaves the trees as they were, and the lock table as undo-acquire leaves it.

**The checks run after the lock (directive (6)).** The RR check and the unique check run **after** the acquire, including after any wait, using the newest probe. That is the spike's order (`spikes/e1-arm-b/src/engine.rs:430–435`).
- **I-WW (kept).** Under RR/SER, a row op (not an entry delete) on a key with no own data never succeeds when the key's newest data version is newer than `S`. Mutant **RR-CHECK-BEFORE-LOCK**: W1 holds `k`; W2 (RR, with `S` before W1's commit) waits; W1 commits; W2 must raise 40001, and with the mutant W2's write succeeds (a lost update). Test `t_rr_check_after_wait`.
- **I-UNIQUE (kept).** Mutant **UNIQUE-BEFORE-LOCK**: a concurrent duplicate insert commits while the second inserter waits; the second must get 23505. Test `t_unique_after_wait`.
- **Shared modes.** The §8.2 precondition (the caller holds `k`'s lock) holds outright for exclusive modes and for SHARE. Under KEY SHARE, a compatible NO KEY UPDATE holder can commit concurrently. It can only produce a live, non-key-changing version, which KEY SHARE's rules ignore, so its race is unobservable.

### 5.2 RC EvalPlanQual
v7.8 §5.2 is kept with §0.2, with these changes (S-2a writes the full text):
- **EPQ runs while `W` holds `k`'s entry.** v7.8 ran it unlatched and without a placement. Since no other txn can write `k` meanwhile, `newest(k)` cannot change, so **EPQ never repeats**. v7.8's repeat rule, and its I-PROGRESS obligation for EPQ, fall away. PostgreSQL likewise locks the newest tuple version before EvalPlanQual.
- **A failed EPQ** skips the row and runs undo-acquire.
- **Kept:** moved rows raise 40001; KEY SHARE EPQ examines every version above `S`; the ON CONFLICT lock never runs EPQ; joined DML stays open (§12).
- **Deadlock.** EPQ may acquire other locks while holding `k`. The wait-for graph covers that (§6.3).
- **KEY SHARE at RC** has nothing for EPQ to do unless a version above `S` is a tombstone, a moved-tombstone or key_changed (§5.1). Without one it holds the lock and goes on with the row as it read it.
- **Until B-2d builds EPQ,** an op at RC that would need it gets 0A000, after undo-acquire. Two updates of one row at RC can meet it, each in a txn of its own, so no SQL surface is released on this state.

### 5.3 Unique, primary key and FK
v7.8 §5.3 is kept with §0.2 (S-2a writes the full text). Changes:
- The unique check's "current state" is the own top layer if it has data, else `newest(k)`, read while holding `k`'s entry.
- **The deferrable prefix check** holds a range entry on the prefix. A live foreign holder with data in the range is waited on. Committed entries are read through a registered latest-state scan (§3.6).
- I-UNIQUE and I-FK are kept.

### 5.3.1 ON CONFLICT arbiter protocol
v7.8 §5.3.1 is kept with §0.2 (S-2a writes the full text). Changes:
- **The pre-check** reads the lock table:
  - a live foreign holder **with data** on an arbiter key is waited on, and then the attempt restarts;
  - a lock-only holder is ignored.

  It then reads the current state (the own layer, or `newest(a)`). The pre-check is advisory: step 2 or 3 re-verifies it under the lock.
- **Step 2** acquires the attempt's keys in ascending key order.
- **An abandon** is `ROLLBACK TO sa` (§5.5), including undo-acquire of the attempt's entries.

### 5.4 Own-row rules
v7.8 §5.4 is kept verbatim with §0.2 ("an intent on `k`" reads "own layers on `k`").

### 5.5 Savepoints and cursors
`SAVEPOINT s` takes a fresh seq `s` (§1). Internal savepoints, one per ON CONFLICT attempt (§5.3.1), follow the rules of user savepoints. The key log (§2.1) names every key whose layers a rollback must visit. The txn also lists its row-lock acquisitions, and each lock-table entry records, for each of the four modes it holds and for its data flag, the seq at which it was first held; relation and advisory locks are recorded the same way (§6.1). A mode taken again keeps its first seq, or gets the new one if that is lower, and all these records are charged to `lock_mem` (§6.1).

**`ROLLBACK TO SAVEPOINT s`**, for each key the key log records at `seq ≥ s`, **in this order**:
1. drop that key's layers with `seq ≥ s`; the restored top layer brings back its data, `data_seq` and exclusive mode. A spilled run is immutable, so the rollback records the dead interval `[s, current seq]`, and every reader of the runs ignores layers whose seq falls in a dead interval (I-WS-SPILL);
2. **re-materialise a materialised key** (§3.2), still holding the key's lock-table entry unchanged: write new provisional content, or delete the provisional entry, and append a superseding chunk op (`Delete{revert}` if no data remains);
3. only then, under the entry's partition mutex, take from it every mode, and the data flag, first held at seq `≥ s`, and remove the entry if no mode remains. An escalated run is one entry (§6.2): its step 3 comes once, after steps 1 and 2 of every key in it.

**Why step 3 does not ask the layers.** An UPDATE holds `k`'s lock before its BEFORE triggers run, and has no layer until they are done. If a trigger's exception block writes `k` and is rolled back, no layer of `k` remains, but the UPDATE goes on and needs its lock. Mutant **ROLLBACK-MODE-FROM-LAYER**: step 3 takes the exclusive mode from the restored top layer, so the lock is lost and two live txns write one row (I-LOCK).

**A layer that cannot be read.** A spilled layer that the rollback cannot read (58030) leaves the txn neither at `s` nor where it was. So `ROLLBACK TO` then aborts the whole txn (§7.1) and returns 58030, and the store is not poisoned: the layer is read before the gated operation of step 2 begins, never inside it (S-STORE §9.2).

**Why step 2 precedes step 3 (I-PROV-LOCK).** While `T`'s `Open` provisional entry sits at `k`'s head, `T` must hold an exclusive entry covering `k`. If step 3 ran first and removed or downgraded the entry, a large `T2` could acquire `k` in that window and, as settler (b), meet an `Open` provisional entry, which §2.4 forbids it to settle (an implementation may poison on it).

Mutants:
- **ROLLBACK-KEEPS-PROV:** the layer is dropped but the provisional entry stays, so after commit the rolled-back value is visible;
- **ROLLBACK-NO-SUPERSEDE:** the tree is re-materialised but the WAL is not, so replay after a crash shows the rolled-back value;
- **ROLLBACK-UNLOCK-FIRST:** step 3 runs before step 2.

Test `t_prov_rollback_supersede`: a large txn takes a savepoint, updates, rolls back to the savepoint and commits; the read must show the old value, before and after a crash. A second case: the savepoint precedes `T`'s first write of `k`, and a large `T2` waits on `k`; a hook between the rollback's per-key steps lets `T2` run. `T2` must never observe an `Open` provisional entry while it holds `k` (with ROLLBACK-UNLOCK-FIRST, `T2` acquires `k` before `T`'s provisional entry is deleted).

**The rest of `ROLLBACK TO SAVEPOINT s`.** `s` stays live, and every savepoint after it is destroyed. `RELEASE SAVEPOINT s` destroys `s` and every later savepoint and changes no layer, entry or lock: they only leave the live boundaries (**Layer compaction**).
- **Other row locks.** Each entry that the txn's list names with an acquisition at seq `≥ s`, and that step 3 did not visit, is treated as in step 3, under its partition mutex.
- **DDL, relation and advisory locks.** The SSI storage-map changes of DDL executed at seq `≥ s` are undone (§10's map journal), and only then are the relation and advisory locks first acquired at seq `≥ s` released (§6.1). An undone change counts as having released something.
- **Discarded:** end-of-statement and deferred constraint checks, and AFTER-trigger events, queued at seq `≥ s` (§5.3).
- **Closed:** portals and cursors opened at seq `≥ s`, their snapshots unregistered (§3.6), each store cursor through the store's close call (S-STORE §6.6), which frees its batch buffer and credits its account (R-1-memory §6.3).
- **Kept:** SIREAD locks and recorded rw-conflicts (the client has seen the data; PostgreSQL keeps them too), and every layer, mode and lock first acquired at seq `< s`, taken again since or not.
- **`seq` does not go back:** the next command gets a seq above every seq used so far (§1), so no later layer falls in a dead interval.
- **Waking.** If the rollback released anything (it dropped a layer, weakened or removed an entry, or released a shared row, relation or advisory lock), it bumps the txn's wake generation after its last release and wakes **all** the txn's waiters (§6.3). They re-run §5; a spurious wakeup is harmless. Who queues for a released relation or advisory lock is granted by the release's walk instead (§6.3 "Queueing"). A rollback that released nothing does not bump: none of its waiters can be unblocked by it, and a bump removes their wait-for edges, so two restarting ON CONFLICT statements would keep waking each other and never present a stable cycle to the deadlock search (I-LIVE).

**Tagging.** Writes and locks are tagged with the seq current **when they execute**, not with the opening seq of the portal that runs them: a `FOR UPDATE` cursor fetched after `SAVEPOINT s` takes its locks at seq `≥ s`, so `ROLLBACK TO s` releases them.

**Layer compaction.** The live boundaries are the current statement's start, the start of every open cursor and portal, and every live savepoint's seq. Layer `i`, with next layer `i+1`, is needed iff some live boundary `r` has `layers[i].seq < r ≤ layers[i+1].seq`. The top layer is always needed; any other may be dropped.

**I-SAVEPOINT.** After `ROLLBACK TO s`: every key's layers are as they were at `s`; each entry's mode and data flag are as they were at `s`, or no weaker inside an escalated run; every shared row, relation and advisory lock first acquired at seq `≥ s` is released, and every one first acquired before `s` is kept; checks and events queued at seq `≥ s` are gone; portals and cursors opened at seq `≥ s` are closed; `seq` has not gone back. `RELEASE SAVEPOINT` releases nothing.

**Tests (B-2e).** They run where lane L-B puts B-2e: with B-1a's write set, spilling at a test `ws_mem` below `preapply_bytes` (a test seam of B-1a's unit; §2.1's rule binds configurations), B-1b's lock table, B-2a's relation and advisory tables and B-2b's waits, and no commit path. A test-only caller ends a txn as §3.1 and §3.3 will: it reads back the write set's top layers, runs the deferred queue's commit hook, stores `Released` and wakes (S-STORE §15's S3). B-1d runs `t_rollback_to_restores` and `t_release_savepoint` in full, with a large txn and its real commit, beside `t_prov_rollback_supersede`.
- `t_rollback_to_restores`: a txn locks `k1` `FOR UPDATE`, `k4` `FOR SHARE`, relation `r2` in SHARE and advisory key `a2`; takes `SAVEPOINT s`; then updates `k1`, inserts `k2`, locks `k3` `FOR SHARE`, takes relation `r` in SHARE and advisory key `a`, takes `k4`, `r2` and `a2` again, queues a check and an AFTER-trigger event (a hook records whether each runs), opens a cursor (a test-only cursor whose close a hook records; R-1's row of S-STORE §15.1 runs the store's), and spills its write set; then `ROLLBACK TO s`, updates of `k1` until the write set spills again, and the test-only end. A second txn probes with NOWAIT (updates of `k1`, `k3` and `k4`, an insert of `k2`, ROW EXCLUSIVE on `r` and `r2`, `a` and `a2` exclusive): each gives 55P03 before the rollback; after it, `k1`, `k4`, `r2` and `a2` still do until the end, and `k2`, `k3`, `r` and `a` are granted. The close is recorded; the end runs neither the check nor the event; the next command's seq, read through a test seam, is above every earlier one; the read-back shows `k1`'s last update. Mutants: **SAVEPOINT-DROPS-LOCK** (v7.8 seed 16: the rollback removes `k1`'s entry with its data, so its probe is granted), **RESEQ-ON-RETAKE** (a mode taken again records its own seq, so `k4`, `r2` and `a2` are released), **ROLLBACK-KEEPS-LOCKS** (locks first acquired at seq `≥ s` are kept, so `k3`, `r` and `a` stay held), **CHECK-KEPT-AFTER-ROLLBACK** (the check runs at the end), **CURSOR-KEPT-OPEN** (no close), **SEQ-GOES-BACK** (the rollback resets `seq` to `s`, which the seam sees).
- `t_rollback_to_unread`: a txn writes `k1` and `k2`, takes `SAVEPOINT s`, writes both again and spills; a hook fails the read of a spilled layer that `ROLLBACK TO s` makes. It returns 58030, the txn is aborted, a second txn's NOWAIT updates of `k1` and `k2` are granted, and a later commit succeeds (no poison). Where B-2e runs, that commit is the test-only end; B-1d runs the test again with a materialised key and its real commit. Mutant **ROLLBACK-SKIPS-UNREAD** (the key is passed over, so the txn goes on with a value that was rolled back).
- `t_rollback_to_in_trigger`: a txn acquires `k` in NO KEY UPDATE for an UPDATE that has pushed no layer yet; as its BEFORE trigger's exception block would, it takes `SAVEPOINT s`, deletes `k` and rolls back to `s`. A second txn's NOWAIT `FOR SHARE` of `k` gives 55P03, and its `FOR KEY SHARE` is granted. Mutant ROLLBACK-MODE-FROM-LAYER.
- `t_release_savepoint`: `SAVEPOINT a`, `SAVEPOINT b`, `k` locked `FOR SHARE`, `RELEASE SAVEPOINT b`: a NOWAIT update of `k` from a second txn still gives 55P03; then `ROLLBACK TO a`, and it is granted. Mutant **RELEASE-AS-ROLLBACK** (`RELEASE` rolls back to `b`, so the first probe is granted).
- `t_rollback_to_wakes` (under the interleaving harness): (i) `T2` waits on `T1`'s entry on `k`, which `T1` wrote after `s`; `T1` rolls back to `s`, and `T2` proceeds within the step budget while `T1` stays open. (ii) `T1` rolls back to a savepoint after which it acquired nothing, so the rollback releases nothing, while `T2` waits on it: `T2`'s wake count stays 0 and its edge stays in the graph (a test seam). (iii) `T2` reads `gen(T1)` and meets `T1`'s entry under the partition mutex while `T1`'s step 3 runs; and two variants in which `T2` waits on `T1`'s relation lock, or on its advisory key, each first acquired after `s`, while `T1`'s rollback releases it: under every schedule `T2` proceeds within the step budget. Mutants: **ROLLBACK-WAKE-LOST** (v7.8 seed 26: no bump or wake, so `T2` stays parked in (i)), **ROLLBACK-BUMPS-UNRELEASED** (the rollback of (ii) bumps and wakes `T2`), **GEN-BUMP-BEFORE-RELEASE** (step 3 bumps before it changes the entry, so `T2` can read the new generation, still see what it waits on, and park for good) and **ROLLBACK-NO-WALK** (the rollback takes its relation and advisory locks out and does not walk their queues, so `T2` stays parked in the two variants).

---

## 6. Locks and waiting

### 6.1 Modes, conflicts, release
- **Row-lock modes** are PostgreSQL's four: KEY SHARE and SHARE (shared), NO KEY UPDATE and UPDATE (exclusive). All four live in the lock table (§2.2), and a holder's mode on a key is the strongest of its entries covering it. The conflicts are symmetric (✗ = conflict), and a txn's own modes never conflict with each other:

  | requested \ held | KEY SHARE | SHARE | NO KEY UPDATE | UPDATE |
  |---|---|---|---|---|
  | KEY SHARE | | | | ✗ |
  | SHARE | | | ✗ | ✗ |
  | NO KEY UPDATE | | ✗ | ✗ | ✗ |
  | UPDATE | ✗ | ✗ | ✗ | ✗ |
- **The requested mode of each operation** (§5.0): an UPDATE that changes no key column (§1) → NO KEY UPDATE; an UPDATE that changes a key column, a DELETE and a PK change → UPDATE; a key-existence op → NO KEY UPDATE; an entry delete → UPDATE; an explicit `FOR KEY SHARE`, `FOR SHARE`, `FOR NO KEY UPDATE` or `FOR UPDATE` → its mode. A data layer holds the mode its write implies, and a lock-only request raises a layer's mode without replacing its data (§2.1).
- **Relation locks** are PostgreSQL's eight table-level modes, weakest first: ACCESS SHARE (AS), ROW SHARE (RS), ROW EXCLUSIVE (RE), SHARE UPDATE EXCLUSIVE (SUE), SHARE (S), SHARE ROW EXCLUSIVE (SRE), EXCLUSIVE (E) and ACCESS EXCLUSIVE (AE), with PostgreSQL 17's symmetric conflicts: AS with AE; RS with E and AE; RE with S, SRE, E and AE; SUE with SUE, S, SRE, E and AE; S with RE, SUE, SRE, E and AE; SRE with RE, SUE, S, SRE, E and AE; E with every mode but AS; AE with every mode. They live in one in-memory table keyed by relation oid, each held mode with the seq of its first acquisition, and are held to txn end (§3.3 step 4, §7.1 step 4), except that `ROLLBACK TO` releases those first acquired after the savepoint (§5.5), as PostgreSQL does. How a request waits for relation and advisory locks is §6.3's "Queueing". After acquiring one, catalog lookups use the latest committed catalog (§4's RR/SER storage-id rule). The table has one mutex in 2.0; E7 and B-7 measure it (§3.8), where PostgreSQL keeps weak modes in per-backend fast-path slots.
- **Advisory locks** are in memory and xact-scope only (session scope: §12 Q5). On one key, exclusive conflicts with every other txn's lock and shared only with exclusive. A txn holds a key in a mode once, however often it takes it, with the seq of its first acquisition; it is released at txn end and by `ROLLBACK TO` (§5.5). The `try` forms return false where a wait would start.
- **Ended owners are free**, for every kind of lock: a holder that has ended (`Released` or `Aborted`) conflicts with nothing, even before its release or purge has run; a `Committed(c)` holder not yet released is live (§2.2). A relation or advisory lock is the exception: it counts until §3.3 step 4 or §7.1 step 4 takes it out, which follows the end without a wait and before the ack, so the table alone says who holds what.
- **Release:** §3.3 at commit, §7.1 at abort, §5.5 for savepoint rollback, and undo-acquire (§5.1). A live owner's release changes its entry or record under that structure's mutex, and only then bumps the owner's wake generation (§6.3). A relation or advisory lock's release also walks its object's queue, in the same critical section (§6.3 "Queueing").
- **Memory (N16).** A txn's lock-table entries (§2.2), its list of row-lock acquisitions (§5.5), and its records in the relation-lock and advisory-lock tables, the places of its waiting requests included, are one account, `lock_mem` (R-1-memory §6.2): a charge past it fails with 53200, as PostgreSQL does when its lock table is full. A request pays for the record it will hold when it joins the queue, and each record pays for its object's header (the holders' count by mode, the search's marks) as if it were alone there. So a grant charges nothing, allocates nothing and cannot fail. When escalation coalesces a txn's entries into runs (§6.2), it also replaces the list's records for the keys a run covers with one record for the run, by which a `ROLLBACK TO` finds it if anything in it was first held since (§6.2), so the list stays within the entries' bound.

**Tests (B-2a).**
- `t_lock_modes`: the conflict function over the 16 row-mode pairs; each operation's requested mode above, checked through that function against each held mode; the 64 relation-mode pairs and the four advisory pairs, each through its table, requested by a second txn with NOWAIT (55P03 iff ✗) and with the advisory `try` form (false iff ✗); a txn re-taking a mode it holds is granted. Mutants: **KEYSHARE-VS-NOKEY** (KEY SHARE conflicts with NO KEY UPDATE, so an FK check would block a parent's non-key update), **KEY-UPDATE-AS-NOKEY** (a key-changing UPDATE requests NO KEY UPDATE, so it passes a held KEY SHARE), **SHARE-ADMITS-ROW-EXCL** (SHARE admits ROW EXCLUSIVE, so a plain CREATE INDEX runs beside inserts), **ADVISORY-SHARED-CONFLICT** (two shared advisory locks conflict).
- `t_rel_lock_wait` (under the harness with its model clock, S-STORE §15 "Timed waits"; with B-2b's `wait_for`; owner states set by a test-only caller, as §3.1, §3.3 and §5.5 will): a relation-lock waiter and an advisory waiter are woken by their holder's end, and by its `ROLLBACK TO` release; a `Committed(c)` holder not yet released is waited on; with `lock_timeout = L`, a waiter whose parking place a test-only caller signals every `L/2`, as for another session, while its holder keeps the lock, gets 55P03 at the clock step that passes `L` after its first wait; `wait_for_lockers` never waits for a holder that acquired after its collection, stays within its step budget while a holder bumps and wakes without ending, and returns once that holder ends, or with 55P03 once the clock passes its `lock_timeout`. Mutants: **LOCK-TIMEOUT-RESET** (the acquire restarts its deadline at every wake or retry, so the signalled waiter never times out), **WFL-STALE-GEN** (`wait_for_lockers` keeps the generation of its collection, so after a bump every wait returns at once: a spin past the step budget).

### 6.2 Escalation (N2; X-4 ruling R2 item 4)
**Trigger.** When `T`'s entries in one tree reach `lock_escalate_rows`, `T` coalesces them.
- **Default per mode:** R-1-memory §6.2 and §7.1. The spike's escalation worked on both arms at 1,000,000 (`spikes/e1-bench/README.md` §W6).
- The next trigger fires when the count again reaches twice its value after the last coalesce, so escalation is amortised O(1) per acquire.

**Coalescing.** `T`'s entries in the tree are replaced by **runs**.
- **A run** `[lo, hi]` is a maximal sequence of `T`'s entries, in key order, with equal mode and data flag, such that **no live foreign entry** lies in `[lo, hi]`. Ended foreign entries are free (§2.2) and may be covered.
- **First seqs.** For each mode, and for the data flag, a run records the least first seq among the entries it replaces that have it, and an acquire inside it at a lower seq lowers it. So `ROLLBACK TO s` treats a run as any entry (§5.5): what the run first held at seq `≥ s` goes for all its keys, and the rest stays for all of them, which is no weaker than each key's own entry would be.
- **A run covers the gaps** between `T`'s keys, including keys that do not exist.
- **Atomicity.** Coalescing may run in bounded batches. Each batch is atomic against acquires inside its runs (I-LOCK).

**Coalescing never waits and is never deferred.**
- A run never covers a live foreign entry, so nothing has to wait.
- This replaces the spike's L-ESCALATE-DEFER, which X-1a-F1 left for S-2 to decide. Its reason stands: an escalant holding a million rows must never wait on a foreign holder that is blocked on one of them.
- Mutant **ESCALATE-OVER-FOREIGN**: a run spans a live foreign entry, so two live holders conflict on one key (I-LOCK).

**Result.** `T`'s entries in the tree are at most (the live foreign entries inside `T`'s key hull) + (the mode and data-flag changes) + 1.
- If `T`'s entry memory still exceeds `lock_mem`, the acquire fails with 53200 (N16).
- After coalescing, an acquire by `T` inside a run of sufficient mode is a no-op. Any other acquire adds an entry.

**What other txns see** (documented behaviour; divergence in §12):
- **Inside a run.** A foreign request on any key inside a run conflicts as if `T` held that key in the run's mode, including keys `T` never touched and keys that do not exist. It waits; with NOWAIT it gets 55P03; with SKIP LOCKED the row is skipped.
- **Outside every run.** Keys there are unaffected. PostgreSQL never escalates. A relation-wide escalation would make SKIP LOCKED skip the whole relation, so runs bound the divergence to `T`'s key hull in that tree.
- **A data run counts as data, conservatively:**
  - for the key-existence no-wait rule (§5.1), an inserter waits for `T` instead of raising 23505 at once, then re-runs and gets the same answer;
  - for SSI, a SER reader inside a data run records `R → T` (§8.1), which may cause an extra 40001 but never loses an edge.

**Tests (B-1b).**
- `t_escalate_1m`: 1,000,001 row locks in one tree leave `T` with at most 1 entry there plus the foreign splits. NOWAIT on an untouched key inside the hull gets 55P03, and SKIP LOCKED skips that key. A key outside the hull is granted. Release stays O(1). The acceptance runs it with `--release`.
- `t_escalate_split_by_foreign`: a foreign holder in the middle of the hull splits the run, and the foreign key is never covered. A second case: `T` acquires `k` for an op; before the op ends, `T`'s locks on other keys of the tree bring on the coalescing, and `k`'s entry becomes part of a run; the op then ends with nothing and undoes its acquire. A second txn's NOWAIT update of `k`, and of another key that `T` locked in that run, each still gives 55P03, until `T` ends. Mutant **UNDO-DROPS-RUN**: undo-acquire takes the run for `T`'s entry on `k` and removes it, so both are granted, and two live txns write one row (I-LOCK).
- Mutants ESCALATE-OVER-FOREIGN and **NOWAIT-IGNORES-RUN** (the NOWAIT check reads row entries only).

### 6.3 Waiting
**One wait-for graph** covers every kind of wait: on lock-table entries (an edge to every conflicting live holder, escalated runs and deferrable-prefix ranges included), on relation and advisory locks (and on earlier requests where **Queueing** puts a request behind them), and in `wait_for_lockers`. Its edges are of two kinds: those that `wait_for` inserts, and those of a queued request, which are derived from its object's holders and queue and stored nowhere (**Queueing**). Its **graph mutex** guards the inserted edges and every owner's waiter list, and with the table's mutex the holders and the queue of every object that has a queue; it is a short internal mutex and a leaf (§2.6). Every lock, wait, wake-up and atomic of the graph, the waiter lists and the parkers goes through the store's sync layer (S-STORE §15, "The interleaving harness"), so a test under the harness runs the txn layer's own waits. Handles never miss (§2.2), so v7.8's "missing status" cases do not arise.

**The wake generation** `gen(T)` lives in `T`'s shared state (§2.2). It is bumped by every event that can unblock `T`'s waiters while `T` stays live: undo-acquire or a `ROLLBACK TO` that released something (§5.1, §5.5), and any other release of a lock `T` holds (§6.1). An event that ends `T` (§3.1 step 0, §3.3, §7.1) stores the ended state first, and may bump as well. A change that weakens or removes a live owner's entry or record is made under its structure's mutex (a partition mutex, or the relation-lock or advisory-lock table's), and the bump follows the change, so a waiter that read `gen(T)` under that mutex where it saw the conflict either sees the change or later sees the bump.

**`wait_for(W → {H}, {g_H})`**, for everything `H` that one acquire attempt found it must wait for (each conflicting live holder), each with `g_H = gen(H)` read under the mutex under which the conflict was seen:
1. Under the graph mutex: if the store is poisoned (S-STORE §9.2), or `W`'s cancel flag is set, or some `H` has ended or has `gen(H) ≠ g_H`, return at once (step 3) and insert nothing. Otherwise, in that same critical section, insert the edge `W → H` for every `H` and register `W` on each one's waiter list.
2. **Park** on `W`'s parker: a **parking place**, which is a mutex and a condition variable of the sync layer, with `W`'s own woken flag under that mutex. The places are a fixed number, made when the store opens, and each session has one of them for its life; sessions may share a place, so whoever signals a place wakes all of its waiters, and a wake meant for another session is a spurious one (mutant PLACE-WAKES-ONE). The predicate is: woken (a flag `W` clears under the parker's mutex before step 1, so that a wake made between step 1 and the park is kept); `W`'s cancel flag; the poison mark; the acquire's `lock_timeout` deadline passed; the deadlock search due. It is tested under the parker's mutex; the wait releases that mutex and sleeps in one step, and re-tests on every wake. **The timed terms:** while a `lock_timeout` deadline or a deadlock search is pending, the park is the sync layer's timed wait until the earlier of the two on `Env`'s clock (S-STORE §15, "Timed waits"), and every return re-reads `Env::now`; with neither pending, the park is untimed. **Every build parks:** no wait spins or polls, and no deadline is met by sleeping in slices. When the search falls due, or before the first park if it is due already, `W` searches (**Deadlock**, below) and, if it finds no cycle, parks, with no search pending in this wait.
3. On every return, from step 1 or step 2, `W` removes under the graph mutex any edge and registration it still has. Then, in this order: poisoned → the poison's error; a cycle found → 40P01; cancelled → its cause's error (**Cancellation**); `lock_timeout` passed → 55P03; otherwise (a holder ended, a generation changed, or woken) `W` re-runs the acquire (§5.1, §6.1).

Every kind of wait reads the generation where it sees the conflict and re-checks it in step 1's critical section. Mutant **WAIT-NO-GEN-RECHECK** (v7.8 seed 17): step 1 omits the generation, so a holder that released between the conflict and the registration leaves `W` parked.

**Waking.** Whoever unblocks `T`'s waiters (a release, §3.3; an abort, §7.1; a `ROLLBACK TO` or undo-acquire that released something; any other release) first makes its change and its bump, then, under the graph mutex, removes every edge `* → T` and takes `T`'s waiter list; it releases the graph mutex, and only then sets each waiter's woken flag under its parker mutex and signals it. So the deadlock search never sees an edge for a wait that is already satisfied (I-LIVE (c)). A waker holds no stripe, gate, page latch, pin or other short internal mutex while it takes the graph or a parker mutex (§2.6; S-STORE §9.2 item 4). Mutant **WAKE-KEEPS-EDGE** (v7.8 seed 59): the waker leaves the woken waiters' edges in the graph.

**Deadlock.** The search falls due once an acquire, or a `wait_for_lockers`, has waited for `deadlock_timeout` (default 1 s, as PostgreSQL's; on `Env`'s clock). The due time is set at its first wait and kept across its retries, as `lock_timeout`'s deadline is. A wait during which it passes searches then. A wait that begins after it searches once, after step 1 has inserted its edges and before it parks. So no wait searches twice, and a waiter that others keep waking still searches (mutant DEADLOCK-SEARCH-RESET). A queued request is one wait from its joining to its end, so its acquire searches once. To search, the waiter takes the graph mutex and searches the current edges from itself. If it finds a cycle through itself, it removes its own edges and registrations, or its request, **before releasing the mutex** and raises 40P01; so a queued request takes its table's mutex before the graph's for its search, since its leaving walks the queue; otherwise it does not search again in this wait. So the first member whose search finds a cycle breaks it, and exactly one member gets 40P01 unless the store is poisoned (I-LIVE (b)); a cycle that closes later is found by the member whose wait closed it, whose search comes after its step 1 and so after the cycle closed. **What a search costs.** It visits each txn once. In an object's queue it marks, for each mode, how far it has expanded the requests, and that it has expanded the holders, and expands nothing twice; so it takes at most eight steps for each holder and each request it can reach, not one for each edge. The marks lie in the object's header and carry the search's number, so a search allocates nothing. The searcher's own locks stand outside the marks: whether a reached request waits for them is tested for each request, because the searcher's own expansion passes over them and marks the holders as done (mutant **MARK-HIDES-START**: that test is left out). Every edge is a current wait (step 1, **Waking**, **Queueing**), so 40P01 is raised only on a real cycle (I-LIVE (c)). One 40P01 comes without a search: **Queueing**'s, for a request that would close a cycle of two by joining its queue. There is no wait-die. A 40P01 fails its statement, and its txn is then aborted or rolled back to a savepoint, as after any error. Mutants **DEADLOCK-EDGES-KEPT** (the victim releases the graph mutex before removing its edges, so a second member finds the same cycle), **DEADLOCK-NO-SEARCH** (no search runs) and **DEADLOCK-SEARCH-RESET** (the due time starts again at every retry).

**NOWAIT, SKIP LOCKED, `lock_timeout`.** With NOWAIT a conflict gives 55P03 instead of a wait; with SKIP LOCKED the row is skipped (inside an escalated run too, §6.2). `lock_timeout` (0 disables it) bounds each acquire, and each `wait_for_lockers`, as PostgreSQL bounds each lock acquisition and its wait for lockers: the deadline is set at the first wait and kept across the retries, and the wait that passes it returns 55P03 (mutant LOCK-TIMEOUT-RESET, §6.1).

**Cancellation.** Only the owning session sets its own state to `Aborted` (§7.1), and only outside every lock-table and graph critical section. A cancel request, `statement_timeout` and the session timeouts of §9.5 set the session's cancel flag, which records its cause: a cancel request or `statement_timeout` gives 57014, and a session timeout gives PostgreSQL 17's error for it. The session acts on the flag at its next check point. The setter stores the flag, then takes the session's parker mutex and signals it, so a session parked in any wait of this section, or blocked on client input inside a txn, wakes; every park and every idle read re-tests the flag on wake. Mutant **CANCEL-NO-WAKE** (v7.8 seed 48): setting the flag does not wake a parked waiter.

**Prefix waits** call `wait_for` with what they found under the partition mutex of the range's acquire (§2.2). Relation-lock and advisory-lock requests do not: they queue.

**Queueing (decided, §12 O7).** A relation-lock or advisory-lock request that cannot be granted joins its object's queue, in arrival order, and a new request also waits behind each earlier queued request it conflicts with, as in PostgreSQL 17. A request of a txn that already holds a lock on that object takes its place before the first queued request that conflicts with a mode the txn holds, since that request waits for the txn anyway, and at the end if there is none; it waits behind the requests before that place that it conflicts with, and no others. If the txn's request also conflicts with a mode held by the txn of the request it would go before, each waits for the other, and the asker gets 40P01 at once, before it joins, as in PostgreSQL 17 (with NOWAIT, or a `try` function, that request's own answer). A request keeps its place until it is granted or leaves. Two tests of masks give that 40P01, with no search: the first queued request whose mode conflicts with the modes the asker holds here fixes the place, and the asker's mode is then tested against the modes that this request's txn holds here. A cycle through a queue is otherwise broken by the deadlock search like any other, and queues are never reordered, so where PostgreSQL's `DeadLockCheck` would rearrange a queue this gives 40P01. Row-lock and prefix-range requests do not queue: a release wakes every waiter, and each retries, and a request that conflicts with no holder is granted past waiters, as PostgreSQL grants row locks; only the order in which waiters retry, and their herd of retries, differ (§12 O8).
- **One record for each request.** It says which txn waits, for which object and mode, at which place. The request waits for each holder, other than its own txn, whose mode conflicts with its own, and for each earlier request that conflicts with it. These are its edges, read from the queue when a search needs them, so `N` requests take `N` records and not `N²/2` edges. The request looks for its conflict and joins in one critical section, under the table's mutex and the graph mutex, where it first tests the poison mark and its cancel flag as `wait_for`'s step 1 does; so it needs no wake generation.
- **The releaser grants.** Whoever takes a lock or a request out of an object that has a queue walks the queue once, from the front, in the same critical section, as PostgreSQL's `ProcLockWakeup` does. It keeps two masks of modes: those held, and those asked for by the requests it has passed and not granted. A request whose mode conflicts with neither, its own txn's locks left aside, becomes a holder and leaves the queue; the others stay. The walk may stop once the masks conflict with every mode. One pass is enough: a grant only adds a holder, so nobody whom the walk refused could be granted after it. Then the releaser lets go of both mutexes, sets the woken flags of those it granted, and signals them (**Waking**). It wakes nobody else, so a release costs at most one visit to each request in the queue, and no search.
- **The wait.** A queued request parks as in `wait_for`'s step 2, with the same predicate. On every return it clears its woken flag under its place's mutex, lets go of that mutex, and only then takes the table's mutex and the graph mutex and looks at its request, in this order. *Poisoned:* the poison's error. *Granted:* the acquire succeeds, also when `lock_timeout` has passed meanwhile; if its cancel flag is set, it returns the cancel's error and the txn keeps the lock, as it keeps any lock that a failed statement took, until it ends or rolls back to a savepoint. *Not granted, and its search falls due:* it searches, in this same critical section, so a grant and a found cycle never meet; a cycle gives 40P01. *Not granted, and cancelled or past `lock_timeout`:* the cancel's error, or 55P03. With any of these three errors it takes its request out and walks the queue before it lets go of the mutexes. *None of these* (a signal for another session at the same place, or the late signal of an earlier wait of its own): it sleeps on, in the same wait, with no new search and no new deadline. A signal sent after the clearing so ends the next sleep at once.
- **Why one search for each acquire loses no deadlock.** While two txns both wait, no edge between them comes or goes: a waiting txn takes no lock and releases none, and two requests in a queue never change their order. Only a txn that begins to wait puts a request before others. So a cycle is whole from the moment its last member begins its wait, and that member's search, which comes later, finds it if it still stands. A grant in the middle of a wait changes nothing here. The edge to the granted txn stays, now to a holder and no longer to an earlier request, and that txn runs: it can be on a cycle only by a new wait of its own, which is then the last to begin. The same holds of a running txn that takes one more lock at once. A wait through `wait_for` has the edges of its one attempt; every retry is a new wait, and searches again if the acquire is past its due time.
- **Who grants if the releaser dies.** The lock's removal, the walk and the grants are one critical section, which allocates nothing, charges nothing, starts no I/O, waits for nothing and has no error to return. So no thread leaves it, or the way from it to its signals, but by finishing or by a panic, and a panic there makes the poison mark and broadcasts (**A poisoned store**): every waiter wakes, a granted one that nobody signalled too, and returns XX000. The same holds between two objects of one txn's release. A granted request is a holder from the walk on, whether its session has woken or not.
- **Cards.** B-2b builds the queue: the record of a request, the derived edges, the walk, the search with its marks, and the wait with its answers, over a table of conflicts that it is given and with a queue that a test fills. B-2a builds the two tables of locks on it: the modes, the place of a holder's request and its early 40P01, the charge, and the walk's call in every release.

Test `t_queue_rule` (B-2a for the queues, B-2b for their edges; under the harness with its model clock): `T1` holds ACCESS SHARE on `r` and `T2` waits for ACCESS EXCLUSIVE; `T3`'s ACCESS SHARE request waits behind `T2`, and when `T1` ends, `T2` is granted before `T3`; then, with `T4` holding ACCESS SHARE, `T2` waits again, `T3` behind it, and `T2`'s `lock_timeout` passes: `T3` is granted within the step budget; `T5`, which already holds ACCESS SHARE on `r`, is granted ROW SHARE past a waiting `T2`; `T6`, which holds ACCESS SHARE on `r2`, asks for ROW EXCLUSIVE there while a request for SHARE waits for a holder of ROW EXCLUSIVE, and waits behind it; `T7` and `T8` both hold ACCESS SHARE on `r3` and both ask for ACCESS EXCLUSIVE, with a long `deadlock_timeout`: the second to ask gets 40P01 with no step of the clock, or 55P03 if it asks with NOWAIT, and the first is granted once the second has ended; the same with advisory keys; and, with `deadlock_timeout = 0`, a cycle through a queue edge (`T1` holds ACCESS SHARE on `r`, `T2` waits for ACCESS EXCLUSIVE, `T3` holds advisory key `a` and queues behind `T2` for ACCESS SHARE, and `T1` then waits for `a`) gets exactly one 40P01. Mutants **QUEUE-BYPASS** (a new request passes an earlier conflicting request, so `T3` is granted while `T2` waits), **QUEUE-HOLDER-PASSES** (a txn that holds any lock on the object passes every queued request, so `T6` is granted), **QUEUE-UPGRADE-JOINS** (the asker joins the queue without the look at the other txn's held modes, so `T8` gets its 40P01 only from a search, after `deadlock_timeout`), **QUEUE-LEAVE-NO-WAKE** (a request that leaves the queue without a grant does not walk it, so nobody grants `T3`, which stays parked), **RELEASE-NO-WALK** (a holder's release does not walk the queue, so `T2` stays parked), **WALK-STOPS-AT-REFUSED** (the walk ends at the first request it cannot grant, so one behind it that conflicts with nobody stays parked) and **QUEUE-EDGE-DROPPED** (the derived edges leave out the earlier requests, so the cycle is never found and passes the step budget). For WALK-STOPS-AT-REFUSED the test adds: `T9` holds ROW EXCLUSIVE on `r4`, and behind it wait `T10` for ACCESS EXCLUSIVE, `T11` for SHARE and `T12` for ACCESS SHARE, in this order; when `T10`'s `lock_timeout` passes, `T12` is granted and `T11` is not.

Test `t_queue_marks` (B-2b): `T0` holds ACCESS EXCLUSIVE on `r2`, `T1` and `T2` hold SHARE on `r`; `T0` asks for ROW EXCLUSIVE on `r`, `T1` for ACCESS EXCLUSIVE on `r2`, and last `T2`, whose `deadlock_timeout` is 0 while theirs is long, for ROW EXCLUSIVE on `r`, which goes before `T0`'s. `T2` waits for `T1`, `T1` for `T0` and `T0` for `T2`: `T2` gets 40P01 with no step of the clock, and `T1` or `T0`, who also wait for each other, one more once their time has passed. With MARK-HIDES-START `T2` finds nothing and stays parked. And on generated queues, the marking search answers as a search does that follows the edges one by one.

Test `t_queue_grant_race` (B-2b on a filled queue, B-2a through its tables; harness, exhaustive for one holder and two requests): the holder releases while the first request's `lock_timeout` passes, or its cancel flag is set, or its search falls due. Under every schedule it gets one answer; it holds the lock if and only if it was told so, or was cancelled after the grant; and the second request is granted within the step budget once the first has let go. A late signal, sent for the first request's grant and arriving in its session's next queued wait, ends that wait under no schedule. A second form, on real threads, panics in a hook between the walk and its signals: both requests return XX000. Mutants **QUEUE-LATE-TIMEOUT** (a timeout answers 55P03 without a look at the request, so a lock is held that its txn was refused), **QUEUE-LATE-SIGNAL** (a woken request takes the woken flag for the grant) and **FLAG-CLEARED-AFTER-LOOK** (the flag is cleared after the look, so a grant between the two is slept through: the holder releases while the first request's search falls due and finds nothing).

Test `t_queue_cost` (B-2b; by a `cfg(test)` count, never by time): 1,000 requests behind one holder, all for ACCESS EXCLUSIVE, and again for ROW EXCLUSIVE and SHARE in turn, every one past `deadlock_timeout`; then each holder ends in turn. A release visits each queued request at most once and wakes only those it grants; each acquire searches once; and a search takes at most eight steps for each holder and request, and one for each txn. Mutants **WALK-WAKES-ALL** (a release wakes the whole queue) and **SEARCH-FORGETS-MARKS** (each reached request is expanded in full, about 500,000 steps for one search).

**Waiting for lockers.** `wait_for_lockers(rel, mode)` (PostgreSQL's `WaitForLockers`): under the relation-lock table's mutex, collect the holders of `rel`, other than the caller, whose held mode conflicts with `mode` and that have not ended, with their generations; release the mutex; then wait on them through `wait_for`, one after the other, until each has ended, re-reading each remaining holder's state and generation before every wait, so that a bump by a holder that has not ended never turns the wait into a spin. It acquires nothing, never waits for a holder that acquired after the collection, and is bounded by `lock_timeout` as one acquire is. The online index build uses it (C-T6-rehost §9), each time after the preceding state change is acknowledged.

**A poisoned store** (S-STORE §9.2). Every wait of this section has the poison mark in its predicate (steps 1 and 2), evaluated under the wait's own mutex, and returns the poisoning error once it is set; so does a pending COMMIT (§3.4). The txn layer gives the store's poisoner one broadcast for this section: it signals every parking place, taking each place's mutex in turn. It reads nothing that a mutex guards, neither the graph nor a waiter list, so it reaches every waiter even after a panic has poisoned the graph mutex or a place's: S-STORE §9.2 item 4 has the broadcast take such a mutex, to wake and for nothing else. A waiter that finds the graph mutex poisoned in step 3 leaves its edges, which nobody reads any more, and returns the poison's error. A panic in the txn layer's own code makes the mark with XX000 before it releases anything, and the broadcast after its last release, as one in store code does. The poisoner runs it after releasing every latch, pin, the gate, the settle stripe and every internal mutex it holds (S-STORE §9.2 item 4). Mutants **POISON-LOST-WAKEUP** (a predicate omits the mark) and **POISON-WAITER-PARKED** (the broadcast misses a waiter), as S-STORE §15 I-FAIL-STOP names them, and **BROADCAST-BY-LIST** (the broadcast finds the waiters through the lists that the graph mutex guards, so it finds none once a panic has poisoned it).

**What a harness test shows (this file's tests).** In the suite a test samples its schedules at the harness's PCT preset with a fixed seed. One that is called *exhaustive*, or that claims something of every schedule, also has a form that searches them all. That form runs in the suite if it is short. If it is long it is ignored there, and it must have ended, green, on the commit that is handed over. If its search does not end, its model is made smaller, and the card's RESULT says what that leaves out. What was only sampled is said to be so.

**Tests (B-2b).** B-2b precedes B-1b (PLAN-v3 §9, Lanes), so each holder is an owner's shared state that a test-only caller creates, ends and bumps, as B-1b, §3.3 and §5.5 will. Each test states its exploration and step budget (S-STORE §15), and the timed ones run under the harness's model clock (S-STORE §15, "Timed waits").
- `t_wait_gen_recheck` (harness, exhaustive): `W` reads `gen(H)` and sees the conflict under a test mutex that stands for a partition mutex, then calls `wait_for`, while `H` changes its entry under that mutex, bumps and wakes. Under every schedule `W` returns or is woken within the step budget. WAIT-NO-GEN-RECHECK leaves `W` parked where `H`'s wake runs between the conflict and step 1.
- `t_wake_removes_edges` (`deadlock_timeout = 0`): `H` wakes `W`; a hook holds `W` before it runs; then `H` waits on `W`. `H` gets no 40P01 and returns once `W` ends (I-LIVE (c)). WAKE-KEEPS-EDGE leaves `W → H`, so `H`'s search finds a cycle.
- `t_deadlock_one_victim` (harness: exhaustive for two members; for three, sampled at the harness's PCT preset, depth 3, over its 1,000-execution floor): cycles of two and of three owners with `deadlock_timeout = 0`, every member's search due at once. Exactly one member gets 40P01, and the others proceed once it ends. DEADLOCK-EDGES-KEPT gives two 40P01s; DEADLOCK-NO-SEARCH passes the step budget.
- `t_row_herd_count` (a count, no bound; §12 O8): 1,000 waiters past `deadlock_timeout` wait through `wait_for` on one owner, which ends; one of them wins and the others wait on it, first while it runs, then while it waits at the end of a queue of 1,000. The test reports the searches and their steps for both, and the RESULT records them.
- `t_cancel_wakes_waiter`: a parked waiter whose cancel flag another thread sets returns 57014 within the step budget, and so does each of two waiters that share one parking place, whichever is cancelled (mutant **PLACE-WAKES-ONE**: the signal wakes one waiter of the place, which may be the other session's); then its holder waits on the cancelled waiter's txn with `deadlock_timeout = 0` and gets no 40P01. Mutants CANCEL-NO-WAKE (the waiter stays parked) and **EDGE-KEPT-ON-RETURN** (a return with 57014, 55P03 or the poison's error leaves `W`'s edges, so the holder's search finds a false cycle).
- `t_wait_poison` (harness): one waiter parked and one racing its step 1, while a test-only poisoner makes the mark and runs the broadcast as S-STORE §9.2 item 4 says (S-STORE §15's S3: a gated operation made to fail). Under every schedule each returns the poison's error within the step budget. POISON-LOST-WAKEUP and POISON-WAITER-PARKED leave one parked. A second form runs on real threads, since no test panics under the harness (S-STORE §15): with one waiter parked, a caller panics while it holds the graph mutex, and the waiter returns XX000 (BROADCAST-BY-LIST leaves it parked, which the test's time limit reports); and again with a caller that panics while it holds the mutex of the parking place in which the waiter sleeps: the broadcast takes that mutex too, and the waiter, whose wait returns it poisoned, returns XX000. Mutant **BROADCAST-SKIPS-POISONED** (the broadcast passes over a place whose mutex a panic has poisoned) leaves that waiter parked. S-STORE §15.1's B-1b row runs the lock-waiter variant again on the real lock table.
- `t_park_timed` (harness, with its model clock; (a) and (b) exhaustive, (c) at least sampled at the harness's PCT preset): (a) `W` waits on a holder that does nothing, with `lock_timeout = L`: `W` returns 55P03 at the clock step that passes `L`, and not before; (b) a two-owner cycle with `deadlock_timeout = D > 0` and no other event: exactly one 40P01 once the clock passes `D`, and none before; (c) `W2` waits on `W1`, and its search has run and found nothing; then `W1` closes the cycle with a wait on `W2` and on a third owner, whom a test-only caller bumps and wakes (**Waking**) every `D/2` for as long as `W1` waits, and who keeps its lock: exactly one 40P01, `W1`'s, once the clock has passed `D` after `W1`'s first wait and before it has passed `2D`, and none before. Mutants **PARK-UNTIMED** (the park waits untimed, so in (a) and (b) every waiter stays parked, which the harness reports) and DEADLOCK-SEARCH-RESET (in (c) no search falls due while the third owner is bumped, so the clock passes `2D` with no 40P01).

---

## 7. Abort and crash

### 7.1 Abort
The owning session acts outside any lock-table critical section, while its state is still `Open`:
1. settle its DDL's SSI map journal (v7.8 §7.1: undo it before `Aborted`);
2. set `Aborted` (one store);
3. wake its waiters, removing their edges first;
4. release its relation and advisory locks, each with the walk of its object's queue (§6.3 "Queueing").

Its entries are now free (§2.2).
- **Cost.** Steps 1–4 do no per-key work, so waiters resume in O(1) plus O(waiters).
- **What else happens.**
  - The write set is discarded, and its spill files are deleted.
  - **No WAL record** is written: recovery ignores chunks with no marker (S-STORE §14).
  - A large txn's **cleanup continuation** settles (deletes) each of its provisional entries, then deregisters. Until then, readers ignore those entries because the owner is `Aborted`.
  - SSI state follows v7.8 §8.6. The purge follows §3.3.
- **An error with no savepoint.** An error of a statement, where the txn has no savepoint to go back to, ends the txn at once by steps 1–4: its locks go at the error and not at the client's `ROLLBACK`. Until that `ROLLBACK`, each further statement gets 25P02, and a `COMMIT` commits nothing. As in PostgreSQL.

### 7.2 Crash, and what v8 does not have
- **After a crash,** every txn without a durable `Commit` or `CommitMarker` never committed.
- **Recovery is S-STORE §14 alone,** followed by the boot checkpoint. There are no status records to load, no intents to resolve, no boot sweep and no status truncation.
- **Retired:** v7.8 §7.2–§7.4, together with I-TRUNC, I-COUNT and I-ONE-INTENT (§11.3).

---

## 8. SSI (SERIALIZABLE only)
**Kept** from v7.8 §8 with §0.2 (S-2b writes the full text):
- the algorithm (Cahill, Ports & Grittner, with PostgreSQL's commit-ordering refinements) and the one SSI mutex;
- SIREAD granularity and escalation, relation SIREADs keyed by oid, and SIREADs kept across `ROLLBACK TO`;
- edges carrying `commit_ts`, and "only concurrent txns form edges";
- the dangerous structure, the read-only exception and `earliest_out_conflict_commit`;
- the pre-commit critical section, the writer map, and retention.

N2 removes the pending intents that v7.8's reader-side edges relied on (§4 step 1, §8.2). §8.1–§8.3 replace that mechanism, and PLAN-v3 §3.4 asks S-2 to show that the §8.2 argument still holds; §8.3 does.

### 8.1 The read order (I-SSI-ORDER, v8)
A SER read of key `k`, or of a range `[a, b)`, does these steps **in this order**:
1. register the SIREAD covering it, under the SSI mutex (v7.8 §8.1, including index→row fetches and scans that register the full bound first);
2. **check the lock table**: for every live holder `H ≠ R` with a **data** entry covering `k` (or overlapping `[a, b)`), record `R → H`;
3. **read the tree** (§4), recording `R → writer(t)` for each skipped version `t > S` (§8.5), and `R → T` for each skipped provisional entry whose owner is `Committed(c)` **or `Released(c)`** with `c > S` (the `TxnId` is in the entry). A point read's fast-path count (§4) is read in this step, after step 2.

Mutants:
- **SER-NO-LOCKTABLE-CHECK:** step 2 is skipped (write skew is missed);
- **LOCKTABLE-AFTER-READ:** step 2 runs after step 3;
- **SIREAD-AFTER-READ:** v7.8 seeds 5 and 6;
- **RELEASED-EDGE-DROPPED** and **COUNT-BEFORE-LOCKTABLE** (§4).

### 8.2 Writer side
After a data-changing write of `k` (§5.1, with the entry's data flag set first), `W` checks the SIREADs covering `k` that other SER txns hold, under the SSI mutex. Each gives `R → W`.
- Lock-only and shared acquisitions do not check.
- The DDL side is kept (v7.8 §8.2).
- Mutant **CHECK-BEFORE-FLAG**: `W` checks before it sets the data flag.

### 8.3 Why no edge is lost without intents
Take concurrent SER txns `R` (snapshot `S`) and `W` (commit `c > S`), where `R` reads `k` and `W` writes data on `k`. Name the events:
- `F`: `W` sets its data flag on `k`, a store under the entry's partition mutex (§2.2);
- `A`: `W`'s writer-side check (§8.2), with `F` before `A`;
- `B`: `R`'s SIREAD registration;
- `L`: `R`'s lock-table check (§8.1 step 2), with `B` before `L`;
- `T_R`: `R`'s tree read (§8.1 step 3), with `L` before `T_R`.

`A` and `B` both run under the SSI mutex, so they are ordered.
- **Case `B` before `A`.** `W`'s check sees `R`'s SIREAD, so it records `R → W`.
- **Case `A` before `B`.** Then `F` is before `L`: program order gives `F` before `A`, the SSI mutex gives `A` before `B`, and program order gives `B` before `L`. `L` reads the lock-table partition under the same mutex, so it observes `F` (mutant FLAG-RELAXED breaks this when the store is outside the mutex and unordered with `L`). At `L`, one of two things holds:
  - `W` is still a live holder with data on `k`. Then step 2 records `R → W`.
  - `W` has been released. Release follows `visible_ts ≥ c` (§3.3), which follows `W`'s apply (`k@c` inserted) or flip (its provisional entry reads as a version at `c`). So at `T_R` the tree holds `W`'s version at `c > S`.
    - GC cannot have removed it: GC keeps every version above `w ≤ W ≤ S < c`.
    - A conversion between `L` and `T_R` is invisible, by the head-first rule.
    - So step 3 records `R → W`: through the writer map for an ordinary `k@c`, or through the provisional entry's owner, which is `Released(c)` with `c > S` (§4; this is the case mutant RELEASED-EDGE-DROPPED loses). A point read cannot skip that head on the fast path: `W` incremented its tree count before `L`, and the count is read after `L` (§4).
- **Rolled-back writes.** If `W` rolled back its data on `k` before `L`, no dependency remains, because the rolled-back write is not part of `W`'s committed effects. Edges recorded earlier are kept (v7.8 I-SSI-EDGES counts placements that were later rolled back).
- **Escalated runs** count as data in step 2, so the recorded edges are a superset.
- **Phantoms.** An insert of a new key `x` into `[a, b)` is the same case analysis with `k := x`. Step 2 checks the range, and step 3's scan visits `x`'s group, whose versions all lie above `S`.

**This replaces PLAN-v3 §3.4's pre-commit re-check** "of the SIREAD set over its whole data-changing write set inside the §8.4 critical section" (§13 R4). That re-check would cost O(write set) under the global SSI mutex, and the argument above shows that the write-time check plus step 2 already lose no edge. S-2b writes this argument as a proof, and G0-ssi checks its interleavings.

### 8.4 Pre-commit
v7.8 §8.4 is kept. "Enqueue its commit request" now means §3.1 step 1: the ts assignment and the append run **inside** the SSI critical section, so commit order still equals prepare order.
- **Lock order:** SSI mutex → sequencer critical section.
- **Room first.** The txn's `Commit` or `CommitMarker` has its room in the WAL's buffer before the txn takes the SSI mutex (§3.1 step 1). So a full buffer, or a slow device behind it, stops the commits that wait for room and no SER read, which takes that mutex too. A txn then found doomed gives the room back. Mutant **ADMIT-UNDER-SSI**: the record is admitted inside the SSI critical section. Test `t_ssi_admit_first` (B-2c, harness): with the buffer full and its write held by a hook, one SER txn commits and waits for room; a second SER txn's read completes within the step budget while the write is still held. Under the mutant it stays parked.
- **A large SER txn materialises (§3.2 step 1′) before it enters the critical section.** O(keys) work never runs under the SSI mutex. A txn found doomed afterwards aborts and runs its cleanup (§7.1).

### 8.5 Finding `writer(t)`
v7.8 §8.5 is kept. The writer-map entry is inserted in §3.1/§3.2 step 1, before the commit becomes visible. A provisional entry carries its writer's `TxnId` directly.

### 8.6 Retention and abort
v7.8 §8.6 is kept with §0.2.

---

## 9. Watermark and GC

### 9.1 Watermark (directive (4))
**Computation.** `computed = min` over:
- every registered ts (§3.6);
- `M`;
- `visible_ts`;
- the AS OF retention window's lower bound, **only when the configured window is non-zero**: the largest sampled ts whose wall time is at or before the cutoff, or 0 if no sample qualifies (v7.8 §9.1). With a zero window the term is absent.
  - The samples are kept in memory and restart empty at open. So with a non-zero window, after every open no sample qualifies until one ages past the cutoff, and `W` (hence GC) stays at its floor for one window length. This is a known cost (§12 O6), not a correctness issue: it only retains more.

**Publication.** In one snapshot registry critical section, `W := max(W, computed)`.
- `W` is monotonic, and `W ≤ M ≤ visible_ts`. Mutants **W-DECREASE** (v7.8 seed 22) and W-ABOVE-M (§3.5).
- Every caller-chosen registration is checked against the published `W` (§3.6).
- GC mutations take `w` = the published `W` at their start (S-STORE §10.1, A-GC-STABLE (1)). The store records the largest `w` it used (`gc_w_used`), a logged DropTree's mark raises it to the `w` its op carries, the published `W` that the drop-cleanup job read (S-STORE §6.8 step 1, §10.5 "Drops", §12.3), an unlogged DropTree's mark (C-T6-rehost §5.3) raises it to the `W` published at its mutation (S-STORE §6.8 step 1), and the meta carries it as `gc_w` (S-STORE §10.5). Nothing else is persisted: the meta's `gc_w` is the durable record that v7.8 kept as `/sys/gc_w`.

**The restart floor:** §3.7 step 3 (I-W-FLOOR).

**No snapshot age cap.** As in PostgreSQL 17, a long txn holds `W` back. §9.5 gives the ruling on disk growth.

### 9.2 What GC removes
S-STORE §10 owns it: the rule, including X-2-F1's tombstone elision and I-GC-ORDER; the page-local prune; the sweep; and `gc_w`.
- **Provisional entries are never versions to GC.** GC never counts, keeps or prunes them as versions. Dead ones may be deleted by a GC mutation within §2.4 (c): the GC sweep deletes them, and the page-local prune deletes dead tags 6–7 only, never tag 8 (S-STORE §10.3).
- I-GC-READEQ holds at every `S ≥ W` because `W ≤ M`.

### 9.3 DDL retirement
DROP, TRUNCATE and table-rewriting ALTER retire the relation's trees and, for TRUNCATE and rewrite, create new ones (S-STORE §12.8: a `CreateTree` and the catalog swap in one commit).
- **When the old trees are dropped.** `DropTree` (S-STORE §6.8) runs on a tree only once `W >` the retiring DDL's commit ts (v7.8 §9.2's rule).
- **The retired-tree record** is a catalog row written in the DDL's own txn, so it commits, aborts and rolls back with the DDL. Its representation belongs to S-3.
- **Drop cleanup** reads committed retired rows at a registered snapshot `S`. A tree from a row visible at `S` may be dropped once `W > S`.

### 9.4 Scheduling (directive (8); background jobs, C-B1 semantics)
**Jobs.**
- GC sweeps; the page-local prune runs inline, at splits and optionally at eviction (S-STORE §10.3);
- drop cleanup (S-STORE §6.8 walks, including their resumption at open);
- SSI retention;
- large-txn continuations: finalize, abort cleanup and purge.

v7.8's resolver and boot sweep no longer exist.

**The sweep trigger.** Each tree keeps a garbage estimate `g`.
- `g` is incremented by every apply or conversion insert into a key that already has a committed version, and by every tombstone. It is reset when a sweep completes.
- A sweep of the tree is scheduled when `g ≥ max(gc_min_versions, gc_ratio × the tree's entry count at its last complete sweep)`, **and** `W` has advanced past the previous sweep's `w`. The defaults are `gc_min_versions = 10,000` and `gc_ratio = 0.1`; R-1 may change them.
- A retired tree's drop is scheduled when `W` passes its DDL (§9.3).

**Execution.**
- **At most one sweep per tree** at a time. Each step is one gated operation (S-STORE §10.4). The token is kept in memory, and a crash restarts sweeps from scratch, which is sound by S-STORE §10.4 "Interruption".
- **Budget.** Steps are throttled by `gc_io_budget` (pages per second; unthrottled by default). In embedded and wasm mode, steps run cooperatively in bounded slices at commits and checkpoints (N10). Budgets throttle steps and never change their outcome (v7.8 §9.3).
- **A physical error** is fail-stop (a store poison).

**Shutdown order.**
1. jobs that commit txns (drop cleanup's catalog txns, analyze);
2. large-txn continuations, so that finalize completes and the final checkpoint has `M = visible_ts`;
3. the commit pipeline;
4. GC and retention.

Test (B-3): `t_gc_schedule_trigger`, beside B-3's W3/W4-shape acceptance (S-STORE §11).

### 9.5 On-disk growth under long readers (X-4 ruling R2, "Not R-1's call")
**Ruling: no bound in 2.0**, as in PostgreSQL 17, which has no snapshot-too-old.
- **What happens.** A long reader holds `W`, and versions accumulate in the trees. They occupy disk, not RAM (S-STORE §5.5).
- **The operator's tools:** `transaction_timeout` and `idle_in_transaction_session_timeout` (PostgreSQL 17 semantics, kept), and the exported metrics: the age of the oldest registered ts, `W`'s lag (`visible_ts − W`), and each tree's garbage estimate.
- **Disk exhaustion** is S-STORE's 53100, which is fail-stop.
- **Revisit trigger.** A G9 soak, an NBench operational row or a user report in which retention under a long reader exhausts the disk before the operator's timeouts can act. An Opus card then considers a bound, for example an opt-in snapshot-too-old.

---

## 10. Other rules
- **Tree ids.** v7.8's storage ids are tree ids (S-STORE §6.8): `u64`, never reused. The catalog maps relation and index oids to tree ids (S-3).
- **Sequences.** v7.8 semantics are kept: non-transactional; values may skip and never repeat. Their persistence belongs to S-3.
- **Catalog.** Transactional DDL, the lock modes and the SSI map journal are kept (v7.8 §10). Catalog rows live in catalog trees (S-3).
- **Bulk ingest.** v7.8's `ingest_versions` is replaced by S-STORE §12.8 (unlogged loads into an unpublished tree, then a forced checkpoint, then publication) and S-3 (the steps). Its `W` pin is §3.6's caller-chosen registration. I-INGEST retires to S-STORE I-BULK-PUBLISH.
- **Large values** live in overflow chains (S-STORE §6.7; tags 4, 5 and 8).
- **Large txns:** §3.2.

---

## 11. Invariants
Each invariant needs a test and a named mutant that the test catches. The "Pinned by" column names the card that writes the test. For B-1 and B-2 these are P-written tests, written before the implementation (PLAN-v3 §7.1).

**B-1d is a new card**, split from B-1c: pre-apply, flip, finalize, settle and the boot id. PL-1 adds its row (§13 R6). B-1c keeps the small-txn commit, visibility, I-NEWEST and I-FAIL-STOP.

**Crash runs** in which transactions commit concurrently use the store tests' logging disk, not SimEnv (S-STORE §15, "Crash runs with more than one thread").

### 11.1 Kept from v7.8, with the v8 mechanism
| ID | Statement (v8) | Pinned by | Named mutants |
|---|---|---|---|
| I-HALLOWEEN | §2.1: a statement never sees its own writes with `seq ≥ seq0`, in every write-set representation | B-1a | SPILL-DROPS-SEQ |
| I-WW | §5.1: RR/SER row op with no own data never succeeds over a newer data version; checked after the lock | B-2d | RR-CHECK-BEFORE-LOCK |
| I-LOCK | §2.2/§6.2: no two live holders hold conflicting modes on one key, counting runs | B-1b | ESCALATE-OVER-FOREIGN, NOWAIT-IGNORES-RUN |
| I-UNIQUE | §5.3: committed state `≤ S` never has two live rows with one unique key; checked after the lock | B-2d | UNIQUE-BEFORE-LOCK |
| I-FK | v7.8 §11, unchanged | B-2d | (v7.8 seed 58) |
| I-VIS | §2.2: `Committed(c)` before `visible_ts ≥ c` | B-1c, B-1d | VISIBLE-BEFORE-STATE |
| I-ACK | §3.4: COMMIT returns only once `visible_ts ≥ c` (and once S-STORE I-ACK-PREFIX holds for its record, by `durable_end` for `on` and by `written_end` for `off`) | B-1c | ACK-BEFORE-VISIBLE |
| I-SNAP-ORDER | §3.6: `S` is read and registered in one step | B-1c | SNAP-TWO-STEP |
| I-ATOMIC | after any crash, all or none of a txn's writes are visible at `visible_ts` | B-1d, A-7d | CKPT-T-VISIBLE |
| I-DURABLE | an acked `on` commit survives any crash | B-1c, A-7d | (S-STORE I-REDO-COMPLETE mutants) |
| I-NOBLOCK | §4: no read-only path waits on another txn | B-1d | LOOKUP-WAITS |
| I-LIVE | §5.5/§6.1/§6.3: (a) no waiter stays parked once the actor that released its blocker has finished (a release, §3.3; an abort, §7.1; a `ROLLBACK TO`; undo-acquire; any other lock release; a request leaving a queue) while none of its blockers holds a conflicting lock or stands before it in a queue; a queued request is granted by that actor's own walk, and no waiter is left to find out for itself, states inside that actor's sequence exempt; (b) every wait-for cycle is broken by exactly one member's 40P01, unless the store is poisoned; (c) a 40P01 is raised only on a cycle of current waits, or on one that the asker's own wait would close (§6.3 "Queueing"); (d) a waiter returns once its cancel flag is set or its acquire's `lock_timeout` has passed, and searches once its acquire has waited for `deadlock_timeout`, however often it was woken meanwhile (and returns once the store is poisoned: S-STORE I-FAIL-STOP) | B-2b, B-2e, B-2a, B-2d | WAIT-NO-GEN-RECHECK, WAKE-KEEPS-EDGE, DEADLOCK-EDGES-KEPT, DEADLOCK-NO-SEARCH, CANCEL-NO-WAKE, EDGE-KEPT-ON-RETURN, PARK-UNTIMED, DEADLOCK-SEARCH-RESET, BROADCAST-BY-LIST, BROADCAST-SKIPS-POISONED, PLACE-WAKES-ONE (B-2b); ROLLBACK-WAKE-LOST, ROLLBACK-BUMPS-UNRELEASED, GEN-BUMP-BEFORE-RELEASE, ROLLBACK-NO-WALK (B-2e); LOCK-TIMEOUT-RESET, WFL-STALE-GEN (B-2a); ACQUIRE-LEAK (B-2d) |
| I-RC-MONO | v7.8 §11, unchanged | B-2d | (v7.8 seed 18) |
| I-PROGRESS | v7.8 §11; EPQ no longer retries (§5.2) | B-2d | (v7.8 seeds 52, 57) |
| I-SER | v7.8 §11 (Elle, G2) | B-2c, B-7 | — |
| I-SSI-ORDER | §8.1: SIREAD, then the lock-table check, then the tree read | B-2c | SER-NO-LOCKTABLE-CHECK, LOCKTABLE-AFTER-READ, SIREAD-AFTER-READ |
| I-SSI-EDGES | v7.8 §11; the footprint adds §8.1's lock-table checks, §8.2's writer checks and released provisional owners (§4) | B-2c | CHECK-BEFORE-FLAG, FLAG-RELAXED, RELEASED-EDGE-DROPPED, COUNT-BEFORE-LOCKTABLE |
| I-SSI-PRECISION | v7.8 §11, unchanged | B-2c | (v7.8 seeds 61, 63) |

### 11.2 New
| ID | Statement | Pinned by | Named mutants |
|---|---|---|---|
| C-COMMIT-ORDER | §3.1–§3.3: append, then apply or flip, then visible, then release, then ack | B-1c | RELEASE-BEFORE-VISIBLE, ACK-BEFORE-VISIBLE |
| I-RELEASE-O1 | §3.3: release does no per-entry work before waking; ended entries are free | B-1c | RELEASE-OKEYS |
| I-WS-SPILL | §2.1/§5.5: every representation answers the same layer queries, or an error, never "no such layer" for one it could not read; dead seq intervals are honoured | B-1a | SPILL-DROPS-SEQ, DEAD-INTERVAL-IGNORED, SPILL-ERROR-AS-ABSENT |
| I-RECORD-FIT | §2.1: while a txn is small its `Commit`, encoded, is at most `wal_seg_size / 4`, and every write that is taken fits a `Chunk` alone | B-1a, B-1d | ENCODED-LENGTH-UNCOUNTED (B-1a); CHUNK-SEQ-UNCOUNTED (B-1d) |
| I-COMMIT-ROOM | §3.1 step 1: a commit that holds room in the WAL's buffer waits only for short internal mutexes until it appends or gives the room back, and holds one room at a time | B-1c | ROOM-ACROSS-WAIT, ROOM-TWICE |
| I-ESCALATE | §6.2: coalescing never covers a live foreign entry, never waits, and bounds entries | B-1b | ESCALATE-OVER-FOREIGN, ESCALATE-WAITS |
| I-UNDO-ACQUIRE | §5.1: an op that ends with no write or lock restores the previous entry, unless its txn has used the key since or the entry has become part of a run since (§6.2) | B-1b, B-2d | ACQUIRE-LEAK, UNDO-DROPS-RUN (B-1b) |
| I-PROV-INVISIBLE | §2.4/§4: no reader other than the owner reads an `Open`, `Aborted` or dead provisional entry as data | B-1d | PROV-OPEN-VISIBLE, DEAD-AS-LIVE |
| I-PROV-ATOMIC | §3.2: for every `S ≥ c` all of `T`'s writes are visible, and for `S < c` none are | B-1d | VISIBLE-BEFORE-MATERIALIZED |
| I-PROV-LOOKUP | §2.4: the owner is resolved under the leaf latch and never misses | B-1d | DEREGISTER-EARLY, LOOKUP-AFTER-UNLATCH |
| I-PROV-CONVERT-ORDER | §2.4/§4: conversion inserts before it deletes, in one gated op; readers examine the head first | B-1d | DELETE-BEFORE-INSERT, ORDINARY-FIRST |
| I-PROV-LOCK | §2.4/§5.5: an `Open` owner's provisional entry lies under its exclusive lock, including during `ROLLBACK TO`; `Open` entries are never settled | B-1d | SETTLE-OPEN, ROLLBACK-UNLOCK-FIRST |
| I-PROV-FASTPATH | §4: a point read skips the head check only on a count of 0 read after `S` is registered (after §8.1 step 2 for SER); the count covers every entry until it is deleted | B-1d | COUNT-BEFORE-SNAPSHOT, COUNT-DEC-EARLY |
| I-LOCK-ORDER | §2.6: locks are taken in the stated order; the stripe is never taken under a page latch; the live-txn registry is a leaf; no short internal mutex is held while a record waits for room in the WAL's buffer | B-1d, B-2c | STRIPE-UNDER-LATCH (B-1d); ADMIT-UNDER-SSI (B-2c) |
| I-PROV-WAL | §3.2/§5.5: each provisional entry equals the last chunk op for its key | B-1d, A-7d | ROLLBACK-NO-SUPERSEDE, ROLLBACK-KEEPS-PROV |
| I-M | §3.5: checkpoint `T = M`; `W ≤ M` | B-1d, A-7c | CKPT-T-VISIBLE, W-ABOVE-M |
| I-BOOT-ID | §2.5: boot ids increase across the boots whose records one walk can reach (S-STORE §14 step 8; residual in S-STORE §12.5); the boot checkpoint always writes a new meta, which is durable before the first txn | B-1d, A-7d | BOOT-ID-REUSE, BOOT-CKPT-NOT-DURABLE, BOOT-CKPT-SKIP-CLEAN, BOOT-ID-CKPT-ONLY, BOOT-ID-NO-META-FLOOR |
| I-HOL | §3.1–§3.2: an unrelated commit waits for at most one bounded small apply and one chunk batch per active large txn, where a batch is at most `chunk_batch` bytes or one `Chunk` record | B-1d | CHUNK-QUEUE-UNBOUNDED, BATCH-PLUS-ONE |
| I-W-FLOOR | §3.7: after open, `W ≥` the store's `gc_w_used` as recovery leaves it (the recovered meta's `gc_w`, raised by replayed DropTree marks; S-STORE §10.5) | B-3 | W-FLOOR-ZERO, W-FLOOR-META-ONLY (judged at B-6) |
| I-W-MONO | §9.1: `W` never decreases | B-3 | W-DECREASE |
| I-MODES | §6.1: the row-lock and relation-lock conflict tables and each operation's requested mode are PostgreSQL 17's; advisory locks conflict as §6.1 says; a txn's own locks never conflict with each other | B-2a | KEYSHARE-VS-NOKEY, KEY-UPDATE-AS-NOKEY, SHARE-ADMITS-ROW-EXCL, ADVISORY-SHARED-CONFLICT |
| I-SAVEPOINT | §5.5: after `ROLLBACK TO s`, layers, entries and locks are as they were at `s` (entries no weaker inside an escalated run): locks first acquired at seq `≥ s` released, earlier ones kept; checks and events queued at seq `≥ s` are gone; portals and cursors opened at seq `≥ s` are closed; `seq` never goes back; `RELEASE SAVEPOINT` releases nothing; a rollback that cannot read a layer aborts the txn | B-2e | ROLLBACK-MODE-FROM-LAYER, ROLLBACK-SKIPS-UNREAD, SAVEPOINT-DROPS-LOCK, RESEQ-ON-RETAKE, ROLLBACK-KEEPS-LOCKS, CHECK-KEPT-AFTER-ROLLBACK, CURSOR-KEPT-OPEN, SEQ-GOES-BACK, RELEASE-AS-ROLLBACK |
| I-QUEUE | §6.3 "Queueing": requests are granted in the order that paragraph states; a request that was told of an error holds nothing, but for a cancel after its grant; a release visits each queued request at most once and wakes only those it grants, and an acquire searches once | B-2a, B-2b | the mutants §6.3 "Queueing" names; MARK-HIDES-START (B-2b) |

### 11.3 Retired
- **I-ONE-INTENT** → I-LOCK.
- **I-TRUNC** and **I-COUNT**: no status table and no intent counts.
- **I-WAL-ORDER** → S-STORE I-WAL-TS-ORDER.
- **I-GC** → S-STORE I-GC-READEQ, with `W` per §9.1.
- **I-GC-QUIESCE** → S-STORE I-GC-COMPLETE.
- **I-INGEST** → S-STORE I-BULK-PUBLISH and S-3.

v7.8 seeds whose bug cannot be expressed without intents, a status table or KV views retire. S-2c lists them, and B-5's RESULT records the retired tests.

### 11.4 Test list
P-written before the implementation for B-1 and B-2 (PLAN-v3 §7.1). Each test catches the mutants named in its row of §11.1 or §11.2.

| Test | Invariants | Card |
|---|---|---|
| `t_ws_spill_halloween` (also with a hook that fails a read of the temp file: the own read returns 58030, never the committed version, and a later commit succeeds), `t_ws_spill_rollback_to` | I-HALLOWEEN, I-WS-SPILL | B-1a |
| `t_record_fit`: rows are added until the write set refuses one or makes the txn large, with empty, small and long values; at every step the `Commit`, encoded by the store's own encoder, is at most `wal_seg_size / 4` and at most what the account holds. At B-1d also: the longest write that is taken goes into a `Chunk`, and one byte more is 54000 at the write | I-RECORD-FIT | B-1a, B-1d |
| `t_commit_room` (§3.1 step 1) | I-COMMIT-ROOM | B-1c |
| `t_escalate_1m` (acceptance with `--release`), `t_escalate_split_by_foreign`, `t_escalate_nowait_skiplocked` | I-LOCK, I-ESCALATE, I-UNDO-ACQUIRE | B-1b |
| `t_ack_after_visible`, `t_rr_put_after_own_delete`, `t_release_after_visible`, `t_release_o1_counter` (a cfg(test) count of entry visits during release must be 0) | I-ACK, C-COMMIT-ORDER, I-RELEASE-O1, I-VIS | B-1c |
| `t_prov_invisible` (`Open`, `Aborted` and dead owners), `t_prov_flip_atomic` (also with a hook between marking `c` visible and the reader's owner lookup, reader at `S = visible_ts`: with VISIBLE-BEFORE-STATE the owner is still `Open` and the version is missed), `t_prov_lookup_under_latch`, `t_prov_lookup_nowait` (an `Open` owner and a `Committed` owner with finalize parked, each blocked indefinitely: every read of their keys returns within 1 s; LOOKUP-WAITS hangs), `t_prov_fast_path` (a large txn flips between a reader's count read and its registration, and a finalize parked before its last delete), `t_prov_convert_order` (a hook between the insert and the delete, with a reader in between), `t_prov_inline_settle` (under shuttle, with a reader and a finalize racing an inline settler; STRIPE-UNDER-LATCH deadlocks), `t_prov_rollback_supersede` (with a crash, and with a waiting large `T2`, §5.5), `t_ckpt_t_is_m` (a checkpoint, then a crash, during finalize), `t_w_not_above_m`, `t_boot_id_reuse_crash` (a crash before the boot meta's sync, and a clean reopen with nothing dirty: the next boot's `TxnId`s must not collide with the crashed boot's chunks) | I-PROV-*, I-M, I-BOOT-ID, I-ATOMIC, I-VIS, I-NOBLOCK, I-LOCK-ORDER | B-1d |
| `t_chunk_queue_bound` (deterministic, not a perf test). A `cfg(test)` gauge **at the WAL queue** records each large txn's unsynced `Chunk` bytes, with a high-water mark: it adds a record's bytes at the queue's append site and subtracts them at its sync site, keyed by the record's `txn`. It is never a tally kept by the large txn's batcher (an independent counter, PLAN-v3 §8.1 C4 decision 1). A hook of the test's `Env` holds the WAL sync while a large txn materialises 10 × `chunk_batch`, with a small `on` commit queued between batches. In one materialisation, small ops come first, with `Chunk` record sizes below `chunk_batch` that do not divide it, then one op whose `Chunk` record alone exceeds `chunk_batch`, so it arrives with a batch partly filled; that record must form its own batch. The high-water mark must stay `≤ max(chunk_batch, the largest Chunk record)`. The txn's next append must block until the hook releases the sync, and the small commit's sync must cover at most one batch of it. CHUNK-QUEUE-UNBOUNDED exceeds the bound, and so does **BATCH-PLUS-ONE** (a batch closes only after it passes `chunk_batch`, so it can hold `chunk_batch` plus one record). Without both size rules, BATCH-PLUS-ONE survives | I-HOL | B-1d |
| `t_w6_shape_hol` (acceptance, n5000, `--release`): W6's 10M-row UPDATE with conflicting and with unrelated 1-row `on` probes. Conflicting probes resume within 10 ms (p99) of the marker's durability (of the flip, for an `off` big txn). Unrelated 1-row commits keep their p99 within 2× of the no-big-txn baseline over the **whole** big txn: materialisation, step 1′, the marker, and finalize. Also measures the stall behind a 4,095-row small commit (§12 O2) | I-HOL, X-4 head-of-line items | B-1d |
| `t_rr_check_after_wait`, `t_unique_after_wait`, `t_undo_acquire_epq_skip` | I-WW, I-UNIQUE, I-UNDO-ACQUIRE | B-2d; the first two also at B-1c-C |
| `t_lock_modes`, `t_rel_lock_wait`, `t_queue_rule`, `t_queue_grant_race` (§6.1, §6.3) | I-MODES, I-LIVE, I-QUEUE | B-2a |
| `t_wait_gen_recheck`, `t_wake_removes_edges`, `t_deadlock_one_victim`, `t_cancel_wakes_waiter`, `t_wait_poison`, `t_park_timed`, `t_queue_rule`, `t_queue_marks`, `t_queue_grant_race`, `t_queue_cost`, `t_row_herd_count` (§6.3) | I-LIVE, I-QUEUE, S-STORE I-FAIL-STOP | B-2b |
| `t_rollback_to_restores`, `t_rollback_to_unread` (again at B-1d), `t_rollback_to_in_trigger`, `t_release_savepoint` (commit-free; in full at B-1d), `t_rollback_to_wakes` (§5.5) | I-SAVEPOINT, I-LIVE | B-2e |
| `t_ssi_locktable_edge`, `t_ssi_no_lost_edge` (shuttle/loom over the `F`/`A`/`B`/`L`/`T_R` interleavings of §8.3, including a large `W` released with its finalize parked, read by a point read and by a scan), `t_ssi_admit_first` (§8.4) | I-SSI-ORDER, I-SSI-EDGES, I-LOCK-ORDER | B-2c |
| `t_w_floor_after_restart`, `t_w_monotonic`, `t_gc_schedule_trigger` | I-W-FLOOR, I-W-MONO | B-3 |

### 11.5 G0
S-2c rewrites v7.8 §11's model section for v8:
- **G0-commit:** small and large commits, flip, finalize parked, release, ack; a crash at every WAL write, sync and checkpoint step; the boot checkpoint and boot id.
- **G0-write:** the lock table, including a coalesced run; the write set with a spill and `ROLLBACK TO`; EPQ under the lock; ON CONFLICT.
- **G0-ssi:** §8.1's order, lock-table edges, pre-commit.
- **G0-gc:** `W`, `M` and the floor; a conversion racing a sweep; AS OF.

Until S-2c lands, the mutants of §11.1–§11.2 are the seeds that the pinning tests must catch.

---

## 12. Open questions and known divergences
**Kept open from v7.8:**
- Q1: RC joined DML, full EPQ or statement retry (G3c).
- Q4: the SERIALIZABLE unique-violation rule (G3c).
- Q5: session-scope advisory locks.
- Q6: `SERIALIZABLE READ ONLY DEFERRABLE` and safe snapshots.
- Q7: relation SIREADs keyed by oid. The catalog hands SSI the tree → relation map.

**Answered:**
- Q3: `synchronous_commit=off` commits are visible before their sync (§3.1 step 3).

**Retired:**
- Q2: no UDT backend.
- Q8: no schema-less intent removers remain.

**New open questions:**
- **O1, dead provisional entries.** After a crash they occupy space until a sweep or a writer reaches their key; there is no boot sweep. Trigger for a meta hint plus a targeted sweep: amcheck reports dead-provisional bytes above 1% of a tree after recovery, in G9 or NBench.
- **O2, thresholds.** `preapply_rows`, `preapply_bytes`, `ws_mem`, `chunk_batch`, `lock_escalate_rows` and `lock_mem`: R-1-memory §6.1, §6.2 and §7.1 set them per mode. B-1d measures the unrelated-commit stall against `preapply_rows` (`t_w6_shape_hol`).
- **O3, the double tree write.** Finalize doubles a large txn's tree writes. Trigger: the NBench bulk rows (COPY, bulk UPDATE) miss target, and a profile attributes more than 25% of their time to finalize. An Opus card then considers alternatives.
- **O4, escalation and job queues.** Runs make SKIP LOCKED skip untouched keys inside a large txn's hull. Trigger: the driver/ORM matrix or a user report of a queue workload starving.
- **O5, CDC over supersedes.** Logical decoding of a chunked txn must fold its supersedes (S-STORE §14) before it emits rows. D-6 owns this.
- **O6, AS OF retention after open.** With a non-zero retention window, GC pauses for one window length after every open, because the wall-clock samples are in memory (§9.1). Embedded and browser apps that reopen more often than the window would never GC. Trigger for persisting the samples in the meta (an S-STORE format edit): a G9 soak, an NBench embedded row or a user report of unbounded growth under frequent reopens with AS OF enabled. Until then R-1-memory §7.1 keeps the window at 0 in embedded and browser mode.
- **O7, lock queueing (decided 2026-12-26, under the owner's delegation of open design questions).** §6.3 "Queueing" queues relation-lock and advisory-lock requests as PostgreSQL 17 does and lets row-lock waiters retry together, as card S-2a-1's gate recommended. The other choice was v7.8's wake-all for every lock. Queues keep a DDL from starving under steady traffic and bring back PostgreSQL's pile-up of later statements behind a waiting DDL; wake-all avoids the pile-up and lets a DDL starve. A pile-up can be seen and is ended by `lock_timeout`, as PostgreSQL's users do it; a DDL that starves cannot be helped from outside.
- **O8, the herd of a row lock.** A row lock's release wakes all its waiters; one wins, and the others wait again, on it. A loser past `deadlock_timeout` searches again. While the winner runs, that search ends at its first step. While the winner itself waits behind a long queue, each loser visits that queue once, so `N` losers and a queue of `N` cost `N²` steps under the graph mutex for one release. Nothing is built against it. `t_row_herd_count` (B-2b) shows its size. Trigger: that count, or a profile of a contended row in NBench or G9, shows the graph mutex as a bottleneck. Then a card lets the losers share one search, whose reach is the winner's for all of them.

**Known divergences from PostgreSQL 17.** v7.8's list is kept, with §0.2. Its C-T6 items move to S-3. New:
- **Escalated runs** lock the gaps and untouched keys inside a large txn's hull in one tree (NOWAIT gives 55P03, SKIP LOCKED skips). PostgreSQL never escalates.
- **COMMIT waits** for every earlier commit to become visible: at most one bounded small apply (§3.4). PostgreSQL has no such wait. This changes latency only.

---

## 13. Refinements of PLAN-v3 (for PL-1)
This file wins over the plan. PL-1 should bring the plan in line:

| # | Plan text | Here | Why |
|---|---|---|---|
| R1 | §3.4 commit step 6 "release locks" (O(keys) in the spike) | Release is one owner-state store plus waking; entries are freed lazily (§3.3) | X-4: release cheaper than O(keys) |
| R2 | §3.4 "S-2 specifies pre-applying large txns as txn-tagged provisional entries" if triggered | Specified: materialise, flip, finalize, settle (§2.4, §3.2) | Trigger fired (X-4) |
| R3 | §3.4 "advance `visible_ts` in ts order", where the apply frontier = `visible_ts` | `visible_ts` counts flips; the store's apply frontier is `M ≤ visible_ts` (§3.5) | A finalizing txn must be replayed, not read from dead provisional entries |
| R4 | §3.4 SSI "re-checks the SIREAD set over its whole data-changing write set inside the §8.4 critical section" | A write-time check plus the reader's lock-table check (§8.1–§8.3) | O(write set) under the SSI mutex; §8.3 shows no edge is lost |
| R5 | N2 "row locks on a relation escalate to a relation lock" | Coalesced runs that never cover a live foreign entry (§6.2) | No escalation wait; a bounded SKIP LOCKED divergence |
| R6 | §9 B-1c "commit apply + `visible_ts` + fail-stop" | B-1c (small commit, visibility) plus a new B-1d (pre-apply, flip, finalize, settle, boot id) | Keeps each card M-sized |
| R7 | §3.3/§3.4 boot (unstated) | A mandatory boot checkpoint, durable before the first txn, gives the boot id (§2.5) | `TxnId` uniqueness across boots |

---

## Changelog
- **Draft 8.18** (2026-12-28, card S-2a-8, with S-STORE draft 7.50; what card B-1c-C assumes, B-1c-B-F1, and verdict S-2a-7's nit). **An error with no savepoint** (§7.1) ends the txn and its locks at once. **RR's snapshot** (§3.6) is taken at the first statement that needs one. **23505 without a wait** (§5.1) needs a version at `ts ≤ visible_ts`; before, it could rest on one that a crash takes. **KEY SHARE** (§5.1, §5.2): the test of the versions above `S` holds at RC too. **`key_changed`** (§2.1) may be said too often. **Before the append** (§3.1 step 1): the store's own bounds, and a look at each tree. **`off`** (§3.1 step 3): a crash may take what a snapshot saw. **An unknown outcome** (§3.4) after the release too. **Until B-2d** (§5.2) an op at RC that needs EPQ gets 0A000. `t_rr_check_after_wait` and `t_unique_after_wait` run at B-1c-C too (§11.4). No invariant, test or mutant is removed or renamed.
- **Draft 8.17** (2026-12-27, card S-2a-7, with S-STORE draft 7.49; what cards B-1c-B and B-1c-E assume, and S-2a-6-F1). **An unknown outcome** (§3.4): the class stays, severity FATAL, the message says that the transaction may have committed, and the server ends the connection; not 08007. **The stop** (§3.1): from the call that appends until the release, a thread that leaves the pipeline stops the store first. **`off`** (§3.1 step 5, §3.4, row I-ACK): acked once `written_end` covers its record, as S-STORE §12.4 has it. **Undo-acquire** (§5.1, §6.2, row I-UNDO-ACQUIRE): an entry that has become part of a run since the acquire stays as it is; before, the text let the undo drop the locks of the run's other keys. A second case of `t_escalate_split_by_foreign`, mutant UNDO-DROPS-RUN (B-1b). **Crash runs** of concurrent commits use the logging disk (§11), and `t_chunk_queue_bound` holds the sync by a hook of its `Env`, SimEnv or not. No invariant, test or mutant is removed or renamed.
- **Draft 8.16** (2026-12-27, card S-2a-6, with R-1-memory draft 11; card B-1b-A's findings). **`ROLLBACK TO` and the lock table** (§2.2, §5.1, §5.5, §6.1, §6.2): an entry records the first seq of all four modes and of the data flag, not of the shared modes alone, and the rollback drops what was first held at seq `≥ s`. Before, the exclusive mode came from the restored top layer, and an UPDATE whose BEFORE trigger rolled back a write of the same row lost its lock. The txn's list names all its row-lock acquisitions. An escalated run follows the same rule, so one that was wholly acquired since `s` is now released, after every key in it is put back. Test `t_rollback_to_in_trigger`, mutant ROLLBACK-MODE-FROM-LAYER, row I-SAVEPOINT. **Undo-acquire** (§5.1) keeps an entry that was used since; row I-UNDO-ACQUIRE. **One partition** for each tree for now (§2.2). **Sampled and exhaustive** (§6.3): what each must show. No invariant, test or mutant is removed or renamed.
- **Draft 8.15** (2026-12-26, card S-2a-5; S-2a-4-F1, S-2a-4-F2 and verdict S-2a-4's nits). §6.3 "The wait": a queued request clears its woken flag before it looks at its request; cleared after the look, the signal of a grant between the two is lost; never cleared, a late signal makes the waiter spin. Mutant FLAG-CLEARED-AFTER-LOOK in `t_queue_grant_race`. §5.5: a `ROLLBACK TO` that cannot read a spilled layer aborts the whole txn with 58030, and reads such a layer outside every gated operation. Test `t_rollback_to_unread`, mutant ROLLBACK-SKIPS-UNREAD, row I-SAVEPOINT. Three words made exact in §6.3. No invariant, test or mutant is removed or renamed.
- **Draft 8.14** (2026-12-26, card S-2a-4, with S-STORE draft 7.45 and R-1-memory draft 10; S-2a-3-F1, S-2a-3-F2, and B-1a-A-F3 as far as it is this file's, and S-2a-3-F4). Draft 7.44 of S-STORE, card S-OMEGA-7's, had changed tag 8's line in §2.4 before it: a chain's reference there carries the value's check. This card does not touch that line.
  - **An upgrade deadlock ends at once** (§6.3 "Queueing", I-LIVE (c)). PostgreSQL 17 looks, when a holder's request joins a queue, whether the request it would go before belongs to a txn that holds what it asks for, and gives 40P01 without waiting for `deadlock_timeout`. Draft 8.13 left that to the search, which was as right, slower, and took another victim. `t_queue_rule`'s `T7` and `T8`, mutant QUEUE-UPGRADE-JOINS.
  - **Tests that hold their mutants** (§6.3). `t_park_timed` (c) goes on for as long as `W1` waits and has an upper bound: before, DEADLOCK-SEARCH-RESET could pass it late. `t_wait_poison` also poisons a parking place's mutex; mutant BROADCAST-SKIPS-POISONED.
  - **The room's holder** (§2.6, §3.1, §3.2; I-COMMIT-ROOM). A record is admitted after the checks that can wait, and its holder waits for no transaction and asks for no second room. Test `t_commit_room`, mutants ROOM-ACROSS-WAIT and ROOM-TWICE.
  - **Record fit** (§2.1; I-RECORD-FIT). The account counts the ops as the record holds them, the longest write is a `Chunk`'s, and the ops that later cards add are counted and checked before the append. Test `t_record_fit`, mutants ENCODED-LENGTH-UNCOUNTED and CHUNK-SEQ-UNCOUNTED.
  - **Own reads** (§2.1; I-WS-SPILL) can answer an error. Mutant SPILL-ERROR-AS-ABSENT.
  - **The releaser grants** (§3.3, §5.5, §6.1, §6.3 "Queueing", §7.1, I-LIVE (a), I-QUEUE). Before, a release woke every waiter of a relation or advisory lock, each looked for its conflicts again and, past its due time, searched the graph again: by an estimate 1.7·10⁸ edge visits for one grant with 1,000 requests in a queue, and `N²/2` stored edges. Now a release walks the queue once and wakes those it grants, as PostgreSQL does; a request is one record and its edges are derived; a search marks what it has expanded; an acquire searches once. A relation or advisory lock counts until its release takes it out, also after its txn has ended. Tests `t_queue_marks`, `t_queue_grant_race`, `t_queue_cost` and, for the row locks' herd, `t_row_herd_count` (§12 O8); mutants RELEASE-NO-WALK, WALK-STOPS-AT-REFUSED, WALK-WAKES-ALL, SEARCH-FORGETS-MARKS, MARK-HIDES-START, QUEUE-LATE-TIMEOUT, QUEUE-LATE-SIGNAL.
  - One mutant goes: GEN-BUMP-BEFORE-REL-RELEASE cannot be written any more, since a queued request reads no wake generation; ROLLBACK-NO-WALK stands in its place. No invariant and no test is removed or renamed.
- **Draft 8.13** (2026-12-26, card S-2a-3, with R-1-memory draft 9; S-2a-1-F1, S-2a-1-F2, S-2a-1-F4, verdict S-2a-1's finding F-b). Written before the first card of the transaction layer, against the storage as built.
  - **The deadlock search** (§6.3, I-LIVE (d)). Its due time belongs to the acquire, not to one wait. Before, a waiter that unrelated releases woke more often than once in `deadlock_timeout` never searched, so a real deadlock could stand without end. `t_park_timed` (c), mutant DEADLOCK-SEARCH-RESET.
  - **The poison's broadcast** (§6.3). It walks a fixed set of parking places instead of the waiter lists, which a panic can make unreadable. `t_wait_poison`'s second form and `t_cancel_wakes_waiter`'s shared place, mutants BROADCAST-BY-LIST and PLACE-WAKES-ONE.
  - **Room before mutexes** (§2.6, §3.1, §8.4). S-STORE §12.4 admits a commit's record before the I-WAL-TS-ORDER section; for a SER txn it must also come before the SSI mutex. Test `t_ssi_admit_first`, mutant ADMIT-UNDER-SSI, both B-2c's; row I-LOCK-ORDER.
  - **Queues** (§6.3, §12 O7). Decided as written, and the place of a request whose txn already holds a lock on the object is PostgreSQL's. Mutant QUEUE-HOLDER-PASSES.
  - No invariant, test or mutant is removed or renamed.
- **Draft 8.12** (2026-12-26, card S-OMEGA-3, with S-STORE draft 7.39; S-OMEGA-2-F2). §2.5: a `Close`, S-STORE's record of a clean close (its §12.2), has `n = 0` as a `SegmentEnd` has, and its boot id counts for the next boot's, as S-STORE §14 step 8 says since draft 7.38. No rule, invariant, test or mutant changes.
- **Draft 8.11** (2026-12-26, card S-OMEGA, with S-STORE draft 7.37; A-7d-SPEC-F10). §2.5: since S-STORE draft 7.36 a creation ends with a boot checkpoint, so the creating session has boot id 1; only meta 0 has 0. The entry of the draft that brought §2.5's boot ids still gives the session 0, as was true then. No rule, invariant, test or mutant changes.
- **Draft 8.10** (2026-11-27, card S-2a-1, rework 1: increment S-2a, part 1 of 2 (§0.3); with S-STORE's timed waits, card S-XI). §5.5, §6.1 and §6.3 replace their by-reference clauses with full v8 text, so B-2a, B-2b and B-2e are implemented and gated from this file and S-STORE alone. No rule of draft 8.9 is weakened: every v7.8 clause these sections kept through §0.2 is restated, and what is new is stricter or names what v7.8 left implicit.
  - **§5.5.** `ROLLBACK TO s` in full (per key: drop, re-materialise, then recompute the entry under its partition mutex); locks first acquired at seq `≥ s` released and earlier ones kept, relation locks after the SSI map journal is undone; checks and events discarded; cursors closed through the store's close call; waking iff something was released; `RELEASE SAVEPOINT`; tagging and compaction. Row I-SAVEPOINT; tests `t_rollback_to_restores`, `t_release_savepoint` (commit-free; in full at B-1d) and `t_rollback_to_wakes` (B-2e).
  - **§6.1.** The row-lock table, requested modes, PostgreSQL 17's relation-lock table, advisory locks, one "ended" rule, release under the structure's mutex before its bump, and the `lock_mem` account with escalation folding the shared-acquisition list. Row I-MODES; tests `t_lock_modes` and `t_rel_lock_wait` (B-2a).
  - **§6.3.** One wait-for graph on the sync layer; `wait_for` with the generation re-check, the poison mark and the cancel flag under the graph mutex; a park whose timed terms use the sync layer's timed wait (S-STORE §15 "Timed waits"); waking after the change and its bump; the deadlock search once per wait, one 40P01 per cycle; NOWAIT, SKIP LOCKED, a per-acquire `lock_timeout` that also bounds `wait_for_lockers`; a cancel with its cause; the poison broadcast; queueing for relation and advisory locks, pending the owner until draft 8.13 (§12 O7, row I-QUEUE, `t_queue_rule`). Tests `t_wait_gen_recheck`, `t_wake_removes_edges`, `t_deadlock_one_victim`, `t_cancel_wakes_waiter`, `t_wait_poison` and `t_park_timed` (B-2b).
  - **§2.6 and pointers.** A counter's mutex splits level 1 (C-T6-rehost §6, §13.2); the relation-lock, advisory-lock, graph and parker mutexes are short internal mutexes, the graph and parker mutexes leaves. §2.2, §3.3 and §5.1 name §5.5, §6.1 and §6.3 where they named v7.8.
  - **§0.1, §11, §12.** §5.5 and §6 are marked replaced; I-LIVE is restated with a clause (d) for cancel, `lock_timeout` and the search; §11.4 gains B-2a's, B-2b's and B-2e's rows; §12 gains O7. No invariant, test or mutant is removed or renamed.
- **Draft 8.9** (2026-11-21, card S-IOTA, with S-STORE draft 7.20; one restatement). The error classes' list of storage errors names XX000, internal error, which S-STORE §9.2 now gives an engine invariant violation, as the owner decided on 2026-11-20 ("XX000 for engine bugs"): among them this file's fatal ones, a miss on a current-boot entry in §2.4's owner lookup and a `Released(⊥)` met by a settler or a reader (§2.4, §4), which already poison the store. No rule, invariant, test, mutant or owner changes.
- **Draft 8.8** (2026-11-17, card R-1-SPEC, with S-STORE draft 7.19 and the new `docs/R-1-memory.md` draft 1; pointers only). §2.1's "Small and large", "Who sets the numbers" and "Large txns", §3.2's "WAL head-of-line", §6.2's default and §12's O2 and O6 point to R-1-memory §6.1, §6.2 and §7.1 for the numbers, which R-1 sets per mode. The values draft 8.7 stated are R-1-memory's server values, or, for 1,000,000, the W6 basis.
- **Draft 8.7** (2026-11-16, card S-DELTA, with S-STORE draft 7.14; S-GAMMA's second gate, follow-up S-GAMMA-F6 (`verdicts/S-GAMMA.md` at c5414fa6, repeated at 60e71ed0); one sentence). §3.2, "Gate holds": the gate covers a materialization's page mutations, not its `Chunk`'s reservation, which may be made inside the gated operation or outside it; a reservation is not a gated operation, and the store's append takes neither the gate nor, for a `Chunk`, the sequencer critical section (S-STORE §12.4). No invariant, mutant, test or owner changes, and no invariant is weakened.
- **Draft 8.6** (2026-11-15, card S-GAMMA, with S-STORE draft 7.13; S-BETA's second gate, rider R7, and the orchestrator's call S-BETA-O1; two sections). §3.7 step 3 and §11.2's I-W-FLOOR row gain the mutant W-FLOOR-META-ONLY (`W` restarts at the recovered meta's `gc_w`, not at `gc_w_used` as pass 2 leaves it), judged at B-6 by S-STORE's `t_drop_restart_floor`. §9.1: a logged DropTree's mark raises `gc_w_used` to the `w` its op carries, the published `W` that the drop-cleanup job read (S-STORE §12.3), and an unlogged one's to the `W` published at its mutation, as before. I-W-FLOOR's floor, owner and test are unchanged. No invariant is weakened.
- **Draft 8.5** (2026-11-15, card S-BETA, with S-STORE draft 7.12; the C-T0 side of S-1-F4, from P0 review 2 and card S-1-F3's Notes; three sections). §3.7 step 3 (I-W-FLOOR): `W` restarts at the store's `gc_w_used` when recovery's pass 2 ends, the recovered meta's `gc_w` raised by every DropTree mark that pass 2 replays, so after a restart whose recovered state holds or replays a retired tree's drop, no AS OF snapshot below the retiring DDL is admitted. §9.1: a DropTree's mark raises `gc_w_used` to the published `W`. §11.2's I-W-FLOOR row says the same; its owner (B-3), its mutant (W-FLOOR-ZERO) and `t_w_floor_after_restart` are unchanged, and the drop case is pinned by S-STORE's `t_drop_restart_floor` (B-6). No invariant is weakened.
- **Draft 8.4** (2026-11-08, card S-1-F7-F2-F3, with S-STORE draft 7.8; two clauses). §2.4 (c) no longer lists the page-local prune as a settler of tag-8 entries: since S-STORE draft 7.2, §10.3 prunes only dead inline entries, tags 6–7. §9.2's sentence on dead provisional entries says the same (rework, verdict 8bdfaf47). No rule or settler changes.
- **Draft 8.3** (2026-11-03, card S-1-F3, with S-STORE draft 5; pointer clauses only):
  - **TxnId and boot ids (§2.5).** `n` starts at 1 (`n = 0` is S-STORE `SegmentEnd`'s). A boot's id is the newest, in serial-number order, of its `ckpt_id`'s low bits, one above the opened meta's `boot_id`, and one above the newest boot id its recovery walk accepted (S-STORE §14 step 8), so a meta rollback cannot make a boot repeat an id whose records a walk can reach. §1's `boot id` row and §11.1's I-BOOT-ID row (statement; mutants BOOT-ID-CKPT-ONLY, BOOT-ID-NO-META-FLOOR) say the same, and §11.1's I-ACK row cites I-ACK-PREFIX. S-STORE §12.5 orders boot ids in serial-number order; the creating session's id is 0.
  - **"Synced" → I-ACK-PREFIX.** §3.1 steps 3 and 5, §3.2's head-of-line bullet and step 2, §3.4's I-ACK and §3.5's `visible_ts` say "durable" in terms of S-STORE I-ACK-PREFIX (§12.4), so an `on` commit never becomes visible or acked over an unwritten earlier batch (X-5c-F3, seed 21).
  - **Reused ts (§3.7 step 4).** A store whose image holds an entry above the recovered frontier never opens read-write (S-STORE I-WAL-COVER).
  - **Poison (§6.3).** Every wait has the poison mark in its predicate; the poisoner wakes every queue after releasing what it holds (S-STORE §9.2).
- **Draft 8.2** (2026-10-24, card S-2-F2, per `verdicts/S-2-F1.md` MERGE-WITH-FOLLOWUPS; reworked per `verdicts/S-2-F2.md` REWORK):
  - **Rework R5.** `t_chunk_queue_bound`'s gauge sits at the WAL queue's append and sync sites, keyed by `txn`, not in the batcher. Its op sizes do not divide `chunk_batch`, and its large op follows small ones. New mutant BATCH-PLUS-ONE in the I-HOL row.
  - **Rework nit.** §2.4's `Released(⊥)` row cites I-PROV-LOOKUP.
  - The read-only open's stopped-store case and remedy (rework R1–R4) are in S-STORE §12.5 and §14.1.
  - **Chunk batch (F2-b).** A batch is at most `chunk_batch` bytes or one `Chunk` record, since a record (up to `wal_seg_size / 4`) is indivisible (§3.2). I-HOL uses the same wording.
  - **`Released(⊥)` (F2-c).** It is never present at a provisional head: it is in §2.4's settle table and §4's head rule, and a hit poisons the store. S-STORE §12.6 now says its chunks do not hold back `wal_start_lsn`.
  - **Deterministic catcher (F2-d).** New test `t_chunk_queue_bound` (§11.4) for CHUNK-QUEUE-UNBOUNDED.
  - **Read-only open.** §2.5 and §3.7 step 1 point to S-STORE §14.1: replay in memory, no writes, 25006 for every write.
  - S-STORE's boot-id leftovers (F2-a) are fixed there.
- **Draft 8.1** (2026-10-23, card S-2-F1, per `verdicts/S-2.md` MERGE-WITH-FOLLOWUPS):
  - **SSI released edge (item 1).** A provisional entry whose owner is `Committed(c)` or `Released(c)` with `c > S` gives `R → T` (§4, §8.1 step 3, §8.3). Mutant RELEASED-EDGE-DROPPED.
  - **`ROLLBACK TO` order (item 2).** Re-materialise before recomputing or removing the entry, so I-PROV-LOCK holds throughout (§5.5). Mutant ROLLBACK-UNLOCK-FIRST.
  - **Lock order (item 4, ruling 1).** New §2.6. The settle stripe sits above the gate and page latches; the live-txn registry is a leaf (§2.4). Row I-LOCK-ORDER, mutant STRIPE-UNDER-LATCH.
  - **Head-of-line (item 5).** At most `chunk_batch` unsynced chunk bytes per large txn in the WAL queue (§3.2); `t_w6_shape_hol` bounds the whole big txn and times conflicting resumes from the marker's durability. Row I-HOL.
  - **Fast path (item 6).** The count is read after `S` is registered, and after §8.1 step 2 for SER (§4). Row I-PROV-FASTPATH; test `t_prov_fast_path`.
  - **Tests (item 7).** VISIBLE-BEFORE-STATE → `t_prov_flip_atomic`; LOOKUP-WAITS → `t_prov_lookup_nowait`.
  - **Boot checkpoint (item 8, ruling 6).** Durable before the first txn, always a new meta, skipped by read-only opens (§2.5, §3.7). "Boot epoch" is renamed **boot id**; I-EPOCH → I-BOOT-ID, EPOCH-REUSE → BOOT-ID-REUSE, `t_epoch_reuse_crash` → `t_boot_id_reuse_crash`; new mutants BOOT-CKPT-NOT-DURABLE and BOOT-CKPT-SKIP-CLEAN.
  - **AS OF samples (item 9).** The window term is absent when the window is 0; the post-open pause is §12 O6.
  - **Small fixes (item 10, ruling 4).** §1 defines the live-txn registry and renames the other "snapshot registry"; §0.2 maps "unlatch"; a no-ts commit ends `Released(⊥)` (§3.1); the large threshold counts all write-set memory, so a small txn never spills (§2.1); a replace frees the replaced chain (§2.4); ranges split at partition boundaries (§2.2); the data flag is stored under the partition mutex (§2.2, §8.3; mutant FLAG-RELAXED).
- **Draft 8.0** (2026-10-23, card S-2, increment 1). C-T0 re-hosted on N2 and N3 = (b):
  - §0: clause status and substitutions for every v7.8 clause.
  - §2: write set, lock table with ended-owner freedom, provisional entries (encoding in S-STORE §7.3), settle, boot epoch.
  - §3: small and large commit pipelines, O(1) flip and release, ack after visibility (the X-3 observation), `M` as the store's apply frontier, the registry, boot.
  - §4: the provisional read rule (head first).
  - §5.1: the loop on the lock table, with the RR and unique checks after the lock.
  - §6.2: escalation by runs.
  - §7: abort; the retired crash machinery.
  - §8.1–§8.3: SSI without intents, and the lost-edge argument.
  - §9: the watermark with `W ≤ M` and the restart floor; GC scheduling; the long-reader ruling.
  - §11: the invariant table and test list.
  - §13: PLAN refinements R1–R7.

  Every X-4 directive to S-2 is addressed: pre-apply (§3.2), release (§3.3), the unrelated-commit stall (§3.1, §3.2), commit visibility (§3.4), the watermark floor (§3.7), write set, lock table and escalation (§2.1, §2.2, §6.2), the RR and unique checks (§5.1), SSI (§8), GC scheduling and the X-2-F1 rule (§9.2, §9.4), and the long-reader ruling (§9.5).
- Drafts 1–7.8: `nucleus/v2/docs/C-T0-txn-protocol.md` (changelog there).
