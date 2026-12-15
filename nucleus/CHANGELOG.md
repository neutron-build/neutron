# Changelog

Notable changes to the Nucleus engine. Format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- **TCP keepalive on every client connection.** A client that vanished
  without closing its socket (crashed host, dropped NAT mapping) kept its
  pgwire connection and its `max_connections` slot until the OS noticed:
  about two hours with default settings. Accepted client sockets on the SQL,
  RESP and S3 listeners now get `SO_KEEPALIVE` with knobs named after
  PostgreSQL's, so a dead peer is found in about two minutes by default:

  | Key | Default | Environment |
  |---|---|---|
  | `server.tcp_keepalives_idle_secs` | 60 | `NUCLEUS_SERVER_TCP_KEEPALIVES_IDLE_SECS` |
  | `server.tcp_keepalives_interval_secs` | 10 | `NUCLEUS_SERVER_TCP_KEEPALIVES_INTERVAL_SECS` |
  | `server.tcp_keepalives_count` | 6 | `NUCLEUS_SERVER_TCP_KEEPALIVES_COUNT` |
  | `server.tcp_user_timeout_ms` | 0 | `NUCLEUS_SERVER_TCP_USER_TIMEOUT_MS` |

  0 keeps the OS default for each. `tcp_user_timeout_ms` sets
  `TCP_USER_TIMEOUT` and applies on Linux only. Values Linux would reject are
  refused at startup.

### Changed

- **`server.idle_timeout_secs` is honoured, and its default is now 0
  (off).** It was parsed and documented with a default of 300 but never
  applied. It is now an idle-session timeout: a session that sends no message
  for that long gets `FATAL 57P05` and is closed. Time spent running a
  statement does not count, and neither does a `COPY FROM STDIN` waiting for
  the client's data, as in PostgreSQL. Delivering the FATAL message is
  bounded at 5 seconds, so a client that has stopped reading cannot hold its
  slot. Unlike PostgreSQL's `idle_session_timeout`, it also ends a session
  that is idle inside a transaction, and that transaction is rolled back. It
  applies to SQL connections; RESP and S3 keep their own idle timeouts. The default is 0 because enforcing the old 300
  would start closing the healthy idle connections client pools keep. A
  config that sets the key explicitly now takes effect.

## [1.4.0] - 2026-12-06

**On-disk format 3.** The first start rewrites the table directory in format 3,
and 1.3.x and older cannot open the directory afterwards. Take a snapshot first
(`docs/runbooks/UPGRADE.md`). The specialty-model files are unchanged. This
release also includes everything on 1.3.1's branch (that patch was never
published) and the audit-pack fixes on main since 1.3.0.

### Fixed

- **Large catalogs lost their plain tables on every restart (NE-31).** Formats
  1 and 2 stored the table directory's overflow pages with the payload from
  byte 4, where the page flusher stamps its checksum and LSN. Once the
  directory outgrew the meta page (roughly 100 tables, depending on name and
  column lengths), every flush overwrote 12 directory bytes. The next start
  misread the directory: one entry swallowed the entries after it, the start
  could panic with `failed to open database file: ... failed to fill whole
  buffer`, and the retry came up with heap (default-engine) tables empty.
  Mergetree tables keep their rows in `columnar_engines/` and were not
  affected. Format 3 puts the payload after the page header.
- **An affected store is repaired in place on the first start.** Instead of
  refusing to open, 1.4.0 rebuilds the format-1/2 directory without trusting
  any stamped byte. Entries the damage did not reach are read as written. An
  entry it did reach is matched against `catalog.json`: exactly one table's
  name, columns and epoch must agree with every surviving byte. A damaged first
  page is resolved from the heap chains on disk. The directory is then
  rewritten in format 3 and flushed before the server listens, and a free list
  that would hand out a live page is discarded (those pages leak). The start
  logs `NE-31 repair: rebuilt the format-v2 table directory ...` and lists the
  rebuilt entries.
  - If the rebuild is ambiguous, the start is refused and nothing is written.
    This happens when a damaged entry matches no catalog table, or when all
    four first-page bytes were stamped and both "empty" and an unclaimed heap
    chain fit. In the second case `NUCLEUS_DIRECTORY_REPAIR_ACCEPT_LOSS=1`
    reopens that one table empty and keeps everything else.
  - Rows that 1.3.x already dropped on an earlier restart are not brought
    back. Their old pages may still be in `nucleus.db` as unreferenced heap
    pages, and the repair leaves them alone.

### Changed

- `nucleus version` reports 1.4.0. The 1.3.0 binary reported 1.2.2.

## [1.2.2] - 2026-10-04

### Fixed

- **CREATE UNIQUE INDEX was still not enforced for wire-level autocommit
  statements.** 1.2.1's enforcement (see its entry below) covered the parsed
  INSERT/UPDATE path — but simple-protocol autocommit statements take the SQL
  OLTP fast path, which writes straight to storage and only declined tables
  with table-level constraints, so a table whose uniqueness came from a
  `CREATE UNIQUE INDEX` accepted duplicate keys over the wire on every engine
  (found from a live consumer, neutron#69). The fast path now declines any
  table with a unique index for INSERT, and UPDATE declines when an assigned
  column participates in one — both fall back to the enforcing parsed path and
  both fail closed when the catalog cannot be read. Indexed keys also take
  `UniqueGate` slots so two concurrent sessions cannot race check-then-write
  on the same key, and index-sourced violations now report PostgreSQL's shape,
  `duplicate key value violates unique constraint "<index>"` (SQLSTATE 23505),
  instead of listing raw columns. ORM conformance verdicts are unchanged (the
  extended protocol was already enforced).

### Changed

- **The statement dispatcher's debug stack cost is 27% smaller.** Every
  heavyweight arm of `execute_statement_inner` now awaits a boxed sub-future,
  so their state machines live on the heap instead of the enclosing poll
  frame: the deepest executor test's stack requirement drops from ~1.94 MiB
  to ~1.41 MiB (neutron#70). No behavior change. The remaining cost is the
  view-expansion recursion tower (~540 KiB per view level, re-entering
  top-level `execute()` once per level), mapped in PR #73 for any future
  deeper fix; CI keeps its 8 MiB test-thread headroom.

## [1.2.1] - 2026-10-04

### Fixed

- **ALTER TABLE ADD/DROP COLUMN and ALTER COLUMN TYPE could corrupt populated
  tables on the disk stack.** Two or more ALTERs (or any read after the first)
  inside one transaction left every tuple unreadable
  (`corrupt tuple … does not decode against the column types`): the catalog and
  the engine's cached column layout took effect immediately while the row
  rewrite was buffered until COMMIT, so after the first ALTER the engine
  believed the table was wider than every tuple on disk. The rewrite is now one
  all-or-nothing step (new `StorageEngine::rewrite_table`): the engine adopts
  the new layout, rewrites every row, rebuilds the table's indexes, and then
  proves every live tuple decodes; on any failure the engine restores the
  pre-change directory and free list and the executor restores the catalog, so
  a half-done ALTER is never recorded as applied (a retried
  `ADD COLUMN IF NOT EXISTS` used to skip over the damage and report the
  migration as done). One behavioural change: ALTERing the columns of a table
  the same transaction has already written to now fails with
  `cannot change the columns of '<t>' while this transaction has uncommitted
  changes to it` instead of silently widening buffered rows — order the ALTER
  before the DML, or split the migration.
- **CREATE UNIQUE INDEX did not enforce uniqueness on tables that already had
  rows.** It now counts as a unique constraint on insert, update and the
  concurrent-insert gate, and creating it fails when existing rows already hold
  duplicates.

## [1.2.0] - 2026-09-30

Audited persistence and index-coherence repairs: durable-engine opens and
native FTS recovery refuse incomplete or unreadable state instead of silently
selecting volatile or partial storage; WAL/columnar failures propagate and
uncertain outcomes fence subsequent operations; detached derived images use
writer generations with conservative transaction fallbacks; retired insecure
encrypted-index modes fail closed while legacy base rows stay readable.

### Added

- **Per-session resource limits — the memory-bounding pass.** An audit of
  every map/cache/registry that grows per session, per statement, or per
  cached plan found the tiered/columnar/metrics surfaces already bounded but
  several long-running-server surfaces unbounded. All are now capped
  (defaults overridable via the new `[limits]` config section and
  `NUCLEUS_LIMITS_*` env vars): row locks per session's transaction
  (100,000; overrun is `53200 too_many_row_locks`, released at
  COMMIT/ROLLBACK/autocommit/teardown), SQL `PREPARE` statements and
  extended-query named Parse statements (1024; `54000`), named portals
  (Bind; 1024; `54000`), SQL cursors (1024; `54000`), LISTEN channels per
  connection (1024; `54000` — each channel holds a 256-slot broadcast
  buffer, so this bounds real memory), open large-object descriptors
  (1024; `54000`), and the failed-auth table across distinct source IPs
  (10,000; sheds stalest at capacity, live lockouts never shed). The
  pgwire crate's per-connection portal store is an unbounded BTreeMap with
  no length surface, so the handler overrides
  `on_parse`/`on_bind`/`on_close` to count named statements/portals and
  refuse past the cap; re-creating an existing name is free, Close/Bind
  unnamed are handled exactly as pgwire's defaults do. Client-addressable
  handles are rejected, never silently evicted (evicting one would turn
  the client's next use into a spurious "not found"); caches keep their
  existing eviction. Existing verified bounds unchanged: plan cache 1024
  (LFU), AST cache 4096 (LFU), global prepared cache 4096 (LFU), query
  result cache 1000 entries / 1 MB per result / 30 s TTL; plan/AST/prepared
  caps now overridable via `Executor::with_cache_entry_caps`. New gauges
  (`nucleus_sessions_active`, `nucleus_row_locks_held`,
  `nucleus_{plan,ast,query,prepared}_cache_entries`) expose occupancy
  before caps bite; `SHOW METRICS` and the Prometheus endpoint carry them.
  Operating posture documented in
  `docs/runbooks/RESOURCE_LIMITS.md`: in-process limits bound logical
  growth; an external hard cap (container limit / systemd `MemoryMax`) is
  the leak backstop, and an OOM-kill restart is the real test of WAL
  crash recovery.
- **Row-level locking for `FOR UPDATE` / `FOR SHARE`, with `SKIP LOCKED` and
  `NOWAIT`.** The clause was previously either silently dropped (early) or
  refused (`SKIP LOCKED`/`NOWAIT`) while plain `FOR UPDATE` was let through
  as "advisory" — a behavioral examination of a real job-queue driver proved
  that unsafe: two workers claimed 50 jobs and produced 51 deliveries, one
  row twice. Row locks are now real: keyed by (table, primary-key tuple),
  taken at PostgreSQL's LockRows position (after WHERE/ORDER BY, before
  LIMIT), held by session and released at COMMIT, ROLLBACK, autocommit
  statement end, and session teardown. `SKIP LOCKED` walks candidates in
  result order filling the `offset + limit` budget, so a worker skips a
  peer's held rows and still fills its LIMIT; `NOWAIT` (and plain-`FOR
  UPDATE` timeout) reports `55P03 lock_not_available`. Joins, set
  operations, DISTINCT, GROUP BY, aggregates, window functions, and tables
  without a primary key are refused by name rather than approximately
  locked. Locking queries bypass every result/plan/subquery cache and
  streaming fast path. The claim shape `UPDATE ... WHERE id IN (SELECT ...
  FOR UPDATE SKIP LOCKED LIMIT n)` is honoured, including with a
  parameterized LIMIT. Note: sqlparser 0.61 requires `LIMIT` before the
  locking clause; `... LIMIT 5 FOR UPDATE SKIP LOCKED` is accepted and
  `... FOR UPDATE SKIP LOCKED LIMIT 5` is a parse error.

### Fixed

- **Parameterized LIMIT/OFFSET inside scalar subqueries.** A `$n` in a
  LIMIT position inside `IN (SELECT ...)` had no inferred wire type (the
  parameter walker stopped at the subquery border), decoded as TEXT, and
  was refused as "LIMIT/OFFSET must be non-negative integer". The walker
  now enters IN/scalar/EXISTS subqueries and types such parameters INT8;
  a quoted integer is accepted as a bound, matching PostgreSQL's coercion
  of unknown-typed literals.
- **The plan cache replayed a stale LIMIT across prepared-statement
  executions.** `EXECUTE take(3)` followed by `EXECUTE take(0)` returned
  three rows for LIMIT 0: both EXECUTEs share one normalized cache key
  and the cached plan bakes the limit value. Plan reuse now requires the
  current LIMIT/OFFSET pair to equal the cached plan's baked pair. An
  operand the planner cannot resolve (e.g. `LIMIT 'nope'`) routes to the
  AST path, preserving the error instead of silently returning every row.

## [1.0.2] - 2026-08-31

### Fixed

- **A function-call column was named with its arguments.**
  `SELECT STREAM_XRANGE('k', 0, 9007199254740991, 1000000)` returned a column
  literally named `STREAM_XRANGE('k', 0, 9007199254740991, 1000000)`.
  PostgreSQL names it `stream_xrange`, and so does this engine's Describe —
  every other projection path already routed through `default_output_name`.
  The FROM-less `SELECT f(x)` path was the one that did not, and rendered the
  whole expression instead.

  It was a client-visible compatibility bug on its own: anything reading that
  column by name found no such column. It was also why 1.0.1's row-description
  mismatch could never stop being reported — Describe derived the short name
  and execution the long one, so the two disagreed on every execution of every
  such statement, forever. Teploy Ship logged 546 of those warnings in 75
  seconds. Naming both sides the same way fixes the compatibility bug and
  retires the warning together; silencing the warning alone would have left
  clients still seeing the wrong name.

  Only function calls, identifiers, compound identifiers and nested
  expressions change. `SELECT 1+1` and `SELECT 'hi'` keep the text they
  produced before.

## [1.0.1] - 2026-08-31

### Fixed

- **A bound portal whose column LABEL changed on binding had its rows refused.**
  1.0.0 added a guard that refuses to stream DataRows the description already
  sent does not describe — the right guard, and it stays. But portal Describe
  recorded its column names as FINAL, and a label derived from an expression
  containing a parameter is not final until that parameter is bound. Statement
  Describe had always reasoned this way; the portal path had not.

  Found in production within a minute of the first 1.0.0 rollout, by nothing in
  the test suite. Teploy Ship polls `SELECT STREAM_XRANGE($1, 0, …)` every few
  seconds; the portal was described as `stream_xrange` and executed as
  `STREAM_XRANGE('ship:run-…', 0, …)`. Same column count, same type, rows
  decodable either way — and every poll was refused.

  A count or type disagreement is still an error: that is the property that
  decides whether a client decodes rows against the wrong columns. Only a name
  mismatch is downgraded, and only for a portal that actually bound parameters.

  The regression test speaks the protocol directly and has to. `prepare()` in
  the common Rust driver issues Describe(STATEMENT), which has always marked
  its names provisional — a test built on it passes with this fix reverted,
  which is how the first version of this test was caught proving nothing.

## [1.0.0] - 2026-08-31

### Upgrade notes

- **Upgrading to 1.0.0 is a one-way door if you use the KV model inside a SQL
  transaction.** The on-disk page format is unchanged (`DB_FORMAT_VERSION` is
  still 2), so the engine will *not* stop an operator putting the 0.1.8 binary
  back — and [`ROLLBACK.md`](docs/runbooks/ROLLBACK.md) tells you to try exactly
  that first. Do not, without reading the next paragraph.

  S63 gave the KV write-ahead log four transaction-tagged record types
  (`0x06`-`0x09`), written only when a KV mutation participates in a
  coordinating SQL transaction; a KV write outside one still appends the legacy
  untagged record, which 0.1.8 reads correctly. 0.1.8's replay has no case for
  the new tags and its fallthrough is `RecordStep::Stop` — it treats the first
  tagged record as the end of the log and **silently discards every KV record
  after it**. No error, no warning, and the SQL side opens fine, so the loss is
  invisible until someone reads a missing key.

  A physical snapshot taken under 0.1.8 still restores into 1.0.0 (the format
  version governs compatibility, and it did not move), so the pre-upgrade backup
  remains the honest way back. Take one. The intended path from 1.0.0 is to fix
  forward.

### Fixed

- **The RowDescription a client received did not always describe the DataRows
  that followed it.** In the extended query protocol Describe derives the schema
  and Execute produces the rows; Nucleus derived the schema by executing the
  statement capped at zero rows, and applied that cap by appending `" LIMIT 0"`
  to the SQL text. Any statement that already ended in its own row cap
  (`LIMIT`, `FETCH FIRST`) or in `FOR UPDATE` produced a probe that did not
  parse, and the failure path answered with ZERO fields while Execute streamed
  full-width rows. `(SELECT …)` and `/* comment */ SELECT …` were routed away
  from the probe entirely by a text-prefix test and got zero fields too. And
  `SHOW transaction_isolation` became `SHOW transaction_isolation LIMIT 0`, so
  the client was told the column was named `transaction_isolation.LIMIT`.

  Measured over 24 tables read concurrently for ten seconds: 20,800 of 125,419
  statements were answered with a description that did not describe their rows.
  A client reading fields positionally throws; one reading by name decodes a
  valid row with fields missing and reports nothing.

  The cap is now applied to the parsed statement, routing reads the parsed
  statement, and the portal Describe reuses the same AST Execute will run.
  Independently of that, Execute now refuses to send rows whose column count
  disagrees with the description already sent, so any residual divergence is an
  error the client sees rather than a wrong answer it decodes. Prisma's
  connection probe panicked against every release through 0.1.8 and now passes.

- **`execute_statements_with_session` inherited the session's plan-cache key.**
  It is the one executor entry point that does not parse on the way in, so it
  could not refresh the key for the statement it was running, and a cached plan
  carries its own projection — a statement run under the previous statement's
  key returns that statement's COLUMNS. Latent (every live caller seeded the
  slot first) until the Describe probe was routed through it. The key is now a
  parameter.

## [0.1.8] - 2026-08-21

A security release, cut the same day as 0.1.7 because two authorization fixes
landed after that tag and neither should wait for the next feature cycle.

### Security

- **The wire OLTP fast path enforced neither GRANTs nor column masking.**
  Reproduced against a running server: a genuinely authenticated role holding no
  privileges at all could SELECT, UPDATE and DELETE arbitrary rows, while
  `has_table_privilege` answered false for the same table in the same session.

  The route also ran outside any session scope, so the executor's
  `current_session()` returned the bootstrap superuser and every in-path guard
  that consults the session was dead code. The entry point now carries the
  session id, recomputes authority from the live role catalog, and declines the
  bypass for any session that must pass the grant gate. Declining rather than
  erroring is deliberate: the caller falls through to the parsed path, which
  produces the correct error or the masked row.

- **A role merely NAMED `superuser` conferred full bypass.** Enforcement read the
  session's role name set while every administrative and introspection surface
  read the role attribute, so any role called `superuser` -- created by a
  security admin, imported from a migrated role catalog, or reached through GRANT
  membership -- granted RLS, masking and privilege bypass to every member while
  `pg_roles.rolsuper` reported false and `SHOW IS_SUPERUSER` said off.

  Ten enforcement sites now read the `bypass_rls` attribute only, and the name is
  reserved at `CREATE ROLE`. Present in every release from 0.1.0 through 0.1.7.

### Changed

- **Replica mode refuses to start without `NUCLEUS_EXPERIMENTAL_REPLICATION=1`.**
  Streaming replication does not apply received records to replica storage, the
  replica is fully writable with no read-only gate, and automatic failover is not
  wired -- so a node would report that it was replicating while serving an empty,
  writable database. The public replication documentation, which promised high
  availability, automatic failover and synchronous durability, now states what is
  actually implemented. Single-node operation is unaffected.


## [0.1.7] - 2026-08-21

The first release in seventeen days, and a large one: **99 fixes, features and
performance changes** landed on main after v0.1.6 without a tag to carry them.
Two of them were being waited on specifically — see *Why this release exists*
at the end.

The two entries below were already written up in full and are the headline
items. The rest are grouped, because a per-commit account of 99 changes is not
a changelog anyone reads; `git log nucleus/v0.1.6..nucleus/v0.1.7 -- nucleus/`
is the complete record.

### Durability

Most of this release. The recurring shape is an acknowledged write that no
fsync covered, or a subsystem whose WAL was opened and replayed but never
written to:

- Six models acked writes no fsync covered (NU-006); PITR restored six models
  to the wrong point silently (NU-030).
- The Datalog WAL was opened, replayed and never written (NU-013). FTS kept two
  durable copies while its WAL stopped receiving writes (NU-014). Vector WAL
  failures were printed rather than returned (NU-048).
- KV-collection stream writes were never logged (S30-3); a checkpoint discarded
  acknowledged writes (S30-1); a RESP write was acked before fsync; a KV write
  the log refused was reported as success.
- Every restart lost the B-tree indexes and reads fell back to full scans.
  Consumer groups were lost on every restart, geo on every crash. Columnar
  column names did not survive a restart.
- The collections WAL had no checksum, so corruption read as truncation. A
  short read was treated as EOF and the rest of the page zeroed. Segmented WAL
  recovery failed open. A torn tail amputated `streams.wal`.
- Writes a ROLLBACK could not undo were accepted anyway (S63). Stream rollback
  was memory-only.

### Correctness

- **Three confirmed CRITICALs**: wrong join results and two read-authorization
  holes.
- The columnar grouped fast path answered a different query than the one asked.
  `SELECT` clauses that were parsed and then silently dropped are now refused.
- `Value`'s `Eq`, `Ord` and `Hash` disagreed, so hash-keyed and order-keyed
  routes grouped differently. SUM pushdown advertised the wrong column type and
  summed integers in `f64`. Top-K scan fusion ignored an explicit
  `NULLS FIRST/LAST`.
- A repeated `CREATE TABLE` emptied the table (NU-251). A sequence value could
  be handed out twice (NU-165). AFTER triggers fired for rows the statement
  never wrote (NU-246). A geo member that moved left its old point in the index
  forever. Cypher variable-length patterns did not parse.

### Security

- Column masking and the `SELECT` grant were bypassed by **every streaming
  route**, and separately by the wire OLTP fast path.
- Cluster TLS was not mutual in either direction (N17). `VALID UNTIL` parsed,
  succeeded and was thrown away (N16). Masking was enforced but undeclarable
  (N13). `ALTER POLICY` added, because `DROP` + `CREATE` leaves a window (N14).
- Durable, bounded security audit events (N18). Two remote resource attacks
  closed.

### Performance

- `UPDATE`/`DELETE` by primary key no longer read the whole table (S65).
- The graph property index is wired, and shortest path is bidirectional.

### Operations

- The WAL archive grew without bound because nothing pruned it (S55). An
  offline backup could not tell that its source was encrypted, and a backup can
  now name the key it needs. `LISTEN`/`NOTIFY` never delivered. Retention said
  OK to a policy nothing enforced. The memory ceiling could not see the
  collections it bounds.

### The two headline fixes, in full

- **An upgrade from a pre-v0.1.2 container image crash-looped instead of
  saying why.** The image has run as uid 10001 since v0.1.2 (the M12 hardening
  pass); v0.1.0 and v0.1.1 ran as root. Nothing re-owns an existing data
  directory on upgrade, so the new process could not open a directory its
  predecessor created. The `chown` in the Dockerfile runs at BUILD time and
  therefore only covers a volume that is still empty on first use.

  The failure surfaced as a panic inside the storage open — exit 101, with no
  mention of permissions — which an orchestrator turns into an endless restart
  loop. Startup now checks that the data directory is writable *before* opening
  anything and exits 1 with the exact `chown` command for both a bind-mount and
  a named volume.

  **This was never announced.** It is a breaking operational change that
  shipped in v0.1.2 with no note in this changelog and none in the upgrade
  runbook, which is where an operator looks before upgrading. Both now carry
  it. Any deployment still on v0.1.1 or earlier needs the `chown` at upgrade
  time; a deployment whose data directory happened to be recreated escaped it
  by luck, not design.

- **A crash mid-COMMIT could leave a transaction durable in part.** On the
  paged engine, a transaction that dirties more pages than the buffer pool
  holds pushes its own uncommitted pages into the data file as the pool steals
  frames. The page WAL logged every image at transaction 0 and recovery
  replayed all of them unconditionally, so nothing could tell a restart that a
  run of page images belonged to a transaction that was never acknowledged.
  Measured: 2 of 3 crash rounds torn at the shipped 32 MB pool, 8 of 8 at a
  small one.

  Recovery can now take those writes back:

  - Page-WAL records carry the real transaction id instead of 0.
  - Before an uncommitted page is written to the data file, its
    pre-transaction image is logged first (a new `PAGE_UNDO` record). The
    write-ahead rule applies to undo exactly as it does to redo.
  - Recovery runs an analysis pass — a transaction with page writes and no
    COMMIT record is a loser — then reconstructs each page from the latest
    committed image, falling back to the before-image.
  - COMMIT is logged after the page images it vouches for, and one sync covers
    both. Read-only transactions still sync nothing.

  **Commit application is now serialized**, which is what makes a whole-page
  before-image safe to restore: two transactions could otherwise mutate the
  same page, and a committed image with an uncommitted transaction's bytes
  baked into it cannot be rolled back a page at a time. Measured cost ~2.4% at
  8 concurrent writers on large transactions and nothing measurable on small
  ones — the apply phase was already close to serial by its own internal
  locking. Transaction bodies are unaffected; only the window between COMMIT
  and its acknowledgement is exclusive.

  `probe_txn_atomicity`, which existed to demonstrate this bug, is now a
  passing gate.

  Page attribution is per SESSION, not merely per window. The apply lock
  serializes commits against each other but not against autocommit statements,
  which bypass it, so a page another connection dirties inside the window is
  left unattributed rather than being handed to the committing transaction —
  otherwise a crash before that transaction committed would undo a write the
  other connection was told succeeded. An unknown session attributes rather
  than skipping, because a missing undo record is the worse failure.

### Why this release exists

Two fixes were sitting on main with **no tag containing them**, and Teploy was
waiting on a release that carried them rather than upgrading twice:

- `bbe88e3` — concurrent updates left duplicate primary-key index entries, so
  `WHERE key = ?` returned a row twice and `count(*)` doubled. Reproduced 5/5.
- `0ed737d` — the root-era-image UID crash-loop, documented in full below.

A third reason emerged on 2026-08-20: **v0.1.5 cannot bootstrap a fresh
Observe schema at all.** Its migration 28 fails with `events_pre028 not found
in storage`; the same migration succeeds on 0.1.6. Deployed instances are
unaffected — they migrated long ago — but a new install, or a restore that
replays the schema, cannot come up on v0.1.5. Anyone still pinned there should
move.

### Upgrading from v0.1.5

v0.1.6's breaking change applies: `SKIP LOCKED`, `NOWAIT` and partial
`CREATE INDEX ... WHERE` now **error** instead of being silently ignored. If a
query used one and relied on it being a no-op, it now fails loudly.


## [0.1.6] - 2026-08-04

The first release since v0.1.2 that carries engine changes; v0.1.3 through
v0.1.5 were release plumbing. Two of the fixes below are data-loss or
migration blockers, and the three changes above them can break SQL that ran
before — read the Changed section before upgrading.

### Changed — three statements that used to succeed now error

All three were accepted and silently not honoured. Erroring is the correction,
but it means SQL that ran yesterday can fail today. Read this before upgrading.

- **`SELECT ... FOR UPDATE SKIP LOCKED` / `NOWAIT` are refused.** The clause was
  parsed into the AST and never read, so it was accepted and discarded — a job
  queue claiming work with it handed the same row to every worker polling at
  that moment, while looking entirely correct. Plain `FOR UPDATE`/`FOR SHARE`
  still pass: they are advisory, and the isolation already provided is stronger
  than dropping them would imply.

  **Migration:** carry the guarantee in a predicate the write re-checks —
  `UPDATE ... WHERE id = (SELECT ... LIMIT 1) AND status = 'pending'`. Two
  workers may select the same row; only one UPDATE matches. This is what
  `neutronjobs` now does, and it is correct on any backend.

- **`CREATE INDEX ... WHERE` is refused.** The predicate was discarded and a
  FULL index was built under the requested name — larger than asked for, and
  usable by the planner for queries the partial index was never meant to serve.

  **Migration:** drop the `WHERE` clause if a full index is acceptable. There is
  no way to express a partial index until the predicate is honoured.

- **Reminder for anyone reading a claim query:** `SKIP LOCKED` is a contention
  optimisation, never a correctness guarantee. If safety can be expressed as a
  predicate, express it there.

### Fixed

- **A table created inside a transaction was unreadable in that transaction.**

  ```sql
  BEGIN;
  CREATE TABLE t (id INT);
  INSERT INTO t VALUES (1);   -- reported "INSERT 0 1"
  SELECT COUNT(*) FROM t;     -- ERROR: table 't' not found in storage
  ```

  `create_table` on the buffered disk engine recorded an op and returned
  without touching the engine, so a read in the same transaction went to an
  engine that had never heard of the table. The INSERT reporting success first
  is what made it expensive: the failure surfaced a statement later, somewhere
  else.

  This is the shape of every migration, and a migration runner that wraps each
  migration in a transaction — the correct thing to do — could not create and
  then populate a table. `ALTER TABLE ... RENAME` is create-new/copy/drop-old
  underneath and failed the same way, so a table rebuild failed too.

  The fix is narrow because the gap was: DML already read its own writes
  through the buffer overlay, and only a table existing solely in the buffer
  had no base to overlay onto. A missing base now reads as empty *only* when
  this transaction created that table, so a genuinely missing table still
  errors rather than silently scanning as empty.

- **PITR reported success while omitting the newest commits.** A WAL segment
  reached the archive only when it FILLED, so the recovery point was the last
  rollover rather than the last commit. At the default 64 MiB segment a
  low-write database can run for days without rolling over, and none of it was
  recoverable; a clean shutdown did not archive the tail either, so a planned
  deploy or failover lost every commit since the segment began. Measured before
  the fix: a restore that recovered 1 of 3 rows printed "PITR restore
  complete".

  `archive_active()` now seals and archives the segment being written — on
  graceful shutdown, and on a timer set by `NUCLEUS_WAL_ARCHIVE_TIMEOUT_SECS`
  (default 60s). **That timeout is the recovery-point objective**, and it
  defaults on rather than off, because configuring an archive at all is a
  statement that you want point-in-time recovery. Empty segments are skipped so
  the timer cannot litter the archive. `restore-pitr` now reports the recovery
  point in wall-clock time and states what is not in it; an LSN alone reads as
  success.

## [0.1.5] - 2026-08-04

### Fixed

- Release plumbing only, no engine changes. The v0.1.4 image is good and
  published; its release job stopped before signing because the smoke test bound
  `0.0.0.0`, which Nucleus refuses without both a cluster and a replication
  token. Opting out of those guards one at a time was the wrong shape for a test
  whose only job is to prove the binary runs and serves — it now binds loopback
  and trips no guard at all.

## [0.1.4] - 2026-08-03

### Fixed

- Release plumbing only, no engine changes. The v0.1.3 image is good — it was
  the first to actually run on the runtime base — but its release job stopped
  before signing because the new smoke test started the server on `0.0.0.0`
  without `NUCLEUS_ALLOW_INSECURE_CLUSTER`, so Nucleus correctly refused a
  non-loopback bind with no cluster token. The test tripped over the product
  behaving properly. Fixed, so this release is signed and attested.

## [0.1.3] - 2026-08-03

### Fixed

- **The v0.1.2 release artefacts could not run.** Linux binaries were built on
  `ubuntu-latest`, which had moved to 24.04 (glibc 2.39), while the runtime
  image is `debian:bookworm-slim` (2.36) — so the published container exited
  immediately with `GLIBC_2.38 not found`, and the standalone tarballs were
  equally unusable on Debian 12. The Linux builders are now pinned to
  ubuntu-22.04, which keeps the binaries runnable on older hosts rather than
  only fixing the container.

  Nothing in the pipeline had ever *run* the image: clippy, tests, SBOM,
  signing and provenance all passed on a container that could not start,
  because each inspects source or metadata rather than behaviour. The release
  now smoke-tests the image — runs it, starts a server, waits for a status
  probe — before signing it.

  v0.1.2 is superseded; use this release. No engine changes.

## [0.1.2] - 2026-08-03

The theme of this release is memory: an instance that had grown could exceed its
limit, refuse writes, and not be recoverable by restarting. All five defects
below were found from one production incident and are fixed together, because
each was only visible once the one before it was.

### Fixed

- **KV memory was accounted in entries, not bytes.** `Pressurable::current_usage`
  returned `dbsize() * 128` — a flat 128 bytes per entry — so a store holding
  31,992 source maps averaging 150 KB reported 4 MB while actually holding
  4.8 GB. The allocator, choosing which subsystem to reclaim from, never picked
  KV no matter how much it held. Usage is now measured from real value sizes.

- **Eviction to the cold tier never triggered.** It fired only when the entry
  count passed `max_hot_entries` (100k). At 32k large keys that never happened,
  so the disk tier sat empty while the hot tier grew without bound. Eviction is
  now driven by a byte budget as well — whichever limit is reached first — and
  spills largest-first, so a target is met by moving a few big values rather
  than thousands of small ones. Configurable with `NUCLEUS_KV_MAX_HOT_MB`
  (default 1 GiB).

- **Memory pressure could not reclaim anything.** The pressure handler only
  swept *expired* entries, so a store whose entries carry no TTL — the normal
  case for anything durable — reported pressure forever while freeing precisely
  nothing, running eviction twice a second indefinitely. It now spills to the
  cold tier, where data stays readable and a cold hit is promoted back on
  access.

- **WAL replay read the entire log into memory before parsing.** A 4.8 GB KV WAL
  cost 4.8 GB of buffer on top of the map being built, so an instance that had
  grown past its memory limit could not be restarted within that limit —
  restarting being exactly what one reaches for. Replay now streams through a
  sliding window that grows only to the largest single item. A checkpointed log
  is a *single* snapshot record containing every live key, so snapshots are
  streamed item by item; record-level streaming alone would still have buffered
  the whole file.

- **Evicted keys could be lost on a crash.** Checkpoint snapshots the hot tier
  and truncates the WAL to it, so an evicted key's last WAL record disappears at
  that moment — while `LsmTree::put` only buffers into an in-memory memtable
  until a 1000-entry threshold. Between the two, an evicted key existed in
  neither the WAL nor on disk. Latent while eviction effectively never fired;
  routine once it did. The cold tier is now flushed before snapshotting.

- **A key asked to be temporary could come back permanent.** `SET` with an expiry
  logged the value and the deadline as two records; replaying only the first
  produced a permanent key. Now written as one atomic record.

### Changed

- **SSTable values live on disk rather than in memory.** An `SSTable` held every
  key *and value* resident and loaded each file in full at open, so the "cold"
  tier only persisted data — it did not offload it. Evicting 3.9 GB left
  resident memory unchanged. Tables now keep keys with a per-key value location
  and read values from the backing file per lookup; loading skips value payloads
  while indexing, writing streams and releases resident copies, and compaction
  materialises one value at a time. Measured on a live instance: **8.34 GB →
  1.16 GB resident**, same data, same query results.

- Removed `TieredKvStore`, a complete second hot/cold KV implementation with no
  callers anywhere in the tree. `KvStore` has its own inline cold tier and is
  what the server constructs. What remains of that module is the value codec it
  always was, now named accordingly.

### Known limitations

- The cold-tier codec carries six type tags and falls back to text for anything
  else — a tradeoff shared with the KV WAL, where a `Bytea` has always returned
  as text across a restart. Eviction now refuses to move values it cannot
  represent, so it never changes a value's type as a side effect of memory
  pressure, but the underlying WAL limitation is unchanged.
- Streaming replay bounds the sliding window, not the parsed map. A store whose
  live dataset genuinely exceeds memory still cannot be opened.

## [0.1.1]

Earlier releases predate this file.
