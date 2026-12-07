# Handoff: plain-table catalog corruption (NE-31) and in-place repair

Date: 2026-12-06. Branch: `nucleus/plain-table-catalog-repair`. Not released.
Written for the team doing the storage v3 rewrite.

## Root cause

- The page store keeps the directory of plain (heap, default-engine) tables in
  the meta page, `page 0`. A directory that outgrows the meta page continues
  on a chain of overflow pages. The cut-off is about 100 tables, depending on
  name and column lengths.
- Formats 1 and 2 (Nucleus <= 1.3.0, which still reports 1.2.2) lay out each
  overflow page as:
  - next-page pointer at bytes 0..4;
  - directory payload from byte 4.
- Every flush (`BufferPool::flush_all` / `flush_pinned_frame`) stamps the
  common page header on every dirty page: the checksum at bytes 4..8 and the
  LSN at 8..16. On an overflow page that overwrites the first 12 payload bytes.
  The checksum is then valid, so nothing notices.
- The running process is unaffected, because it holds the directory in memory.
  On the next start `load_table_directory` parses the damaged bytes:
  1. One entry reads a garbage length and swallows the entries after it.
  2. Its tail parses as empty-name entries with first page 0.
  3. The start can panic in `main.rs` with
     `failed to open database file: ... failed to fill whole buffer`.
  4. The restart policy retries.
  5. In the retry, every catalog table that has no usable directory entry is
     re-created empty by the re-register loop in `main.rs`.
  6. The garbage entries are "reclaimed" as orphans, which walks a chain that
     starts at page 0 onto the free list.
  7. The directory is saved again, in the same layout, so the next flush
     damages it again.
- Net effect: plain tables come back empty on every restart. Mergetree tables
  survive, because their rows are in `columnar_engines/`. Their heap directory
  entries are usually empty.

## Reproduction

`nucleus/src/storage/disk_engine.rs`, test helper
`write_legacy_damaged_directory`:

1. Create about 320 tables, some with rows, and flush.
2. Rewrite the directory in the format-2 layout (payload at byte 4,
   `META_DB_VERSION = 2`) through the buffer pool.
3. Call the real `pool.flush_all()`. The helper asserts that bytes 4..16 of
   the overflow page on disk are now the stamp and not the directory.
4. Leak the engine. Its `Drop` would otherwise save a fresh directory.

On production's actual `nucleus.db` (format 2, one overflow page), the damage
fell inside the `uptime_monitors` entry. The two entries after it were lost.

## What NE-31 on main did, and why it refuses existing stores

- Format 3 moves the overflow payload to `COMMON_HEADER_SIZE` (16), past the
  stamped header. New writes are safe.
- A store with format < 3 and an overflow chain is refused on open ("predate
  the v3 overflow layout"). The reasoning: its payload may already be damaged,
  and migrating it would launder bad bytes into live state.
- Additional defect found here: the refusal returned from `open_inner` after
  the engine was built. `DiskEngine::drop` then flushed, which saved the empty
  in-memory directory over the on-disk one. The refusal therefore destroyed
  the directory it declined to read. Fixed on this branch with the
  `flush_on_drop` flag: an open that fails while loading never flushes.

## Repair approach (this branch)

`nucleus/src/storage/legacy_directory.rs`, wired into `load_table_directory`
via `repair_legacy_directory`.

1. Read the format-1/2 chain in its own layout, and mark the first 12 bytes of
   each overflow chunk as untrusted.
2. Parse entries that do not touch an untrusted range as written.
3. Match an entry that does touch one against the catalog, which is loaded
   from `catalog.json` before storage opens. Exactly one table's serialization
   (name, column types, column names) must agree with every intact byte.
4. Rebuild untrusted epoch bytes from the catalog.
5. Resolve an untrusted first page against the unclaimed heap chain heads on
   disk. Exactly one candidate must fit the surviving bytes.
6. Require every intact byte after the last entry to be zero.
7. On success:
   - discard a free list that reaches page 0, a live page, or a cycle (its
     pages leak);
   - rewrite the directory as format 3 and flush it before the server listens;
   - log `NE-31 repair: ...`.
8. Anything ambiguous refuses the open, and nothing is written.
   `NUCLEUS_DIRECTORY_REPAIR_ACCEPT_LOSS=1` lets a table whose first page was
   fully stamped reopen empty instead.

Known limit: when the stamp covers an epoch, the catalog's epoch is used, so a
stale entry (T0.3) in exactly that spot would be trusted.

## Tests

- `legacy_directory::tests`: the damage window slides across every byte offset
  of a mixed directory and must rebuild exactly. Other tests cover a damaged
  entry the catalog does not know, a catalog that disagrees with intact bytes,
  trailing garbage, and first-page resolution.
- `disk_engine::tests::legacy_damaged_overflow_directory_is_repaired_and_survives_restarts`:
  real flush damage, then four boots with identical row counts. The store is
  format 3 after the first boot.
- `a_partly_damaged_first_page_is_resolved_from_the_heap`
- `a_wholly_damaged_first_page_refuses_unless_loss_is_accepted`: covers the
  refusal (meta page byte-identical afterwards) and the opt-in.
- `pre_v3_overflow_directory_without_a_matching_catalog_is_refused`
- Lib suite: 5302 passed.
- Branch CI was green on PR #114. See below for what happened to that PR.
- Manual run against a crash-consistent copy of production's data directory:
  - it rebuilt `uptime_monitors`;
  - all 107 tables had identical counts across four boots;
  - the counts matched live production except for rows ingested in the
    meantime.
- Infra-home scratch-copy restart test: done 2026-12-07 with a local build
  (see Production state).

## Production state (switched to this branch, 2026-12-07)

Observe's Nucleus runs a one-off build of this branch. It is not a release.

- Image: `100.108.123.49:49152/tyler/nucleus-local:1.3.0-ne31-5664de84`
  (digest `sha256:5f079807...7250a51`, `nucleus/Dockerfile` at `5664de84`,
  reports 1.4.0). It was built on infra-home and pushed only to the private
  Forgejo registry. Nothing went to ghcr.io and no release tag exists.
- Switched 2026-12-07 01:26Z with
  `teploy accessory upgrade nucleus <image> -d home --no-backup`. Downtime was
  about 25 s. The image is pinned in teploy-observe's gitignored
  `teploy.home.yml` overlay, so a later `teploy deploy -d home` keeps it. The
  public `teploy.yml` still names v1.3.0, but its `server:` is a placeholder.
- The first start logged `NE-31 repair: rebuilt the format-v2 table directory
  (107 entries, 1 overflow page(s)); entries rebuilt from the catalog:
  [audit_events (first page 4294967295)]`. `audit_events` is mergetree, so an
  empty heap entry is correct. `nucleus.db` is now format 3.
  **v1.3.0 must never open this store again.**
- Rehearsal first ran offline on a crash-consistent copy (`--network none`).
  All 107 tables had identical counts across 4 boots, and a row written after
  the repair survived a restart.
- Production after the switch: 3 boots, all 107 tables identical apart from
  ingest. `_neutron_migrations` has 67 rows, max version 70. Observe
  `/healthz` returns 200 with `status: ok`, and logs keep ingesting.
- Backups taken before the switch:
  - R2 `infra-home/observe/accessories/nucleus/20261207-012511-7cee931729795d54`;
  - a crash-consistent copy (under 1 s `docker pause`) in
    `/var/backups/observe-nucleus/pre-ne31-20261207T012622Z/` (mode 700,
    format 2, for v1.3.0).
  - Rollback means restoring that copy and v1.3.0 together.
- Recovery of rows lost by earlier restarts:
  - An offline reader walked every unreferenced heap chain in the pre-switch
    copy. 27 chain pairs decoded strictly (exact byte length, valid UTF-8 and
    JSON, plausible timestamps) against the catalog schemas:
    - `events`: 1197 rows (2026-10-08 to 12-06);
    - `events_recent`: 730 rows.
  - `event_id` was unique across all chains, with no conflicting duplicates.
  - Re-inserted after deduping against live rows, limited to rows inside
    Observe's retention: 687 `events` (30 d) and 246 `events_recent` (7 d).
    Each row read back field-identical, first on a scratch copy and then in
    production, and survived a restart. Totals are now 694 and 253.
  - The remaining 503/477 older rows are past retention and were not inserted.
    They are kept as JSONL, with the reader (`tools/salvage.py`), in the
    backup directory above.
  - Hourly rollups for windows that a restart emptied were not rebuilt.
    Daily rollups recompute the last 2-3 days on their own.
- The daily restart wrapper `/usr/local/bin/observe-nucleus-restart` (cron
  11:17 UTC) stays in place. Its ledger re-seed only fires on an empty ledger,
  so it is now a no-op. The restart itself remains the RSS-growth stopgap
  (Teploy `_internal/UPSTREAM_BUGS.md`).
- When a published release carries NE-31, repoint the overlay at it. A v3
  build must still open format-3 stores.

## PR #114 and main (needs an owner decision)

- PR #114 was merged to main (`f6df1bc2`) before the instruction to stop
  arrived.
- The `nucleus/v1.4.0` tag was pushed. Its release run was cancelled before
  any binary or image was built, and the tag was deleted from both remotes. No
  GitHub release and no container image exist.
- Main still carries:
  - the repair;
  - the 1.4.0 manifest bump and CHANGELOG entry;
  - the conformance re-measure and SDK candidate pins at 1.4.0;
  - libz-sys/url and pnpm security overrides.
- Decide whether to revert `f6df1bc2` or build v3 on top of it. This branch
  holds the same commits plus this note.

## What v3 must guarantee

1. No payload overlaps any header bytes that the flusher writes. Assert it with
   a test that flushes through the real path and compares the raw bytes on
   disk.
2. The directory (catalog) and its overflow pages are covered by a checksum
   over the payload itself, verified on load. A parse that does not end where
   the writer ended is an error.
3. A failed open never writes, including from `Drop`.
4. An existing format-1/2/3 store opens or upgrades in place without losing
   mergetree data. Format-2 stores with damage need the rebuild described
   above, or an equivalent.
5. Re-registering catalog tables at boot never silently recreates a table
   empty when storage has an unreadable entry for it. Refuse instead.
6. Orphan reclamation never frees from a garbage entry (first page 0 or the
   meta page), and the free list is validated against live chains.
