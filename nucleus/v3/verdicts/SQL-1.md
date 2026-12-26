Card: SQL-1
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-4-0q1-gate-1 (Claude Code session ab428353-890d-476e-9c8e-ca4607f732a4, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 8dc006d824599beb97514ca47f82fc5dd936e18a
Mutants: 61 of the card's 159, from all seven source files that have any, run again on this tip: 61 caught; of the gate 18: 16 caught, 2 survive (G-KEYR-SCALE-MOST: a missing test, F2; G-ARRAY-U32: only an array of over 2^31 NULLs would show it)
Followups: SQL-1-F1, SQL-1-F2, SQL-1-F3

Judged as tier R, the tip as a whole, against S-ROW-1's text (cdeba4be). Every byte I computed is the crate's byte. Evidence: `~/.cache/nv3-review/gate-SQL-1/`. I read all of `src/`. I did not open the author's golden program.

## 1. The bytes
- **3,702 rows and definitions by an encoder of my own** (`enc.py`, seed 90210, Python, from the spec): 9.6 MB, 15,639 values of all 18 types and their arrays. Encoded from the values: **0 differ.** Read back: the same values, and each definition decodes and encodes to itself.
- They stand on the borders: lengths 251 to 254 and 65,534 to 65,537; versions 252, 253, 65,535, 65,536 and 2^32 - 1; 0 to 1,600 columns with 7 to 9, 15 to 17 and 251 to 254; numerics of 18 to 21 and 497 to 506 digits, at both sides of an i64, with scales 61 to 64, 255, 256 and 16,383; arrays of 0 to 6 dimensions, 252 and 253 elements, lower bounds to both ends; jsonb with keys and counts of 252 and 253; toast pointers; dropped columns.
- 12,393 hidden row keys: bytes, order and way back (verdict S-ROW-1, 3).

## 2. Order against PostgreSQL 17.11
| | values | ranks | wrong |
|---|---|---|---|
| **char(n)**, spaces, tabs, bytes below a space, é and € | 2,500 | 2,326 | 0 |
| char(n) in an array | 2,500 | 2,326 | 0 |
| jsonb, nested, small keys that often meet | 3,000 | 592 | 0 |

The same rank always has the same key and another rank another key. The card's open point on char(n) is closed.

The types: 42 of 17.11's own (OID, modifier, collation) are taken, and of all numbers exactly 112 are modifiers of an interval and 2,001,001 of a numeric, -1 among them, which is what the rules give.

## 3. Damaged bytes
- **Fuzz, 60 s on four threads, 17.9 million rounds.** Each round damages a definition, a row, each of its values and each of their keys, and reads made-up row keys. No panic, no other code than XX001. What still decoded, 405,706 definitions, 2.8 million values and 3.95 million keys, was encoded again to the same bytes.
- Memory: no block above 4 KiB + 100 times the bytes at hand for a row and its values.
- 89 forged lengths, counts and dimensions, up to 2^32 - 1 and six dimensions of 2^31 - 1: XX001, no block above 200 KB, under 5 ms.
- **292 of the 1.6 million rows that still decoded have a second form:** a row of the newest version with a value in a dropped column. The crate passes over it, and `toast_pointers` returns such a pointer; B2 in `lib.rs` says that a row of its definition's version is encoded again to the same bytes, and this one is not. No query shows a wrong value, and no encoder writes it (F1).
- **Two live columns of one name** decode, though `create` and `add_column` refuse them and T1 says that nobody has to ask again (F2).
- **A key can be much longer when it is read.** An array of 33 numerics `1e131071` has a key of 275 bytes (389 as an entry key: too long for a 4 KiB page, short enough for 8 KiB) and gives 2.2 MB, taking 17 MB of blocks and 17 ms. It grows in proportion: 600 of them, a little more than a 64 KiB page takes, give 39 MB, 291 MB of blocks and 0.23 s. These are honest keys. The card says that a numeric's key does this and that no account is charged; the array makes it this large (F3).

## 4. C-T6e4fix2, the four points (P0-R2-FINDINGS (c))
Read against 3.2 and 3.3, and each mutant run again.
1. **The word is left out exactly when it is implied: PASS.** `encode` writes it iff since differs from the implied value; `decode` refuses the implied one. DEF-SINCE-ALWAYS and DEF-SINCE-NEVER caught.
2. **The rejections: PASS.** On a nullable column, 0, a version to come and the version itself. DEF-SINCE-NULLABLE, DEF-SINCE-0 and DEF-SINCE-AHEAD caught.
3. **SET NOT NULL twice keeps `since`: PASS.** DROP and SET takes the new version, DROP COLUMN clears it. SET-REARMS-CONSTRAINED, DEF-NO-RESET and DEF-DROP-KEEPS-SINCE caught.
4. **The boundary `v ≥ since`: PASS.** In one place, `RowReader::next_field`. SINCE-OFF-BY-ONE, NULL-ONLY-AT-V and NULL-ANY-ERA caught.

Item (c) can be closed. What calls it (reads, EPQ, amcheck) is B-4b's.

No honest row is refused: a column that a row is too old for came after the row's version, so its since is later too.

## 5. D-3
Damage in a column that nobody reads is not seen by that query, nor are bytes behind the last column when the reader stops early. The spec says so by implication only (verdict S-ROW-1, 7); S-ROW-1-F3 asks for the sentence.

## 6. Mutants
- The sample: 61 of 159, at random from each file, and all that belong to section 4. The tree was green before and after.
- G-KEYR-SCALE-MOST refuses a key whose numeric has scale 16,383. No test has that key. I ran one: the crate reads it rightly.

## 7. Follow-ups
- **SQL-1-F1, FIX-NOW:** the orchestrator's rulings on S-ROW-1-F1 and -F2 built, each with its damage case and mutant:
  1. `ord` is a u64: up to 8 bytes in the hidden row key, in `rowid_key`, `read_rowid_key` and `unique_id`. The key is then at most 28 bytes. A toast id still has 32 bits for the same counter; S-ROW-1-F1 must say what holds there.
  2. A value in a dropped column of a row of the newest version: a read skips it, as now, and amcheck gets a way to refuse it. B2's sentence in `lib.rs` names this exception.
  3. An array's upper bound above 2^31 - 2, a zero byte in text or in a jsonb's strings and keys, and a date or timestamp outside PostgreSQL's range: `encode` refuses them with PostgreSQL's SQLSTATE, `decode` and `KeyReader` with XX001.
- **SQL-1-F2, PRE-RELEASE:** `decode` refuses two live columns of one name; a test for a numeric key of scale 16,383 on which G-KEYR-SCALE-MOST fails.
- **SQL-1-F3, PRE-RELEASE, for D-2a:** before an index-only scan calls `KeyReader::column`, a bound or an account for what a key becomes; the numbers are in section 3.

## 8. Acceptance, scope and gate
- Scope: only `crates/nucleus-codec/`. The card's sha256 is 521c4746…. I ran the "nothing from outside" and "clean, and in scope" lines; tests, clippy, format, wasm32 and the API lint are in the gate. The crate is not in gate.sh's `wasm_crates` yet, as the card says.
- fresh-gate.sh run on a test machine by vm-gate, `8dc006d824599beb97514ca47f82fc5dd936e18a`, base `e48df010294b740257fd215119e957cf02747fbf` (`log/vmgate-SQL-1.out`): test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), `GATE EXIT=0`, `vm-rc=0`; 2067 tests passed, 0 failed, 2 ignored.
- UNMEASURED: the author's speed table; the crate's tests run under wasm32; v2's codec against the keys.
