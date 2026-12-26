Card: S-ROW-1
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-4-0q1-gate-1 (Claude Code session ab428353-890d-476e-9c8e-ca4607f732a4, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: cdeba4beaa2983bd1d90afc9f3839f15660d4191
Mutants: spec card, no code to mutate. Its seven mutants are card SQL-1's; the gate of that card judges them
Followups: S-ROW-1-F1, S-ROW-1-F2, S-ROW-1-F3

Judged as tier R. The formats hold: each value has one form, each can grow, and the hidden row key orders as its numbers do. Two places in the text are to be settled before the format is frozen; neither moves a byte that an honest encoder writes. Evidence: `~/.cache/nv3-review/gate-SQL-1/`.

## 1. Two forms of one value
I wrote an encoder of my own from 3.1 to 3.4 (`enc.py`) and compared it with SQL-1's crate; 3,702 rows and definitions with 15,639 values, 0 differ. That card's own verdict follows.
- Lengths, numerics (scale 62 and 63, zero, odd digits), arrays (bits 3 and 4), jsonb, the definition's since word and the hidden key are all decided, one form each. A display scale, a float's NaN bits and its negative zero belong to the value.
- **One second form is left:** a row of the newest version with a value in a dropped column. 3.1 says a dropped attnum is written NULL, "so a row has one encoding"; 3.3 says dropped attnums are skipped. My fuzzer found it in the crate, 292 times, and no other kind (F2).
- **Inline or outside** is a second place for a value, not a second form; 4.1 fixes it from the definition and the values.

## 2. Growth without a rewrite
- A new type: the OID, modifier and collation are in the definition, so a row needs nothing. A new value form, a compressed chunk, jsonb with offsets, a new definition and new keys have a byte each. More columns and longer values fit `len`. The row has no spare header bit, and needs none: a new first byte does that work, row by row.
- **Not said:** a new type or a new collation makes no new form of anything, and an older program answers XX001, "damaged", for a healthy file. 3.1 raises `format_version` only for a change of form (F3).
- An index's one byte for definition and keys is enough: S-3c's indexes can take a new one, and old ones keep theirs.

## 3. The hidden row key
- 12,393 keys: every combination of the numbers at both sides of each change of length (0, 1, 255, 256 … 2^64 - 1). Byte order is number order for all neighbours, no key begins the next, and the same holds after the store's escape. At most 24 bytes, at most 40 escaped, so 50 as an entry key: the text's numbers are right.
- Uniqueness rests on C-T0 2.5. A meta lost after its sync can repeat a boot id only when no walk reached that boot's records, and then its rows are gone too.
- **The ordinal has no end in the text.** `ord` is 32 bits, "never reset", and shared with the toast ids. A single COPY or INSERT … SELECT of more than 2^32 rows and large values runs out of it. No rule says what happens; a counter that wraps gives a key that a row of the same statement already has (F1).

## 4. Type, modifier, collation
Asked of 17.11: 42 columns declared in every way that has a modifier, with `atttypid`, `atttypmod` and `attcollation`, and `intervaltypmodin` over all masks. The OIDs, the 13 interval masks, the borders of numeric, varchar, time and interval, and collation 100, 950 and 0 are as in 3.2. The list of types that change in place alters no width, no byte and no key.

## 5. jsonb
- 400 objects with keys given twice, nested values among them: PostgreSQL keeps the last one, as here, and `{"b":1,"aa":2,"b":3,"":4}` comes out in the text's order.
- What PostgreSQL does and this does not: it takes a depth of 2,000 (I ran it); here 1,000, which D12 says.

## 6. Key sizes at 4 KiB
`K_MAX` is **334 bytes at 4 KiB and 675 at 8 KiB** (`nucleus-store/src/page.rs`). The hidden key takes 50 at most, so it always fits. The clients' keys are another matter, and D7 says it without a number: at 4 KiB a text key of 325 letters does not fit (339), nor does a key of 32 int8 columns with small values (490, for the escape doubles their zero bytes); PostgreSQL takes 2,704 bytes. No change of this card's formats would cure it (F3).

## 7. Damage in a column that nobody reads (D-3 of SQL-1)
The text says it only by implication: "No value is decoded on the way" (3.1), and amcheck decodes "those of columns that no query asks for included" (11). "Decoding errors" in 3.1 reads as if every damage were found. It should have a sentence (F3).

## 8. Follow-ups
- **S-ROW-1-F1, FIX-NOW:** 4.2 and 3.4 say what a statement does when its ordinal counter is used up: 54000 before the row is written, never a wrap; with a mutant. To decide at the same time, since the key's reader fixes it: `c ≤ 8` for `ord` in the row key would cost no byte in any key, and only toast ids would keep 32 bits. SQL-3 builds on it.
- **S-ROW-1-F2, FIX-NOW:** which bytes are a valid value or row, where the text is loose or two sentences differ:
  1. a row with `v = V` and a value in a dropped column: XX001;
  2. an array's upper bound: 3.1 allows 2^31 - 1, and 17.11 refuses `[2147483647:2147483647]={1}` and takes 2147483646;
  3. a zero byte in text, varchar, bpchar and a jsonb's strings and keys, which PostgreSQL never has;
  4. a date, timestamp or timestamptz that is neither an infinity nor in PostgreSQL's range (`5874897-12-31` is day 2,145,031,948).
  Refuse them, or say that they are served.
- **S-ROW-1-F3, PRE-RELEASE, words:** a new type or collation raises `format_version`; the sentence of section 7; D7 with `K_MAX`'s five numbers.

## 9. Scope, acceptance and gate
- One file, `docs/C-T6-rehost.md`. The author's script, run by me on the base, gives the tip's file byte for byte. The card's sha256 is 8533f78a…. The first five Acceptance lines: rc 0.
- fresh-gate.sh run on a test machine by vm-gate, `cdeba4beaa2983bd1d90afc9f3839f15660d4191`, base `9992a1011e682156da10ff3201a7379975412e73` (`log/vmgate-S-ROW-1.out`): test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), `GATE EXIT=0`, `vm-rc=0`; 2039 tests passed, 0 failed, 2 ignored.
- UNMEASURED: the author's decode times for numerics (`numbench.rs`).
