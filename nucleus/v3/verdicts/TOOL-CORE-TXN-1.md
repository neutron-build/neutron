Card: TOOL-CORE-TXN-1
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-TOOL-CORE-TXN-1-gate (Claude Code session 7d91e954-dc8f-4fee-af06-01f27146a53c, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: a77b665ee9ed129e6b71d287ba8c9d0867a89ce5
Mutants: n/a
Followups: TOOL-CORE-TXN-1-F1

## Gate run
fresh-gate.sh, extracted from the scaffold f23dbafb2d2cbe4f2a39c89db9625d60a50892e0, on the laptop, with --base 1b11af8ddead24135ff8a70ff110bcdc3373c593. Two runs of the same commit:
- Run 1: GATE EXIT=1. One row of the enforcement suite was red, "runner e2e: Z: K's SIGTERM shape passes under a PID 1 that reaps no orphans" ("premise failed: nothing holds the group ..."): the known timing row ENF-TIMING-1. Every other row and step was green. The host was loaded (15-minute average 48.63 just after the end).
- Run 2: every step EXIT=0, enforcement-tests run and "all passed", that row included. GATE EXIT=0.

## Findings
1. **The diff** is three added lines in CORE_PATHS and one changed line in gate.sh, which gains `-p nucleus-txn -p nucleus-mem`. Nothing else; the card's checks of this pass.
2. **What a line gives and takes** is as the card says, and right for all three crates. A line gives the P rule in merge-card and the audit (enforce-lib.sh), and takes the crate's files from the API lint. The lint's manifest rules go by its own four names, so they still hold for nucleus-mem and the testkit.
   - nucleus-txn: the lint exempted it already, so it loses nothing.
   - nucleus-mem: it names no store item today.
   - nucleus-store-testkit: without its line the lint refuses T-0 with 24 violations, all needed.
3. **What nobody catches now.** I ran the lint on a copy of T-0 (b192f364) with this card's two files:
   - The testkit gets `pub use nucleus_store::btree`, and nucleus-sql takes the testkit as a normal dependency and uses `nucleus_store_testkit::btree::BTree`. It compiles, and the lint is green. Without the testkit's line the lint refuses the re-export.
   - The same re-export in nucleus-mem: green with its line, refused without.
   - nucleus-sql naming the testkit's own `Shuttle` through a normal dependency is green too: the lint reads only paths that start with its four names. So nothing mechanical keeps the testkit a dev-dependency.

   T-0's testkit re-exports no store item. Any change that adds one needs a P verdict through this card's line. That is enough to merge on; the lint should close the rest (F1).
4. **The line without a directory** harms nothing. Entries are compared with paths as text (`core_match`), and the only readers are check-core-paths, enforce-lib (merge-card and the audit) and the API lint; none asks the disk for an entry. The gate above ran without the directory. `nucleus-store-testkitx/` and `nucleus-memo/` do not match by accident. Against this tip, check-core-paths names T-0's five testkit files and two of nucleus-txn; against the base it names none of them.
5. **wasm32** builds with both new crates: in the gate's step, and by themselves on the copy with T-0. There nucleus-txn's normal dependencies are nucleus-mem, nucleus-store, nucleus-env and thiserror, with no testkit or shuttle.

## Follow-up
- **TOOL-CORE-TXN-1-F1** (PRE-RELEASE): the API lint judges paths into nucleus-store-testkit as it does those into the store. The name must go in two places, `core_crates` in check-api-surface.sh and `CRATES` in xtask/src/api_surface.rs; with the first alone the lint stays green. I tried both together on the copy: T-0 is clean, and nucleus-sql naming `Shuttle` is refused. The name in `core_crates` also exempts the testkit from the manifest rules, as it does the store. nucleus-mem needs a decision there: standard crates will use it, so it would need allowlist entries, or a rule that it depends on no core crate.

NIT: the ENF-GLMGATE-1 comment in enforce-lib.sh names only two crates, as the card says.

## Not run
xtask's own tests and the lint's self-test with F1's change; an audit or a merge of T-0 itself.
