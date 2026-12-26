Card: A-7b-N-COLD
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: f13a8f1ad82f084011f7550935726372f7175981
Mutants: COLD-UNMAPPED-FATAL-R/-W -> cold_child + cold_race + root_names, COLD-JUDGE-UNLATCHED-R/-W, COLD-UNMAPPED-SPIN, COLD-JUDGE-BY-PIN, COLD-KEPT-FOR-ANOTHER -> cold_child, ROOT-PIN-UNMAPPED-FATAL-R/-W -> root_names + root_race, ROOT-PIN-UNMAPPED-SPIN-R/-W -> root_names; A-7b-N's others: see verdicts/A-7b-N.md; G-COLD-PIN-KEPT-R/-W -> UNCAUGHT (A-7b-N-COLD-F1), G-ROOT-COLD-UNJUDGED -> UNCAUGHT (equivalent, by reading: the retry finds the tree gone or judges the root itself)
Followups: A-7b-N-COLD-F1

Gated in one session with A-7b-N, on which it builds. I found no fault in the code. It mends a fault in merged code: a sound store
that stops with "data corrupted".

## Gate run
fresh-gate.sh run on a test machine by vm-gate, **once for both cards**: commit f13a8f1ad82f084011f7550935726372f7175981
(A-7b-N-COLD's tip, which holds A-7b-N's c13b68c7), base a4a609a0fed309cd401aa75e7ccd935bddf38e81. `run-tests: 146 of 146 ok in
1312 s`; test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: each EXIT=0;
enforcement-tests SKIPPED (no scripts/ or tools/ change); `GATE EXIT=0`, `vm-rc=0`.

## Acceptance, on f13a8f1a
cold_child 4 passed, cold_race 2 passed, root_names 11 passed, root_race 4 passed, the whole crate, clippy and wasm32: in the gate
run. "timing words: none", "scope: ok". "named tests: 6 listed": not run as a line; the 4 and the 2 ran.

## Reviewed
- **The rule is sound.** A page below the root is freed only by a pack or a collapse that holds its parent exclusively and
  removes the name in the same gated operation. An eviction sets the entry before the frame leaves the table (E5). A new page is resident
  until then, and it is named only after it is made. So under the latched parent, "named, in no frame, entry null" is damage.
- **Every gated cold restart** (the four sites in `descend`, `latch_after` and `latch_neighbour`) goes through `restart`, which
  judges before it lets the path go. The page that names the cold one is latched at each. The reader judges in `level`, under the parent.
- **Places the enumeration lacks:** I found none. Chains, MapLeafs and the walks of a quiet store are as it says. S-STORE §6.8's
  drop walk keeps the rule, since it unlinks a child in the operation that frees it.
- **A page reused under the same LPID.** The descent never reads through the cold pin; it reaches a page only from a parent
  that names it. An entry that is not null again is an ordinary cold page.
- **It ends.** A second look at the same name over a null entry stops with XX001, so each further restart is owed to another free.
- **No deadlock.** While it restarts, the operation holds no latch and no gate. The judgement asks for the MapLeaf's shared latch
  under tree latches, the order `set_entry` uses. Whoever holds a MapLeaf's latch exclusively (set_entry, the older-entry
  adoption, step 2's copy) takes no tree latch and loads nothing under it.
- **Real damage** keeps its class, its mark and its number of restarts; the mark is made with the path still latched.

## My tests, on f13a8f1a (not committed: ~/.cache/nv3-review/gate-A-7b-N/)
- **Many threads.** Five threads with keys of their own (get, seek, put, delete, chains of up to 10,000 bytes), a sweeper, two evictors, and
  a dropper or a flip with its checkpoint. 8 rounds, about 102,000 operations. A page was seen free and in no frame during somebody's
  restart 62 times. Every answer was exact, no error, no mark, the tree sound and no LPID leaked. COLD-UNMAPPED-FATAL-R and -W fail it in
  each of 2 rounds, so it sees the fault. (An earlier form of it never reached the window; I count only this one.)
- **Frames at the minimum, now measured.** A pool of 300 frames with n pages of other trees pinned, for put and delete, at a cold inner
  page and at a cold leaf. The largest n with which the operation ends is 284, both when nothing goes and when the cold
  page is merged away in the window: this restart needs no frame more. For one caller at the test's height floor of 4,
  §5.4's minimum leaves n = 272. A page truly unmapped ends in XX001 up to n = 280; between that and 284 my test's own hook failed, so
  that range is UNMEASURED. It lies below §5.4's minimum.

## The sweep that misses entries (row A-4b-SWEEP-MISS, not in this card)
**A fault of the code, helped by a gap in the text.** S-STORE §10.4 records the fence `f` in the leaf step and says that a cascade ends
"from `f`". The code reads the fence again in the cascade's own descent. If a merge has meanwhile brought entries from beyond `f` under
the leaf already done, the new fence lies past them; with none to the right the sweep even says Done. The text does not list
`f` in the token, which is the gap. I tried the repair, keeping the leaf step's `f`: the author's probe goes from 7 missed entries
in 1 case to none in any case. I-GC-COMPLETE excludes only concurrent inserts, so as written it is broken by a delete that packs.
Nothing merged relies on it: the product calls no sweep. A miss loses no data and removes nothing wrong; it leaves
garbage to the next sweep. B-3 builds on it, so mend it before B-3: keep `f` in the token, and name it in §10.4.

## Not run
- The whole crate against each mutant. G-COLD-PIN-KEPT-R/-W ran on the 25 btree, dir, root and cold test files.
- The frame count for a get, a seek, a sweep, a pack's neighbour, or several threads at the minimum at once.
- How often a pin finds a page unmapped in real use, and the judgement's cost: UNMEASURED.

## Follow-ups
**A-7b-N-COLD-F1** (PRE-RELEASE; tests only). "The last cold pin goes before the next is taken" (ruling 5) is right in the code and
held by no test: without `self.cold = None` in `restart`, or with the reader's old pin kept over the new one, 223 tests in 25 files stay
green. Such an operation would hold one frame more than §5.4 counts while it loads.
