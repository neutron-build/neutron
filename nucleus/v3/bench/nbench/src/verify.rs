//! The composite-stack crash-consistency verifier (card NB-1 Work 5).
//!
//! Invariants owned here (PLAN-v3 §5.1's composite metric —
//! "consistency violations of the stack under crash"):
//! - The verifier is a **pure function** over the probe's four input
//!   files: the ledger the probe-traffic client wrote (a header with
//!   the state it started from, then one line per attempted
//!   transaction) and the three post-restart state snapshots (PG row
//!   ids, the Redis counter, Qdrant point ids). It computes nothing
//!   else and touches nothing — the rules live here, in Rust, not in
//!   the client (§5.1: the harness, not the app glue, owns the
//!   metric).
//! - Each of the four violation kinds is counted separately and
//!   totalled; `v2_orphan_kv` and `v4_orphan_emb` are *expected* to be
//!   nonzero on a stack with no cross-system atomicity (card NB-1 Open
//!   point 4) — this module counts and reports per kind, never
//!   filters.
//! - The "above the ledger's start" rule is applied by the verifier
//!   itself (`id > start_max_id`), not trusted from the snapshot
//!   queries, so the pure function's inputs cannot pre-decide its
//!   output.
//!
//! The four kinds (§5.1, card NB-1 Work 5):
//! - `v1_lost_kv`: `max(0, committed_with_redis − Δcounter)` — a
//!   committed transaction's acknowledged INCR vanished.
//! - `v2_orphan_kv`: `max(0, Δcounter − committed_with_redis)` — the
//!   counter advanced for transactions the stack lost.
//! - `v3_lost_emb`: ledger ids with the qdrant leg done **and**
//!   committed in PG **and** absent from Qdrant — an acknowledged
//!   embedding vanished.
//! - `v4_orphan_emb`: `|qdrant ids ∖ pg ids|` above the ledger's start
//!   — embeddings whose transactions never committed.

use crate::error::{Error, Result};
use crate::json::{self, Value};
use std::path::Path;

/// The counted violations of one probe, per kind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Violations {
    /// A committed transaction's acknowledged INCR vanished.
    pub v1_lost_kv: u64,
    /// The counter advanced for transactions the stack lost.
    pub v2_orphan_kv: u64,
    /// An acknowledged embedding vanished.
    pub v3_lost_emb: u64,
    /// An embedding whose transaction never committed.
    pub v4_orphan_emb: u64,
}

impl Violations {
    /// Total violations across the four kinds.
    pub fn total(&self) -> u64 {
        self.v1_lost_kv + self.v2_orphan_kv + self.v3_lost_emb + self.v4_orphan_emb
    }
}

/// One ledger line: a transaction the probe-traffic client attempted.
/// The `insert` leg is recorded for completeness of the ledger's
/// shape; the kinds that count use the redis and qdrant legs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LedgerTxn {
    /// Transaction id (also the PG row id and the Qdrant point id).
    pub id: i64,
    /// The PG INSERT leg completed.
    pub insert: bool,
    /// The Redis INCR leg completed.
    pub redis: bool,
    /// The Qdrant upsert leg completed.
    pub qdrant: bool,
}

/// The ledger's inputs and outputs of the pure rule.
///
/// All id lists are as written by the snapshot files; the
/// above-start filtering is the verifier's own (`id > start_max_id`).
#[derive(Clone, Debug, Default)]
pub struct ProbeState {
    /// The ledger header: PG `max(id)` when the probe traffic started.
    pub start_max_id: i64,
    /// The ledger header: the Redis counter when the traffic started.
    pub start_counter: i64,
    /// The transactions the probe-traffic client attempted, in ledger
    /// order.
    pub txns: Vec<LedgerTxn>,
    /// Post-restart PG row ids from the snapshot.
    pub pg_ids: Vec<i64>,
    /// Post-restart Redis counter from the snapshot (0 when the key
    /// vanished — a vanished counter is a lost-increment case, and v1
    /// counts it).
    pub counter: i64,
    /// Post-restart Qdrant point ids from the snapshot.
    pub qdrant_ids: Vec<i64>,
}

/// The verifier's verdict: the four kinds plus the transaction count
/// the probe measured over.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Verdict {
    /// Violations per kind.
    pub violations: Violations,
    /// Transactions the probe-traffic client attempted (ledger lines).
    pub probe_transactions: u64,
}

/// Count the four violation kinds over one probe state (pure).
pub fn count_violations(state: &ProbeState) -> Verdict {
    // "Above the ledger's start" is this function's own rule.
    let pg_above: Vec<i64> = state
        .pg_ids
        .iter()
        .copied()
        .filter(|id| *id > state.start_max_id)
        .collect();
    let qdrant_above: Vec<i64> = state
        .qdrant_ids
        .iter()
        .copied()
        .filter(|id| *id > state.start_max_id)
        .collect();
    // committed_with_redis: ledger ids whose redis leg completed and
    // whose row is present in PG (card NB-1 Work 5).
    let committed_with_redis: u64 = state
        .txns
        .iter()
        .filter(|t| t.redis && pg_above.contains(&t.id))
        .count() as u64;
    let delta_counter = state.counter - state.start_counter;
    let v1 = committed_with_redis.saturating_sub(delta_counter.max(0) as u64);
    let v2 = (delta_counter.max(0) as u64).saturating_sub(committed_with_redis);
    // v3: qdrant leg done AND committed in PG AND absent from Qdrant.
    let v3 = state
        .txns
        .iter()
        .filter(|t| t.qdrant && pg_above.contains(&t.id) && !qdrant_above.contains(&t.id))
        .count() as u64;
    // v4: embeddings whose transactions never committed.
    let v4 = qdrant_above
        .iter()
        .filter(|id| !pg_above.contains(id))
        .count() as u64;
    Verdict {
        violations: Violations {
            v1_lost_kv: v1,
            v2_orphan_kv: v2,
            v3_lost_emb: v3,
            v4_orphan_emb: v4,
        },
        probe_transactions: state.txns.len() as u64,
    }
}

/// The verdict as the verifier's metrics pairs (the shape the
/// composite parser and the results JSON carry; card NB-1 Work 5).
pub fn verdict_metrics(v: &Verdict) -> Vec<(String, f64)> {
    vec![
        ("violations".to_string(), v.violations.total() as f64),
        ("v1_lost_kv".to_string(), v.violations.v1_lost_kv as f64),
        ("v2_orphan_kv".to_string(), v.violations.v2_orphan_kv as f64),
        ("v3_lost_emb".to_string(), v.violations.v3_lost_emb as f64),
        (
            "v4_orphan_emb".to_string(),
            v.violations.v4_orphan_emb as f64,
        ),
        (
            "probe_transactions".to_string(),
            v.probe_transactions as f64,
        ),
    ]
}

fn parse_i64(v: &Value, what: &'static str) -> Result<i64> {
    v.as_f64().map(|n| n as i64).ok_or_else(|| Error::Parse {
        what,
        line: "not a number".into(),
    })
}

/// Parse the ledger: a header line (`{"start_max_id": N,
/// "start_counter": M}`) followed by one line per attempted
/// transaction (`{"id": i, "legs": {"insert": b, "redis": b,
/// "qdrant": b, "commit": b}}`).
pub fn parse_ledger(text: &str) -> Result<(i64, i64, Vec<LedgerTxn>)> {
    let mut header: Option<(i64, i64)> = None;
    let mut txns = Vec::new();
    for (n, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let v = json::parse(line).map_err(|e| Error::Parse {
            what: "composite ledger",
            line: format!("line {}: {e}", n + 1),
        })?;
        if header.is_none() {
            let start_max_id = v
                .get("start_max_id")
                .ok_or_else(|| Error::Missing("ledger header start_max_id".into()))?;
            let start_counter = v
                .get("start_counter")
                .ok_or_else(|| Error::Missing("ledger header start_counter".into()))?;
            header = Some((
                parse_i64(start_max_id, "ledger start_max_id")?,
                parse_i64(start_counter, "ledger start_counter")?,
            ));
            continue;
        }
        let id = v
            .get("id")
            .ok_or_else(|| Error::Missing("ledger line id".into()))?;
        let legs = v
            .get("legs")
            .ok_or_else(|| Error::Missing("ledger line legs".into()))?;
        let leg = |name: &str| legs.get(name).and_then(Value::as_bool).unwrap_or(false);
        txns.push(LedgerTxn {
            id: parse_i64(id, "ledger id")?,
            insert: leg("insert"),
            redis: leg("redis"),
            qdrant: leg("qdrant"),
        });
    }
    let (start_max_id, start_counter) =
        header.ok_or_else(|| Error::Missing("ledger header line".into()))?;
    Ok((start_max_id, start_counter, txns))
}

/// Parse an id-list snapshot (`{"ids": [...]}`).
fn parse_id_list(text: &str, what: &'static str) -> Result<Vec<i64>> {
    let v = json::parse(text).map_err(|e| Error::Parse {
        what,
        line: format!("{e}"),
    })?;
    let arr = v
        .get("ids")
        .and_then(Value::as_arr)
        .ok_or_else(|| Error::Missing(format!("{what} ids array")))?;
    let mut ids = Vec::with_capacity(arr.len());
    for item in arr {
        ids.push(parse_i64(item, what)?);
    }
    Ok(ids)
}

/// Parse the Redis snapshot (`{"counter": N}`; a null or missing
/// counter means the key vanished, which counts as 0 — a vanished
/// counter is lost increments, and v1 counts them).
fn parse_counter(text: &str) -> Result<i64> {
    let v = json::parse(text).map_err(|e| Error::Parse {
        what: "redis snapshot",
        line: format!("{e}"),
    })?;
    let counter = v
        .get("counter")
        .ok_or_else(|| Error::Missing("redis snapshot counter".into()))?;
    match counter {
        Value::Null => Ok(0),
        other => parse_i64(other, "redis counter"),
    }
}

/// Read one probe's four input files and run the pure rule.
pub fn verify_files(ledger: &Path, pg: &Path, redis: &Path, qdrant: &Path) -> Result<Verdict> {
    let ledger_text = std::fs::read_to_string(ledger).map_err(|e| Error::Parse {
        what: "composite ledger",
        line: format!("cannot read {}: {e}", ledger.display()),
    })?;
    let (start_max_id, start_counter, txns) = parse_ledger(&ledger_text)?;
    let pg_ids = parse_id_list(
        &std::fs::read_to_string(pg).map_err(Error::Io)?,
        "pg snapshot",
    )?;
    let counter = parse_counter(&std::fs::read_to_string(redis).map_err(Error::Io)?)?;
    let qdrant_ids = parse_id_list(
        &std::fs::read_to_string(qdrant).map_err(Error::Io)?,
        "qdrant snapshot",
    )?;
    let verdict = count_violations(&ProbeState {
        start_max_id,
        start_counter,
        txns,
        pg_ids,
        counter,
        qdrant_ids,
    });
    Ok(verdict)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Load one probe-fixture set from `src/fixtures/composite/<name>/`
    /// (runtime cwd is the package root).
    fn fixture(name: &str) -> Verdict {
        let base = Path::new("src/fixtures/composite").join(name);
        verify_files(
            &base.join("ledger.jsonl"),
            &base.join("pg.json"),
            &base.join("redis.json"),
            &base.join("qdrant.json"),
        )
        .expect("fixture verifies")
    }

    #[test]
    fn v1_lost_kv_fixture_counts_only_lost_increments() {
        // V-KIND-DROPPED (verify.rs drops the v1 kind) returns 0 here.
        // V-TOLERANT-style inversions fail here too.
        let v = fixture("v1");
        assert_eq!(v.violations.v1_lost_kv, 1, "{v:?}");
        assert_eq!(v.violations.v2_orphan_kv, 0, "{v:?}");
        assert_eq!(v.violations.v3_lost_emb, 0, "{v:?}");
        assert_eq!(v.violations.v4_orphan_emb, 0, "{v:?}");
        assert_eq!(v.violations.total(), 1);
        assert_eq!(v.probe_transactions, 2);
    }

    #[test]
    fn v2_orphan_kv_fixture_counts_only_orphan_increments() {
        let v = fixture("v2");
        assert_eq!(v.violations.v2_orphan_kv, 1, "{v:?}");
        assert_eq!(v.violations.v1_lost_kv, 0, "{v:?}");
        assert_eq!(v.violations.v3_lost_emb, 0, "{v:?}");
        assert_eq!(v.violations.v4_orphan_emb, 0, "{v:?}");
    }

    #[test]
    fn v3_lost_emb_fixture_counts_only_lost_embeddings() {
        let v = fixture("v3");
        assert_eq!(v.violations.v3_lost_emb, 1, "{v:?}");
        assert_eq!(v.violations.v1_lost_kv, 0, "{v:?}");
        assert_eq!(v.violations.v2_orphan_kv, 0, "{v:?}");
        assert_eq!(v.violations.v4_orphan_emb, 0, "{v:?}");
    }

    #[test]
    fn v4_orphan_emb_fixture_counts_only_orphan_embeddings() {
        // V-TOLERANT (verify.rs treats an orphaned embedding as
        // consistent) returns 0 here and fails.
        let v = fixture("v4");
        assert_eq!(v.violations.v4_orphan_emb, 1, "{v:?}");
        assert_eq!(v.violations.v1_lost_kv, 0, "{v:?}");
        assert_eq!(v.violations.v2_orphan_kv, 0, "{v:?}");
        assert_eq!(v.violations.v3_lost_emb, 0, "{v:?}");
    }

    #[test]
    fn clean_fixture_counts_zero_everywhere() {
        let v = fixture("clean");
        assert_eq!(v.violations, Violations::default(), "{v:?}");
        assert_eq!(v.violations.total(), 0);
        assert_eq!(v.probe_transactions, 2);
    }

    #[test]
    fn the_above_start_rule_is_the_verifier_s_own() {
        // Snapshot ids at or below the ledger's start are not part of
        // the probe's result set, whoever wrote them into the files:
        // a qdrant id below start must not count as an orphan, and a
        // pg id below start must not count as a committed probe txn.
        let state = ProbeState {
            start_max_id: 100,
            start_counter: 10,
            txns: vec![LedgerTxn {
                id: 101,
                insert: true,
                redis: true,
                qdrant: true,
            }],
            pg_ids: vec![42, 101],
            counter: 11,
            qdrant_ids: vec![7, 101],
        };
        let v = count_violations(&state);
        assert_eq!(v.violations, Violations::default());
        assert_eq!(v.probe_transactions, 1);
        // without the filter, id 7 would be an orphan and 42 a commit
    }

    #[test]
    fn lost_and_orphan_kv_are_both_saturating_and_asymmetric() {
        // committed 3, Δcounter 1 → v1 = 2 (two INCRs vanished)
        let state = ProbeState {
            start_max_id: 0,
            start_counter: 0,
            txns: (1..=3)
                .map(|id| LedgerTxn {
                    id,
                    insert: true,
                    redis: true,
                    qdrant: true,
                })
                .collect(),
            pg_ids: vec![1, 2, 3],
            counter: 1,
            qdrant_ids: vec![1, 2, 3],
        };
        let v = count_violations(&state);
        assert_eq!(v.violations.v1_lost_kv, 2);
        assert_eq!(v.violations.v2_orphan_kv, 0);
        // committed 1, Δcounter 3 → v2 = 2 (two orphans)
        let state = ProbeState {
            counter: 3,
            pg_ids: vec![1],
            qdrant_ids: vec![1, 2, 3],
            ..state
        };
        let v = count_violations(&state);
        assert_eq!(v.violations.v1_lost_kv, 0);
        assert_eq!(v.violations.v2_orphan_kv, 2);
        // v4: 2 and 3 are embeddings without a PG row
        assert_eq!(v.violations.v4_orphan_emb, 2);
        // v3: id 1's qdrant leg done, committed, present → 0
        assert_eq!(v.violations.v3_lost_emb, 0);
    }

    #[test]
    fn v3_requires_all_three_conditions() {
        // qdrant leg done + committed + absent from Qdrant — the
        // missing-embedding kind. One txn per world; the counter is
        // set to the committed-with-redis count so the kv kinds stay
        // out of the way and the v3 condition is the only variable.
        let world = |qdrant_leg: bool, in_pg: bool, in_qdrant: bool| ProbeState {
            start_max_id: 0,
            start_counter: 0,
            txns: vec![LedgerTxn {
                id: 1,
                insert: true,
                redis: true,
                qdrant: qdrant_leg,
            }],
            pg_ids: if in_pg { vec![1] } else { vec![] },
            // the INCR survived exactly for the committed txn
            counter: i64::from(in_pg),
            qdrant_ids: if in_qdrant { vec![1] } else { vec![] },
        };
        let v3 = |w: &ProbeState| count_violations(w).violations.v3_lost_emb;
        // all three conditions hold -> one lost embedding
        assert_eq!(v3(&world(true, true, false)), 1);
        // each missing condition alone removes it
        assert_eq!(v3(&world(false, true, false)), 0, "no qdrant leg");
        assert_eq!(v3(&world(true, false, false)), 0, "not committed in PG");
        assert_eq!(v3(&world(true, true, true)), 0, "embedding present");
    }

    #[test]
    fn a_vanished_counter_counts_as_lost_increments() {
        // Redis lost the whole key (snapshot counter null → 0): every
        // committed-with-redis txn is a lost increment.
        let state = ProbeState {
            start_max_id: 0,
            start_counter: 5,
            txns: vec![LedgerTxn {
                id: 1,
                insert: true,
                redis: true,
                qdrant: true,
            }],
            pg_ids: vec![1],
            counter: 0,
            qdrant_ids: vec![1],
        };
        let v = count_violations(&state);
        assert_eq!(v.violations.v1_lost_kv, 1);
    }

    #[test]
    fn verdict_metrics_carry_all_six_fields() {
        let v = Verdict {
            violations: Violations {
                v1_lost_kv: 1,
                v2_orphan_kv: 2,
                v3_lost_emb: 3,
                v4_orphan_emb: 4,
            },
            probe_transactions: 9,
        };
        let metrics = verdict_metrics(&v);
        let get = |k: &str| {
            metrics
                .iter()
                .find(|(name, _)| name == k)
                .map(|(_, val)| *val)
                .unwrap_or(-1.0)
        };
        assert_eq!(get("violations"), 10.0);
        assert_eq!(get("v1_lost_kv"), 1.0);
        assert_eq!(get("v2_orphan_kv"), 2.0);
        assert_eq!(get("v3_lost_emb"), 3.0);
        assert_eq!(get("v4_orphan_emb"), 4.0);
        assert_eq!(get("probe_transactions"), 9.0);
    }

    #[test]
    fn ledger_parsing_is_loud_on_garbage() {
        assert!(parse_ledger("").is_err());
        assert!(parse_ledger("{\"id\":1}\n").is_err()); // no header
        assert!(parse_ledger("{\"start_max_id\":0,\"start_counter\":0}\nnot json\n").is_err());
        assert!(parse_ledger("{\"start_max_id\":0,\"start_counter\":0}\n{\"id\":1}\n").is_err()); // no legs
        // well-formed
        let (a, b, txns) = parse_ledger(
            "{\"start_max_id\":100,\"start_counter\":10}\n\
             {\"id\":101,\"legs\":{\"insert\":true,\"redis\":true,\"qdrant\":false,\"commit\":true}}\n",
        )
        .expect("parses");
        assert_eq!((a, b), (100, 10));
        assert_eq!(
            txns,
            vec![LedgerTxn {
                id: 101,
                insert: true,
                redis: true,
                qdrant: false
            }]
        );
    }

    #[test]
    fn snapshots_parse_their_shapes() {
        assert_eq!(
            parse_id_list("{\"ids\":[3,1,2]}", "pg snapshot").expect("ids"),
            vec![3, 1, 2]
        );
        assert!(parse_id_list("{\"nope\":[]}", "pg snapshot").is_err());
        assert!(parse_id_list("{\"ids\":[\"x\"]}", "pg snapshot").is_err());
        assert_eq!(parse_counter("{\"counter\":41}").expect("counter"), 41);
        assert_eq!(parse_counter("{\"counter\":null}").expect("counter"), 0);
        assert!(parse_counter("{}").is_err());
    }
}
