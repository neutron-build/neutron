//! Row orchestration: containers, drivers, digests, stats, results.
//!
//! Invariants owned here (PLAN-v3 §5.2, card B-0 Work items 2-4):
//! - One command reproduces a row (rule 7): every input the drivers see is
//!   derived from the row definition, the pinned image file and the run
//!   parameters, all recorded in the results JSON (rule 6).
//! - A strict digest mismatch marks the run VOID and stops measurement
//!   (rule 4); the results file keeps the evidence. The decision lives
//!   in [`crate::digest`] (compare → decide → [`apply_digest`]), each
//!   step unit-tested, so the rule cannot silently invert (gate
//!   nv3-B-0-gate-1 defect 3).
//! - Warm runs are aggregated as median + 95% bootstrap CI (rule 5) with
//!   the deterministic seed from [`crate::stats`].
//! - Competitors run rootless under `--network host` with a named volume
//!   and recorded CPU/memory limits (rule 1, card Work item 2), and every
//!   server start uses a *named durability variant*, never an ad-hoc flag
//!   (rule 3).
//! - Host contention is recorded *and* flagged: provenance carries the
//!   load at row start and at results-write time, and an end-of-row
//!   `load1` above the host CPU count — the same comparison the chain
//!   scripts apply at row start — is appended to the row's anomalies
//!   (§5.2 rule 1; escalation nv3-B-0-esc-1, rework round 4 item a).
//! - A failed driver or digest reports the real reason. Drivers like
//!   vector-sift1m-qdrant pipe the tool's output through
//!   `2>&1 | tee "$NB_LOG"`, so their stderr is empty on failure and an
//!   error built from stderr alone says nothing; the message tail is
//!   [`failure_message_tail`] — stderr when it has content, otherwise
//!   the last ~4000 bytes of the run's `NB_LOG` (card B-0-F6,
//!   escalation nv3-B-0-esc-2).
//! - Every measured row runs one build profile of the client: a
//!   **release** build, enforced by [`measured_build_allowed`] at the
//!   top of `run` and recorded as `provenance.nbench_build.profile`
//!   (card B-0-F7-F1 J5; verdict B-0-F7 finding 3: the debug client's
//!   per-query JSON work is harness time inside the measured latency).

use crate::digest;
use crate::error::{Error, Result};
use crate::host;
use crate::json::{self, Value};
use crate::params::Params;
use crate::parse::{self, ParsedRun};
use crate::podman;
use crate::report;
use crate::rows::{self, Ready, RowDef, Series, Step, SystemDef, SystemKind};
use crate::stats;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// What a completed row run produced.
pub struct RunOutcome {
    /// Path of the written results JSON.
    pub results_path: PathBuf,
    /// Path of the written (regenerated) Markdown report.
    pub report_path: PathBuf,
    /// True when a strict digest mismatch voided the run.
    pub voided: bool,
}

/// The build profile of the nbench binary, as a word for provenance
/// (card B-0-F7-F1 J5). Pure over `cfg!(debug_assertions)` so the
/// mapping itself is testable.
pub fn build_profile(debug_assertions: bool) -> &'static str {
    if debug_assertions { "debug" } else { "release" }
}

/// Whether a `nbench run` with this tag may measure with this build
/// profile (card B-0-F7-F1 J5): every row except the smoke tag refuses
/// a debug client. The refusal is a [`Error::Usage`] so it prints with
/// the usage text and starts nothing.
pub fn measured_build_allowed(tag: Option<&str>, profile: &str) -> Result<()> {
    if tag == Some("smoke") || profile == "release" {
        return Ok(());
    }
    Err(Error::Usage(
        "nbench run of a measured row needs a release build \
         (cargo build --release -p nbench); debug clients add harness time \
         inside measured latencies — verdict B-0-F7 finding 3"
            .into(),
    ))
}

/// Convert days since the Unix epoch to a civil (y, m, d) date.
/// Howard Hinnant's algorithm; keeps results dirs UTC-stable.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Current UTC date as `YYYY-MM-DD` (dirs are dated, not timestamped, so a
/// re-run of the same day lands in the same results directory).
pub fn utc_date() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let days = secs.div_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Resolve the harness root: the directory holding `systems/`, `workloads/`,
/// `results/`. Derived from this executable's location, with an override
/// for `cargo run` from the workspace root.
pub fn harness_root() -> Result<PathBuf> {
    if let Ok(p) = std::env::var("NBENCH_ROOT") {
        return Ok(PathBuf::from(p));
    }
    let exe = std::env::current_exe().map_err(Error::Io)?;
    // target/debug/nbench -> ../../../ (bench/nbench)
    let mut dir = exe
        .parent()
        .ok_or_else(|| Error::Usage("no exe dir".into()))?
        .to_path_buf();
    for _ in 0..3 {
        dir.pop();
    }
    Ok(dir)
}

fn read_image_pin(root: &Path, system: &SystemDef) -> Result<String> {
    let path = root.join("systems").join(system.name).join("image.txt");
    let text = std::fs::read_to_string(&path).map_err(|e| {
        Error::Usage(format!(
            "cannot read image pin {}: {e} (every system needs a pinned image)",
            path.display()
        ))
    })?;
    let line = text
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.starts_with('#'));
    line.map(|l| l.to_string())
        .filter(|l| l.contains('@'))
        .ok_or_else(|| {
            Error::Usage(format!(
                "{} must contain a repo:tag@sha256:... pin",
                path.display()
            ))
        })
}

fn stop_system(system: &SystemDef) {
    if system.kind != SystemKind::Server {
        return;
    }
    podman::unit_stop(&format!("nbench-{}", system.name));
    podman::try_podman(&["rm", "-f", &system.container()]);
}

fn start_system(root: &Path, system: &SystemDef, image: &str, variant: Option<&str>) -> Result<()> {
    stop_system(system);
    // pgvector needs its extension-creation SQL in the image's init dir;
    // bind-mount the tracked file read-only (the image honours
    // /docker-entrypoint-initdb.d on first initdb only).
    let mut pgvec_init_mount: Option<String> = None;
    if system.name == "pgvector17" {
        let src = root.join("systems").join("pgvector17").join("init");
        if !src.join("00-vector.sql").exists() {
            return Err(Error::Usage(format!(
                "missing pgvector init script {}",
                src.join("00-vector.sql").display()
            )));
        }
        pgvec_init_mount = Some(format!("{}:/docker-entrypoint-initdb.d:ro", src.display()));
    }
    let mut args: Vec<String> = vec![
        "run".into(),
        "--rm".into(),
        "--name".into(),
        system.container(),
        "--network".into(),
        "host".into(),
        "--memory".into(),
        system.mem_limit.into(),
        "--cpus".into(),
        system.cpus.into(),
        "-v".into(),
        format!("{}:{}", system.volume, system.mount),
    ];
    for extra in system.run_extra {
        args.push((*extra).to_string());
    }
    if let Some(mount) = pgvec_init_mount {
        args.push("-v".into());
        args.push(mount);
    }
    args.push(image.to_string());
    for a in system.base_args {
        args.push((*a).to_string());
    }
    if let Some(v) = variant {
        let variant_args = system
            .variants
            .iter()
            .find(|(name, _)| *name == v)
            .map(|(_, args)| args)
            .ok_or_else(|| Error::Usage(format!("unknown variant {v} for {}", system.name)))?;
        for a in variant_args.iter() {
            args.push((*a).to_string());
        }
    }
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    podman::unit_start(&format!("nbench-{}", system.name), &arg_refs)?;

    wait_ready(system, root)
}

/// Shell snippet that pings a RESP server and succeeds only on PONG.
/// Kept pure for a unit test: the probe must carry the server's port
/// (Valkey 6379, Redis 6380 share the host network).
fn resp_ping_probe(cli: &str, port: u16) -> String {
    format!("{cli} -p {port} ping | grep -q PONG")
}

/// Shell snippet that pings a MySQL server over TCP and succeeds when
/// the server answers (mysqladmin ping exits 0 for a live server even
/// when authentication is refused; a down server exits non-zero).
/// Kept pure for a unit test (card NB-3, RespPing's lesson): the probe
/// must carry the server's port over TCP — never the container's unix
/// socket, which the entrypoint's temporary init server also listens on
/// while the real server is not up yet.
fn mysql_ping_probe(port: u16) -> String {
    format!("mysqladmin -h 127.0.0.1 -P {port} ping")
}

fn wait_ready(system: &SystemDef, _root: &Path) -> Result<()> {
    match system.ready {
        Ready::None => Ok(()),
        Ready::PgIsready { db, port } => {
            let ok = podman::wait_until_exec_ok(
                &system.container(),
                &[
                    "pg_isready",
                    "-U",
                    "postgres",
                    "-d",
                    db,
                    "-p",
                    &port.to_string(),
                ],
                Duration::from_secs(300),
            );
            ok.then_some(()).ok_or_else(|| Error::Command {
                name: format!("pg_isready for {}", system.name),
                status: 1,
                stderr_tail: "not ready after 300s".into(),
            })
        }
        Ready::RespPing { cli, port } => {
            let probe = resp_ping_probe(cli, port);
            let ok = podman::wait_until_exec_ok(
                &system.container(),
                &["sh", "-c", &probe],
                Duration::from_secs(120),
            );
            ok.then_some(()).ok_or_else(|| Error::Command {
                name: format!("ping for {}", system.name),
                status: 1,
                stderr_tail: "not ready after 120s".into(),
            })
        }
        Ready::MysqlPing { port } => {
            // MySQL's first-ever start initializes the datadir (the
            // entrypoint runs a temporary server with --skip-networking
            // first), so the probe polls over TCP with the row's port
            // and allows the same window pg_isready does (300 s).
            let probe = mysql_ping_probe(port);
            let ok = podman::wait_until_exec_ok(
                &system.container(),
                &["sh", "-c", &probe],
                Duration::from_secs(300),
            );
            ok.then_some(()).ok_or_else(|| Error::Command {
                name: format!("mysqladmin ping for {}", system.name),
                status: 1,
                stderr_tail: "not ready after 300s".into(),
            })
        }
        Ready::Http { port } => {
            let deadline = Instant::now() + Duration::from_secs(120);
            loop {
                if let Ok(resp) = crate::http::request(
                    "127.0.0.1",
                    port,
                    "GET",
                    "/healthz",
                    b"",
                    Duration::from_secs(5),
                ) && resp.status == 200
                {
                    return Ok(());
                }
                if Instant::now() > deadline {
                    return Err(Error::Command {
                        name: format!("healthz for {}", system.name),
                        status: 1,
                        stderr_tail: "not ready after 120s".into(),
                    });
                }
                std::thread::sleep(Duration::from_millis(300));
            }
        }
    }
}

fn series_string(series: &[(String, String)]) -> String {
    series
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// Message tail for a driver/digest command that exited non-zero
/// (card B-0-F6 Work item 1).
///
/// Prefers the command's own stderr. When stderr carries no content,
/// falls back to the last ~4000 bytes of the run's log file — drivers
/// pipe the tool's output through `2>&1 | tee "$NB_LOG"`, so on failure
/// the reason (a sanity refusal, a tool error) is in the log while
/// stderr is empty and an error built from stderr alone prints as
/// `exit 1): ` with nothing after it. A missing, unreadable or empty
/// log is reported as such, never as an empty tail.
fn failure_message_tail(stderr: &[u8], log: &Path) -> String {
    let stderr_tail = crate::podman::stderr_tail(stderr);
    if !stderr_tail.trim().is_empty() {
        return stderr_tail;
    }
    match std::fs::read(log) {
        Ok(bytes) => {
            let log_tail = crate::podman::stderr_tail(&bytes);
            if log_tail.trim().is_empty() {
                format!("no stderr; log {} is empty", log.display())
            } else {
                format!(
                    "no stderr; tail of {}:\n{}",
                    log.display(),
                    log_tail.trim_end()
                )
            }
        }
        Err(e) => format!("no stderr; log {} unreadable: {e}", log.display()),
    }
}

/// Context for one driver execution (keeps the argument list small).
///
/// `system` is the row's **first** system (card NB-1 Work 2): the
/// `NB_CONTAINER`/`NB_PORT` the driver sees refer to it, and the
/// composite driver and digest name the other two systems' ports and
/// containers explicitly — they are fixed in the `SystemDef`s and
/// recorded in provenance, so there is no env indirection to drift.
struct ExecCtx<'a> {
    root: &'a Path,
    row: &'a RowDef,
    system: &'a SystemDef,
    image: &'a str,
    params: &'a Params,
}

/// One prepared driver invocation: the bash command with its full env
/// contract, plus the log and metrics paths the runner owns.
///
/// Extracted from `exec_driver` (card NB-1 Work 3) so the crash probe
/// can spawn the SAME driver shape — identical mode/series/index
/// naming, identical env — without waiting for it: the probe-traffic
/// child must see exactly the environment a measured execution sees.
struct DriverInvocation {
    /// The bash command running `driver.sh`, env fully set.
    cmd: Command,
    /// Log path (`NB_LOG`).
    log: PathBuf,
    /// Metrics path (`NB_METRICS`).
    metrics_file: PathBuf,
    /// Execution tag (series + mode + index) used in error messages.
    tag: String,
}

/// Build one driver invocation for a (mode, series, index) execution.
fn driver_invocation(
    ctx: &ExecCtx<'_>,
    mode: &str,
    series: &[(String, String)],
    index: usize,
    workdir: &Path,
) -> Result<DriverInvocation> {
    let ExecCtx {
        root,
        row,
        system,
        image,
        params,
    } = ctx;
    let workload_dir = root.join("workloads").join(row.id);
    let driver = workload_dir.join("driver.sh");
    if !driver.exists() {
        return Err(Error::Usage(format!("missing driver {}", driver.display())));
    }
    let tag = if series.is_empty() {
        format!("{mode}-{index}")
    } else {
        format!("{}-{}-{index}", series_string(series), mode)
    };
    let log = workdir.join(format!("{tag}.log"));
    let metrics_file = workdir.join(format!("{tag}.metrics.json"));

    let exe = std::env::current_exe().map_err(Error::Io)?;
    let bin_dir = root.join("bin");

    let mut cmd = Command::new("bash");
    cmd.arg(&driver)
        .env("NB_HARNESS", root)
        .env("NB_ROW", row.id)
        .env("NB_SYSTEM", system.name)
        .env("NB_CONTAINER", system.container())
        .env("NB_PORT", system.port().to_string())
        .env("NB_DB", "nbench")
        .env("NB_MODE", mode)
        .env("NB_SERIES", series_string(series))
        .env("NB_RUN_INDEX", index.to_string())
        .env("NB_LOG", &log)
        .env("NB_METRICS", &metrics_file)
        .env("NB_OUT", workdir)
        .env("NB_BIN", &exe)
        .env("NB_IMAGE", image)
        .env("NB_DATA", root.join("data"))
        .env("NBENCH_ROOT", root);
    for (k, v) in params.to_pairs() {
        let key = format!("NB_P_{}", k.to_uppercase());
        cmd.env(key, v);
    }
    let path = std::env::var("PATH").unwrap_or_default();
    cmd.env("PATH", format!("{}:{}", bin_dir.display(), path));
    Ok(DriverInvocation {
        cmd,
        log,
        metrics_file,
        tag,
    })
}

/// Execute one driver script for one planned execution.
fn exec_driver(
    ctx: &ExecCtx<'_>,
    mode: &str,
    series: &[(String, String)],
    index: usize,
    workdir: &Path,
) -> Result<ParsedRun> {
    let mut inv = driver_invocation(ctx, mode, series, index, workdir)?;
    let out = inv.cmd.output().map_err(Error::Io)?;
    if !out.status.success() {
        return Err(Error::Command {
            name: format!("driver {} [{}]", ctx.row.id, inv.tag),
            status: out.status.code().unwrap_or(-1),
            // The driver tees its tool's output into NB_LOG, so an
            // empty stderr must not hide the reason (card B-0-F6).
            stderr_tail: failure_message_tail(&out.stderr, &inv.log),
        });
    }
    if mode == "init" || mode == "reinit" {
        // Init/reinit logs describe dataset construction, not a
        // measurement; their evidence is the digest step that follows.
        return Ok(ParsedRun::default());
    }
    parse_result(ctx.row, &inv.log, &inv.metrics_file)
}

fn parse_result(row: &RowDef, log: &Path, metrics_file: &Path) -> Result<ParsedRun> {
    if metrics_file.exists() {
        let text = std::fs::read_to_string(metrics_file).map_err(Error::Io)?;
        let v = json::parse(&text)?;
        let mut metrics = Vec::new();
        for (k, val) in v.pairs().unwrap_or(&[]) {
            if let Some(n) = val.as_f64() {
                metrics.push((k.to_string(), n));
            }
        }
        if metrics.is_empty() {
            return Err(Error::Missing(format!(
                "metrics file {} has no numeric metrics",
                metrics_file.display()
            )));
        }
        return Ok(ParsedRun {
            metrics,
            digest: None,
        });
    }
    let text = std::fs::read_to_string(log).map_err(|e| Error::Parse {
        what: "driver log",
        line: format!("cannot read {}: {e}", log.display()),
    })?;
    match row.parser {
        rows::Parser::Pgbench => {
            let mut parsed = parse::parse_pgbench_summary(&text)?;
            // pgbench --log writes per-client files; the driver concatenates
            // them into <log>.txnlog for percentile extraction.
            let extra = PathBuf::from(format!("{}.txnlog", log.display()));
            if extra.exists() {
                let more = parse::parse_pgbench_log_file(&extra)?;
                parsed.metrics.extend(more.metrics);
            }
            Ok(parsed)
        }
        rows::Parser::Sysbench => parse::parse_sysbench(&text),
        rows::Parser::Memtier => parse::parse_memtier(&text),
        rows::Parser::Speedtest1 => parse::parse_speedtest1(&text),
        rows::Parser::Composite => parse::parse_composite(&text),
        rows::Parser::VectorSearch => Err(Error::Usage(
            "vector rows must write NB_METRICS json".into(),
        )),
        rows::Parser::DuckdbTpch => parse::parse_duckdb_tpch(&text),
    }
}

/// Context for one digest invocation (keeps the argument list small).
struct DigestCtx<'a> {
    root: &'a Path,
    row: &'a RowDef,
    system: &'a SystemDef,
    params: &'a Params,
    workdir: &'a Path,
}

/// Run the digest script for one phase and return the measured digest.
/// The expectation decision (record / match / mismatch-voids) is
/// [`digest::decide`], applied by [`apply_digest`] — both unit-tested.
fn run_digest(ctx: &DigestCtx<'_>, phase: &str) -> Result<String> {
    let root = ctx.root;
    let row = ctx.row;
    let system = ctx.system;
    let params = ctx.params;
    let workdir = ctx.workdir;
    let script = root.join("workloads").join(row.id).join("digest.sh");
    if !script.exists() {
        return Err(Error::Usage(format!(
            "missing digest script {}",
            script.display()
        )));
    }
    let exe = std::env::current_exe().map_err(Error::Io)?;
    // Digest invocations get their own NB_LOG (like drivers do), so a
    // failing script that tees or writes there is surfaced by the
    // stderr-empty fallback (card B-0-F6 Work item 1).
    let log = workdir.join(format!("digest-{phase}.log"));
    let mut cmd = Command::new("bash");
    cmd.arg(&script)
        .env("NB_HARNESS", root)
        .env("NB_ROW", row.id)
        .env("NB_SYSTEM", system.name)
        .env("NB_CONTAINER", system.container())
        .env("NB_PORT", system.port().to_string())
        .env("NB_DB", "nbench")
        .env("NB_PHASE", phase)
        .env("NB_OUT", workdir)
        .env("NB_LOG", &log)
        .env("NB_BIN", &exe)
        .env("NB_IMAGE", "")
        .env("NBENCH_ROOT", root)
        .env(
            "PATH",
            format!(
                "{}:{}",
                root.join("bin").display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        );
    // digest scripts see the same parameters as drivers (dataset shape
    // determines the digest)
    for (k, v) in params.to_pairs() {
        cmd.env(format!("NB_P_{}", k.to_uppercase()), v);
    }
    let out = cmd.output().map_err(Error::Io)?;
    if !out.status.success() {
        return Err(Error::Command {
            name: format!("digest {} [{phase}]", row.id),
            status: out.status.code().unwrap_or(-1),
            // Same fallback as drivers: an empty stderr must not hide
            // the reason (card B-0-F6).
            stderr_tail: failure_message_tail(&out.stderr, &log),
        });
    }
    let value = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if value.is_empty() {
        return Err(Error::Parse {
            what: "digest",
            line: "digest script printed nothing".into(),
        });
    }
    // The expectation comparison, first-run recording and void decision
    // live in `crate::digest` (unit-tested there; §5.2 rule 4 seam —
    // gate nv3-B-0-gate-1 defect 3). This function only produces the
    // measured value.
    Ok(value)
}

/// Apply one digest decision to the run state: append the evidence
/// record, set `voided` when a **strict** mismatch occurred (§5.2
/// rule 4), and return whether the plan loop must stop.
///
/// Unit-tested here so the void/stop wiring — not just the comparison —
/// is a tested seam (gate nv3-B-0-gate-1 defect 3, mutant M2).
fn apply_digest(
    digest_records: &mut Vec<(String, Value)>,
    voided: &mut bool,
    phase: &str,
    value: &str,
    decision: &digest::Decision,
    strict: bool,
) -> bool {
    digest_records.push((phase.to_string(), decision.evidence(value)));
    if decision.voids_run() && strict {
        *voided = true;
        return true;
    }
    if decision.voids_run() {
        // non-strict phases (e.g. the pgbench final digest after a
        // destructive benchmark) keep the evidence but not the veto
        eprintln!("digest mismatch at {phase} (non-strict): recorded, run continues");
    }
    false
}

/// Aggregate warm runs into median + bootstrap CI per metric.
fn aggregate(runs: &[ParsedRun], row: &RowDef, series: &str) -> Result<Value> {
    let mut by_metric: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for r in runs {
        for (k, v) in &r.metrics {
            by_metric.entry(k.clone()).or_default().push(*v);
        }
    }
    let registry: Vec<&str> = row.metrics.iter().map(|(m, _)| *m).collect();
    let mut fields: Vec<(String, Value)> = vec![("runs".into(), Value::n(runs.len() as f64))];
    let mut metrics_obj: Vec<(String, Value)> = Vec::new();
    for name in registry.iter() {
        if let Some(samples) = by_metric.get(*name) {
            if samples.is_empty() {
                continue;
            }
            let med = stats::median(samples)?;
            let seed = stats::seed_for(&format!("{}#{}", row.id, series), name);
            let (lo, hi) = stats::bootstrap_ci_median(samples, 10_000, seed)?;
            metrics_obj.push((
                name.to_string(),
                Value::obj(vec![
                    (
                        "samples",
                        Value::Arr(samples.iter().map(|s| Value::n(*s)).collect()),
                    ),
                    ("median", Value::n(med)),
                    ("ci95", Value::Arr(vec![Value::n(lo), Value::n(hi)])),
                ]),
            ));
        }
    }
    for (k, samples) in &by_metric {
        if !registry.contains(&k.as_str()) {
            // unexpected metric: still aggregate, but flagged by absence
            // from the registry-driven report table
            let med = stats::median(samples)?;
            let seed = stats::seed_for(&format!("{}#{}", row.id, series), k);
            let (lo, hi) = stats::bootstrap_ci_median(samples, 10_000, seed)?;
            metrics_obj.push((
                k.clone(),
                Value::obj(vec![
                    (
                        "samples",
                        Value::Arr(samples.iter().map(|s| Value::n(*s)).collect()),
                    ),
                    ("median", Value::n(med)),
                    ("ci95", Value::Arr(vec![Value::n(lo), Value::n(hi)])),
                ]),
            ));
        }
    }
    fields.push(("metrics".into(), Value::Obj(metrics_obj)));
    Ok(Value::obj(
        fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.clone()))
            .collect(),
    ))
}

fn parsed_to_metrics_value(p: &ParsedRun) -> Value {
    Value::obj(
        p.metrics
            .iter()
            .map(|(k, v)| (k.as_str(), Value::n(*v)))
            .collect(),
    )
}

// ---- card NB-1 Work 3: the crash-consistency probe ----

/// One action of the crash-consistency probe's execution plan.
///
/// Pure data: [`probe_plan`] builds the list, [`run_probe`] interprets
/// it. The plan is built from the row and the params alone, so the
/// sequencing rule — traffic, delay, SIGKILL every system in row
/// order, wait for the traffic child, restart every system in row
/// order, verify — is unit-tested without touching a container.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ProbeAction {
    /// Spawn `driver.sh` with `NB_MODE=probe-traffic` without waiting.
    SpawnTraffic,
    /// Let the traffic run for this many seconds before the kill.
    Wait {
        /// Seconds of traffic before the crash.
        secs: u64,
    },
    /// SIGKILL one system's container (the crash).
    Kill {
        /// Which system of the row is being killed.
        system: &'static str,
        /// The container to kill.
        container: String,
        /// The signal — always `SIGKILL`: a container SIGKILL is the
        /// probe's defined crash (a graceful stop is not a crash).
        signal: &'static str,
    },
    /// Wait for the traffic child to exit and record its exit code.
    WaitTrafficExit,
    /// Restart one system (readiness wait included).
    Restart {
        /// Which system of the row is being restarted.
        system: &'static str,
    },
    /// Execute the driver with `NB_MODE=probe-verify`.
    Verify,
}

/// The probe's execution plan (card NB-1 Work 3), in order:
/// [`SpawnTraffic`], [`Wait`] for `p.comp_crash_delay_s` seconds,
/// [`Kill`] with SIGKILL for each system in row order,
/// [`WaitTrafficExit`], [`Restart`] for each system in row order,
/// [`Verify`].
///
/// Only Server systems have containers to kill and restart; a row of
/// transient systems would have nothing to crash, and the composite
/// row's three systems are all servers.
pub(crate) fn probe_plan(row: &RowDef, p: &Params) -> Vec<ProbeAction> {
    // (system name, container) for every Server system of the row,
    // in row order — one place, so the Kill and Restart loops cannot
    // disagree about which systems the stack crashes.
    let servers: Vec<(&'static str, String)> = row
        .systems
        .iter()
        .filter_map(|name| {
            let sys = SystemDef::find(name)?;
            (sys.kind == SystemKind::Server).then(|| (*name, sys.container()))
        })
        .collect();
    let mut out = Vec::with_capacity(2 + 2 * servers.len() + 2);
    out.push(ProbeAction::SpawnTraffic);
    out.push(ProbeAction::Wait {
        secs: p.comp_crash_delay_s,
    });
    for (name, container) in &servers {
        out.push(ProbeAction::Kill {
            system: name,
            container: container.clone(),
            signal: "SIGKILL",
        });
    }
    out.push(ProbeAction::WaitTrafficExit);
    for (name, _) in &servers {
        out.push(ProbeAction::Restart { system: name });
    }
    out.push(ProbeAction::Verify);
    out
}

/// What one probe run produced.
struct ProbeOutcome {
    /// Exit code of the probe-traffic child. The crash is expected, so
    /// the child's job is to record its ledger and exit 0; a non-zero
    /// exit is a driver error and fails the row.
    traffic_exit: i32,
    /// The parsed probe-verify execution (the verifier's metrics JSON).
    verify: ParsedRun,
}

/// Execute the probe plan for a row (card NB-1 Work 3).
///
/// The traffic child is spawned through the same
/// [`driver_invocation`] a measured execution uses — same env, same
/// tag naming — with its stdout/stderr discarded: the driver tees the
/// client's output into `NB_LOG` itself, and the log plus the ledger
/// in `NB_OUT` are the evidence. The kill goes through the same
/// [`podman::podman`] wrapper every other podman call uses (§5.2
/// rule 1).
fn run_probe(
    ctx: &ExecCtx<'_>,
    images: &[(&'static str, String)],
    workdir: &Path,
) -> Result<ProbeOutcome> {
    let mut traffic_child: Option<std::process::Child> = None;
    let mut traffic_exit: i32 = 0;
    let mut verify = ParsedRun::default();
    for action in probe_plan(ctx.row, ctx.params) {
        match action {
            ProbeAction::SpawnTraffic => {
                let mut inv = driver_invocation(ctx, "probe-traffic", &[], 0, workdir)?;
                let child = inv
                    .cmd
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .map_err(Error::Io)?;
                traffic_child = Some(child);
            }
            ProbeAction::Wait { secs } => {
                std::thread::sleep(Duration::from_secs(secs));
            }
            ProbeAction::Kill {
                container, signal, ..
            } => {
                podman::podman(&["kill", "--signal", signal, &container])?;
            }
            ProbeAction::WaitTrafficExit => {
                let mut child = traffic_child
                    .take()
                    .ok_or_else(|| Error::Usage("probe plan waits before spawning".into()))?;
                let status = child.wait().map_err(Error::Io)?;
                traffic_exit = status.code().unwrap_or(-1);
                if traffic_exit != 0 {
                    return Err(Error::Command {
                        name: format!("probe-traffic {} [probe-traffic-0]", ctx.row.id),
                        status: traffic_exit,
                        stderr_tail: probe_traffic_tail(workdir),
                    });
                }
            }
            ProbeAction::Restart { system } => {
                let sys = SystemDef::find(system)
                    .ok_or_else(|| Error::Usage(format!("unknown system {system}")))?;
                let image = images
                    .iter()
                    .find(|(n, _)| *n == system)
                    .map(|(_, pin)| pin.as_str())
                    .ok_or_else(|| Error::Usage(format!("no image pin for {system}")))?;
                start_system(ctx.root, sys, image, None)?;
            }
            ProbeAction::Verify => {
                verify = exec_driver(ctx, "probe-verify", &[], 0, workdir)?;
            }
        }
    }
    Ok(ProbeOutcome {
        traffic_exit,
        verify,
    })
}

/// Error tail for a failed probe-traffic child: the child's stderr was
/// discarded (the driver tees into `NB_LOG`), so the log's tail is the
/// only evidence of why the driver failed (same fallback as
/// [`failure_message_tail`], for a command whose stderr cannot be
/// captured).
fn probe_traffic_tail(workdir: &Path) -> String {
    let log = workdir.join("probe-traffic-0.log");
    match std::fs::read(&log) {
        Ok(bytes) => {
            let t = crate::podman::stderr_tail(&bytes);
            if t.trim().is_empty() {
                format!("no stderr; log {} is empty", log.display())
            } else {
                format!("no stderr; tail of {}:\n{}", log.display(), t.trim_end())
            }
        }
        Err(e) => format!("no stderr; log {} unreadable: {e}", log.display()),
    }
}

/// Append one parsed execution to its (series, mode) group, creating
/// the group on its first member.
///
/// The warm-run statistics select groups by mode `"run"` (§5.2 rule
/// 5); probe executions are recorded under mode `"probe-verify"` and
/// can therefore never join the warm statistics (card NB-1: probe
/// executions are not measurements).
fn record_execution(
    executions: &mut Vec<(Series, &'static str, Vec<ParsedRun>)>,
    series: Series,
    mode: &'static str,
    parsed: ParsedRun,
) {
    if let Some(entry) = executions
        .iter_mut()
        .find(|(s, m, _)| *m == mode && s == &series)
    {
        entry.2.push(parsed);
    } else {
        executions.push((series, mode, vec![parsed]));
    }
}

/// The end-of-row load rule (escalation nv3-B-0-esc-1, rework round 4
/// item a): `load1` at results-write time strictly above the host CPU
/// count — the same comparison the chain scripts apply at row start —
/// means the row's numbers were produced on a host busier than its own
/// CPU budget (§5.2 rule 1), and the row is flagged.
///
/// The note quotes the `load1` reading exactly as recorded in
/// `provenance.load_at_end`, so the anomaly is re-derivable from the
/// results file alone. An unreadable or unparseable reading produces
/// no anomaly: nothing was measured, so nothing is claimed.
fn end_load_anomaly(load_at_end: &Value, host_cpus: usize) -> Option<String> {
    let raw = load_at_end.get("load1").and_then(Value::as_str)?;
    let load1 = raw.parse::<f64>().ok()?;
    (load1 > host_cpus as f64).then(|| {
        format!("load1 {raw} exceeded {host_cpus} (host cpus) at row end (provenance.load_at_end)")
    })
}

/// Build the row's anomaly list: the operator's `NB_ANOMALIES` notes
/// (one entry per line or separated by `;`), in order, then the
/// harness's own end-of-row load anomaly when [`end_load_anomaly`]
/// fires.
///
/// Kept as a pure seam so the wiring — operator notes preserved AND
/// the end check applied — is unit-tested: the round-3 gate showed an
/// unwired check passes every test silently (mutant G4).
fn final_anomalies(env_value: &str, load_at_end: &Value, host_cpus: usize) -> Vec<Value> {
    let mut out: Vec<Value> = env_value
        .split(['\n', ';'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(Value::s)
        .collect();
    if let Some(note) = end_load_anomaly(load_at_end, host_cpus) {
        out.push(Value::s(&note));
    }
    out
}

/// Run one row end to end.
pub fn run_row(
    root: &Path,
    row_id: &str,
    params: &Params,
    tag: Option<&str>,
) -> Result<RunOutcome> {
    let row = RowDef::find(row_id).ok_or_else(|| Error::UnknownRow(row_id.into()))?;
    // Every system of the row, in row order: a multi-system row (the
    // composite stack, card NB-1 Work 2) starts and stops all of them.
    let row_systems: Vec<&'static SystemDef> = row
        .systems
        .iter()
        .map(|name| {
            SystemDef::find(name).ok_or_else(|| Error::Usage(format!("unknown system {name}")))
        })
        .collect::<Result<Vec<_>>>()?;
    let images: Vec<(&'static str, String)> = row_systems
        .iter()
        .map(|s| Ok((s.name, read_image_pin(root, s)?)))
        .collect::<Result<Vec<_>>>()?;
    // The row's FIRST system backs NB_CONTAINER/NB_PORT (card NB-1
    // Work 2); the composite driver and digest name the other ports
    // explicitly, and every system's port lands in provenance.
    let system = row_systems
        .first()
        .ok_or_else(|| Error::Usage(format!("row {} has no systems", row.id)))?;
    let first_image = images
        .first()
        .map(|(_, pin)| pin.as_str())
        .ok_or_else(|| Error::Usage(format!("row {} has no image pins", row.id)))?;
    let date = utc_date();
    let smoke = tag == Some("smoke");
    let results_dir = if smoke {
        root.join("results").join("smoke").join(&date)
    } else {
        root.join("results").join(&date)
    };
    std::fs::create_dir_all(&results_dir).map_err(Error::Io)?;
    let mut work_name = row.id.to_string();
    if let Some(t) = tag {
        work_name.push('-');
        work_name.push_str(t);
    }
    let workdir = root.join("work").join(&date).join(&work_name);
    std::fs::create_dir_all(&workdir).map_err(Error::Io)?;

    // Host snapshot at row start: load average and live nbench units
    // are part of the environment the numbers are produced in (§5.2
    // rule 1; gate nv3-B-0-gate-1 finding 4). The results document
    // pairs this with a second load reading taken at write time.
    let host_at_start = host::collect()?;

    // Optional one-time workload preparation (client images, datasets).
    let prep = root.join("workloads").join(row.id).join("prepare.sh");
    if prep.exists() {
        let out = Command::new("bash")
            .arg(&prep)
            .env("NB_HARNESS", root)
            .env("NB_OUT", &workdir)
            .env("NB_DATA", root.join("data"))
            .env(
                "PATH",
                format!(
                    "{}:{}",
                    root.join("bin").display(),
                    std::env::var("PATH").unwrap_or_default()
                ),
            )
            .output()
            .map_err(Error::Io)?;
        if !out.status.success() {
            return Err(Error::Command {
                name: format!("prepare {row_id}"),
                status: out.status.code().unwrap_or(-1),
                stderr_tail: crate::podman::stderr_tail(&out.stderr),
            });
        }
    }

    for sys in &row_systems {
        stop_system(sys);
    }

    let mut digest_records: Vec<(String, Value)> = Vec::new();
    let mut voided = false;
    /// One (series, mode) group and its parsed executions.
    type Executions = Vec<(Vec<(String, String)>, &'static str, Vec<ParsedRun>)>;
    let mut executions: Executions = Vec::new();
    // The probe's traffic-child exit code, when the row ran one.
    let mut probe_traffic_exit: Option<i32> = None;

    let exec_ctx = ExecCtx {
        root,
        row,
        system,
        image: first_image,
        params,
    };

    for step in rows::plan(row, params) {
        match step {
            Step::Start {
                system: name,
                variant,
            } => {
                let sys = SystemDef::find(name)
                    .ok_or_else(|| Error::Usage(format!("unknown system {name}")))?;
                let image = images
                    .iter()
                    .find(|(n, _)| *n == name)
                    .map(|(_, pin)| pin.as_str())
                    .ok_or_else(|| Error::Usage(format!("no image pin for {name}")))?;
                start_system(root, sys, image, variant.as_deref())?;
            }
            Step::Exec {
                mode,
                series,
                index,
            } => {
                let parsed = exec_driver(&exec_ctx, mode, &series, index, &workdir)?;
                record_execution(&mut executions, series, mode, parsed);
            }
            Step::Digest { phase, strict } => {
                let digest_ctx = DigestCtx {
                    root,
                    row,
                    system,
                    params,
                    workdir: &workdir,
                };
                let value = run_digest(&digest_ctx, phase)?;
                let path = digest::expectation_path(root, row.id, phase, smoke);
                let decision = digest::decide(&path, &value, strict)?;
                if apply_digest(
                    &mut digest_records,
                    &mut voided,
                    phase,
                    &value,
                    &decision,
                    strict,
                ) {
                    let report = Error::DigestMismatch {
                        phase: phase.to_string(),
                        expected: decision.expected().unwrap_or_default(),
                        got: value.clone(),
                    };
                    eprintln!("{report} — run VOIDED");
                    break;
                }
            }
            Step::CrashProbe => {
                let outcome = run_probe(&exec_ctx, &images, &workdir)?;
                // The probe's executions are recorded in the results
                // but excluded from the warm-run statistics: the group
                // is mode "probe-verify", which the warm stats never
                // select (card NB-1 Work 3).
                record_execution(&mut executions, Vec::new(), "probe-verify", outcome.verify);
                probe_traffic_exit = Some(outcome.traffic_exit);
            }
        }
    }
    for sys in &row_systems {
        stop_system(sys);
    }

    // Cross-run digest equality: when the tool itself prints a per-run
    // content digest (speedtest1 --verify Verification Hash), every run
    // of a series must show
    // the same digest, or the row is void (§5.2 rule 4).
    for (series, _mode, runs) in &executions {
        let digests: Vec<&str> = runs.iter().filter_map(|r| r.digest.as_deref()).collect();
        if digests.len() > 1 {
            let first = digests[0];
            if digests.iter().any(|d| *d != first) {
                voided = true;
                eprintln!(
                    "DIGEST MISMATCH within series {}: runs disagree ({}) — run VOIDED",
                    series_string(series),
                    digests.join(" vs ")
                );
            }
        }
    }

    // Build the results document.
    let mut series_out: Vec<Value> = Vec::new();
    let all_series = (row.sweep)(params);
    for series in &all_series {
        let key = series_string(series);
        let cold = executions
            .iter()
            .find(|(s, m, _)| *m == "cold" && s == series)
            .and_then(|(_, _, runs)| runs.first())
            .map(parsed_to_metrics_value);
        let warm_runs: Vec<&ParsedRun> = executions
            .iter()
            .find(|(s, m, _)| *m == "run" && s == series)
            .map(|(_, _, runs)| runs.iter().collect())
            .unwrap_or_default();
        let warm = if warm_runs.is_empty() {
            None
        } else {
            let owned: Vec<ParsedRun> = warm_runs.into_iter().cloned().collect();
            Some(aggregate(&owned, row, &key)?)
        };
        series_out.push(Value::obj(vec![
            (
                "config",
                Value::Arr(
                    series
                        .iter()
                        .map(|(k, v)| Value::Arr(vec![Value::s(k), Value::s(v)]))
                        .collect(),
                ),
            ),
            (
                "cold",
                match cold {
                    Some(c) => Value::obj(vec![("metrics", c)]),
                    None => Value::Null,
                },
            ),
            (
                "warm",
                match warm {
                    Some(w) => w,
                    None => Value::Null,
                },
            ),
        ]));
    }

    let versions_path = workdir.join("versions.txt");
    // Rule 6 provenance is mandatory, not best-effort: a driver that
    // fails to write versions.txt used to vanish silently into an empty
    // string (gate nv3-B-0-gate-1 finding 8) — absence is now loud.
    let versions = std::fs::read_to_string(&versions_path).map_err(|e| {
        Error::Missing(format!(
            "versions.txt not written by the driver ({}): {e} — \
             every row's init mode must record tool versions (§5.2 rule 6)",
            versions_path.display()
        ))
    })?;

    // Anomalies are operator observations the harness cannot measure:
    // co-tenant load spikes, gate activity on the shared host, known
    // host incidents during the run (gate nv3-B-0-gate-1 finding 4).
    // Supplied as `NB_ANOMALIES`, one entry per line or separated by
    // ';'. The harness adds its own end-of-row load observation
    // (rework round 4 item a) from the same reading that lands in
    // provenance.load_at_end below — one reading, two roles, so the
    // anomaly note and the provenance can never disagree.
    let load_at_end = host::loadavg_value();
    let anomalies = final_anomalies(
        &std::env::var("NB_ANOMALIES").unwrap_or_default(),
        &load_at_end,
        host::cpu_count(),
    );

    let digest_obj = {
        let mut fields = digest_records.clone();
        fields.push(("voided".into(), Value::Bool(voided)));
        Value::Obj(fields)
    };

    let params_obj = Value::Obj(
        params
            .to_pairs()
            .into_iter()
            .map(|(k, v)| (k, Value::s(&v)))
            .collect(),
    );

    // The probe's own execution record (card NB-1 Work 3): the
    // probe-verify group holds the verifier's metrics (violations and
    // its kinds); the warm statistics above never select mode
    // "probe-verify", so these numbers are evidence, not measurements.
    let probe_value = {
        let group = executions
            .iter()
            .find(|(s, m, _)| s.is_empty() && *m == "probe-verify")
            .and_then(|(_, _, runs)| runs.first());
        match (probe_traffic_exit, group) {
            (Some(exit), Some(run)) => Value::obj(vec![
                ("mode", Value::s("probe-verify")),
                ("traffic_exit", Value::n(exit as f64)),
                ("metrics", parsed_to_metrics_value(run)),
            ]),
            _ => Value::Null,
        }
    };

    let results = Value::obj(vec![
        ("row", Value::s(row.id)),
        (
            "system",
            Value::s(
                &row_systems
                    .iter()
                    .map(|s| s.name)
                    .collect::<Vec<_>>()
                    .join(","),
            ),
        ),
        ("date", Value::s(&date)),
        ("tag", Value::s(tag.unwrap_or(""))),
        ("params", params_obj),
        (
            "provenance",
            Value::obj(vec![
                ("host", host_at_start),
                (
                    // load at results-write time complements the start
                    // snapshot: a row measured through a load spike is
                    // visible as start/end disagreement (finding 4),
                    // and feeds the end-of-row load anomaly (rework
                    // round 4 item a)
                    "load_at_end",
                    load_at_end.clone(),
                ),
                (
                    // every system of the row (§5.2 rule 6): the
                    // composite stack's three pins are all recorded
                    "images",
                    Value::Obj(
                        images
                            .iter()
                            .map(|(name, pin)| (name.to_string(), Value::s(pin)))
                            .collect(),
                    ),
                ),
                (
                    "limits",
                    Value::obj(vec![
                        ("memory", Value::s(system.mem_limit)),
                        ("cpus", Value::s(system.cpus)),
                        ("network", Value::s("host")),
                        ("volume", Value::s(system.volume)),
                    ]),
                ),
                (
                    // The stack's per-system config (card NB-1: the
                    // composite driver's non-first ports are fixed in
                    // the SystemDefs and recorded here): name, host
                    // port, volume, memory and cpu limits per system.
                    "systems",
                    Value::Arr(
                        row_systems
                            .iter()
                            .map(|s| {
                                Value::obj(vec![
                                    ("name", Value::s(s.name)),
                                    ("port", Value::n(s.port() as f64)),
                                    ("volume", Value::s(s.volume)),
                                    ("memory", Value::s(s.mem_limit)),
                                    ("cpus", Value::s(s.cpus)),
                                ])
                            })
                            .collect(),
                    ),
                ),
                ("versions", Value::s(versions.trim())),
                (
                    // card B-0-F7-F1 J5: one build profile for all rows,
                    // recorded so the rule is checkable from the results
                    // file alone
                    "nbench_build",
                    Value::obj(vec![(
                        "profile",
                        Value::s(build_profile(cfg!(debug_assertions))),
                    )]),
                ),
            ]),
        ),
        ("digest", digest_obj),
        ("anomalies", Value::Arr(anomalies)),
        ("series", Value::Arr(series_out)),
        ("probe", probe_value),
    ]);

    let file_name = if smoke {
        format!("{}.smoke.json", row.id)
    } else {
        format!("{}.json", row.id)
    };
    let results_path = results_dir.join(&file_name);
    std::fs::write(&results_path, json::to_string(&results)?).map_err(Error::Io)?;

    let report_path = regenerate_report(&results_dir)?;

    Ok(RunOutcome {
        results_path,
        report_path,
        voided,
    })
}

/// Scan a results directory and write REPORT.md.
pub fn regenerate_report(dir: &Path) -> Result<PathBuf> {
    let mut files: Vec<(String, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(Error::Io)? {
        let entry = entry.map_err(Error::Io)?;
        let name = entry.file_name().to_string_lossy().to_string();
        if name.ends_with(".json") {
            files.push((name.clone(), entry.path()));
        }
    }
    files.sort();
    let mut parsed: Vec<(String, Value)> = Vec::new();
    for (name, path) in &files {
        let text = std::fs::read_to_string(path).map_err(Error::Io)?;
        match json::parse(&text) {
            Ok(v) => parsed.push((name.clone(), v)),
            Err(e) => eprintln!("skipping unparseable results file {}: {e}", path.display()),
        }
    }
    let date = dir
        .file_name()
        .map(|d| d.to_string_lossy().to_string())
        .unwrap_or_else(|| "unknown".into());
    let md = report::generate(&date, &parsed)?;
    let out = dir.join("REPORT.md");
    std::fs::write(&out, md).map_err(Error::Io)?;
    Ok(out)
}

/// Stop every nbench server (used by `nbench cleanup`).
pub fn cleanup() {
    for system in rows::SYSTEMS {
        stop_system(system);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_mismatch_voids_and_stops() {
        // The §5.2 rule 4 wiring this rework exists for: a strict
        // mismatch sets `voided`, records the evidence, and stops the
        // plan loop (gate nv3-B-0-gate-1 defect 3, previously-uncaught
        // mutant M2: inverting this decision passed every test).
        let mut records = Vec::new();
        let mut voided = false;
        let decision = digest::Decision::Mismatch {
            expected: "recorded".into(),
            got: "measured".into(),
        };
        let stop = apply_digest(
            &mut records,
            &mut voided,
            "init",
            "measured",
            &decision,
            true,
        );
        assert!(stop, "a strict mismatch must stop the plan loop");
        assert!(voided, "a strict mismatch must void the run");
        assert_eq!(records.len(), 1);
        let (phase, ev) = &records[0];
        assert_eq!(phase, "init");
        assert_eq!(ev.get("expected").and_then(Value::as_str), Some("recorded"));
        assert_eq!(ev.get("value").and_then(Value::as_str), Some("measured"));
        assert_eq!(ev.get("match").and_then(Value::as_bool), Some(false));
    }

    #[test]
    fn non_strict_mismatch_records_but_neither_voids_nor_stops() {
        let mut records = Vec::new();
        let mut voided = false;
        let decision = digest::Decision::Mismatch {
            expected: "e".into(),
            got: "g".into(),
        };
        let stop = apply_digest(&mut records, &mut voided, "final", "g", &decision, false);
        assert!(!stop);
        assert!(!voided, "non-strict phases keep the evidence, not the veto");
        assert_eq!(records.len(), 1);
    }

    #[test]
    fn match_and_first_run_continue_the_plan() {
        for decision in [
            digest::Decision::Match,
            digest::Decision::FirstRun { recorded: true },
            digest::Decision::FirstRun { recorded: false },
        ] {
            let mut records = Vec::new();
            let mut voided = false;
            let stop = apply_digest(&mut records, &mut voided, "init", "v", &decision, true);
            assert!(!stop, "{decision:?} must not stop the loop");
            assert!(!voided);
            assert_eq!(
                records[0].1.get("match").and_then(Value::as_bool),
                Some(true)
            );
        }
    }

    #[test]
    fn end_load_rule_fires_only_above_host_cpus() {
        // Round 4 item (a): the same rule the chain scripts apply at
        // row start — load1 strictly above the host CPU count — applied
        // by the runner when the row finishes. The note must quote the
        // reading exactly as provenance.load_at_end records it.
        let load = |l1: &str| {
            Value::obj(vec![
                ("load1", Value::s(l1)),
                ("load5", Value::s("1.00")),
                ("load15", Value::s("1.00")),
            ])
        };
        assert_eq!(
            end_load_anomaly(&load("74.30"), 16),
            Some(
                "load1 74.30 exceeded 16 (host cpus) at row end (provenance.load_at_end)"
                    .to_string()
            )
        );
        // quiet host: nothing to flag
        assert_eq!(end_load_anomaly(&load("2.92"), 16), None);
        // exactly at the CPU count is not "exceeded" (strict rule)
        assert_eq!(end_load_anomaly(&load("16.00"), 16), None);
        // an unmeasured reading claims nothing
        assert_eq!(end_load_anomaly(&load("unknown"), 16), None);
    }

    #[test]
    fn final_anomalies_keep_operator_notes_and_apply_the_end_check() {
        // The wiring seam (round-3 mutant G4 lesson: an unwired check
        // passed 92/92): operator notes survive in order AND the
        // end-of-row load anomaly lands as the last entry.
        let high = Value::obj(vec![("load1", Value::s("67.92"))]);
        let v = final_anomalies("co-tenant gate build at 09:20\nsecond note; ", &high, 16);
        assert_eq!(v.len(), 3, "two notes plus the end-load anomaly");
        assert_eq!(v[0].as_str(), Some("co-tenant gate build at 09:20"));
        assert_eq!(v[1].as_str(), Some("second note"));
        let note = v[2].as_str().expect("end-load anomaly appended");
        assert!(
            note.starts_with("load1 67.92 exceeded 16 (host cpus)"),
            "note quotes the recorded reading and the rule: {note}"
        );
        // a quiet host keeps exactly the operator's notes
        let quiet = Value::obj(vec![("load1", Value::s("1.06"))]);
        assert!(final_anomalies("", &quiet, 16).is_empty());
        assert_eq!(
            final_anomalies("single note", &quiet, 16),
            vec![Value::s("single note")]
        );
    }

    #[test]
    fn civil_dates_match_known_days() {
        // Values cross-checked with `date -u -d <date> +%s / 86400`.
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20743), (2026, 10, 17));
        assert_eq!(civil_from_days(19723), (2024, 1, 1));
        assert_eq!(civil_from_days(10957), (2000, 1, 1));
    }

    #[test]
    fn series_string_is_stable() {
        let s = vec![
            ("clients".to_string(), "16".to_string()),
            ("mode".to_string(), "on".to_string()),
        ];
        assert_eq!(series_string(&s), "clients=16,mode=on");
    }

    #[test]
    fn resp_ping_probe_targets_the_configured_port() {
        // Valkey shares the host network with Redis; a probe without the
        // port would hit whatever listens on 6379 (card B-0 regression).
        assert_eq!(
            resp_ping_probe("redis-cli", 6380),
            "redis-cli -p 6380 ping | grep -q PONG"
        );
        assert_eq!(
            resp_ping_probe("valkey-cli", 6379),
            "valkey-cli -p 6379 ping | grep -q PONG"
        );
    }

    #[test]
    fn mysql_ping_probe_targets_the_configured_port() {
        // MYSQL-PROBE-PORTLESS: the probe must carry the server's port
        // over TCP (card NB-3 Work 2, RespPing's lesson). MySQL 8.4
        // coexists on the host network (postgres 5432, mysql84 3307), and
        // the container's unix socket answers the entrypoint's temporary
        // init server before the real one is up — so the probe must be
        // `-h 127.0.0.1 -P <port>`, never a bare `mysqladmin ping`.
        assert_eq!(
            mysql_ping_probe(3307),
            "mysqladmin -h 127.0.0.1 -P 3307 ping"
        );
        let probe = mysql_ping_probe(3307);
        assert!(probe.contains("-P 3307"), "probe carries the port: {probe}");
        assert!(probe.contains("-h 127.0.0.1"), "probe uses TCP: {probe}");
    }

    #[test]
    fn aggregate_reports_median_ci_and_all_runs() {
        let row = RowDef::find("kv-memtier-valkey8").expect("row");
        let runs: Vec<ParsedRun> = (0..5)
            .map(|i| ParsedRun {
                metrics: vec![
                    ("ops_sec".to_string(), 1000.0 + i as f64),
                    ("p99_ms".to_string(), 2.0),
                ],
                digest: None,
            })
            .collect();
        let v = aggregate(&runs, row, "appendfsync=always,pipeline=1").expect("agg");
        assert_eq!(v.get("runs").and_then(Value::as_f64), Some(5.0));
        let ops = v
            .get("metrics")
            .and_then(|m| m.get("ops_sec"))
            .expect("ops");
        assert_eq!(ops.get("median").and_then(Value::as_f64), Some(1002.0));
        let ci = ops.get("ci95").and_then(Value::as_arr).expect("ci");
        let lo = ci.first().and_then(Value::as_f64).expect("lo");
        let hi = ci.get(1).and_then(Value::as_f64).expect("hi");
        assert!(lo <= 1002.0 && 1002.0 <= hi);
        // deterministic across calls
        let v2 = aggregate(&runs, row, "appendfsync=always,pipeline=1").expect("agg");
        assert_eq!(
            v.get("metrics")
                .and_then(|m| m.get("ops_sec"))
                .and_then(|o| o.get("ci95"))
                .cloned(),
            v2.get("metrics")
                .and_then(|m| m.get("ops_sec"))
                .and_then(|o| o.get("ci95"))
                .cloned(),
        );
    }

    fn tmpdir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join("nbench-tests").join(format!(
            "{}-{}",
            std::process::id(),
            name
        ));
        std::fs::create_dir_all(&dir).expect("mkdir");
        dir
    }

    #[test]
    fn empty_stderr_falls_back_to_the_log_tail() {
        // Card B-0-F6 Work item 1, mutant STDERR-ONLY: the qdrant-style
        // driver pipes its tool through `2>&1 | tee "$NB_LOG"`, so a
        // failure (here: the sanity refusal that actually killed
        // chain10) leaves stderr empty and the reason in the log. The
        // message must surface the log's tail and say where it came
        // from — never an empty "exit 1): " tail.
        let dir = tmpdir("runner-fallback");
        let log = dir.join("ef_search=16-run-0.log");
        std::fs::write(
            &log,
            "uploaded 1000000 / 1000000\n\
             collection green with 1000000 points in 432.1s total\n\
             error: latency sanity refused the pass: p50 44.07 ms exceeds the 10 ms limit\n",
        )
        .expect("write log");
        let msg = failure_message_tail(b"", &log);
        assert!(
            msg.contains("latency sanity refused the pass"),
            "must quote the log's reason: {msg}"
        );
        assert!(
            msg.contains(log.to_string_lossy().as_ref()),
            "must name the log the tail came from: {msg}"
        );
        assert!(
            msg.starts_with("no stderr; tail of"),
            "must say stderr was empty: {msg}"
        );
    }

    #[test]
    fn stderr_with_content_wins_over_the_log() {
        // The inverse direction: a command that did print to stderr
        // reports its own stderr, and the log is not mixed in.
        let dir = tmpdir("runner-stderr-wins");
        let log = dir.join("run-0.log");
        std::fs::write(&log, "log-only content\n").expect("write log");
        let msg = failure_message_tail(b"psql: error: connection refused\n", &log);
        assert!(
            msg.contains("psql: error: connection refused"),
            "stderr content is the message: {msg}"
        );
        assert!(
            !msg.contains("log-only content"),
            "the log must not leak into a stderr-backed message: {msg}"
        );
        // whitespace-only stderr is as empty as no stderr (it produces
        // the same blank-after-colon error the card exists to fix)
        let msg = failure_message_tail(b"  \n", &log);
        assert!(
            msg.contains("log-only content"),
            "whitespace-only stderr falls back to the log: {msg}"
        );
    }

    #[test]
    fn log_tail_fallback_keeps_only_the_last_4000_bytes() {
        // The fallback is bounded like every other harness tail: a log
        // larger than 4000 bytes contributes its end, not all of it.
        let dir = tmpdir("runner-fallback-trunc");
        let log = dir.join("big.log");
        let mut text = String::new();
        for i in 0..2000 {
            // "lineNNNN\n" — 9 bytes per line, 18000 bytes total
            text.push_str(&format!("line{i:04}\n"));
        }
        std::fs::write(&log, &text).expect("write big log");
        let msg = failure_message_tail(b"", &log);
        assert!(
            msg.contains("line1999\n") || msg.ends_with("line1999"),
            "the end of the log is kept: {msg}"
        );
        assert!(
            !msg.contains("line0000"),
            "the head of a big log is dropped: {} bytes",
            msg.len()
        );
        assert!(
            msg.len() < 4200,
            "message stays near the 4000-byte bound: {} bytes",
            msg.len()
        );
    }

    #[test]
    fn missing_or_empty_log_is_reported_not_swallowed() {
        // When there is nothing to show, the message says so: an empty
        // tail would recreate the silent "exit 1): " the card fixes.
        let dir = tmpdir("runner-fallback-absent");
        let missing = dir.join("never-written.log");
        let msg = failure_message_tail(b"", &missing);
        assert!(
            msg.contains("no stderr") && msg.contains("unreadable"),
            "a missing log is named: {msg}"
        );
        let empty = dir.join("empty.log");
        std::fs::write(&empty, "").expect("write empty log");
        let msg = failure_message_tail(b"", &empty);
        assert_eq!(msg, format!("no stderr; log {} is empty", empty.display()));
    }

    // ---- card NB-1: the crash probe plan and the execution groups ----

    #[test]
    fn probe_plan_kills_and_restarts_every_system_in_row_order() {
        // Card NB-1 Work 3's sequence, pinned: traffic, the delay from
        // comp_crash_delay_s, SIGKILL per system in row order, wait
        // for the traffic child, restart per system in row order,
        // verify. KILL-GRACEFUL (stopping the units instead of
        // SIGKILL) fails the signal assertion; RESTART-DROPPED (a
        // missing system restart) fails the order assertion.
        let row = RowDef::find("composite-stack").expect("row");
        let p = Params::with_overrides(&[("comp_crash_delay_s", "3")]).expect("overrides");
        let plan = probe_plan(row, &p);
        let kill = |a: &ProbeAction| match a {
            ProbeAction::Kill {
                system,
                container,
                signal,
            } => Some((*system, container.clone(), *signal)),
            _ => None,
        };
        let restart = |a: &ProbeAction| match a {
            ProbeAction::Restart { system } => Some(*system),
            _ => None,
        };
        assert!(matches!(plan.first(), Some(ProbeAction::SpawnTraffic)));
        assert_eq!(
            plan.iter().skip(1).find_map(|a| match a {
                ProbeAction::Wait { secs } => Some(*secs),
                _ => None,
            }),
            Some(3),
            "the wait carries comp_crash_delay_s"
        );
        let kills: Vec<_> = plan.iter().filter_map(kill).collect();
        assert_eq!(
            kills,
            vec![
                (
                    "compositepg17",
                    "nbench-compositepg17".to_string(),
                    "SIGKILL"
                ),
                (
                    "compositeredis7",
                    "nbench-compositeredis7".to_string(),
                    "SIGKILL"
                ),
                (
                    "compositeqdrant",
                    "nbench-compositeqdrant".to_string(),
                    "SIGKILL"
                ),
            ],
            "one SIGKILL per system, in row order"
        );
        let restarts: Vec<&'static str> = plan.iter().filter_map(restart).collect();
        assert_eq!(
            restarts,
            vec!["compositepg17", "compositeredis7", "compositeqdrant"],
            "one restart per system, in row order, after the traffic wait"
        );
        // the full ordering, as one pinned sequence
        let kinds: Vec<&str> = plan
            .iter()
            .map(|a| match a {
                ProbeAction::SpawnTraffic => "spawn",
                ProbeAction::Wait { .. } => "wait",
                ProbeAction::Kill { .. } => "kill",
                ProbeAction::WaitTrafficExit => "exit",
                ProbeAction::Restart { .. } => "restart",
                ProbeAction::Verify => "verify",
            })
            .collect();
        assert_eq!(
            kinds,
            vec![
                "spawn", "wait", "kill", "kill", "kill", "exit", "restart", "restart", "restart",
                "verify"
            ]
        );
        // a row without a probe still gets a plan when asked — the
        // runner only asks for probe rows — and a single-system row
        // kills and restarts exactly its own system.
        let kv = RowDef::find("kv-memtier-redis7").expect("row");
        let plan = probe_plan(kv, &Params::default());
        let kills: Vec<_> = plan.iter().filter_map(kill).collect();
        assert_eq!(
            kills,
            vec![("redis7", "nbench-redis7".to_string(), "SIGKILL")]
        );
    }

    #[test]
    fn probe_verify_executions_group_apart_from_warm_runs() {
        // Card NB-1 mutant PROBE-IN-STATS (probe-verify executions
        // counted among the warm runs): the (series, mode) grouping
        // must put a probe-verify execution in its OWN group, where
        // the warm-run selection (mode "run") can never find it, and
        // the row's series aggregation must not gain a warm run from
        // it. The probe's traffic_exit is recorded next to the group.
        /// One (series, mode) group and its parsed executions (the
        /// runner's own Executions type, restated for the test).
        type Executions = Vec<(Vec<(String, String)>, &'static str, Vec<ParsedRun>)>;
        let mut executions: Executions = Vec::new();
        record_execution(
            &mut executions,
            vec![],
            "probe-verify",
            ParsedRun {
                metrics: vec![("violations".to_string(), 3.0)],
                digest: None,
            },
        );
        // a warm run of the same (empty) series goes to its own group
        record_execution(
            &mut executions,
            vec![],
            "run",
            ParsedRun {
                metrics: vec![("ops_sec".to_string(), 50.0)],
                digest: None,
            },
        );
        // a second probe-verify joins the probe group
        record_execution(
            &mut executions,
            vec![],
            "probe-verify",
            ParsedRun {
                metrics: vec![("violations".to_string(), 3.0)],
                digest: None,
            },
        );
        assert_eq!(executions.len(), 2, "two groups: probe-verify and run");
        let probe_group = executions
            .iter()
            .find(|(s, m, _)| s.is_empty() && *m == "probe-verify")
            .expect("the probe-verify group exists");
        assert_eq!(probe_group.2.len(), 2, "probe executions group together");
        // the warm-run selection the results writer uses: mode "run"
        // only — the probe group's executions never join it
        let warm: Vec<&ParsedRun> = executions
            .iter()
            .filter(|(s, m, _)| s.is_empty() && *m == "run")
            .flat_map(|(_, _, runs)| runs.iter())
            .collect();
        assert_eq!(warm.len(), 1, "exactly the one warm run");
        assert!(
            !warm
                .iter()
                .any(|r| r.metrics.iter().any(|(k, _)| k == "violations")),
            "a violations metric must never land in the warm statistics"
        );
    }

    // ---- card B-0-F7-F1: one build profile for all rows (J5) ----

    #[test]
    fn measured_rows_refuse_a_debug_build() {
        // Verdict B-0-F7 finding 3: the debug client's per-query JSON
        // work (~0.3–0.4 ms) is harness time inside the measured
        // latency — about 100% of a 0.34 ms p50 — and the pgvector arm
        // times a release binary. Only the smoke tag is exempt.
        // DEBUG-ALLOWED (always Ok) fails here.
        let err = measured_build_allowed(None, "debug").expect_err("no tag + debug refuses");
        let text = format!("{err}");
        assert!(text.contains("release build"), "{text}");
        assert!(
            text.contains("B-0-F7"),
            "the rule cites its verdict: {text}"
        );
        assert!(measured_build_allowed(Some("smoke"), "debug").is_ok());
        assert!(measured_build_allowed(None, "release").is_ok());
        assert!(measured_build_allowed(Some("x"), "debug").is_err());
        // release is fine with any tag
        assert!(measured_build_allowed(Some("x"), "release").is_ok());
    }

    #[test]
    fn build_profile_names_both_profiles() {
        assert_eq!(build_profile(true), "debug");
        assert_eq!(build_profile(false), "release");
    }
}
