//! Whom a release of the epoch gate wakes (card SCALE-3A; S-STORE §5.6 "The
//! epoch gate", §15 I-LATCH `t_gate_wakes`): "A shared holder that leaves wakes
//! the waiters only if it is the last one and an exclusive request waits, since
//! no other leave lets anybody in; an exclusive holder that leaves ... wake\[s\]
//! them all". S1 is the flip.
//!
//! A wake-up that nobody needs breaks nothing, so the probe counts them
//! ([`HookPoint::GateWaking`]); one that is missing leaves a sleeper, a
//! deadlock the harness reports.
//!
//! - `t_gate_wakes_steered`: three holds and a parked flip, let go one by one,
//!   and three with no flip: the exact count after every release. Mutants
//!   GATE-WAKES-ALWAYS, GATE-WAKES-LAST-ALWAYS, GATE-WAKES-WHILE-WAITED,
//!   GATE-LAST-OUT-SILENT, each in every execution.
//! - `t_gate_wakes_ops`: three operations, one of them twice and one by a try,
//!   beside a flip; `t_gate_wakes_flips`: two operations beside two flips. A
//!   flip runs alone, the epoch stands still under a shared hold, and a run
//!   wakes at most twice for each flip. Mutants GATE-LAST-OUT-SILENT,
//!   FLIPGUARD-NO-NOTIFY.
//! - `t_gate_wakes_pair`: one operation beside one flip, exhaustively.

use nucleus_store_testkit as harness;
mod wb_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};

use harness::{Bounds, EXHAUSTIVE, EXHAUSTIVE_CAP, Explore, Harness, PCT, RANDOM, Shuttle, check};
use nucleus_store::StoreError;
use nucleus_store::buf::{HookPoint, PageKey, Pool};
use wb_support::drive::s1_flip;
use wb_support::file::WbFile;
use wb_support::model::{Event, ModelPauser};
use wb_support::{H_MIN_TEST, said, wb_pool};

type Shared<H> = Arc<Pool<WbFile, H>>;

/// The key a hook of the gate fires with.
const NO_KEY: PageKey = PageKey::Lpid(0);

/// What a run counts, on plain atomics, which are no scheduling point.
#[derive(Default)]
struct Counts {
    /// Wake-ups of the gate's waiters.
    waking: AtomicU32,
    /// Shared holders inside their operation.
    inside: AtomicU32,
}

fn open<H: Harness>() -> Result<(Shared<H>, Arc<Counts>), String> {
    let (_file, pool) = wb_pool::<H>(18, 4, 600, 1, H_MIN_TEST)?;
    let counts = Arc::new(Counts::default());
    let probe = Arc::clone(&counts);
    pool.set_probe(Arc::new(move |point, _, _| {
        if point == HookPoint::GateWaking {
            probe.waking.fetch_add(1, SeqCst);
        }
    }));
    Ok((Arc::new(pool), counts))
}

fn require(holds: bool, what: impl Into<String>) -> Result<(), String> {
    if holds { Ok(()) } else { Err(what.into()) }
}

/// An operation under the gate, taken by a try if `tries` and one is granted.
fn operation<H: Harness>(pool: &Shared<H>, counts: &Counts, tries: bool) -> Result<(), String> {
    let tried = if tries {
        pool.gate_try_shared().map_err(said)?
    } else {
        None
    };
    let hold = match tried {
        Some(hold) => hold,
        None => pool.gate_shared().map_err(said)?,
    };
    counts.inside.fetch_add(1, SeqCst);
    let now = pool.epoch().map_err(said)?;
    require(
        now == hold.epoch(),
        format!("the epoch is {now} under a hold of {}", hold.epoch()),
    )?;
    counts.inside.fetch_sub(1, SeqCst);
    Ok(())
}

/// S1's flip, which finds no operation inside.
fn flip<H: Harness>(pool: &Shared<H>, counts: &Counts) -> Result<(), String> {
    let mut guard = pool.gate_exclusive().map_err(said)?;
    let inside = counts.inside.load(SeqCst);
    require(inside == 0, format!("a flip beside {inside} operations"))?;
    guard.advance_epoch().map_err(said)?;
    Ok(())
}

fn run(name: &str, bounds: Bounds, body: fn() -> Result<(), String>) -> Result<(), String> {
    let report = check(bounds, body).map_err(|f| format!("{name}: {f}"))?;
    println!(
        "{name}: {:?}, {} executions",
        bounds.explore, report.executions
    );
    Ok(())
}

// ----------------------------------------------------- the count, steered

/// Seed `0x5CA3_0001`; the threads' order is the controller's.
#[test]
fn t_gate_wakes_steered() {
    let explore = Explore::Pct {
        seed: 0x5CA3_0001,
        depth: 3,
        executions: 1000,
    };
    run(
        "t_gate_wakes_steered",
        Bounds { explore, ..PCT },
        steered::<Shuttle>,
    )
    .unwrap();
}

fn steered<H: Harness>() -> Result<(), String> {
    let (pool, counts) = open::<H>()?;
    let woke = |want: u32, when: &str| {
        let got = counts.waking.load(SeqCst);
        require(got == want, format!("{got} wake-ups {when}, not {want}"))
    };
    let three =
        || -> Result<Vec<_>, String> { (0..3).map(|_| pool.gate_shared().map_err(said)).collect() };
    for hold in three()? {
        drop(hold);
        woke(0, "with no flip")?;
    }
    let holds = three()?;
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(HookPoint::GateParked, NO_KEY)?;
    let flipper = {
        let pool = Arc::clone(&pool);
        H::spawn(move || s1_flip(&pool))
    };
    let parked = pz.next_event()?;
    require(
        matches!(parked, Event::Seen(HookPoint::GateParked, _, _)),
        format!("the flip met {parked:?}"),
    )?;
    let last = holds.len();
    for (at, hold) in (1..).zip(holds) {
        // The flip cannot end before the last hold goes, nor wake anybody.
        if at < last {
            drop(hold);
            woke(0, "before the last hold went")?;
        } else {
            drop(hold);
        }
    }
    let epoch = H::join(flipper)?.map_err(said)?;
    require(epoch == 2, format!("the flip left epoch {epoch}"))?;
    woke(2, "after the last hold and the flip")
}

// ---------------------------------------------------------- beside flips

fn beside<H: Harness>(ops: &'static [(bool, usize)], flips: u32) -> Result<(), String> {
    let (pool, counts) = open::<H>()?;
    let mut threads = Vec::new();
    for &(tries, times) in ops {
        let (pool, counts) = (Arc::clone(&pool), Arc::clone(&counts));
        threads.push(H::spawn(move || {
            (0..times).try_for_each(|_| operation(&pool, &counts, tries))
        }));
    }
    for _ in 0..flips {
        let (pool, counts) = (Arc::clone(&pool), Arc::clone(&counts));
        threads.push(H::spawn(move || flip(&pool, &counts)));
    }
    for thread in threads {
        H::join(thread)??;
    }
    let epoch = pool.epoch().map_err(said)?;
    require(epoch == 1 + flips, format!("epoch {epoch}, {flips} flips"))?;
    let woke = counts.waking.load(SeqCst);
    require(
        (flips..=2 * flips).contains(&woke),
        format!("{woke} wake-ups for {flips} flips"),
    )
}

#[test]
fn t_gate_wakes_ops() {
    let body = || beside::<Shuttle>(&[(false, 2), (false, 1), (true, 1)], 1);
    run("t_gate_wakes_ops", PCT, body).unwrap();
    run("t_gate_wakes_ops", RANDOM, body).unwrap();
}

#[test]
fn t_gate_wakes_flips() {
    let body = || beside::<Shuttle>(&[(false, 1), (true, 1)], 2);
    run("t_gate_wakes_flips", PCT, body).unwrap();
    run("t_gate_wakes_flips", RANDOM, body).unwrap();
}

/// One operation and one flip, every schedule.
#[test]
fn t_gate_wakes_pair() {
    let report = check(EXHAUSTIVE, pair::<Shuttle>)
        .map_err(|f| format!("t_gate_wakes_pair: {f}"))
        .unwrap();
    println!(
        "t_gate_wakes_pair: EXHAUSTIVE, {} executions (cap {EXHAUSTIVE_CAP})",
        report.executions
    );
}

fn pair<H: Harness>() -> Result<(), String> {
    let (pool, counts) = open::<H>()?;
    let flipper = {
        let (pool, counts) = (Arc::clone(&pool), Arc::clone(&counts));
        H::spawn(move || -> Result<(), StoreError> {
            let guard = pool.gate_exclusive()?;
            if counts.inside.load(SeqCst) > 0 {
                return Err(StoreError::Invalid("a flip beside an operation".into()));
            }
            drop(guard);
            Ok(())
        })
    };
    operation(&pool, &counts, false)?;
    H::join(flipper)?.map_err(said)?;
    let woke = counts.waking.load(SeqCst);
    require(
        (1..=2).contains(&woke),
        format!("{woke} wake-ups for one flip"),
    )
}
