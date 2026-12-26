//! Fail-stop (card A-3c-B; S-STORE §9.2 "Failure (I-FAIL-STOP)" and the error
//! table before §1): the class of every [`StoreError`], the poison mark, and
//! the one place an error is classified and marked.
//!
//! S-STORE §9.2: "The poison mark is one atomic store that takes no lock and
//! holds the error"; "An I/O error (58030), 53100, 53200 or XX001 poisons the
//! store when it is raised inside any of these: a gated operation (§5.6) ...;
//! a checkpoint step (§13); a step of a background store job ...; a WAL write
//! or `sync_data` ... It does so whether or not the operation has mutated a
//! page yet"; and "An engine invariant violation poisons the store wherever
//! it is raised, a client read included".
//!
//! Invariants owned here:
//! - **FS-ONE-MARK.** The mark is set at most once and never cleared, and its
//!   class is the first poisoning error's: [`Poison::mark`] is one
//!   compare-exchange from 0, so a later error of another class changes
//!   nothing (test `poison_first_class_wins`).
//! - **FS-CLASS.** Every [`StoreError`] has exactly one class, by an
//!   exhaustive match: [`StoreError::sqlstate`] names every variant and has
//!   no wildcard, so a variant added later fails to compile there until it is
//!   classified (test `sqlstate_table`, whose table is the spec's).
//! - **FS-CONTEXT.** The poisoning rule of §9.2 is applied in one place,
//!   [`Poison::raise`]: an error of the class XX000 marks in every context;
//!   one of the four physical classes marks inside an operation and never in
//!   a client read (test `raise_contexts`).
//! - **The panic probe is a test seam** (card A-3c-C-E, Work 7; A-3c-B-F2
//!   item 2): under `test-hooks` only, [`set_panic_probe_for_tests`] lets a
//!   harness test make [`thread_panicking`] answer `true` on one task while
//!   one guard drops, in place of a panic, which no test makes under the
//!   harness (S-STORE §15, SF-B9). The production answer is unchanged.
//!
//! The mark is read at every acquisition and in every wait of `buf`
//! (S-STORE §9.2 items 2–3; card A-3c-B, Work 5–6).

use core::fmt;

use crate::store::StoreError;
use crate::sync::{AtomicU64, Primitives, StdPrimitives};

/// The class of a [`StoreError`]: S-STORE's error table, by PostgreSQL's
/// condition names (card A-3c-B, Work 2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Sqlstate {
    /// XX000, internal error: "an engine invariant violation, a check that
    /// only an engine bug can fail (§9.2)".
    InternalError,
    /// XX001, data corrupted: "an integrity check, of what the device
    /// returned, failed (§9.2)".
    DataCorrupted,
    /// 58030, I/O error.
    IoError,
    /// 53100, disk full.
    DiskFull,
    /// 53200, out of memory (N16).
    OutOfMemory,
    /// 54000, program limit exceeded.
    ProgramLimitExceeded,
    /// 55000, object not in prerequisite state (§2.2, §14 step 4a).
    ObjectNotInPrerequisiteState,
    /// 55006, object in use: a lock of the store's is held (§2.3, §14.1).
    ObjectInUse,
    /// 22023, invalid parameter value.
    InvalidParameterValue,
    /// 0A000, feature not supported: this build has no code for what the file
    /// needs (card A-7d-E).
    FeatureNotSupported,
}

impl Sqlstate {
    /// The five-digit SQLSTATE code of the class, as S-STORE's error table
    /// spells it.
    pub const fn code(self) -> &'static str {
        match self {
            Sqlstate::InternalError => "XX000",
            Sqlstate::DataCorrupted => "XX001",
            Sqlstate::IoError => "58030",
            Sqlstate::DiskFull => "53100",
            Sqlstate::OutOfMemory => "53200",
            Sqlstate::ProgramLimitExceeded => "54000",
            Sqlstate::ObjectNotInPrerequisiteState => "55000",
            Sqlstate::ObjectInUse => "55006",
            Sqlstate::InvalidParameterValue => "22023",
            Sqlstate::FeatureNotSupported => "0A000",
        }
    }

    /// Whether an error of this class poisons the store wherever it is
    /// raised, a client read included (§9.2, "Engine invariant violations"):
    /// only XX000.
    pub const fn poisons_in_any_context(self) -> bool {
        matches!(self, Sqlstate::InternalError)
    }

    /// Whether an error of this class poisons the store when it is raised
    /// inside a gated operation, a checkpoint step, a background store job or
    /// the WAL path (§9.2, "Physical failures poison the store"): XX000, and
    /// the four physical classes, 58030, 53100, 53200 and XX001.
    pub const fn poisons_in_operation(self) -> bool {
        matches!(
            self,
            Sqlstate::InternalError
                | Sqlstate::DataCorrupted
                | Sqlstate::IoError
                | Sqlstate::DiskFull
                | Sqlstate::OutOfMemory
        )
    }

    /// The mark's private encoding of a class (FS-ONE-MARK): 1 to 5 for the
    /// five classes that poison in an operation, in [`Self::poisons_in_operation`]'s
    /// order, and 0 for a class that poisons nowhere.
    const fn encode(self) -> u64 {
        match self {
            Sqlstate::InternalError => 1,
            Sqlstate::DataCorrupted => 2,
            Sqlstate::IoError => 3,
            Sqlstate::DiskFull => 4,
            Sqlstate::OutOfMemory => 5,
            Sqlstate::ProgramLimitExceeded
            | Sqlstate::ObjectNotInPrerequisiteState
            | Sqlstate::ObjectInUse
            | Sqlstate::InvalidParameterValue
            | Sqlstate::FeatureNotSupported => 0,
        }
    }

    /// The class an encoding names: `None` for 0, the mark of no failure,
    /// and for a value no class encodes.
    const fn from_mark(mark: u64) -> Option<Sqlstate> {
        match mark {
            1 => Some(Sqlstate::InternalError),
            2 => Some(Sqlstate::DataCorrupted),
            3 => Some(Sqlstate::IoError),
            4 => Some(Sqlstate::DiskFull),
            5 => Some(Sqlstate::OutOfMemory),
            _ => None,
        }
    }
}

/// The class of every engine invariant violation and of every panic (§9.2:
/// "fails with **XX000** ... A panic in store code is one too, and its error
/// is XX000"). Every mapping and every panic mark names this constant, never
/// the variant, so that a change of the class is one edit (mutant
/// INVARIANT-AS-CORRUPT).
pub const ENGINE_INVARIANT: Sqlstate = Sqlstate::InternalError;

impl StoreError {
    /// The error's class (card A-3c-B, Work 2.2; FS-CLASS): one arm per
    /// variant and no wildcard, each from S-STORE's error table or from the
    /// card that added the variant.
    ///
    /// - [`StoreError::Io`] and every [`StoreError::Env`] but `NoSpace` and
    ///   `Locked` are 58030; `EnvError::NoSpace` is 53100, and
    ///   `EnvError::Locked` 55006 (§2.3, §14.1).
    /// - [`StoreError::Corrupt`] is XX001 (§3.3: a check of what the device
    ///   returned).
    /// - [`StoreError::ValueTooLarge`] and [`StoreError::KeyTooLarge`] are
    ///   54000 (§3.2's limits).
    /// - [`StoreError::OutOfRange`] is [`ENGINE_INVARIANT`]: only an engine
    ///   bug asks for a never-allocated id.
    /// - [`StoreError::PoolStarved`], [`StoreError::OutOfMemory`] and
    ///   [`StoreError::BelowMinimum`] are 53200 (N16).
    /// - [`StoreError::HeightBound`] is [`Sqlstate::OutOfMemory`], 53200: a
    ///   descent past the open's height bound stops before the pin, as a pool
    ///   that cannot hold the path would (S-STORE §5.4; R-1-memory §4.5; card
    ///   A-4a-B).
    /// - [`StoreError::Invalid`], [`StoreError::Poisoned`] and
    ///   [`StoreError::Internal`] are [`ENGINE_INVARIANT`]: the engine's
    ///   bookkeeping, a lock's state, and a mutex a panic poisoned (§9.2).
    /// - [`StoreError::Restart`] is [`ENGINE_INVARIANT`]: it is never
    ///   returned to a client (card A-3c), so one that reaches a caller is an
    ///   engine bug. [`Poison::raise`] marks nothing for it.
    /// - [`StoreError::Parameter`] is 22023 (§2.3).
    /// - The open's refusals (§14 step 1): [`StoreError::NoStore`] is 58030,
    ///   [`StoreError::LaterFormat`] 55000, [`StoreError::LastImage`] 54000.
    /// - [`StoreError::NotBuilt`] is 0A000 (card A-7d-E).
    /// - [`StoreError::Stopped`] carries the mark's class.
    pub fn sqlstate(&self) -> Sqlstate {
        match self {
            StoreError::Io(_) | StoreError::NoStore(_) => Sqlstate::IoError,
            StoreError::Corrupt(_) => Sqlstate::DataCorrupted,
            StoreError::ValueTooLarge(_)
            | StoreError::KeyTooLarge(_)
            | StoreError::LastImage(_) => Sqlstate::ProgramLimitExceeded,
            StoreError::LaterFormat { .. } => Sqlstate::ObjectNotInPrerequisiteState,
            StoreError::OutOfRange(_) => ENGINE_INVARIANT,
            StoreError::Parameter(_) => Sqlstate::InvalidParameterValue,
            StoreError::NotBuilt(_) => Sqlstate::FeatureNotSupported,
            StoreError::PoolStarved => Sqlstate::OutOfMemory,
            StoreError::Invalid(_) | StoreError::Poisoned(_) | StoreError::Internal(_) => {
                ENGINE_INVARIANT
            }
            StoreError::Env(nucleus_env::EnvError::NoSpace { .. }) => Sqlstate::DiskFull,
            StoreError::Env(nucleus_env::EnvError::Locked { .. }) => Sqlstate::ObjectInUse,
            StoreError::Env(_) => Sqlstate::IoError,
            StoreError::OutOfMemory(_) | StoreError::BelowMinimum { .. } => Sqlstate::OutOfMemory,
            StoreError::HeightBound { .. } => Sqlstate::OutOfMemory,
            StoreError::Restart(_) => ENGINE_INVARIANT,
            StoreError::Stopped(class) => *class,
        }
    }
}

/// Where an error was raised, as S-STORE §9.2's two rules need to know
/// (card A-3c-B, Work 2.4; FS-CONTEXT).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Context {
    /// A call that mutates nothing and holds no gate: a client read, among
    /// them a pin made holding nothing (§9.2: "Client reads never poison on
    /// damage they meet in what the device returned"). Only XX000 marks here.
    ClientRead,
    /// A context §9.2 lists for its physical failures: a gated operation (a
    /// call whose [`Hold`](crate::buf::Hold) carries a gate, or that takes a
    /// `&GateHold`), a dirty eviction (§5.6 lists "every dirty eviction" as a
    /// gated operation, whatever its caller holds), a checkpoint step and the
    /// slot allocator. XX000, XX001, 58030, 53100 and 53200 mark here.
    Operation,
}

/// The poison mark (S-STORE §9.2 item 1; card A-3c-B, Work 2.3): one atomic
/// 64-bit store of the backend `P`, holding the class of the first failure.
///
/// It takes no lock, so a failing thread makes the mark while it holds a
/// latch, a pin, the gate or a mutex. The pool owns one, shared as an `Arc`
/// with the gate, the slot allocator, the LPID state and the current map.
pub struct Poison<P: Primitives = StdPrimitives> {
    /// 0 when no failure was marked, else the class's encoding
    /// ([`Sqlstate::encode`]), which is this module's private matter: tests
    /// read [`Poison::class`].
    mark: AtomicU64<P>,
}

impl<P: Primitives> Poison<P> {
    /// A mark that no failure made.
    pub fn new() -> Self {
        Self {
            mark: AtomicU64::new(0),
        }
    }

    /// Make the mark with `class`, taking no lock and returning no error:
    /// `true` iff this call set it. A class that poisons nowhere sets nothing
    /// and answers `false`; a mark already made is kept, so the first
    /// failure's class wins (FS-ONE-MARK).
    pub fn mark(&self, class: Sqlstate) -> bool {
        let encoded = class.encode();
        if encoded == 0 {
            return false;
        }
        self.mark.compare_exchange(0, encoded).is_ok()
    }

    /// The class of the first failure, or `None` while no failure was marked.
    pub fn class(&self) -> Option<Sqlstate> {
        Sqlstate::from_mark(self.mark.load())
    }

    /// S-STORE §9.2 item 2 ("every call into the store returns the error"):
    /// [`StoreError::Stopped`] with the mark's class once a failure was
    /// marked.
    ///
    /// # Errors
    ///
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn check(&self) -> Result<(), StoreError> {
        match self.class() {
            Some(class) => Err(StoreError::Stopped(class)),
            None => Ok(()),
        }
    }

    /// Classify `err` and mark by S-STORE §9.2's context rule (card A-3c-B,
    /// Work 2.4; FS-CONTEXT): the one place an error is marked, so that no
    /// call site decides for itself.
    ///
    /// A [`StoreError::Restart`] is an outcome and a [`StoreError::Stopped`]
    /// was marked before: both are returned unchanged and mark nothing. Any
    /// other error marks with its class when that class poisons in every
    /// context, or when `ctx` is [`Context::Operation`] and it poisons in an
    /// operation. The error is returned unchanged either way, with its own
    /// class and detail, so raising it twice is harmless.
    pub fn raise(&self, err: StoreError, ctx: Context) -> StoreError {
        if matches!(err, StoreError::Restart(_) | StoreError::Stopped(_)) {
            return err;
        }
        let class = err.sqlstate();
        if class.poisons_in_any_context()
            || (ctx == Context::Operation && class.poisons_in_operation())
        {
            self.mark(class);
        }
        err
    }
}

impl<P: Primitives> Default for Poison<P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P: Primitives> fmt::Debug for Poison<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The encoding is not shown: a reader gets the class or `None`, as
        // a test reads them.
        f.debug_struct("Poison")
            .field("class", &self.class())
            .finish()
    }
}

/// The panic probe of a `test-hooks` build (card A-3c-C-E, Work 7; verdict
/// A-3c-B's follow-up A-3c-B-F2, item 2): the answer of the probe a test
/// installed with [`set_panic_probe_for_tests`], or `None`.
///
/// **A test seam, absent from production builds**: nothing outside the
/// `test-hooks` feature reads it, and a build without that feature has no
/// such static. It stands in for a panic: S-STORE §15 says no test panics
/// under the interleaving harness (SF-B9), so a harness test makes
/// [`thread_panicking`] answer `true` on one task, through this, while one
/// guard drops, and judges that guard's two lines of the panic protocol
/// alone (§9.2: "the panicking thread makes the mark before it releases any
/// latch, pin or the gate it holds", and broadcasts after).
///
/// It is a `std::sync::Mutex` and not one of the sync layer's (rule F1)
/// because nothing of the store waits on it or orders anything by it: it is
/// read as a mark is read, once per guard drop and once at every hook firing
/// of a `test-hooks` build (`Pool::fire`, which lets no hook through on a
/// task the probe calls panicking; `None` in every binary that installs no
/// probe), and never held across a facade operation. A facade mutex would
/// add a scheduling point to every guard drop of every harness test, for a
/// value no schedule depends on.
#[cfg(feature = "test-hooks")]
static PANIC_PROBE: std::sync::Mutex<Option<fn() -> bool>> = std::sync::Mutex::new(None);

/// Install, or remove with `None`, the panic probe of a `test-hooks` build
/// (card A-3c-C-E, Work 7; A-3c-B-F2 item 2; `test-hooks` only).
///
/// The probe answers for the calling thread whether it is "panicking" when
/// it is not unwinding ([`thread_panicking`]). A harness test installs one
/// that reads a task-local flag of the model checker's, so that it answers
/// `true` on one task only and reaches no schedule by thread identity; the
/// probe's rules are the test's to keep (card A-3c-C-E, Work 7): it is read
/// only inside a model execution, set by every test that uses it and
/// cleared by none.
///
/// A probe the mutex's poison would hide is still installed: the mutex is
/// held only across one store, so nothing under it can panic, and a poisoned
/// one is read through its guard ([`std::sync::PoisonError::into_inner`]),
/// never unwrapped.
#[cfg(feature = "test-hooks")]
pub fn set_panic_probe_for_tests(probe: Option<fn() -> bool>) {
    *PANIC_PROBE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = probe;
}

/// Whether the calling thread is panicking (S-STORE §9.2: "the panicking
/// thread makes the mark before it releases any latch, pin or the gate it
/// holds"; card A-3c-B, Work 2.5).
///
/// This does not break the sync layer's rule F2 ("no thread identity"): on
/// OS threads it is the standard library's own per-thread answer, and no
/// test panics under the interleaving harness (every such variant runs on OS
/// threads), so there it answers `false` and reaches no schedule.
///
/// In a `test-hooks` build the probe a test installed answers too, in that
/// order: `std::thread::panicking() || probe()` (card A-3c-C-E, Work 7). A
/// thread that is unwinding never calls the probe, since the probe reads
/// the model checker's task state, which exists only inside an execution,
/// and a panic inside a `Drop` during an unwind would abort the binary.
/// Without the feature this is the standard library's answer alone, as it
/// was (the production path is unchanged).
pub(crate) fn thread_panicking() -> bool {
    let panicking = std::thread::panicking();
    #[cfg(feature = "test-hooks")]
    let answered = {
        if panicking {
            return true;
        }
        // The pointer is copied out and the guard dropped before the probe
        // is called, so the mutex is held across one read, as its setter
        // holds it across one store, and no call into test code runs under
        // it (verdict A-3c-C-E, NIT-1): a probe with a scheduling point
        // could then never hold a std mutex across a model switch.
        let probe = *PANIC_PROBE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        probe.is_some_and(|probe| probe())
    };
    #[cfg(not(feature = "test-hooks"))]
    let answered = panicking;
    answered
}
