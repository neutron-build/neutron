//! Hash join: its own rows find those of the other side by the hash of their keys.
//!
//! Invariants owned:
//! - **J1, a partner** is a row of the other side whose keys are all the same by `=`, which a
//!   NULL never is ([`Nulls::Never`]), and for which the other conditions of the ON are true.
//!   What a WHERE says of the joined row is a filter above, and takes no partner away.
//! - **J2, the order** is that of the own rows, whatever the size of a batch: each with its
//!   partners, the newest first, or with NULLs in their place when it has none. The unmatched
//!   rows of the other side come behind them all, as they were read. 17.11 promises none of it.
//! - **J3, the conditions are asked pair by pair in that order**: an error comes behind the rows of
//!   the pairs before it. A semijoin and an antijoin ask nothing more of a row that has a
//!   partner, so an error of a later pair of its is none.
//! - **J4** — the side that is read first is the one that 17.11 reads first (docs of
//!   [`Operator::start`]), and one that has no row spares the other where it does so there.
//!
//! The other side is kept whole, in the operator's own account: when it does not fit it is 53200,
//! one key's rows too, until card C-4c-2 spills.

use std::sync::Arc;

use crate::batch::{Batch, MAX_ROWS};
use crate::context::Context;
use crate::error::ExecError;
use crate::eval::Evaluator;
use crate::keys::{Direction, Keys, Side};
use crate::memory::{Account, List};
use crate::pipeline::{Given, Operator, Start};
use crate::program::Program;
use crate::rows::RowStore;
use crate::scan::Source;
use crate::table::{HashTable, Nulls};
use crate::types::Type;
use crate::vector::{Form, Vector};

/// Which rows a join gives. Its own rows are those pushed through it, and are the left ones of the
/// result; the other side is what it pulls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    /// Each pair.
    Inner,
    /// And each own row without a partner, with NULLs for the other side: LEFT JOIN.
    Left,
    /// Each pair, and each of the other side's rows without a partner: RIGHT JOIN.
    Right,
    /// Each pair, and the rows of both sides that have none.
    Full,
    /// Each own row that has a partner, once, and no column of the other side: EXISTS.
    Semi,
    /// Each own row that has none: NOT EXISTS. It is no NOT IN, which a NULL makes unknown.
    Anti,
}

impl JoinKind {
    /// Whether an own row without a partner stands beside NULLs.
    fn fills_other(self) -> bool {
        matches!(self, JoinKind::Left | JoinKind::Full)
    }

    /// Whether the other side's rows without a partner are shown.
    fn keeps_other(self) -> bool {
        matches!(self, JoinKind::Right | JoinKind::Full)
    }

    /// Whether the other side's columns are not.
    fn is_test(self) -> bool {
        matches!(self, JoinKind::Semi | JoinKind::Anti)
    }

    /// Whether there may be a row when the other side has none.
    fn needs_none(self) -> bool {
        self.fills_other() || self == JoinKind::Anti
    }
}

/// The rows of one side: the forms of their columns, and which of these the keys are.
#[derive(Debug)]
pub struct Shape {
    /// A form for each column.
    pub forms: List<Form>,
    /// The column of each key.
    pub at: List<usize>,
}

/// What a hash join is, for a plan to keep.
#[derive(Debug)]
pub struct Hashed {
    /// Which rows it gives.
    pub kind: JoinKind,
    /// The type of each key, the same on both sides, one at least.
    pub types: List<Type>,
    /// The rows that are pushed.
    pub own: Shape,
    /// The rows that it pulls.
    pub other: Shape,
    /// The other conditions of the ON, over the own columns and the other side's behind them.
    pub condition: Option<Arc<Program>>,
    /// For [`JoinKind::Inner`] and [`JoinKind::Semi`]: read the other side before a row of its
    /// own is asked for. 17.11 goes by the costs there; for the others the kind says it.
    pub other_first: bool,
}

/// How many partners of one row a semijoin or an antijoin asks about at first. A row that has
/// none among these asks about twice as many next: one that has thousands is mostly done
/// with the first, and none of the others has to be joined for it.
const FIRST: usize = 16;

/// How many rows go by between two looks at the cancel, where nothing else looks.
const STEPS: usize = 1 << 14;

/// Where the join is among the own rows in hand.
#[derive(Debug, Clone, Copy, Default)]
struct At {
    /// Which of the rows in hand.
    n: usize,
    /// Its next partner by the keys.
    next: Option<usize>,
    /// It has had one for which the condition is true.
    matched: bool,
    /// How many more of them are asked about at once.
    quota: usize,
}

/// See the file's own words.
#[derive(Debug)]
pub struct HashJoin {
    join: Arc<Hashed>,
    other: Box<dyn Source>,
    keys: Keys,
    table: HashTable,
    evaluator: Evaluator,
    /// The table has all rows.
    built: bool,
    /// Which rows of the table have had a partner, when those that had none are shown.
    met: List<bool>,
    /// The first row of the table that was not looked at for this.
    left: usize,

    /// The own batch whose pairs are not all given.
    hand: Option<Batch>,
    /// Its rows.
    rows: List<u16>,
    /// The newest partner of each by the keys.
    newest: List<Option<usize>>,
    at: At,
    /// The pairs in work: the own row's number in its batch, and the other's in the table.
    pairs: List<(usize, usize)>,
}

impl HashJoin {
    /// A join whose other side is pulled from `other` and kept in `account`, its own.
    pub fn new(
        join: Arc<Hashed>,
        other: Box<dyn Source>,
        account: &Arc<dyn Account>,
    ) -> Result<HashJoin, ExecError> {
        let count = join.types.len();
        if count == 0 || join.own.at.len() != count || join.other.at.len() != count {
            return Err(ExecError::Internal("a hash join without its keys"));
        }
        let keys = || {
            let types = join.types.iter().map(|ty| (*ty, Direction::ASC));
            Keys::new(types, account)
        };
        let at = List::of(join.other.at.iter().copied(), account)?;
        let rows = RowStore::new(join.other.forms.iter().copied(), account)?;
        Ok(HashJoin {
            table: HashTable::new(rows, keys()?, at, Nulls::Never, account)?,
            keys: keys()?,
            join,
            other,
            evaluator: Evaluator::new(),
            built: false,
            met: List::new(account),
            left: 0,
            hand: None,
            rows: List::new(account),
            newest: List::new(account),
            at: At::default(),
            pairs: List::new(account),
        })
    }

    /// The table's first row is no row of the other side but the NULLs that stand for one, when
    /// they are ever shown. Its keys are NULL, so nothing finds it.
    fn first(&self) -> usize {
        usize::from(self.join.kind.fills_other())
    }

    /// The other side has no row that can be a partner or is shown.
    fn is_empty(&self) -> bool {
        self.table.rows().len() == self.first()
    }

    /// Read the other side.
    fn build(&mut self, cx: &Context) -> Result<(), ExecError> {
        if self.join.kind.fills_other() {
            let nulls = nulls(&self.join.other.forms, cx)?;
            self.table.add(cx, &Batch::new(1, nulls)?)?;
        }
        while let Some(batch) = self.other.next(cx)? {
            self.add(cx, &batch)?;
        }
        if self.join.kind.keeps_other() {
            let count = self.table.rows().len();
            self.met.extend(std::iter::repeat_n(false, count))?;
        }
        self.left = self.first().min(self.met.len());
        self.built = true;
        Ok(())
    }

    /// Keep these rows of the other side, or none of them.
    fn add(&mut self, cx: &Context, batch: &Batch) -> Result<(), ExecError> {
        let side = Side {
            columns: batch.columns(),
            at: &self.join.other.at,
        };
        if !self.join.kind.keeps_other() {
            // One with a NULL key is never a partner and never shown.
            let mut whole = List::new(&cx.account);
            whole.room(batch.count())?;
            for row in batch.rows() {
                if !self.keys.has_null(side, usize::from(row))? {
                    whole.push(row)?;
                }
            }
            if whole.len() < batch.count() {
                return self
                    .table
                    .add(cx, &batch.clone().select(whole)?)
                    .map(|_| ());
            }
        }
        self.table.add(cx, batch).map(|_| ())
    }

    fn row(&self, n: usize) -> At {
        At {
            n,
            next: self.newest.get(n).copied().flatten(),
            matched: false,
            quota: FIRST,
        }
    }

    /// The pairs from `at` on, `limit` of them at most, and where the next begin. Behind the last
    /// partner of a row stands a pair with the NULLs, when it may need them.
    fn gather(&mut self, mut at: At, limit: usize) -> Result<At, ExecError> {
        let kind = self.join.kind;
        self.pairs.truncate(0);
        while let Some(row) = self.rows.get(at.n).copied().map(usize::from) {
            let mut quota = if kind.is_test() { at.quota } else { usize::MAX };
            while let Some(partner) = at.next {
                if self.pairs.len() == limit || quota == 0 {
                    return Ok(at);
                }
                self.pairs.push((row, partner))?;
                quota -= 1;
                at.next = self.table.older(partner);
                at.matched |= self.join.condition.is_none();
            }
            if kind.fills_other() && !at.matched {
                if self.pairs.len() == limit {
                    return Ok(at);
                }
                self.pairs.push((row, 0))?;
            }
            at = self.row(at.n + 1);
        }
        Ok(at)
    }

    /// The pairs as rows: the columns of `batch`, and the other side's behind them.
    fn joined(&self, cx: &Context, batch: &Batch) -> Result<Batch, ExecError> {
        let mut columns = List::new(&cx.account);
        columns.room(self.join.own.forms.len() + self.join.other.forms.len())?;
        for column in batch.columns() {
            let mut own = Vector::new(column.form(), 0, &cx.account)?;
            own.append(column, self.pairs.iter().map(|pair| pair.0))?;
            columns.push(Arc::new(own))?;
        }
        let partners = self.pairs.iter().map(|pair| pair.1);
        let other = self.table.rows().take(partners, &cx.account)?;
        columns.extend(other.iter().map(Arc::clone))?;
        Batch::new(self.pairs.len(), columns)
    }

    /// The pairs for which the condition is true, by their place, the first that has an error,
    /// and that error. `joined` are the pairs as rows.
    fn asked(
        &mut self,
        cx: &Context,
        condition: &Program,
        joined: &Batch,
    ) -> Result<(List<u16>, usize, Option<ExecError>), ExecError> {
        let mut real = List::new(&cx.account);
        real.room(joined.len())?;
        for (place, pair) in joined.rows().zip(self.pairs.iter()) {
            if pair.1 >= self.first() {
                real.push(place)?;
            }
        }
        let real = joined.clone().select(real)?;
        let done = self.evaluator.run(condition, &real, cx)?;
        let (end, fault) = match done.fault {
            Some(fault) => (fault.row, Some(fault.error)),
            None => (joined.len(), None),
        };
        Ok((done.rows, end, fault))
    }

    /// The next rows of the batch in hand, so many pairs at most. Nothing has changed when it is
    /// refused memory.
    fn pairs(&mut self, cx: &Context, hand: &Batch, limit: usize) -> Result<Given, ExecError> {
        let from = self.at;
        let mut at = self.gather(from, limit)?;
        let mut batch = self.joined(cx, hand)?;
        let mut fault = None;
        if let Some(condition) = self.join.condition.clone() {
            let (true_for, end, error) = self.asked(cx, &condition, &batch)?;
            let mut shown = List::new(&cx.account);
            shown.room(end)?;
            let mut true_for = true_for.iter().peekable();
            let own = |n: usize| self.rows.get(n).copied().map(usize::from);
            // The row that the pairs are of, and whether it has a partner.
            let (mut row, mut matched) = (own(from.n), from.matched);
            for (place, pair) in (0u16..).zip(self.pairs.iter().take(end)) {
                if row != Some(pair.0) {
                    (row, matched) = (Some(pair.0), false);
                }
                let is_true = if pair.1 < self.first() {
                    !matched
                } else {
                    let is_true = true_for.next_if_eq(&&place).is_some();
                    matched |= is_true;
                    is_true
                };
                if is_true {
                    shown.push(place)?;
                }
            }
            if row == own(at.n) {
                at.matched = matched;
            }
            batch = batch.select(shown)?;
            fault = error;
        }
        // From here on nothing asks for memory.
        if self.join.kind.keeps_other() {
            for place in batch.rows() {
                self.met[self.pairs[usize::from(place)].1] = true;
            }
        }
        self.at = at;
        Ok(Given {
            batch: Some(batch),
            more: fault.is_none() && at.n < self.rows.len(),
            fault,
            enough: false,
        })
    }

    /// The own rows in hand that have a partner, or those that have none.
    fn tested(&mut self, cx: &Context, hand: &Batch, limit: usize) -> Result<Given, ExecError> {
        let semi = self.join.kind == JoinKind::Semi;
        let mut shown = List::new(&cx.account);
        shown.room(self.rows.len())?;
        let Some(condition) = self.join.condition.clone() else {
            for (row, newest) in self.rows.iter().zip(self.newest.iter()) {
                if newest.is_some() == semi {
                    shown.push(*row)?;
                }
            }
            return Ok(Given {
                batch: Some(hand.clone().select(shown)?),
                ..Given::default()
            });
        };
        let mut at = self.at;
        let mut fault = None;
        while at.n < self.rows.len() && fault.is_none() {
            cx.interrupted()?;
            let mut n = at.n;
            at = self.gather(at, limit)?;
            let joined = self.joined(cx, hand)?;
            let (true_for, end, mut error) = self.asked(cx, &condition, &joined)?;
            let mut true_for = true_for.iter().map(|place| usize::from(*place)).peekable();
            let mut pairs = self.pairs.iter().map(|pair| pair.0).peekable();
            let mut behind = 0;
            // Each row whose pairs are all among these, and the one behind them, which has more.
            while let Some(row) = self.rows.get(n).filter(|_| n <= at.n).copied() {
                while pairs.next_if_eq(&usize::from(row)).is_some() {
                    behind += 1;
                }
                let matched = true_for.peek().is_some_and(|place| *place < behind);
                while true_for.next_if(|place| *place < behind).is_some() {}
                // Nothing behind this row was asked about.
                let last = n == at.n || end < behind;
                if last && !matched {
                    if end < behind {
                        fault = error.take();
                    } else {
                        at.quota = MAX_ROWS.min(at.quota * 2);
                    }
                    break;
                }
                if matched == semi {
                    shown.push(row)?;
                }
                n += 1;
                if last {
                    // J3: an error of a later pair of its is none.
                    at = self.row(n);
                    break;
                }
            }
        }
        Ok(Given {
            batch: Some(hand.clone().select(shown)?),
            fault,
            ..Given::default()
        })
    }

    /// The other side's rows without a partner, so many at most.
    fn unmet(&mut self, cx: &Context, limit: usize) -> Result<Given, ExecError> {
        let mut at = self.left;
        self.pairs.truncate(0);
        while at < self.met.len() && self.pairs.len() < limit {
            if !self.met[at] {
                self.pairs.push((0, at))?;
            }
            at += 1;
            if at.is_multiple_of(STEPS) {
                cx.interrupted()?;
            }
        }
        let nulls = Batch::new(1, nulls(&self.join.own.forms, cx)?)?;
        let batch = self.joined(cx, &nulls)?;
        self.left = at;
        Ok(Given {
            batch: Some(batch),
            more: at < self.met.len(),
            ..Given::default()
        })
    }

    /// The next rows, fewer when there is no memory for a whole batch of them.
    fn next(&mut self, cx: &Context) -> Result<Given, ExecError> {
        let hand = self.hand.take();
        let mut limit = cx.batch_rows.min(MAX_ROWS);
        let given = loop {
            let given = match &hand {
                None => self.unmet(cx, limit),
                Some(hand) if self.join.kind.is_test() => self.tested(cx, hand, limit),
                Some(hand) => self.pairs(cx, hand, limit),
            };
            match given {
                Err(ExecError::OutOfMemory { .. }) if limit > 1 => limit /= 2,
                given => break given?,
            }
        };
        self.hand = hand.filter(|_| given.more);
        Ok(given)
    }
}

/// A NULL for each column, as constants.
fn nulls(forms: &[Form], cx: &Context) -> Result<List<Arc<Vector>>, ExecError> {
    let mut columns = List::new(&cx.account);
    columns.room(forms.len())?;
    for form in forms {
        let mut null = Vector::new(*form, 1, &cx.account)?;
        null.set_all_null()?;
        columns.push(Arc::new(null.into_constant()?))?;
    }
    Ok(columns)
}

impl Operator for HashJoin {
    fn start(&mut self, cx: &Context) -> Result<Start, ExecError> {
        let kind = self.join.kind;
        let by_cost = matches!(kind, JoinKind::Inner | JoinKind::Semi);
        if kind.keeps_other() || by_cost && self.join.other_first {
            self.build(cx)?;
            if self.is_empty() && !kind.needs_none() {
                return Ok(Start::Enough);
            }
        }
        Ok(Start::Input)
    }

    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        if !self.built
            && let Err(error) = self.build(cx)
        {
            // Not a refusal of these rows: what was pulled is gone.
            return Ok(Given {
                fault: Some(error),
                ..Given::default()
            });
        }
        if self.is_empty() && !self.join.kind.needs_none() {
            return Ok(Given {
                enough: true,
                ..Given::default()
            });
        }
        batch.rows_into(&mut self.rows)?;
        let side = Side {
            columns: batch.columns(),
            at: &self.join.own.at,
        };
        let rows = batch.rows().map(usize::from);
        self.table.find(cx, side, rows, &mut self.newest)?;
        self.at = self.row(0);
        self.hand = Some(batch.clone());
        self.next(cx)
    }

    fn more(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.next(cx)
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        if self.left == self.met.len() {
            // No row that is kept for here, or none at all.
            return Ok(Given::default());
        }
        self.next(cx)
    }

    /// The other side is read again: whether it reads a parameter is not known here.
    fn reset(&mut self) {
        self.other.reset();
        self.table.clear();
        self.met.truncate(0);
        self.left = 0;
        self.built = false;
        self.hand = None;
    }
}
