//! The plan of a bound statement, as it is written (H1).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nucleus_exec::functions::Function;
use nucleus_exec::memory::List;
use nucleus_exec::program::Program;
use nucleus_exec::{Context, ExecError};

use super::aggregate::Grouped;
use super::{Node, Origin, Plan, Step, aggregate, join, modify, set, sort, unsupported};
use crate::catalog::RelationKind;
use crate::lower::{Lowering, lower_over};
use crate::statement::{BoundValues, Held};
use crate::{BoundQuery, BoundSelect, BoundStatement, Catalog, Expr, Head, RteKind, SetExpr};

/// What a plan is built with.
#[derive(Clone, Copy)]
pub struct Planner<'a> {
    /// The catalog, for the types' input and output functions.
    pub catalog: &'a dyn Catalog,
    /// The functions, [`nucleus_exec::functions::function`] but in a test.
    pub functions: &'a dyn Fn(u32) -> Option<&'static Function>,
    /// The account pays for the plan as long as there is one, so a plan that is kept has an
    /// account that is kept; a cancel ends the building; the settings are what the text of a
    /// constant is read by. The parameters are not looked at.
    pub cx: &'a Context,
}

impl Planner<'_> {
    /// The plan of a statement. An error here is the statement's: nothing of it has run.
    pub fn plan(&self, statement: &BoundStatement) -> Result<Plan, ExecError> {
        let mut build = Build {
            planner: *self,
            statement,
            read: BTreeMap::new(),
            volatile: false,
            grouped: Grouped::default(),
        };
        statement.for_each_expr(&mut |expr| {
            if let Head::Column { rte, attno, .. } = expr.head() {
                build.read.entry(*rte).or_default().insert(*attno);
            }
        });
        let changes =
            statement.insert.is_some() || statement.update.is_some() || statement.delete.is_some();
        let built = match &statement.query {
            Some(query) if !changes => build.query(query)?,
            _ => modify::changed(&mut build, statement)?,
        };
        Ok(Plan {
            root: built.node,
            volatile: build.volatile,
        })
    }
}

/// Where the columns of the range table's entries stand in the rows, by entry and attribute
/// number.
pub(super) type Layout = BTreeMap<(usize, u16), usize>;

/// Rows, and what their columns are. After a select list they are its items, and no column of
/// an entry: the layout is empty until the rows are an entry's themselves.
#[derive(Debug)]
pub(super) struct Built {
    pub(super) node: Node,
    pub(super) layout: Layout,
}

/// One statement's building.
pub(super) struct Build<'a, 's> {
    pub(super) planner: Planner<'a>,
    pub(super) statement: &'s BoundStatement,
    /// The columns that the statement names, of each entry.
    pub(super) read: BTreeMap<usize, BTreeSet<u16>>,
    volatile: bool,
    /// What the rows in hand are the groups of: between the grouping of a SELECT and its end.
    pub(super) grouped: Grouped<'s>,
}

impl<'s> Build<'_, 's> {
    /// The program of these conditions and outputs over rows of this layout. Every program of a
    /// plan is made here, for H5 to know of all.
    pub(super) fn program(
        &mut self,
        layout: &Layout,
        conditions: &[&Expr],
        outputs: &[&Expr],
    ) -> Result<Program, ExecError> {
        let input = Lowering {
            catalog: self.planner.catalog,
            column: &|rte, attno| layout.get(&(rte, attno)).copied(),
            functions: self.planner.functions,
            cx: self.planner.cx,
        };
        let (grouped, table) = (&self.grouped, &self.statement.range_table);
        let column = |expr: &Expr, held: Held<'_>| grouped.column(table, expr, held);
        let program = lower_over(input, &column, conditions, outputs)?;
        self.volatile |= program.is_volatile();
        Ok(program)
    }

    fn node(&self, origin: Origin) -> Node {
        Node {
            origin,
            steps: List::new(&self.planner.cx.account),
        }
    }

    /// Rows that are written in the statement.
    fn written(&self, rows: List<Program>) -> Built {
        Built {
            node: self.node(Origin::Values(Arc::new(rows))),
            layout: Layout::new(),
        }
    }

    /// The rows of a query. A query in parentheses is the same query to PG 17, whose grammar puts
    /// the outer clauses into it: `(q LIMIT 3) OFFSET 1` is `q LIMIT 3 OFFSET 1`.
    pub(super) fn query(&mut self, query: &'s BoundQuery) -> Result<Built, ExecError> {
        let (mut offset, mut limit) = (query.offset.as_ref(), query.limit.as_ref());
        let (mut inner, mut ordered, mut ties, mut locks) = (query, query, false, false);
        let mut built = loop {
            self.planner.cx.interrupted()?;
            offset = offset.or(inner.offset.as_ref());
            limit = limit.or(inner.limit.as_ref());
            ties |= inner.with_ties;
            locks |= !inner.locks.is_empty();
            if ordered.order_by.is_empty() {
                ordered = inner;
            }
            if locks {
                return Err(unsupported("FOR UPDATE and FOR SHARE"));
            }
            let sorts = ties || !ordered.order_by.is_empty();
            let built = match &inner.body {
                SetExpr::Query(query) => {
                    inner = query;
                    continue;
                }
                SetExpr::Select(select) => {
                    break self.select(select, sorts.then_some(ordered))?;
                }
                SetExpr::Values(values) => self.values(values)?,
                SetExpr::SetOperation { first, rest, .. } => set::combined(self, first, rest)?,
            };
            break if sorts {
                sort::sorted(self, ordered, None, built)?
            } else {
                built
            };
        };
        if offset.is_some() || limit.is_some() {
            let mut number = |expr: Option<&Expr>| {
                expr.map(|expr| self.program(&Layout::new(), &[], &[expr]).map(Arc::new))
                    .transpose()
            };
            let (offset, count) = (number(offset)?, number(limit)?);
            built.node.steps.push(Step::Limit { offset, count })?;
        }
        Ok(built)
    }

    fn select(
        &mut self,
        select: &'s BoundSelect,
        ordered: Option<&'s BoundQuery>,
    ) -> Result<Built, ExecError> {
        let mut built = match select.from.as_slice() {
            [] => {
                let row = self.program(&Layout::new(), &[], &[])?;
                self.written(List::of([row], &self.planner.cx.account)?)
            }
            [from] if from.joins.is_empty() => self.entry(from.base)?,
            from => join::joined(self, from)?,
        };
        if let Some(condition) = &select.where_clause {
            let program = Arc::new(self.program(&built.layout, &[condition], &[])?);
            // Without a column and a volatile call it is one value for the run.
            let once = condition.var_level == Expr::NO_LEVEL && !program.is_volatile();
            let step = if once { Step::Once } else { Step::Filter };
            built.node.steps.push(step(program))?;
        }
        if select.has_aggregate || !select.group_by.is_empty() || select.having.is_some() {
            built = aggregate::grouped(self, select, ordered, built)?;
        }
        if select.distinct || ordered.is_some() {
            // DISTINCT without ORDER BY has no query to name, and no key.
            let query = ordered.or(self.statement.query.as_ref());
            let query = query.ok_or(ExecError::Internal("a SELECT without a query"))?;
            let sorted = sort::sorted(self, query, Some(select), built);
            self.grouped = Grouped::default();
            return sorted;
        }
        let outputs: Vec<&Expr> = select.select_list.iter().map(|item| &item.expr).collect();
        let program = self.program(&built.layout, &[], &outputs)?;
        built.node.steps.push(Step::Project(Arc::new(program)))?;
        built.layout.clear();
        self.grouped = Grouped::default();
        Ok(built)
    }

    fn values(&mut self, values: &'s BoundValues) -> Result<Built, ExecError> {
        let mut rows = List::new(&self.planner.cx.account);
        for row in &values.rows {
            let outputs: Vec<&Expr> = row.iter().collect();
            rows.push(self.program(&Layout::new(), &[], &outputs)?)?;
        }
        Ok(self.written(rows))
    }

    /// The rows of an entry of the range table. Of a table only the columns that the statement
    /// names are read.
    pub(super) fn entry(&mut self, rte: usize) -> Result<Built, ExecError> {
        let entry = self.statement.range_table.get(rte);
        let entry = entry.ok_or(ExecError::Internal("no such entry of the range table"))?;
        match &entry.kind {
            RteKind::Relation {
                id,
                kind: RelationKind::Table,
                ..
            } => {
                let columns = self.read.get(&rte).into_iter().flatten();
                let columns: Vec<u16> = columns.copied().collect();
                let place = |(place, attno): (usize, &u16)| ((rte, *attno), place);
                let layout = columns.iter().enumerate().map(place).collect();
                let relation = id.0;
                let node = self.node(Origin::Scan { relation, columns });
                Ok(Built { node, layout })
            }
            RteKind::Relation { .. } => Err(unsupported("a relation that is no table")),
            RteKind::Subquery { query } => {
                let mut built = self.query(query)?;
                let column = |(place, attno)| ((rte, attno), place);
                let attnos = entry.columns.iter().map(|column| column.attno);
                built.layout = attnos.enumerate().map(column).collect();
                Ok(built)
            }
            RteKind::Join { .. } | RteKind::Values | RteKind::Excluded { .. } => {
                Err(ExecError::Internal("an entry without rows of its own"))
            }
        }
    }
}
