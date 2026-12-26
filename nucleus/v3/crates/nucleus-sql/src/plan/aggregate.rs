//! GROUP BY, the aggregates and HAVING: card C-4e-1.
//!
//! What comes after the groups reads them as columns: each key's expression, wherever it stands,
//! and each aggregate, wherever it is called, is a column of the operator's ([`Grouped`]).

use std::collections::HashMap;
use std::sync::Arc;

use nucleus_exec::ExecError;
use nucleus_exec::Type;
use nucleus_exec::aggregates::aggregate;
use nucleus_exec::memory::List;
use nucleus_exec::ops::aggregate::{Aggregation, Call};
use nucleus_exec::pipeline::Operator;
use nucleus_exec::program::Program;

use super::build::{Build, Built, Layout};
use super::{Making, Step, unsupported};
use crate::lower::typed;
use crate::statement::{Held, OrderKey, Pairs, Rte};
use crate::{BoundQuery, BoundSelect, Expr, Head};

/// The step: the outputs of a program, the keys first, and the calls over them.
#[derive(Debug)]
pub struct Aggregate {
    program: Arc<Program>,
    keys: List<Type>,
    calls: List<Call>,
}

impl Aggregate {
    pub(super) fn operator(&self, making: &Making<'_>) -> Result<Box<dyn Operator>, ExecError> {
        let program = Arc::clone(&self.program);
        let made = Aggregation::new(program, &self.keys, &self.calls, &making.account())?;
        Ok(Box::new(made))
    }
}

/// What the columns of grouped rows are: the keys, then the aggregates.
#[derive(Debug, Default)]
pub(super) struct Grouped<'s> {
    keys: Vec<&'s Expr>,
    /// By the address of the call: a statement's nodes stand still while its plan is built.
    aggregates: HashMap<*const Expr, usize>,
}

impl Grouped<'_> {
    /// The column that has the value of this expression. The greatest that is a key is the key, as
    /// the binder's grouping check has it: a lowering asks for an expression before its parts.
    pub(super) fn column(&self, table: &[Rte], expr: &Expr, held: Held<'_>) -> Option<usize> {
        if let Some(column) = self.aggregates.get(&std::ptr::from_ref(expr)) {
            return Some(*column);
        }
        let same = |key: &&Expr| Pairs::new(table).same(expr, held, key);
        self.keys.iter().position(same)
    }
}

fn is_aggregate(expr: &Expr, level: usize) -> bool {
    matches!(expr.head(), Head::Func(call) if call.aggregate && call.level == level)
}

/// The groups of these rows, for which HAVING is true. What comes after reads the keys and the
/// aggregates as columns; `ordered` is the query whose ORDER BY is evaluated over them.
pub(super) fn grouped<'s>(
    build: &mut Build<'_, 's>,
    select: &'s BoundSelect,
    ordered: Option<&'s BoundQuery>,
    mut built: Built,
) -> Result<Built, ExecError> {
    let cx = build.planner.cx;
    // In PG 17's order, by which one of two that raise for a row is the first: the select list,
    // ORDER BY, HAVING.
    let items = select.select_list.iter().map(|item| &item.expr);
    let order = ordered.into_iter().flat_map(|query| &query.order_by);
    let order = order.filter_map(|key| match &key.key {
        OrderKey::Expr(expr) => Some(expr),
        OrderKey::SelectItem { .. } => None,
    });
    // The keys too: one that is an item at the item's place, the others behind.
    let table = &build.statement.range_table;
    let before: Vec<&'s Expr> = items.clone().chain(order.clone()).collect();
    let mut keys: Vec<(usize, &'s Expr)> = Vec::new();
    for key in select.group_keys() {
        cx.interrupted()?;
        let place = before.iter().position(|expr| expr.same_as(key, table));
        keys.push((place.unwrap_or(before.len()), key));
    }
    keys.sort_by_key(|(place, _)| *place);
    let keys: Vec<&'s Expr> = keys.into_iter().map(|(_, key)| key).collect();
    let mut found: Vec<&'s Expr> = Vec::new();
    for root in items.chain(order).chain(&select.having) {
        cx.interrupted()?;
        let mut nodes = vec![root];
        while let Some(expr) = nodes.pop() {
            if is_aggregate(expr, select.level) {
                found.push(expr);
            } else {
                nodes.extend(expr.args().iter().rev());
            }
        }
    }

    let mut outputs = keys.clone();
    let mut grouped = Grouped {
        keys,
        aggregates: HashMap::new(),
    };
    let mut calls = List::new(&cx.account);
    let mut kept: Vec<&'s Expr> = Vec::new();
    for expr in found {
        cx.interrupted()?;
        // One that is written twice is computed once, as in PG 17, but for a volatile argument.
        let table = &build.statement.range_table;
        if let Some(at) = kept.iter().position(|kept| kept.same_as(expr, table))
            && !build
                .program(&built.layout, &[], &expr.args().iter().collect::<Vec<_>>())?
                .is_volatile()
        {
            grouped.aggregates.insert(expr, grouped.keys.len() + at);
            continue;
        }
        let Head::Func(head) = expr.head() else {
            return Err(ExecError::Internal("an aggregate that is no call"));
        };
        let oid = head.function.id.0;
        let found = u32::try_from(oid).ok().and_then(aggregate);
        let found = found.ok_or_else(|| unsupported(&format!("the aggregate with OID {oid}")))?;
        let argument = match expr.args() {
            [] => None,
            [argument] => {
                outputs.push(argument);
                Some((outputs.len() - 1, typed(argument)))
            }
            _ => return Err(unsupported("an aggregate with more than one argument")),
        };
        calls.push(Call {
            aggregate: found,
            argument,
            filter: None,
            distinct: head.distinct,
        })?;
        grouped
            .aggregates
            .insert(expr, grouped.keys.len() + kept.len());
        kept.push(expr);
    }

    let step = Aggregate {
        program: Arc::new(build.program(&built.layout, &[], &outputs)?),
        keys: List::of(
            outputs[..grouped.keys.len()].iter().map(|key| typed(key)),
            &cx.account,
        )?,
        calls,
    };
    built.node.steps.push(Step::Aggregate(step))?;
    built.layout.clear();
    if let Some(having) = &select.having {
        let mut aggregates = false;
        having.for_each(&mut |expr| aggregates |= is_aggregate(expr, select.level));
        if having.var_level == Expr::NO_LEVEL && !aggregates {
            // One value for the run, but for a volatile call: it reads no group.
            let program = Arc::new(build.program(&Layout::new(), &[having], &[])?);
            let volatile = program.is_volatile();
            let step = if volatile { Step::Filter } else { Step::Once };
            built.node.steps.push(step(program))?;
            build.grouped = grouped;
        } else {
            build.grouped = grouped;
            let program = build.program(&built.layout, &[having], &[])?;
            built.node.steps.push(Step::Filter(Arc::new(program)))?;
        }
    } else {
        build.grouped = grouped;
    }
    Ok(built)
}
