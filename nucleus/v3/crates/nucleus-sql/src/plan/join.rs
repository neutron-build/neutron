//! Joins: cards C-4c-1 (hash) and C-4d-1 (nested loop, merge).
//!
//! Each join as it is written (H1): the left side's rows go through it and the right side is
//! kept, whatever their sizes. A hash join needs an equality of the two sides, `l = r` of its
//! own ON or USING; the conditions of a WHERE are not looked at. Without one it is 0A000 until
//! card C-4d-1.

use std::collections::BTreeMap;
use std::sync::Arc;

use nucleus_exec::keys::{Direction, Keys};
use nucleus_exec::memory::List;
use nucleus_exec::ops::hash_join::{HashJoin, Hashed, JoinKind as Kind, Shape};
use nucleus_exec::pipeline::Operator;
use nucleus_exec::{ExecError, Form, Type};

use super::build::{Build, Built, Layout};
use super::{Making, Node, Step, unsupported};
use crate::catalog::PgType;
use crate::catalog::{AccessMethod, CastContext, Catalog};
use crate::lower::typed;
use crate::statement::{
    CastHead, CastMethod, Clause, CoercionContext, FromItem, Join as Written, JoinKind, OpHead,
    Rte, RteColumn, UsingColumn, UsingCopy,
};
use crate::{Expr, Head, RteKind};

/// The step: a hash join, and the pipeline of the side that it keeps.
#[derive(Debug)]
pub struct Join {
    hashed: Arc<Hashed>,
    other: Box<Node>,
}

impl Join {
    pub(super) fn operator(&self, making: &Making<'_>) -> Result<Box<dyn Operator>, ExecError> {
        let other = Box::new(making.pipeline(&self.other)?);
        let account = making.account();
        let join = HashJoin::new(Arc::clone(&self.hashed), other, &account)?;
        Ok(Box::new(join))
    }
}

/// The rows of one side of a join, or of a join, and the type of each of their columns. There may
/// be columns that the layout does not have: keys that were made for a join.
struct Rows {
    built: Built,
    types: Vec<Type>,
}

/// The two sides of an equality that a hash join can look up, the left side's first, and the
/// type of both.
struct Key {
    sides: [Expr; 2],
    ty: Type,
}

/// The rows of a FROM of several entries. [`Build::entry`] gives those of one, and the layout of
/// two is one after the other.
pub(super) fn joined(build: &mut Build<'_, '_>, from: &[FromItem]) -> Result<Built, ExecError> {
    let [item] = from else {
        return Err(without_equality());
    };
    // The joins stand in the order they were bound, so the sides of each are there before it.
    let mut made: BTreeMap<usize, Rows> = BTreeMap::new();
    let mut last = item.base;
    for join in &item.joins {
        build.planner.cx.interrupted()?;
        let entry = build.statement.range_table.get(join.rte);
        let Some(RteKind::Join {
            kind,
            left,
            right,
            using,
        }) = entry.map(|entry| &entry.kind)
        else {
            return Err(ExecError::Internal("a join that is no join's entry"));
        };
        let mut side = |rte: usize| match made.remove(&rte) {
            Some(rows) => Ok(rows),
            None => entry_rows(build, rte),
        };
        let sides = [side(*left)?, side(*right)?];
        let mut rows = pair(build, *kind, join, sides)?;
        merge(build, (join.rte, *kind), using, &mut rows)?;
        made.insert(join.rte, rows);
        last = join.rte;
    }
    let rows = made.remove(&last);
    rows.map(|rows| rows.built)
        .ok_or(ExecError::Internal("a FROM without its join"))
}

fn without_equality() -> ExecError {
    unsupported("a join without an equality of its two sides")
}

/// The rows of an entry that is no join.
fn entry_rows(build: &mut Build<'_, '_>, rte: usize) -> Result<Rows, ExecError> {
    let built = build.entry(rte)?;
    let columns = in_order(build, &built.layout)?;
    let types = columns.iter().map(typed).collect();
    Ok(Rows { built, types })
}

/// A reference to each column of a layout, by its place.
fn in_order(build: &Build<'_, '_>, layout: &Layout) -> Result<Vec<Expr>, ExecError> {
    let mut places: Vec<_> = layout
        .iter()
        .map(|(column, place)| (place, column))
        .collect();
    places.sort_unstable();
    let column = |(_, (rte, attno)): (&usize, &(usize, u16))| column(build, *rte, *attno);
    places.into_iter().map(column).collect()
}

/// A reference to a column of an entry. Of a join's it is a common column ([`merge`]).
fn column(build: &Build<'_, '_>, rte: usize, attno: u16) -> Result<Expr, ExecError> {
    let missing = ExecError::Internal("a column that its entry does not have");
    let entry = build.statement.range_table.get(rte);
    let entry = entry.ok_or(ExecError::Internal("no such entry of the range table"))?;
    let mut columns = common(entry).iter();
    let column = columns.find(|column| column.attno == attno);
    let column = column.ok_or(missing)?;
    let (ty, name) = (column.r#type, column.name.clone());
    Ok(Expr::column(
        ty,
        rte,
        attno,
        name,
        Clause::JoinOn,
        entry.level,
    ))
}

/// The columns that an entry has itself: a join has its common ones, which stand first.
fn common(entry: &Rte) -> &[RteColumn] {
    match &entry.kind {
        RteKind::Join { using, .. } => entry.columns.get(..using.len()).unwrap_or_default(),
        _ => &entry.columns,
    }
}

/// One join of two sides.
fn pair(
    build: &mut Build<'_, '_>,
    kind: JoinKind,
    join: &Written,
    [mut left, mut right]: [Rows; 2],
) -> Result<Rows, ExecError> {
    let kind = match kind {
        JoinKind::Inner | JoinKind::Cross => Kind::Inner,
        JoinKind::Left => Kind::Left,
        JoinKind::Right => Kind::Right,
        JoinKind::Full => Kind::Full,
    };
    let (mut keys, mut conditions) = (Vec::new(), Vec::new());
    for part in join.using.iter().chain(&join.on).flat_map(parts) {
        match key(build, part, [&left.built.layout, &right.built.layout])? {
            Some(key) => keys.push(key),
            None => conditions.push(part),
        }
    }
    if keys.is_empty() {
        return Err(without_equality());
    }
    let own = place(build, &mut left, keys.iter().map(|key| &key.sides[0]))?;
    let other = place(build, &mut right, keys.iter().map(|key| &key.sides[1]))?;
    let account = &build.planner.cx.account;
    let shape = |types: &[Type], at: Vec<usize>| {
        let mut forms = List::new(account);
        for ty in types {
            forms.push(form(*ty)?)?;
        }
        let at = List::of(at, account)?;
        Ok::<_, ExecError>(Shape { forms, at })
    };
    let (own, other) = (shape(&left.types, own)?, shape(&right.types, other)?);
    let types = List::of(keys.iter().map(|key| key.ty), account)?;
    let behind = left.types.len();
    let columns = right.built.layout.iter();
    let mut built = left.built;
    built
        .layout
        .extend(columns.map(|(column, place)| (*column, behind + place)));
    let condition = if conditions.is_empty() {
        None
    } else {
        Some(Arc::new(build.program(&built.layout, &conditions, &[])?))
    };
    let hashed = Arc::new(Hashed {
        kind,
        types,
        own,
        other,
        condition,
        // The costs are card C-3-4's. A scan gives its first row for nothing, so 17.11 asks the
        // left side for one before it reads the right one.
        other_first: false,
    });
    let other = Box::new(right.built.node);
    built.node.steps.push(Step::Join(Join { hashed, other }))?;
    left.types.extend(right.types);
    Ok(Rows {
        built,
        types: left.types,
    })
}

fn form(ty: Type) -> Result<Form, ExecError> {
    let refused = || unsupported(&format!("values of the type with OID {}", ty.oid));
    ty.form().ok_or_else(refused)
}

/// The conditions of an ON, at the ANDs that were written. A BETWEEN is an AND too, whose
/// second half reads the operand of the first ([`Head::Operand`]), and stays whole.
fn parts(on: &Expr) -> Vec<&Expr> {
    let (mut found, mut left) = (Vec::new(), vec![on]);
    while let Some(expr) = left.pop() {
        if matches!(expr.head(), Head::And) && !expr.args().iter().any(reads_operand) {
            left.extend(expr.args().iter().rev());
        } else {
            found.push(expr);
        }
    }
    found
}

/// Whether the operand of the node above is read here: by an [`Head::Operand`] with no other
/// node between that has one.
fn reads_operand(expr: &Expr) -> bool {
    let mut left = vec![expr];
    while let Some(expr) = left.pop() {
        match expr.head() {
            Head::Operand => return true,
            Head::And | Head::Or => {}
            Head::Case { has_operand, .. } if *has_operand => {}
            _ => left.extend(expr.args()),
        }
    }
    false
}

/// The equality that a condition is, when each of its operands reads one side and not the same,
/// neither calls a volatile function (17.11 asks such a one for each pair), and the values
/// that are the same by [`Keys`] are those for which it is true.
fn key(
    build: &mut Build<'_, '_>,
    condition: &Expr,
    sides: [&Layout; 2],
) -> Result<Option<Key>, ExecError> {
    let (Head::Op(op), [a, b]) = (condition.head(), condition.args()) else {
        return Ok(None);
    };
    let (a, b) = match (side(a, sides), side(b, sides)) {
        (Some(0), Some(1)) => (a, b),
        (Some(1), Some(0)) => (b, a),
        _ => return Ok(None),
    };
    let Some(ty) = equality(build.planner.catalog, op, a.ty(), b.ty()) else {
        return Ok(None);
    };
    match Keys::new(
        [(Type::of(ty.oid), Direction::ASC)],
        &build.planner.cx.account,
    ) {
        Ok(_) => {}
        // jsonb has no order there yet.
        Err(ExecError::NotSupported(_)) => return Ok(None),
        Err(error) => return Err(error),
    }
    let mut converted = [a.clone(), b.clone()];
    for (expr, layout) in converted.iter_mut().zip(sides) {
        *expr = convert(build.planner.catalog, expr.clone(), ty)?;
        if build.program(layout, &[], &[expr])?.is_volatile() {
            return Ok(None);
        }
    }
    let ty = typed(&converted[0]);
    Ok(Some(Key {
        sides: converted,
        ty,
    }))
}

/// Which of the two sides an expression reads, when it reads one of them and nothing else.
fn side(expr: &Expr, sides: [&Layout; 2]) -> Option<usize> {
    let mut reads = [false; 2];
    let mut other = false;
    expr.for_each(&mut |expr| {
        other |= !expr.subqueries().is_empty();
        if let Head::Column { rte, attno, .. } = expr.head() {
            let found = sides
                .iter()
                .position(|side| side.contains_key(&(*rte, *attno)));
            match found {
                Some(side) => reads[side] = true,
                None => other = true,
            }
        }
    });
    match (reads, other) {
        ([true, false], false) => Some(0),
        ([false, true], false) => Some(1),
        _ => None,
    }
}

/// The type whose values this operator compares as [`Keys`] does: that of both operands, when it
/// is the equality of the type; of two types of one hash family the one that the other is
/// converted to without a word, as int4 to int8, which loses nothing.
fn equality(catalog: &dyn Catalog, op: &OpHead, a: PgType, b: PgType) -> Option<PgType> {
    if a.oid == b.oid {
        let equality = catalog.type_of(a.oid)?.equality?;
        return (equality.id == op.function.id).then_some(a);
    }
    let families = catalog.type_families(a.oid);
    let mut families = families.iter().filter(|f| f.method == AccessMethod::Hash);
    families.find(|family| {
        let mut members = catalog.family_operators(family.id, a.oid, b.oid);
        members.extend(catalog.family_operators(family.id, b.oid, a.oid));
        members
            .iter()
            .any(|member| member.function.id == op.function.id)
    })?;
    let converts = |from: PgType, to: PgType| {
        let cast = catalog.cast(from.oid, to.oid);
        cast.is_some_and(|cast| cast.context == CastContext::Implicit)
    };
    [(a, b), (b, a)]
        .into_iter()
        .find(|(from, to)| converts(*from, *to))
        .map(|(_, to)| to)
}

/// An expression as one of this type, by the implicit cast.
fn convert(catalog: &dyn Catalog, expr: Expr, ty: PgType) -> Result<Expr, ExecError> {
    if expr.ty().oid == ty.oid {
        return Ok(expr);
    }
    let cast = catalog.cast(expr.ty().oid, ty.oid);
    let cast = cast.ok_or(ExecError::Internal("a conversion that the catalog lost"))?;
    let method = if cast.binary {
        CastMethod::Binary
    } else {
        CastMethod::Function
    };
    let head = Head::Cast(CastHead {
        method,
        function: cast.function,
        length: None,
        context: CoercionContext::Implicit,
    });
    Ok(Expr::node(ty, head, vec![expr], Vec::new()))
}

/// The place of each of these keys among a side's columns. Those that are no column of it are
/// evaluated for each of its rows and put behind the columns.
fn place<'k>(
    build: &mut Build<'_, '_>,
    rows: &mut Rows,
    keys: impl Iterator<Item = &'k Expr>,
) -> Result<Vec<usize>, ExecError> {
    let mut made: Vec<&Expr> = Vec::new();
    let columns = rows.built.layout.len();
    let mut places = Vec::new();
    for key in keys {
        // A relabelling changes no value.
        let mut value = key;
        while let (Head::Cast(cast), [arg]) = (value.head(), value.args())
            && matches!(cast.method, CastMethod::Binary | CastMethod::Relabel)
        {
            value = arg;
        }
        places.push(match value.head() {
            Head::Column { rte, attno, .. } => Ok((*rte, *attno)),
            _ => {
                made.push(key);
                Err(columns + made.len() - 1)
            }
        });
    }
    append(build, rows, &made)?;
    let lost = ExecError::Internal("a key without its column");
    let place = |place| match place {
        Ok(column) => rows.built.layout.get(&column).copied(),
        Err(made) => Some(made),
    };
    let places: Option<Vec<usize>> = places.into_iter().map(place).collect();
    places.ok_or(lost)
}

/// The columns of the layout alone, and the value of each of `exprs` behind them. Nothing when
/// there is no expression.
fn append(build: &mut Build<'_, '_>, rows: &mut Rows, exprs: &[&Expr]) -> Result<(), ExecError> {
    if exprs.is_empty() {
        return Ok(());
    }
    let columns = in_order(build, &rows.built.layout)?;
    let outputs: Vec<&Expr> = columns.iter().chain(exprs.iter().copied()).collect();
    let program = build.program(&rows.built.layout, &[], &outputs)?;
    let steps = &mut rows.built.node.steps;
    steps.push(Step::Project(Arc::new(program)))?;
    let mut places: Vec<&mut usize> = rows.built.layout.values_mut().collect();
    places.sort_unstable();
    for (place, new) in places.into_iter().zip(0..) {
        *place = new;
    }
    rows.types = outputs.into_iter().map(typed).collect();
    Ok(())
}

/// The merged columns of a USING or NATURAL join that something reads by the join's own entry:
/// a conversion or a COALESCE that a join around it takes for its own common column. Any other
/// is written out where it is read.
fn merge(
    build: &mut Build<'_, '_>,
    (rte, kind): (usize, JoinKind),
    using: &[UsingColumn],
    rows: &mut Rows,
) -> Result<(), ExecError> {
    let read = build.read.get(&rte).cloned().unwrap_or_default();
    for attno in read {
        let columns = build.statement.range_table.get(rte).map_or(&[][..], common);
        let mut named = columns.iter().zip(using).filter(|(c, _)| c.attno == attno);
        let (Some((merged, using)), None) = (named.next(), named.next()) else {
            // Two of one number, as every COALESCE has 0: which is meant, the plan does not see.
            return Err(unsupported(
                "several common columns of a join inside a join",
            ));
        };
        let ty = merged.r#type;
        let is = |copy: &UsingCopy| copy_type(build, copy, &using.name) == Some(ty);
        // As the binder chose (docs/C-2-binder.md §2.4): an inner join reads the one that is no
        // conversion. The one that is not read may have no column: nothing asked for it.
        let reads = match kind {
            JoinKind::Full => vec![&using.left, &using.right],
            JoinKind::Right => vec![&using.right],
            JoinKind::Inner if !is(&using.left) && is(&using.right) => vec![&using.right],
            _ => vec![&using.left],
        };
        let mut values = Vec::new();
        for of in reads {
            let one = copy(build, &rows.built.layout, of, &using.name)?;
            let one = one.ok_or(ExecError::Internal(
                "a common column that its join does not have",
            ))?;
            values.push(convert(build.planner.catalog, one, ty)?);
        }
        let value = match <[Expr; 1]>::try_from(values) {
            Ok([value]) => value,
            Err(both) => Expr::node(ty, Head::Coalesce, both, Vec::new()),
        };
        append(build, rows, &[&value])?;
        let place = rows.built.layout.len();
        rows.built.layout.insert((rte, attno), place);
    }
    Ok(())
}

/// The type of one side's copy of a common column, whether it has a place or not.
fn copy_type(build: &Build<'_, '_>, copy: &UsingCopy, name: &str) -> Option<PgType> {
    let (rte, attno) = match copy {
        UsingCopy::Column { rte, attno } => (*rte, Some(*attno)),
        UsingCopy::Merged { join } => (*join, None),
    };
    let mut columns = common(build.statement.range_table.get(rte)?).iter();
    let column = columns.find(|column| match attno {
        Some(attno) => column.attno == attno,
        None => column.name == name,
    });
    column.map(|column| column.r#type)
}

/// One side's copy of a common column.
fn copy(
    build: &Build<'_, '_>,
    layout: &Layout,
    copy: &UsingCopy,
    name: &str,
) -> Result<Option<Expr>, ExecError> {
    let (rte, attno) = match copy {
        UsingCopy::Column { rte, attno } => (*rte, *attno),
        UsingCopy::Merged { join } => {
            let entry = build.statement.range_table.get(*join);
            let columns = entry.map_or(&[][..], common);
            let Some(merged) = columns.iter().find(|column| column.name == name) else {
                return Ok(None);
            };
            // One that is a plain column has no place of its own.
            let own = layout.contains_key(&(*join, merged.attno));
            let rte = if own { Some(*join) } else { merged.source };
            let Some(rte) = rte else {
                return Ok(None);
            };
            (rte, merged.attno)
        }
    };
    column(build, rte, attno).map(Some)
}
