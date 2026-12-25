//! The grouping check (docs/C-2-binder.md §2.6; card C-2v): in a grouped level every
//! column of the level stands in an aggregate of the level, is a GROUP BY column, or lies
//! in an expression equal to a GROUP BY expression.
//!
//! Invariant owned: **I-BIND-GROUPED** — the check is PG17's `parseCheckAggregates` and
//! `check_ungrouped_columns_walker`, in what it accepts and in the column it names. It
//! runs once for each SELECT, last of all its clauses, OFFSET, LIMIT and the locks
//! included. It walks the select list, ORDER BY's own expressions and HAVING, and a
//! subquery in the order PG17's `query_tree_walker` has ([`query_parts`]). A GROUP BY
//! expression that is no plain column is looked for in the level's own expressions alone,
//! never inside a subquery of them; a plain column is one anywhere. A merged column is the
//! expression it reads, on both sides and inside subqueries (`flatten_join_alias_vars`).
//!
//! Cost: each node of the walked expressions is met once, and each merged column of the
//! level once however often it is read. A node is compared with the GROUP BY expressions of
//! its own digest alone ([`Digests`]), so with no more than one but where two differ inside
//! a subquery. By iteration (B6): the nesting of queries takes no stack here.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};

use crate::bind::{Binder, ColumnSource, MergedRead, Part, body_parts, query_parts};
use crate::error::BindError;
use crate::statement::{
    BoundSelect, Clause, Expr, Flattened, GroupKey, Head, Held, OrderKey, Pairs, Rte, SortKey,
};

/// What the walk meets next.
enum Next<'a> {
    /// A node, what the walk down to it holds for the later uses of an operand, and
    /// whether it is inside a subquery of the level's expressions.
    Node(&'a Expr, Held<'a>, bool),
    /// A part of a subquery.
    Inside(Part<'a>),
}

/// A digest of each node of the level's own expressions and GROUP BY keys, by address.
///
/// Two nodes that [`Pairs`] holds equal have one digest; the reverse is not so, and the
/// comparison decides. So a digest that told two equal nodes apart would refuse a
/// statement, never bind one. What `Pairs` does not compare is left out here: a
/// conversion's form (a cast through a function, a call of it and a length coercion are one
/// tag), the typmod of a function's result but where the node holds the length coercion
/// itself, and everything inside a subquery.
#[derive(Default)]
struct Digests {
    of: HashMap<*const Expr, u64>,
}

impl Digests {
    /// Add an expression's nodes, the arguments before the node, a merged column as what it
    /// reads and a later use of an operand as the operand. By iteration (B6).
    fn add<'a>(&mut self, root: &'a Expr, flattened: &'a Flattened) {
        let mut stack = vec![(root, Held::default(), false)];
        while let Some((node, holder, ready)) = stack.pop() {
            let read = match node.operand_read(holder) {
                // Its first use is an argument before this one, so it has its digest.
                Some(operand) => operand,
                None => flattened.read(node),
            };
            if self.of.contains_key(&std::ptr::from_ref(node)) {
                continue;
            }
            if !std::ptr::eq(read, node) {
                match self.of.get(&std::ptr::from_ref(read)).copied() {
                    Some(digest) => {
                        self.of.insert(node, digest);
                    }
                    None if !ready => stack.extend([(node, holder, true), (read, holder, false)]),
                    None => {}
                }
                continue;
            }
            if ready || node.args.is_empty() {
                let digest = self.digest(node);
                self.of.insert(node, digest);
                continue;
            }
            stack.push((node, holder, true));
            let below = holder.below(node);
            for (at, arg) in node.args.iter().enumerate().rev() {
                stack.push((arg, below.of_argument(at), false));
            }
        }
    }

    /// The digest of a node whose arguments have theirs.
    fn digest(&self, node: &Expr) -> u64 {
        let mut hasher = DefaultHasher::new();
        let of = |arg: &Expr| self.of.get(&std::ptr::from_ref(arg)).copied();
        let function = match &node.head {
            Head::Cast(cast) => cast.function.as_ref(),
            Head::Func(call) => Some(&call.function),
            Head::LengthCoercion { function, .. } => Some(function),
            _ => None,
        };
        if let Some(function) = function {
            // Of a call the first two arguments: a length coercion's typmod is the second.
            (node.ty.oid, function.id).hash(&mut hasher);
            node.args.first().map(of).hash(&mut hasher);
            match (&node.head, node.args.get(1)) {
                (Head::LengthCoercion { .. }, _) => {
                    Some(Some(constant(Some(&node.ty.typmod.to_string())))).hash(&mut hasher);
                }
                // An array's cast to a typmod is one node, equal to no call.
                (Head::Cast(cast), _) if cast.length.is_some() => node.ty.typmod.hash(&mut hasher),
                (_, arg) => arg.map(of).hash(&mut hasher),
            }
            return hasher.finish();
        }
        match &node.head {
            Head::Const { text } => return constant(text.as_deref()),
            Head::Column { rte, attno, .. } => (rte, attno).hash(&mut hasher),
            Head::Op(op) => op.id.hash(&mut hasher),
            Head::Param { index } => index.hash(&mut hasher),
            head => std::mem::discriminant(head).hash(&mut hasher),
        }
        (node.ty.oid, node.ty.typmod).hash(&mut hasher);
        node.args.iter().for_each(|arg| of(arg).hash(&mut hasher));
        hasher.finish()
    }
}

/// The digest of a constant.
fn constant(text: Option<&str>) -> u64 {
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    hasher.finish()
}

/// The first ungrouped column of a grouped level, as the refusal, and how many nodes the
/// walk and its comparisons met.
fn first_ungrouped(
    select: &BoundSelect,
    order_by: &[SortKey],
    table: &[Rte],
    flattened: &Flattened,
) -> (Option<BindError>, usize) {
    // The GROUP BY expressions that are no plain column; the plain ones are the columns.
    let mut keys: Vec<&Expr> = Vec::new();
    for key in select.group_keys().map(|key| flattened.read(key)) {
        if !matches!(key.head, Head::Column { .. }) {
            keys.push(key);
        }
    }
    let columns: HashSet<(usize, u16)> = select.group_columns.iter().copied().collect();
    // A select item that a key refers to is the key.
    let mut is_key = vec![false; select.select_list.len()];
    for key in &select.group_by {
        if let GroupKey::SelectItem { item, .. } = key
            && let Some(is_key) = is_key.get_mut(*item)
        {
            *is_key = true;
        }
    }
    let items = select.select_list.iter().zip(is_key);
    let roots: Vec<&Expr> = items
        .filter_map(|(item, is_key)| (!is_key).then_some(&item.expr))
        .chain(order_by.iter().filter_map(|key| match &key.key {
            OrderKey::Expr(expr) => Some(expr),
            // The select item it is, met there.
            OrderKey::SelectItem { .. } => None,
        }))
        .chain(&select.having)
        .collect();
    // The keys by their digest; without one no node needs a digest.
    let mut digests = Digests::default();
    let mut by_digest: HashMap<u64, Vec<&Expr>> = HashMap::new();
    if !keys.is_empty() {
        for expr in keys.iter().chain(&roots) {
            digests.add(expr, flattened);
        }
        for key in keys {
            if let Some(digest) = digests.of.get(&std::ptr::from_ref(key)) {
                by_digest.entry(*digest).or_default().push(key);
            }
        }
    }
    let mut stack: Vec<Next<'_>> = roots
        .into_iter()
        .rev()
        .map(|root| Next::Node(root, Held::default(), false))
        .collect();
    let mut pairs = Pairs::flattened(table, flattened);
    let mut visits = 0;
    // The nodes met below an operand that is used again, and the merged columns met,
    // inside a subquery or not, by address: what is borrowed does not move. The walk ends
    // at the first fault, so what was met before was right.
    let mut met: HashSet<*const Expr> = HashSet::new();
    let mut merged: HashSet<(*const Expr, bool)> = HashSet::new();
    while let Some(next) = stack.pop() {
        visits += 1;
        let (node, holder, inside) = match next {
            Next::Node(node, holder, inside) => (node, holder, inside),
            Next::Inside(part) => {
                let mut parts = Vec::new();
                match part {
                    Part::Expr(expr) => stack.push(Next::Node(expr, Held::default(), true)),
                    Part::Query(query) => query_parts(query, table, &mut parts),
                    Part::Body(body) => body_parts(body, &[], table, &mut parts),
                }
                stack.extend(parts.into_iter().rev().map(Next::Inside));
                continue;
            }
        };
        let read = flattened.read(node);
        if !std::ptr::eq(read, node) && !merged.insert((std::ptr::from_ref(read), inside)) {
            continue;
        }
        let node = read;
        if holder.is_held() {
            met.insert(std::ptr::from_ref(node));
        }
        // A later use of an operand (card C-2m): the operand is walked here only when its
        // first use, which comes before, was not: a GROUP BY expression held it. The first
        // of the later uses walks it, for all of them.
        if let Some(operand) = node.operand_read(holder) {
            if met.insert(std::ptr::from_ref(operand)) {
                stack.push(Next::Node(operand, Held::default(), inside));
            }
            continue;
        }
        let alike = digests.of.get(&std::ptr::from_ref(node));
        if !inside
            && let Some(keys) = alike.and_then(|digest| by_digest.get(digest))
            && keys.iter().any(|key| pairs.same(node, holder, key))
        {
            continue;
        }
        match &node.head {
            Head::Func(call) if call.aggregate && call.level == select.level => continue,
            Head::Column {
                rte, attno, name, ..
            } => {
                if let Some(entry) = table.get(*rte)
                    && entry.level == select.level
                    && !columns.contains(&(*rte, *attno))
                {
                    // PG17 names a subquery in FROM that has no alias so.
                    let relation = entry.exposed.as_deref().unwrap_or("unnamed_subquery");
                    let column = format!("{relation}.{name}");
                    let refusal = if inside {
                        BindError::UngroupedOuter(column)
                    } else {
                        BindError::Ungrouped(column)
                    };
                    return (Some(refusal), visits + digests.of.len() + pairs.visits());
                }
            }
            _ => {}
        }
        // The stack is LIFO: the arguments first, then the subqueries, each in order.
        for subquery in node.subqueries.iter().rev() {
            stack.push(Next::Inside(Part::Query(&subquery.query)));
        }
        let below = holder.below(node);
        for (at, arg) in node.args.iter().enumerate().rev() {
            stack.push(Next::Node(arg, below.of_argument(at), inside));
        }
    }
    (None, visits + digests.of.len() + pairs.visits())
}

impl Binder<'_> {
    /// Check a SELECT, every clause of its query bound, `order_by` being that query's:
    /// 42803 for a column of a grouped level that is not grouped. A level is grouped by
    /// GROUP BY, HAVING or an aggregate of its own.
    pub(crate) fn check_grouping(
        &mut self,
        select: &BoundSelect,
        order_by: &[SortKey],
    ) -> Result<(), BindError> {
        if select.group_by.is_empty() && select.having.is_none() && !select.has_aggregate {
            return Ok(());
        }
        let flattened = self.flatten(select)?;
        match first_ungrouped(select, order_by, &self.rte, &flattened).0 {
            Some(refusal) => Err(refusal),
            None => Ok(()),
        }
    }

    /// What a reference to each merged column of a SELECT's joins reads. One that is a
    /// plain column has no reference (verdict C-2k, R1).
    fn flatten(&mut self, select: &BoundSelect) -> Result<Flattened, BindError> {
        let mut reads: BTreeMap<usize, BTreeMap<String, Expr>> = BTreeMap::new();
        // For each merged column met, the end of its unconverted chain: a join comes after
        // the joins in it, so each chain is one step long.
        let mut ends: BTreeMap<usize, usize> = BTreeMap::new();
        for join in select.from.iter().flat_map(|item| &item.joins) {
            let Some(first) = self.merge_start.get(join.rte).copied().flatten() else {
                continue;
            };
            for merged in first..first + join.using.len() {
                let Some(column) = self.merges.get(merged) else {
                    continue;
                };
                if column.plain.is_some() {
                    continue;
                }
                let name = column.name.clone();
                let end = self
                    .unconverted(merged)
                    .map_or(merged, |inner| ends.get(&inner).copied().unwrap_or(inner));
                ends.insert(merged, end);
                let read =
                    self.column_expr(&ColumnSource::Merged { merged: end }, Clause::GroupBy)?;
                reads.entry(join.rte).or_default().insert(name, read);
            }
        }
        Ok(Flattened::new(select.level, reads))
    }

    /// The merged column of a join below that the merged column `merged` is, when it reads
    /// it unconverted: a copy of another type is adjusted, a node of its own.
    fn unconverted(&self, merged: usize) -> Option<usize> {
        let column = self.merges.get(merged)?;
        let copy = match column.read {
            MergedRead::Left => column.left,
            MergedRead::Right => column.right,
            MergedRead::Coalesce => return None,
        };
        let ColumnSource::Merged { merged: inner } = copy else {
            return None;
        };
        (self.merges.get(inner)?.ty == column.ty).then_some(inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{CatalogId, FuncRef, PgType};
    use crate::statement::{
        CastHead, CastMethod, CoercionContext, ElementLength, FromItem, JoinKind, Numbered,
        RteKind, SelectItem, Written,
    };
    use crate::types;

    /// A column of the entry `rte`, which is level 0's.
    fn column(rte: usize) -> Expr {
        let ty = PgType::bare(types::INT4);
        Expr::column(ty, rte, 1, "a".to_owned(), Clause::SelectList, 0)
    }

    /// `COALESCE(first, …, a constant)`, as deep as `constants` is long.
    fn over(first: Expr, constants: impl Iterator<Item = usize>) -> Expr {
        constants.fold(first, |expr, constant| {
            let text = Some(constant.to_string());
            let constant = Expr::leaf(expr.ty, Head::Const { text });
            Expr::node(expr.ty, Head::Coalesce, vec![expr, constant], Vec::new())
        })
    }

    /// The check of `items GROUP BY` the plain column of each table but the first
    /// `ungrouped`, and `keys`, over tables 0 to `joins`, FULL joined USING (a) one after
    /// the other: join k, the entry `joins + k`, reads COALESCE(join k - 1, table k).
    fn check(
        joins: usize,
        items: Vec<Expr>,
        keys: Vec<Expr>,
        ungrouped: usize,
    ) -> (Option<String>, usize) {
        let entry = |at: usize| Rte {
            kind: match at.checked_sub(joins) {
                None | Some(0) => RteKind::Values,
                Some(_) => RteKind::Join {
                    kind: JoinKind::Full,
                    left: 0,
                    right: 0,
                    using: Vec::new(),
                },
            },
            exposed: Some(format!("t{at}")),
            columns: Vec::new(),
            level: 0,
            written: Written::default(),
        };
        let table: Vec<Rte> = (0..=2 * joins).map(entry).collect();
        let reads = (1..=joins).map(|k| {
            let left = column(if k == 1 { 0 } else { joins + k - 1 });
            let read = Expr::node(left.ty, Head::Coalesce, vec![left, column(k)], Vec::new());
            (joins + k, BTreeMap::from([("a".to_owned(), read)]))
        });
        let flattened = Flattened::new(0, reads.collect());
        let select = BoundSelect {
            from: Vec::<FromItem>::new(),
            where_clause: None,
            group_numbers: vec![Numbered::default(); keys.len()],
            group_by: keys.into_iter().map(GroupKey::Expr).collect(),
            group_columns: (ungrouped..=joins).map(|at| (at, 1)).collect(),
            having: None,
            select_list: items
                .into_iter()
                .map(|expr| SelectItem { expr, alias: None })
                .collect(),
            distinct: false,
            distinct_types: Vec::new(),
            level: 0,
            outputs: Vec::new(),
            has_aggregate: false,
            order_by: Vec::new(),
        };
        let (refusal, visits) = first_ungrouped(&select, &[], &table, &flattened);
        (refusal.map(|refusal| refusal.to_string()), visits)
    }

    /// `t_grouping_visits` (card C-2v; verdict C-2k, follow-up C-2k-F8): how many nodes the
    /// check meets is linear in the statement, by count and not by clock. At the card's
    /// base it was reads x keys x joins, and a key's depth on top.
    #[test]
    fn t_grouping_visits() {
        let refused = |at: usize| {
            Some(format!(
                "column \"t{at}.a\" must appear in the GROUP BY clause or be used in an aggregate function"
            ))
        };
        // n reads of the last of n merged columns, beside n keys equal to none of them:
        // each of its 4n + 2n nodes and 3n key nodes a digest, 2n nodes and the chain once.
        let reads = |n: usize| {
            let items = (0..n).map(|at| over(column(2 * n), at..at + 1)).collect();
            let keys = (0..n).map(|at| over(column(0), n + at..n + at + 1));
            (items, keys.collect())
        };
        for n in [10, 100, 1_000] {
            let (items, keys) = reads(n);
            let (refusal, visits) = check(n, items, keys, 0);
            assert_eq!(refusal, None);
            assert!(visits <= 20 * n, "{visits} visits for {n} of each");
        }
        // The first table's column is no key: it is named, being the first the chain reads.
        let (items, keys) = reads(10);
        assert_eq!(check(10, items, keys, 1).0, refused(0));
        // n items and n keys, n deep, that differ at the bottom only: 4n(n + 1) nodes.
        for n in [10, 40, 160] {
            let deep = |at: usize| over(column(0), (at..at + 1).chain(0..n));
            let (items, keys) = ((0..n).map(deep), (0..n).map(|at| deep(n + at)));
            let (refusal, visits) = check(1, items.collect(), keys.collect(), 0);
            assert_eq!(refusal, None);
            assert!(visits <= 9 * n * (n + 2), "{visits} visits for {n} of each");
        }
        // Each item is a key: the comparison meets a key's nodes once for each.
        let items = || (0..100).map(|at| over(column(0), at..at + 5)).collect();
        let (refusal, visits) = check(1, items(), items(), 2);
        assert_eq!(refusal, None);
        assert!(visits <= 100 * 40, "{visits} visits");
        // An IN list of n elements over an operand n deep, its first comparison a key: the
        // later uses walk the operand once between them.
        for n in [10, 100, 1_000] {
            let operand = || over(column(0), 0..n);
            let first = || over(operand(), n..n + 1);
            let again = |at: usize| over(Expr::leaf(operand().ty, Head::Operand), at..at + 1);
            let uses = std::iter::once(first()).chain((n + 1..2 * n).map(again));
            let list = Expr::node(first().ty, Head::Or, uses.collect(), Vec::new());
            let (refusal, visits) = check(1, vec![list], vec![first()], 0);
            assert_eq!(refusal, None);
            assert!(visits <= 20 * n, "{visits} visits for {n} of each");
        }
        // n items and n keys that are one array cast to typmods of their own, by a function
        // and by I/O: no two are compared.
        for (n, with_function) in [(100, true), (1_000, true), (1_000, false)] {
            let cast = |at: usize| {
                let function = FuncRef {
                    id: CatalogId(1),
                    name: "f".to_owned(),
                };
                let head = CastHead {
                    method: CastMethod::ArrayElement(Box::new(CastMethod::Io)),
                    function: with_function.then(|| function.clone()),
                    length: Some(ElementLength {
                        function,
                        explicit: true,
                    }),
                    context: CoercionContext::Explicit,
                };
                let ty = PgType {
                    typmod: i32::try_from(at).unwrap(),
                    ..column(0).ty
                };
                Expr::node(ty, Head::Cast(head), vec![column(0)], Vec::new())
            };
            let (items, keys) = ((0..n).map(cast), (0..n).map(|at| cast(n + at)));
            let (refusal, visits) = check(1, items.collect(), keys.collect(), 0);
            assert_eq!(refusal, None);
            assert!(visits <= 20 * n, "{visits} visits for {n} of each");
        }
    }
}
