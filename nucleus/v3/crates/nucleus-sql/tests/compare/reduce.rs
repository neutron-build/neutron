//! A difference made small: every step leaves something out, and stays when 17.11 and the engine
//! still differ in the same way. All differences go one step together, for a batch costs what a
//! statement does.

use crate::case::{Body, Case, Expr, From, Groups, Join, On, Query, Statement, Style};
use crate::engine::{Answer, Engine};
use crate::grammar::World;
use crate::postgres::Postgres;
use crate::recording::{Recorded, Verdict, brief_answer, judge};

/// A statement whose answers differ.
#[derive(Debug, Clone)]
pub struct Differing {
    /// Its tables.
    pub world: World,
    /// The statement.
    pub statement: Statement,
    /// What 17.11 gives.
    pub recorded: Recorded,
    /// What the engine gives.
    pub ours: Result<Answer, String>,
}

fn expr_steps(expr: &Expr) -> Vec<Expr> {
    let Expr::Form(rule, args) = expr else {
        return Vec::new();
    };
    let ty = expr.ty();
    let mut all: Vec<Expr> = args.iter().filter(|arg| arg.ty() == ty).cloned().collect();
    let simple = match ty {
        16 => Some("t"),
        20 | 21 | 23 | 25 | 700 | 701 | 1043 | 1700 => Some("1"),
        _ => None,
    };
    for value in [simple.map(str::to_owned), None] {
        all.push(Expr::Literal(value, ty, Style::Plain));
    }
    for (n, arg) in args.iter().enumerate() {
        for step in expr_steps(arg) {
            let mut args = args.clone();
            args[n] = step;
            all.push(Expr::Form(rule.clone(), args));
        }
    }
    all
}

fn from_steps(from: &From) -> Vec<From> {
    match from {
        From::Nothing => Vec::new(),
        From::Table(name, Some(_)) => vec![From::Table(name.clone(), None)],
        From::Table(..) => vec![From::Nothing],
        From::Query(inner, alias) => {
            let steps = query_steps(inner).into_iter();
            let steps = steps.map(|inner| From::Query(Box::new(inner), alias.clone()));
            std::iter::once(From::Nothing).chain(steps).collect()
        }
        From::Join(join) => {
            let mut all = vec![join.left.clone(), join.right.clone()];
            let mut step = |change: &dyn Fn(&mut Join)| {
                let mut join = join.clone();
                change(&mut join);
                all.push(From::Join(join));
            };
            step(&|j| j.word = "JOIN");
            let sides = |from| {
                let steps = from_steps(from).into_iter();
                steps.filter(|from| !matches!(from, From::Nothing))
            };
            sides(&join.left).for_each(|side| step(&|j| j.left = side.clone()));
            sides(&join.right).for_each(|side| step(&|j| j.right = side.clone()));
            if let On::Conditions(conditions) = &join.on {
                for (n, (key, one)) in conditions.iter().enumerate() {
                    let mut fewer = conditions.clone();
                    fewer.remove(n);
                    if fewer.iter().any(|(key, _)| *key) {
                        step(&|j| j.on = On::Conditions(fewer.clone()));
                    }
                    for one in expr_steps(one) {
                        let mut conditions = conditions.clone();
                        conditions[n] = (*key, one);
                        step(&|j| j.on = On::Conditions(conditions.clone()));
                    }
                }
            }
            all
        }
    }
}

fn query_steps(query: &Query) -> Vec<Query> {
    let mut all = Vec::new();
    let mut step = |change: &dyn Fn(&mut Query)| {
        let mut query = query.clone();
        change(&mut query);
        all.push(query);
    };
    if let Some((limit, fetch)) = &query.limit {
        step(&|q| q.limit = None);
        expr_steps(limit)
            .iter()
            .for_each(|e| step(&|q| q.limit = Some((e.clone(), *fetch))));
    }
    if let Some(offset) = &query.offset {
        step(&|q| q.offset = None);
        expr_steps(offset)
            .iter()
            .for_each(|e| step(&|q| q.offset = Some(e.clone())));
    }
    if !query.order.is_empty() {
        step(&|q| q.order.clear());
    }
    match &query.body {
        Body::Select {
            distinct,
            items,
            from,
            filter,
            groups,
        } => {
            if let Some(groups) = groups {
                let steps = filter_steps(groups.having.as_ref());
                for having in steps {
                    let (keys, mut body) = (groups.keys, query.body.clone());
                    if let Body::Select { groups, .. } = &mut body {
                        *groups = Some(Groups { keys, having });
                    }
                    step(&|q| q.body = body.clone());
                }
            }
            let mut select = |items: &[(Expr, Option<String>)],
                              from: &From,
                              filter: Option<&Expr>,
                              distinct: bool| {
                let (items, from, filter) = (items.to_vec(), from.clone(), filter.cloned());
                // Without a key of its own the last item goes first.
                let groups = groups.clone().map(|groups| Groups {
                    keys: groups.keys.min(items.len()),
                    ..groups
                });
                let body = Body::Select {
                    distinct,
                    items,
                    from,
                    filter,
                    groups,
                };
                step(&|q| q.body = body.clone());
            };
            let old = filter.as_ref();
            if *distinct {
                select(items, from, old, false);
            }
            if let Some(filter) = filter {
                select(items, from, None, *distinct);
                expr_steps(filter)
                    .iter()
                    .for_each(|e| select(items, from, Some(e), *distinct));
            }
            for n in 0..items.len() {
                let mut fewer = items.clone();
                let (item, alias) = fewer.remove(n);
                if !fewer.is_empty() {
                    select(&fewer, from, old, *distinct);
                }
                for item in expr_steps(&item) {
                    let mut items = items.clone();
                    items[n] = (item, alias.clone());
                    select(&items, from, old, *distinct);
                }
            }
            for from in from_steps(from) {
                select(items, &from, old, *distinct);
            }
            if let From::Query(inner, _) = from {
                step(&|q| *q = (**inner).clone());
            }
        }
        Body::Values(rows) => {
            for n in 0..rows.len() {
                if rows.len() > 1 {
                    let mut fewer = rows.clone();
                    fewer.remove(n);
                    step(&|q| q.body = Body::Values(fewer.clone()));
                }
                for (at, cell) in rows[n].iter().enumerate() {
                    for cell in expr_steps(cell) {
                        let mut rows = rows.clone();
                        rows[n][at] = cell;
                        step(&|q| q.body = Body::Values(rows.clone()));
                    }
                }
            }
        }
        Body::Set(word, left, right) => {
            step(&|q| *q = (**left).clone());
            step(&|q| *q = (**right).clone());
            for left in query_steps(left) {
                step(&|q| q.body = Body::Set(word, Box::new(left.clone()), right.clone()));
            }
            for right in query_steps(right) {
                step(&|q| q.body = Body::Set(word, left.clone(), Box::new(right.clone())));
            }
        }
    }
    all
}

fn filter_steps(filter: Option<&Expr>) -> Vec<Option<Expr>> {
    let steps = filter.map(expr_steps).unwrap_or_default();
    filter
        .map(|_| None)
        .into_iter()
        .chain(steps.into_iter().map(Some))
        .collect()
}

fn statement_steps(statement: &Statement) -> Vec<Statement> {
    match statement {
        Statement::Query(query) => query_steps(query)
            .into_iter()
            .map(Statement::Query)
            .collect(),
        Statement::Insert(table, query) => {
            let queries = query_steps(query).into_iter();
            queries
                .map(|query| Statement::Insert(table.clone(), query))
                .collect()
        }
        Statement::Update(table, sets, filter) => {
            let filters = filter_steps(filter.as_ref()).into_iter();
            let mut all: Vec<_> = filters
                .map(|filter| Statement::Update(table.clone(), sets.clone(), filter))
                .collect();
            for (n, (_, value)) in sets.iter().enumerate() {
                for value in expr_steps(value) {
                    let mut sets = sets.clone();
                    sets[n].1 = value;
                    all.push(Statement::Update(table.clone(), sets, filter.clone()));
                }
            }
            all
        }
        Statement::Delete(table, filter) => {
            let filters = filter_steps(filter.as_ref()).into_iter();
            filters
                .map(|filter| Statement::Delete(table.clone(), filter))
                .collect()
        }
        Statement::Raw(Expr::Form(rule, args)) if rule.ty == 0 => {
            let mut all = Vec::new();
            for (n, arg) in args.iter().enumerate() {
                for step in expr_steps(arg) {
                    let mut args = args.clone();
                    args[n] = step;
                    all.push(Statement::Raw(Expr::Form(rule.clone(), args)));
                }
            }
            all
        }
        Statement::Raw(_) => Vec::new(),
    }
}

/// Fewer rows: a table empty, a half of it, all but one.
fn world_steps(world: &World) -> Vec<World> {
    let mut all = Vec::new();
    for (n, table) in world.0.iter().enumerate() {
        let count = table.rows.len();
        let mut keep = |rows: &[Vec<_>]| {
            let mut world = world.clone();
            world.0[n].rows = rows.to_vec();
            all.push(world);
        };
        if count > 0 {
            keep(&[]);
        }
        if count > 1 {
            keep(&table.rows[..count / 2]);
            keep(&table.rows[count / 2..]);
        }
        for row in (0..count).filter(|_| (2..=8).contains(&count)) {
            let mut rows = table.rows.clone();
            rows.remove(row);
            keep(&rows);
        }
    }
    all
}

/// The way in which two answers differ: what each side raises, without the values that a message
/// quotes, or which part of the answer is another.
pub fn way(recorded: &Recorded, ours: &Result<Answer, String>) -> String {
    let theirs = &recorded.plain;
    let Ok(ours) = ours else {
        return "the runs here do not agree".to_owned();
    };
    let raised = |answer: &Answer| {
        answer
            .error
            .as_ref()
            .map_or("an answer".to_owned(), |(code, message)| {
                // The parser ends its message with the place, and names what it found there.
                let message = message.split(", found:").next().unwrap();
                let words = message.split('"').step_by(2).collect::<Vec<_>>().join("_");
                format!("{code} {words}")
            })
    };
    if ours.error.is_some() || theirs.error.is_some() {
        return format!("here {}, there {}", raised(ours), raised(theirs));
    }
    let ours = brief_answer(ours, recorded.case.ordered);
    let columns = if ours.columns == theirs.columns {
        ""
    } else {
        " columns"
    };
    let rows = if ours.rows == theirs.rows {
        ""
    } else {
        " rows"
    };
    let after = if ours.after == theirs.after {
        ""
    } else {
        " the table after it"
    };
    format!("another answer:{columns}{rows}{after}")
}

/// 17.11's answers in the form of a recording.
pub fn recorded(case: Case, (plain, fenced): (Answer, Answer)) -> Recorded {
    let (plain, fenced) = (
        brief_answer(&plain, case.ordered),
        brief_answer(&fenced, case.ordered),
    );
    Recorded {
        case,
        plain,
        fenced,
        meant: None,
    }
}

fn length(world: &World, statement: &Statement) -> usize {
    let rows: usize = world.0.iter().map(|table| table.rows.len()).sum();
    statement.case().plain.sql.len() + 3 * rows
}

/// Make each of them as small as it gets in so many rounds.
pub fn reduce(postgres: &mut Postgres, mut all: Vec<Differing>, rounds: usize) -> Vec<Differing> {
    for one in &mut all {
        let case = &one.recorded.case;
        let read =
            |name: &str| case.plain.sql.contains(name) || case.after.as_deref() == Some(name);
        one.world.0.retain(|table| read(&table.name));
    }
    let mut rows_too = false;
    for _ in 0..rounds {
        let mut asked = Vec::new();
        for (n, one) in all.iter().enumerate() {
            let size = length(&one.world, &one.statement);
            let smaller = |s: &Statement| length(&one.world, s) < size;
            let mut steps: Vec<_> = statement_steps(&one.statement)
                .into_iter()
                .filter(smaller)
                .collect();
            steps.sort_by_key(|s| length(&one.world, s));
            steps.truncate(120);
            if !rows_too {
                asked.push((n, one.world.clone(), steps));
                continue;
            }
            // Tables cost more than statements, so their rows go last.
            let worlds = world_steps(&one.world).into_iter().take(30);
            asked.extend(worlds.map(|world| (n, world, vec![one.statement.clone()])));
        }
        let cases = |steps: &[Statement]| steps.iter().map(Statement::case).collect::<Vec<_>>();
        let worlds: Vec<_> = asked
            .iter()
            .map(|(_, w, steps)| (w.clone(), cases(steps)))
            .collect();
        let answers = postgres.ask(&worlds);
        let mut better = false;
        for ((n, world, steps), answers) in asked.into_iter().zip(answers) {
            let engine = Engine::new(&world);
            for (statement, answers) in steps.into_iter().zip(answers) {
                let recorded = recorded(statement.case(), answers);
                let ours = engine.ask(&recorded.case);
                let best = &all[n];
                let same = way(&recorded, &ours) == way(&best.recorded, &best.ours);
                let small = length(&world, &statement) < length(&best.world, &best.statement);
                if same && small && judge(&recorded, &ours) == Verdict::Differs {
                    better = true;
                    all[n] = Differing {
                        world: world.clone(),
                        statement,
                        recorded,
                        ours,
                    };
                }
            }
        }
        if !better && rows_too {
            break;
        }
        rows_too |= !better;
    }
    all
}
