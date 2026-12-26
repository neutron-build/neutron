//! A statement as a tree, the tables it reads, and its two texts.
//!
//! **Two texts.** A plan here is the statement as it is written (`nucleus_sql::plan`, H1), and
//! 17.11's planner changes it first: it computes constants, moves conditions, drops columns that
//! nobody reads. That changes no row, but it changes which errors a statement comes to. So 17.11
//! is asked twice: for the statement, and for the same statement **fenced** against its planner:
//! each literal is a parameter of a generic plan, the conditions of a WHERE stand in a CASE, and a
//! subquery is a materialized one. A condition over a join names every side of it, for else it is
//! tested on the rows of one side before they are joined. The fenced answer is what the statement means as it stands.

use std::fmt::Write;
use std::sync::Arc;

use crate::grammar::{is_bad, short};

/// A value's text, `None` for NULL.
pub type Text = Option<String>;

/// How a literal is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Style {
    /// `5`, `true`, `'x'::text`.
    Plain,
    /// `CAST('5' AS integer)`.
    Cast,
    /// `'5'` or `NULL`, whose type its surroundings give.
    Bare,
    /// `$1`.
    Param,
}

/// A form of the grammar: the pieces of its text around its arguments.
#[derive(Debug)]
pub struct Rule {
    /// Its name in the coverage.
    pub tag: String,
    /// The type of its value.
    pub ty: u32,
    /// One more than there are arguments.
    pub pieces: Vec<String>,
    /// The types of its arguments.
    pub args: Vec<u32>,
    /// How often it is taken.
    pub weight: usize,
}

/// An expression.
#[derive(Debug, Clone)]
pub enum Expr {
    /// A column, as it is named.
    Column(String, u32),
    /// A literal.
    Literal(Text, u32, Style),
    /// A form with its arguments.
    Form(Arc<Rule>, Vec<Expr>),
}

impl Expr {
    /// Whether it reads a column.
    pub fn reads(&self) -> bool {
        match self {
            Expr::Column(..) => true,
            Expr::Literal(..) => false,
            Expr::Form(_, args) => args.iter().any(Expr::reads),
        }
    }

    /// The type it is meant to have.
    pub fn ty(&self) -> u32 {
        match self {
            Expr::Column(_, ty) | Expr::Literal(_, ty, _) => *ty,
            Expr::Form(rule, _) => rule.ty,
        }
    }
}

/// What a SELECT reads.
#[derive(Debug, Clone)]
pub enum From {
    /// Nothing.
    Nothing,
    /// A table and its alias.
    Table(String, Option<String>),
    /// A subquery and its alias.
    Query(Box<Query>, String),
    /// A join.
    Join(Box<Join>),
}

/// Two sides and what joins them.
#[derive(Debug, Clone)]
pub struct Join {
    /// `JOIN`, `LEFT JOIN`, `RIGHT JOIN` or `FULL JOIN`.
    pub word: &'static str,
    /// The left side.
    pub left: From,
    /// The right side.
    pub right: From,
    /// What joins them.
    pub on: On,
}

/// What joins two sides.
#[derive(Debug, Clone)]
pub enum On {
    /// ON, its conditions in their order: whether each is an equality of the two sides.
    Conditions(Vec<(bool, Expr)>),
    /// USING these columns.
    Using(Vec<&'static str>),
    /// NATURAL.
    Natural,
}

impl From {
    /// The names of the sides, of a join alone.
    fn sides(&self) -> Vec<&str> {
        match self {
            From::Join(join) => [join.left.names(), join.right.names()].concat(),
            _ => Vec::new(),
        }
    }

    /// The conditions of the inner joins that it is made of, in their order, without the
    /// equalities. 17.11 puts them together with those of the join or the WHERE above, and asks
    /// the cheapest first; so those above are fenced with these before them.
    fn inner(&self) -> Vec<&Expr> {
        match self {
            From::Join(join) if join.word == "JOIN" => {
                let mut all = [join.left.inner(), join.right.inner()].concat();
                if let On::Conditions(on) = &join.on {
                    all.extend(on.iter().filter(|(key, _)| !key).map(|(_, one)| one));
                }
                all
            }
            _ => Vec::new(),
        }
    }

    fn names(&self) -> Vec<&str> {
        match self {
            From::Table(name, alias) => vec![alias.as_ref().unwrap_or(name)],
            From::Query(_, alias) => vec![alias],
            other => other.sides(),
        }
    }

    fn tags(&self, tags: &mut Vec<String>) {
        tags.push(match self {
            From::Nothing => "no FROM".to_owned(),
            From::Table(..) => "FROM table".to_owned(),
            From::Query(..) => "FROM subquery".to_owned(),
            From::Join(join) => join.word.to_owned(),
        });
        match self {
            From::Nothing | From::Table(..) => {}
            From::Query(query, _) => query.tags(tags),
            From::Join(join) => {
                let on = match &join.on {
                    On::Conditions(all) => {
                        all.iter().for_each(|(_, one)| tags_of(one, tags));
                        let only = all.iter().all(|(key, _)| *key);
                        if only {
                            "ON keys"
                        } else {
                            "ON keys and conditions"
                        }
                    }
                    On::Using(_) => "USING",
                    On::Natural => "NATURAL",
                };
                tags.push(on.to_owned());
                for side in [&join.left, &join.right] {
                    if matches!(side, From::Join(_)) {
                        tags.push("a join in a join".to_owned());
                    }
                    side.tags(tags);
                }
            }
        }
    }
}

/// What a SELECT with aggregates has beside them.
#[derive(Debug, Clone, Default)]
pub struct Groups {
    /// GROUP BY so many of its first items; nothing for 0.
    pub keys: usize,
    /// HAVING.
    pub having: Option<Expr>,
}

/// A SELECT, a VALUES list, or two queries under a set operation.
#[derive(Debug, Clone)]
pub enum Body {
    /// A SELECT.
    Select {
        /// DISTINCT.
        distinct: bool,
        /// The select list, each item with its alias.
        items: Vec<(Expr, Option<String>)>,
        /// FROM.
        from: From,
        /// WHERE.
        filter: Option<Expr>,
        /// GROUP BY and HAVING.
        groups: Option<Groups>,
    },
    /// Rows.
    Values(Vec<Vec<Expr>>),
    /// `(…) UNION (…)` and its like.
    Set(&'static str, Box<Query>, Box<Query>),
}

/// A query with its ends.
#[derive(Debug, Clone)]
pub struct Query {
    /// What gives the rows.
    pub body: Body,
    /// ORDER BY every output, so that the order is fixed: each with its direction.
    pub order: Vec<&'static str>,
    /// LIMIT, and whether it is written as FETCH FIRST.
    pub limit: Option<(Expr, bool)>,
    /// OFFSET.
    pub offset: Option<Expr>,
}

/// A statement.
#[derive(Debug, Clone)]
pub enum Statement {
    /// Rows.
    Query(Query),
    /// `INSERT INTO table`.
    Insert(String, Query),
    /// `UPDATE table SET … WHERE …`.
    Update(String, Vec<(String, Expr)>, Option<Expr>),
    /// `DELETE FROM table WHERE …`.
    Delete(String, Option<Expr>),
    /// A text of its own.
    Raw(Expr),
}

/// A statement's text, and its parameters: type and value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Asked {
    /// The text.
    pub sql: String,
    /// The parameters.
    pub params: Vec<(u32, Text)>,
}

/// A table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    /// Its name.
    pub name: String,
    /// Its columns: name and type.
    pub columns: Vec<(String, u32)>,
    /// Its rows.
    pub rows: Vec<Vec<Text>>,
}

/// A statement in the form that a recording holds and both sides are asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Case {
    /// As it is written.
    pub plain: Asked,
    /// Fenced.
    pub fenced: Asked,
    /// Whether SQL fixes the order of the rows, or this engine and 17.11 both keep the table's.
    pub ordered: bool,
    /// The table whose rows are compared after it.
    pub after: Option<String>,
    /// The forms it was made of.
    pub tags: Vec<String>,
}

/// A name as SQL reads it back.
pub fn quoted(name: &str) -> String {
    let plain = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_';
    let first = name.starts_with(|c: char| c.is_ascii_lowercase());
    if first && name.chars().all(plain) && name != "select" {
        return name.to_owned();
    }
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A string literal.
pub fn string(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn type_name(ty: u32) -> String {
    nucleus_sql::types::format_type(nucleus_sql::PgType::bare(ty))
}

struct Printer {
    fenced: bool,
    asked: Asked,
    ctes: usize,
}

impl Printer {
    fn push(&mut self, text: &str) {
        self.asked.sql.push_str(text);
    }

    fn param(&mut self, ty: u32, value: &Text) {
        self.asked.params.push((ty, value.clone()));
        let _ = write!(self.asked.sql, "${}", self.asked.params.len());
    }

    fn literal(&mut self, value: &Text, ty: u32, style: Style) {
        if style == Style::Param || (self.fenced && !is_bad(ty, value)) {
            // 17.11 finds the type of an `unknown` one as it does that of an untyped literal.
            let ty = if style == Style::Bare { 705 } else { ty };
            // A cast gives a column its name, in this text as well.
            let short = matches!((ty, value), (16 | 23, Some(_)));
            let named = style == Style::Cast || (style == Style::Plain && !short);
            self.push(if named { "CAST(" } else { "" });
            self.param(ty, value);
            return self.push(&if named {
                format!(" AS {})", type_name(ty))
            } else {
                String::new()
            });
        }
        let text = value.as_deref().map_or("NULL".to_owned(), string);
        let name = type_name(ty);
        let text = match (style, ty, value) {
            (Style::Bare, ..) => text,
            (Style::Cast, ..) => format!("CAST({text} AS {name})"),
            (_, 16, Some(value)) if value == "t" || value == "f" => {
                if value == "t" { "true" } else { "false" }.to_owned()
            }
            (_, 23, Some(value)) if value.parse::<i32>().is_ok() => {
                if value.starts_with('-') {
                    format!("({value})")
                } else {
                    value.clone()
                }
            }
            _ => format!("{text}::{name}"),
        };
        self.push(&text);
    }

    fn expr(&mut self, expr: &Expr) {
        match expr {
            Expr::Column(name, _) => self.push(name),
            Expr::Literal(value, ty, style) => self.literal(value, *ty, *style),
            Expr::Form(rule, args) => {
                self.push(&rule.pieces[0]);
                // Nothing about `$1 IS NULL` gives a parameter its type: the literal is a text.
                let open = self.fenced
                    && ["({T} IS NULL)", "({T} IS NOT NULL)"].contains(&rule.tag.as_str());
                // `int4('0')` is a cast of the text, and `int4($1)` one of a parameter of its type:
                // for one of an unknown type 17.11 looks for a function.
                let cast = self.fenced
                    && args.len() == 1
                    && rule.pieces[0]
                        .strip_suffix('(')
                        .map(|name| name.trim_matches('"'))
                        == Some(short(rule.ty));
                for (n, arg) in args.iter().enumerate() {
                    match arg {
                        Expr::Literal(value, _, Style::Bare) if cast && !is_bad(rule.ty, value) => {
                            self.param(rule.ty, value);
                        }
                        // Of a shape's text.
                        arg if rule.pieces[n].ends_with(" WHERE ") => self.condition(arg),
                        Expr::Literal(value, _, Style::Bare)
                            if open || self.fenced && counted(&rule.pieces[n]) =>
                        {
                            self.param(25, value);
                        }
                        arg => self.expr(arg),
                    }
                    self.push(&rule.pieces[n + 1]);
                }
            }
        }
    }

    fn list(&mut self, exprs: &[Expr]) {
        for (n, expr) in exprs.iter().enumerate() {
            self.push(if n > 0 { ", " } else { "" });
            self.expr(expr);
        }
    }

    fn filter(&mut self, filter: Option<&Expr>, from: &From) {
        let Some(filter) = filter else {
            return;
        };
        self.push(" WHERE ");
        // Without a column it is asked once, before a row is joined, on both sides.
        if !self.fenced || !filter.reads() {
            return self.condition(filter);
        }
        self.fence(&[from.inner(), vec![filter]].concat(), &from.sides());
    }

    fn condition(&mut self, filter: &Expr) {
        if !self.fenced {
            return self.expr(filter);
        }
        self.fence(&[filter], &[]);
    }

    fn fence(&mut self, filters: &[&Expr], sides: &[&str]) {
        // Both sides test the conditions under AND one after the other, and a NULL ends the row
        // as a false does. 17.11 sorts them by their cost, but not under a CASE.
        let mut all = Vec::new();
        for filter in filters {
            conjuncts(filter, &mut all);
        }
        let Some(last) = all.pop() else {
            return;
        };
        // True of every row, and 17.11 does not see it.
        if !sides.is_empty() {
            self.push(&format!(
                "CASE WHEN num_nulls({}) >= 0 THEN ",
                sides.join(", ")
            ));
        }
        for one in &all {
            self.push("CASE WHEN ");
            self.expr(one);
            self.push(" THEN ");
        }
        self.push("(");
        self.expr(&last);
        self.push(") IS TRUE");
        self.push(&" ELSE false END".repeat(all.len() + usize::from(!sides.is_empty())));
    }

    fn from(&mut self, from: &From) {
        match from {
            From::Nothing => {}
            From::Table(name, alias) => {
                self.push(name);
                if let Some(alias) = alias {
                    self.push(&format!(" AS {alias}"));
                }
            }
            From::Query(query, alias) if self.fenced => {
                self.ctes += 1;
                let cte = format!("m{}", self.ctes);
                self.push(&format!("(WITH {cte} AS MATERIALIZED ("));
                self.query(query);
                self.push(&format!(") SELECT * FROM {cte} OFFSET 0) {alias}"));
            }
            From::Query(query, alias) => {
                self.push("(");
                self.query(query);
                self.push(&format!(") {alias}"));
            }
            From::Join(join) => {
                self.from(&join.left);
                let natural = matches!(join.on, On::Natural);
                self.push(if natural { " NATURAL " } else { " " });
                self.push(join.word);
                let nested = matches!(join.right, From::Join(_));
                self.push(if nested { " (" } else { " " });
                self.from(&join.right);
                self.push(if nested { ")" } else { "" });
                match &join.on {
                    On::Natural => {}
                    On::Using(names) => self.push(&format!(" USING ({})", names.join(", "))),
                    On::Conditions(all) => {
                        // 17.11 needs the equalities bare for a FULL JOIN, and asks them first
                        // whatever their place, as is done here.
                        let fenced = self.fenced;
                        let bare = all.iter().filter(|(key, _)| *key || !fenced);
                        for (n, (_, one)) in bare.enumerate() {
                            self.push(if n > 0 { " AND " } else { " ON " });
                            self.expr(one);
                        }
                        let others = all.iter().filter(|(key, _)| !key && fenced);
                        let others: Vec<&Expr> = others.map(|(_, one)| one).collect();
                        if !others.is_empty() {
                            self.push(" AND ");
                            let below = match join.word {
                                "JOIN" => [join.left.inner(), join.right.inner()].concat(),
                                _ => Vec::new(),
                            };
                            self.fence(&[below, others].concat(), &from.sides());
                        }
                    }
                }
            }
        }
    }

    fn query(&mut self, query: &Query) {
        match &query.body {
            Body::Select {
                distinct,
                items,
                from,
                filter,
                groups,
            } => {
                self.push(if *distinct {
                    "SELECT DISTINCT "
                } else {
                    "SELECT "
                });
                for (n, (item, alias)) in items.iter().enumerate() {
                    self.push(if n > 0 { ", " } else { "" });
                    self.expr(item);
                    if let Some(alias) = alias {
                        self.push(&format!(" AS {}", quoted(alias)));
                    }
                }
                if !matches!(from, From::Nothing) {
                    self.push(" FROM ");
                    self.from(from);
                }
                self.filter(filter.as_ref(), from);
                let Some(groups) = groups else {
                    return self.ends(query);
                };
                let keys: Vec<String> = (1..=groups.keys).map(|key| key.to_string()).collect();
                if !keys.is_empty() {
                    self.push(&format!(" GROUP BY {}", keys.join(", ")));
                }
                if let Some(having) = &groups.having {
                    self.push(" HAVING ");
                    self.condition(having);
                }
            }
            Body::Values(rows) => {
                self.push("VALUES ");
                for (n, row) in rows.iter().enumerate() {
                    self.push(if n > 0 { ", (" } else { "(" });
                    self.list(row);
                    self.push(")");
                }
            }
            Body::Set(word, left, right) => {
                self.push("(");
                self.query(left);
                self.push(&format!(") {word} ("));
                self.query(right);
                self.push(")");
            }
        }
        self.ends(query);
    }

    fn ends(&mut self, query: &Query) {
        for (n, direction) in query.order.iter().enumerate() {
            let word = if n > 0 { "," } else { " ORDER BY" };
            self.push(&format!("{word} {}{direction}", n + 1));
        }
        if let Some((limit, false)) = &query.limit {
            self.push(" LIMIT ");
            self.expr(limit);
        }
        if let Some(offset) = &query.offset {
            self.push(" OFFSET ");
            self.expr(offset);
        }
        if let Some((limit, true)) = &query.limit {
            // Only a number stands without parentheses, a parameter does not.
            let number = !self.fenced
                && matches!(limit, Expr::Literal(Some(n), 23, Style::Plain) if n != "-1");
            self.push(if number {
                " FETCH FIRST "
            } else {
                " FETCH FIRST ("
            });
            self.expr(limit);
            self.push(if number { " ROWS ONLY" } else { ") ROWS ONLY" });
        }
    }

    fn statement(&mut self, statement: &Statement) {
        match statement {
            Statement::Query(query) => self.query(query),
            Statement::Insert(table, query) => {
                self.push(&format!("INSERT INTO {table} "));
                self.query(query);
            }
            Statement::Update(table, sets, filter) => {
                self.push(&format!("UPDATE {table} SET "));
                for (n, (column, value)) in sets.iter().enumerate() {
                    self.push(if n > 0 { ", " } else { "" });
                    self.push(&format!("{} = ", quoted(column)));
                    self.expr(value);
                }
                self.filter(filter.as_ref(), &From::Nothing);
            }
            Statement::Delete(table, filter) => {
                self.push(&format!("DELETE FROM {table}"));
                self.filter(filter.as_ref(), &From::Nothing);
            }
            Statement::Raw(text) => self.expr(text),
        }
    }
}

/// Whether a text ends before the argument of a `count`, which takes any type and gives none.
fn counted(piece: &str) -> bool {
    piece.ends_with("count(") || piece.ends_with("count(DISTINCT ")
}

/// The conditions of a WHERE, one after the other: an AND's, the two of a BETWEEN, and one for
/// each value of a NOT IN.
pub fn conjuncts(filter: &Expr, all: &mut Vec<Expr>) {
    match filter {
        Expr::Form(rule, args) if rule.tag.starts_with("({bool} AND ") => {
            args.iter().for_each(|arg| conjuncts(arg, all));
        }
        Expr::Form(rule, args)
            if rule.tag.starts_with("({T} BETWEEN {T}")
                || rule.tag.starts_with("({T} NOT IN (") =>
        {
            let words = match args.len() {
                3 if rule.tag.contains("BETWEEN") => vec![" >= ", " <= "],
                _ => vec![" <> "; args.len() - 1],
            };
            for (word, end) in words.into_iter().zip(&args[1..]) {
                let pieces = ["(", word, ")"].map(str::to_owned).to_vec();
                let types = vec![args[0].ty(), end.ty()];
                let rule = Rule {
                    tag: String::new(),
                    ty: 16,
                    pieces,
                    args: types,
                    weight: 0,
                };
                all.push(Expr::Form(
                    Arc::new(rule),
                    vec![args[0].clone(), end.clone()],
                ));
            }
        }
        other => all.push(other.clone()),
    }
}

fn tags_of(expr: &Expr, tags: &mut Vec<String>) {
    if let Expr::Form(rule, args) = expr {
        tags.push(rule.tag.clone());
        args.iter().for_each(|arg| tags_of(arg, tags));
    }
}

impl Join {
    /// The query of each side alone, with its part of the equalities.
    fn alone(&self) -> [Statement; 2] {
        fn reads(expr: &Expr, names: &[&str]) -> bool {
            match expr {
                Expr::Column(name, _) => {
                    let of = name.split_once('.').map(|(of, _)| of);
                    of.is_some_and(|of| names.contains(&of))
                }
                Expr::Literal(..) => false,
                Expr::Form(_, args) => args.iter().any(|arg| reads(arg, names)),
            }
        }
        [&self.left, &self.right].map(|side| {
            let one = Expr::Literal(Some("1".to_owned()), 23, Style::Plain);
            let mut items = vec![(one, None)];
            if let On::Conditions(all) = &self.on {
                let names = side.names();
                for (_, equal) in all.iter().filter(|(key, _)| *key) {
                    if let Expr::Form(_, args) = equal {
                        let of = args.iter().filter(|arg| reads(arg, &names));
                        items.extend(of.map(|arg| (arg.clone(), None)));
                    }
                }
            }
            Statement::Query(Query {
                body: Body::Select {
                    distinct: false,
                    items,
                    from: side.clone(),
                    filter: None,
                    groups: None,
                },
                order: Vec::new(),
                limit: None,
                offset: None,
            })
        })
    }
}

impl Query {
    /// Each side of each join in it, as a statement of its own.
    fn sides(&self, all: &mut Vec<Statement>) {
        fn from(of: &From, all: &mut Vec<Statement>) {
            match of {
                From::Nothing | From::Table(..) => {}
                From::Query(query, _) => query.sides(all),
                From::Join(join) => {
                    all.extend(join.alone());
                    from(&join.left, all);
                    from(&join.right, all);
                }
            }
        }
        match &self.body {
            Body::Select { from: of, .. } => from(of, all),
            Body::Values(_) => {}
            Body::Set(_, left, right) => {
                left.sides(all);
                right.sides(all);
            }
        }
    }

    /// Whether the order of its rows is fixed (see [`Case::ordered`]).
    pub fn ordered(&self) -> bool {
        !self.order.is_empty()
            || match &self.body {
                Body::Select { distinct: true, .. } | Body::Set(..) => false,
                Body::Select {
                    groups: Some(_), ..
                } => false,
                Body::Select {
                    from: From::Query(query, _),
                    ..
                } => query.ordered(),
                Body::Select {
                    from: From::Join(_),
                    ..
                } => false,
                _ => true,
            }
    }

    fn tags(&self, tags: &mut Vec<String>) {
        let mut tag = |on: bool, tag: &str| {
            if on {
                tags.push(tag.to_owned());
            }
        };
        tag(!self.order.is_empty(), "ORDER BY");
        tag(matches!(self.limit, Some((_, false))), "LIMIT");
        tag(matches!(self.limit, Some((_, true))), "FETCH FIRST");
        tag(self.offset.is_some(), "OFFSET");
        let ends = self.limit.iter().map(|(limit, _)| limit);
        ends.chain(&self.offset).for_each(|e| tags_of(e, tags));
        match &self.body {
            Body::Select {
                distinct,
                items,
                from,
                filter,
                groups,
            } => {
                let having = groups.as_ref().and_then(|groups| groups.having.as_ref());
                let grouped = matches!(from, From::Join(_)).then_some(groups.as_ref());
                let grouped = grouped.flatten().map(|groups| groups.keys);
                // The merged column of a USING has no table before its name.
                let merged =
                    |item: &Expr| matches!(item, Expr::Column(name, _) if !name.contains('.'));
                let of_merged =
                    |item: &Expr| matches!(item, Expr::Form(_, args) if args.iter().any(merged));
                let among = |items: &[(Expr, _)], is: &dyn Fn(&Expr) -> bool| {
                    items.iter().any(|(item, _)| is(item))
                };
                let words = [
                    (*distinct, "DISTINCT"),
                    (filter.is_some(), "WHERE"),
                    (grouped.is_some_and(|keys| keys > 0), "groups of a join"),
                    (grouped == Some(0), "aggregates of a join"),
                    (grouped.is_some() && having.is_some(), "HAVING over a join"),
                    (
                        grouped.is_some_and(|keys| among(&items[..keys], &merged)),
                        "a merged column as a key",
                    ),
                    (
                        grouped.is_some_and(|keys| among(&items[keys..], &of_merged)),
                        "an aggregate of a merged column",
                    ),
                ];
                let words = words.iter().filter(|(on, _)| *on);
                having.into_iter().for_each(|e| tags_of(e, tags));
                tags.extend(words.map(|(_, word)| (*word).to_owned()));
                let exprs = items.iter().map(|(item, _)| item).chain(filter);
                exprs.for_each(|e| tags_of(e, tags));
                from.tags(tags);
            }
            Body::Values(rows) => {
                tags.push("VALUES".to_owned());
                rows.iter().flatten().for_each(|e| tags_of(e, tags));
            }
            Body::Set(word, left, right) => {
                tags.push((*word).to_owned());
                left.tags(tags);
                right.tags(tags);
            }
        }
    }
}

impl Statement {
    /// Each side of each join in it, as a statement of its own.
    pub fn sides(&self) -> Vec<Statement> {
        let mut all = Vec::new();
        if let Statement::Query(query) | Statement::Insert(_, query) = self {
            query.sides(&mut all);
        }
        all
    }

    /// Both texts and what is known of the statement.
    pub fn case(&self) -> Case {
        let asked = |fenced| {
            let mut printer = Printer {
                fenced,
                asked: Asked::default(),
                ctes: 0,
            };
            printer.statement(self);
            printer.asked
        };
        let mut tags = Vec::new();
        let (table, exprs) = match self {
            Statement::Query(query) => {
                query.tags(&mut tags);
                (None, Vec::new())
            }
            Statement::Insert(table, query) => {
                tags.push("INSERT".to_owned());
                query.tags(&mut tags);
                (Some(table), Vec::new())
            }
            Statement::Update(table, sets, filter) => {
                tags.push("UPDATE".to_owned());
                let sets = sets.iter().map(|(_, value)| value);
                (Some(table), sets.chain(filter).collect())
            }
            Statement::Delete(table, filter) => {
                tags.push("DELETE".to_owned());
                (Some(table), filter.iter().collect())
            }
            Statement::Raw(text) => (None, vec![text]),
        };
        exprs.iter().for_each(|e| tags_of(e, &mut tags));
        tags.sort();
        tags.dedup();
        Case {
            plain: asked(false),
            fenced: asked(true),
            ordered: match self {
                Statement::Query(query) => query.ordered(),
                // The shapes of `grammar.rs`: an ORDER BY there settles the order of all rows.
                Statement::Raw(Expr::Form(rule, _)) => {
                    rule.pieces.iter().any(|piece| piece.contains(" ORDER BY "))
                }
                _ => false,
            },
            after: table.cloned(),
            tags,
        }
    }
}
