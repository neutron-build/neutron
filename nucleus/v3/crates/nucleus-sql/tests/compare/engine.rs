//! The engine's side: a statement bound, planned and run over the double's tables, and its
//! answer as texts. Every kernel is called through a [`slot`], which counts the call, and which
//! can be given a broken kernel in its place.

use crate::support;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};

use nucleus_exec::batch::Rows;
use nucleus_exec::functions::{Call, Function, Kernel, Stop, Stopped, families};
use nucleus_exec::memory::{Account, List};
use nucleus_exec::vector::{Data, Num};
use nucleus_exec::{Context, ExecError, Form, Kind, Type, Vector};
use nucleus_exec_testkit::table::{MemStorage, Table as Stored};
use nucleus_exec_testkit::values::{Value, context, numeric_text, text, vector};
use nucleus_sql::plan::{Plan, Planner, Run};
use nucleus_sql::{
    BindInput, BoundStatement, CastRow, Catalog, CatalogId, Const, Expr as Bound, FamilyOperator,
    FamilyProc, FamilyRow, FunctionRow, InputError, Object, OperatorRow, PgType, Privilege,
    Relation, SchemaId, TypeRow,
};
use support::MemCatalog;

use crate::case::{Asked, Body, Case, Expr, From, Query, Statement, Text};
use crate::grammar::World;
use crate::intended;

/// What a statement gives.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Answer {
    /// The columns: name and type.
    pub columns: Vec<(String, String)>,
    /// The rows, none after an error.
    pub rows: Vec<Vec<Text>>,
    /// The SQLSTATE and the message.
    pub error: Option<(String, String)>,
    /// The table's rows after a statement that writes.
    pub after: Option<Vec<Vec<Text>>>,
}

impl Answer {
    /// Whether it has a row, of its own or of the table that was written.
    pub fn shows(&self) -> bool {
        let after = self.after.as_ref().is_some_and(|rows| !rows.is_empty());
        self.error.is_none() && (after || !self.rows.is_empty())
    }
}

/// How often a function was called, for how many rows, and what it raised.
#[derive(Debug, Clone, Default)]
pub struct Count {
    /// Its name.
    pub name: &'static str,
    /// The calls.
    pub calls: usize,
    /// Their rows.
    pub rows: usize,
    /// The SQLSTATEs, and how often.
    pub raised: BTreeMap<String, usize>,
}

/// A fault that is planted to see whether the comparison finds it.
#[derive(Debug, Clone, Copy)]
pub enum Fault {
    /// This function in the place of the engine's.
    Kernel(&'static Function),
    /// What an operator or the binder would do wrong, done to the answer.
    Answer(fn(&mut Answer)),
}

thread_local! {
    static COUNTS: RefCell<BTreeMap<u32, Count>> = const { RefCell::new(BTreeMap::new()) };
    static PLANTED: Cell<Option<Fault>> = const { Cell::new(None) };
}

/// Plant a fault for this thread, or take it away.
pub fn plant(fault: Option<Fault>) {
    PLANTED.set(fault);
}

/// This thread's counts since they were last asked for.
pub fn counts() -> BTreeMap<u32, Count> {
    COUNTS.take()
}

fn slot<const N: usize>(call: &mut Call<'_>) -> Result<(), Stop> {
    let engines = families().flatten().nth(N).unwrap();
    let function = match PLANTED.get() {
        Some(Fault::Kernel(planted)) if planted.oid == engines.oid => planted,
        _ => engines,
    };
    let (args, types, rows) = (call.args, call.types, call.rows);
    let done = function.call(args, types, rows, call.out, call.result, call.cx);
    let done = done.map_err(Stopped::of_same_rows);
    COUNTS.with_borrow_mut(|counts| {
        let count = counts.entry(engines.oid).or_default();
        count.name = engines.name;
        count.calls += 1;
        count.rows += rows.len();
        if let Err(Stop::Fault(fault)) = &done {
            let code = fault.error.parts().sqlstate.into_owned();
            *count.raised.entry(code).or_default() += 1;
        }
    });
    done
}

/// A kernel is a plain `fn`, so each function needs one of its own to be known by.
macro_rules! slots {
    ($($row:literal)*) => { [$(slots!(@ $row; 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15)),*] };
    (@ $row:literal; $($n:literal)*) => { [$(slot::<{ $row * 16 + $n }>),*] };
}
static SLOTS: [[Kernel; 16]; 64] = slots!(
    0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33 34
    35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63
);

/// The engine's function of that OID, behind its slot.
fn hooked(oid: u32) -> Option<&'static Function> {
    static ALL: OnceLock<HashMap<u32, Function>> = OnceLock::new();
    let all = ALL.get_or_init(|| {
        let of = |(n, f): (usize, &'static Function)| {
            let kernel = SLOTS
                .as_flattened()
                .get(n)
                .expect("more functions than slots");
            // The engine's own row says what becomes of a NULL.
            let slot = Function::nullable(f.oid, f.name, f.args, *kernel);
            (f.oid, slot.with(f.volatility))
        };
        families().flatten().enumerate().map(of).collect()
    });
    all.get(&oid)
}

/// The catalog double, but a literal is read by the engine's own input function, as the
/// catalog of the product will have it.
#[derive(Debug, Clone)]
pub struct Tables(MemCatalog);

/// A value through an input or an output function.
fn through(
    function: &'static Function,
    arg: Vector,
    (from, to): (Type, Type),
    form: Form,
    cx: &Context,
) -> Result<Vector, ExecError> {
    let mut out = Vector::new(form, 1, &cx.account)?;
    let args = [Arc::new(arg)];
    let done = function.call(&args, &[from], Rows::new(&[0])?, &mut out, to, cx);
    let error = |stopped: Stopped| match stopped.of_row(0) {
        Stop::Fault(fault) => fault.error,
        Stop::Whole(error) => error,
    };
    done.map_err(error).map(|()| out)
}

const TEXT: Type = Type::of(25);

impl Catalog for Tables {
    fn input(&self, ty: PgType, literal: &str) -> Result<Const, InputError> {
        let of = Type {
            oid: ty.oid,
            typmod: ty.typmod,
        };
        let (Some(input), Some(output), Some(form)) = (of.input(), of.output(), of.form()) else {
            return self.0.input(ty, literal);
        };
        let (cx, account) = context(1 << 20, 1);
        let account: Arc<dyn Account> = account;
        let bytes = Value::Text(Box::leak(literal.to_owned().into_boxed_str()));
        let arg = vector(Kind::Bytes, &[bytes], &account).unwrap();
        let input = hooked(input.oid).unwrap_or(input);
        let value = through(input, arg, (TEXT, of), form, &cx).map_err(|error| {
            let parts = error.parts();
            InputError {
                code: parts.sqlstate.into_owned(),
                message: parts.message.into_owned(),
                detail: parts.detail.map(|detail| detail.into_owned()),
            }
        })?;
        let out = through(output, value, (of, TEXT), Kind::Bytes.into(), &cx).unwrap();
        Ok(Const {
            r#type: ty,
            text: Some(text(&out, 0)),
        })
    }
    fn namespace(&self, name: &str) -> Option<SchemaId> {
        self.0.namespace(name)
    }
    fn relation(&self, schema: SchemaId, name: &str) -> Option<Relation> {
        self.0.relation(schema, name)
    }
    fn type_named(&self, schema: SchemaId, name: &str) -> Option<TypeRow> {
        self.0.type_named(schema, name)
    }
    fn type_of(&self, oid: u32) -> Option<TypeRow> {
        self.0.type_of(oid)
    }
    fn functions(&self, schema: SchemaId, name: &str) -> Vec<FunctionRow> {
        self.0.functions(schema, name)
    }
    fn operators(&self, schema: SchemaId, name: &str, arity: u8) -> Vec<OperatorRow> {
        self.0.operators(schema, name, arity)
    }
    fn type_families(&self, ty: u32) -> Vec<FamilyRow> {
        self.0.type_families(ty)
    }
    fn family_operators(&self, family: CatalogId, left: u32, right: u32) -> Vec<FamilyOperator> {
        self.0.family_operators(family, left, right)
    }
    fn family_procs(&self, family: CatalogId, left: u32, right: u32) -> Vec<FamilyProc> {
        self.0.family_procs(family, left, right)
    }
    fn function_body(&self, function: CatalogId) -> Vec<Bound> {
        self.0.function_body(function)
    }
    fn cast(&self, source: u32, target: u32) -> Option<CastRow> {
        self.0.cast(source, target)
    }
    fn privilege(&self, role: &str, object: Object, what: Privilege, columns: &[u16]) -> bool {
        self.0.privilege(role, object, what, columns)
    }
    fn usage(&self, role: &str, schema: SchemaId) -> bool {
        self.0.usage(role, schema)
    }
    fn version(&self) -> u64 {
        self.0.version()
    }
}

/// What becomes of a form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probe {
    /// It runs, or raises an error of its values.
    Runs,
    /// 0A000.
    Waits,
    /// It does not bind.
    Fails,
}

/// The engine over the tables of a world.
#[derive(Debug)]
pub struct Engine {
    /// The catalog with the tables.
    pub catalog: Tables,
    storages: Vec<MemStorage>,
}

type Outcome = (Vec<Vec<Text>>, Option<(String, String)>);

/// Batches of so many rows, and which storage: how many rows that are not visible lie before
/// each that is.
const RUNS: [(usize, usize); 3] = [(1, 0), (3, 1), (1024, 0)];
const HIDDEN: [usize; 2] = [0, 1];
const ROOM: usize = 1 << 24;

impl Engine {
    /// With these tables.
    pub fn new(world: &World) -> Engine {
        static BASE: OnceLock<MemCatalog> = OnceLock::new();
        let mut catalog = BASE.get_or_init(MemCatalog::new).clone();
        for table in &world.0 {
            let columns = table.columns.iter().map(|(name, ty)| (name.as_str(), *ty));
            catalog.add_table(&table.name, &columns.collect::<Vec<_>>());
        }
        let mut engine = Engine {
            catalog: Tables(catalog),
            storages: Vec::new(),
        };
        let mut known = HashMap::new();
        let mut tables = HashMap::new();
        for table in &world.0 {
            let id = support::relation_id(&engine.catalog.0, support::PUBLIC, &table.name);
            let mut row = |row: &Vec<Text>| {
                let cells = row.iter().zip(&table.columns);
                let cell = |(cell, (_, ty)): (&Text, &(String, u32))| {
                    let read = || engine.value(cell, *ty).expect("a value of its type");
                    *known.entry((cell.clone(), *ty)).or_insert_with(read)
                };
                cells.map(cell).collect::<Vec<Value>>()
            };
            let rows: Vec<_> = table.rows.iter().map(&mut row).collect();
            let kind = |ty: u32| match Type::of(ty).form() {
                Some(Form::Scalar(kind)) => kind,
                other => panic!("the double has no column of {other:?}"),
            };
            let kinds = table.columns.iter().map(|(_, ty)| kind(*ty)).collect();
            tables.insert(
                id.0,
                Stored {
                    kinds,
                    rows,
                    hidden: None,
                    broken: false,
                },
            );
        }
        let stored = |between| {
            let mut tables = tables.clone();
            for table in tables.values_mut().filter(|_| between > 0) {
                // A row like one that is there is the hardest to notice, so it stands twice.
                let hidden = table.rows.last().cloned();
                table.hidden = hidden.map(|row| (row, between));
            }
            MemStorage { tables }
        };
        engine.storages = HIDDEN.map(stored).into();
        engine
    }

    /// The value of a text, read by the engine.
    fn value(&self, value: &Text, ty: u32) -> Option<Value> {
        let Some(literal) = value else {
            return Some(Value::Null);
        };
        let name = nucleus_sql::types::format_type(PgType::bare(ty));
        let sql = format!("SELECT {}::{name}", crate::case::string(literal));
        let plan = self
            .plan(
                &self
                    .bind(&Asked {
                        sql,
                        params: Vec::new(),
                    })
                    .ok()?,
            )
            .ok()?;
        let (cx, _) = context(ROOM, 1);
        let mut run = Run::new(&plan, &cx, &MemStorage::default(), ROOM).ok()?;
        let batch = run.next_batch().ok()??;
        let vector = batch.columns().first()?;
        let at = usize::from(batch.rows().next()?);
        Some(value_of(vector, at))
    }

    fn bind(&self, asked: &Asked) -> Result<BoundStatement, (String, String)> {
        let types: Vec<u32> = asked.params.iter().map(|(ty, _)| *ty).collect();
        let input = BindInput {
            role: "postgres",
            database: "postgres",
            search_path: support::DEFAULT_PATH,
            catalog: &self.catalog,
            param_types: &types,
        };
        let bound = nucleus_sql::parse(&asked.sql).and_then(|parsed| parsed.bind(0, &input));
        bound.map_err(|error| {
            let parts = error.parts();
            (parts.sqlstate, parts.message)
        })
    }

    fn plan(&self, bound: &BoundStatement) -> Result<Plan, (String, String)> {
        let (cx, _) = context(ROOM, 1);
        let planner = Planner {
            catalog: &self.catalog,
            functions: &hooked,
            cx: &cx,
        };
        planner.plan(bound).map_err(|error| told(&error))
    }

    /// Whether the statement is bound and planned, whatever becomes of its values.
    pub fn runs(&self, asked: &Asked) -> bool {
        self.bind(asked).and_then(|bound| self.plan(&bound)).is_ok()
    }

    /// Whether the statement is refused as one that waits for its card.
    pub fn waits(&self, case: &Case) -> bool {
        let planned = self.bind(&case.plain).and_then(|bound| self.plan(&bound));
        let refused = planned.err().filter(|(code, _)| code == "0A000");
        refused.is_some_and(|error| intended::refusal(&error, case).is_some())
    }

    /// Whether the statement runs and shows a row.
    pub fn shows(&self, case: &Case) -> bool {
        self.ask(case).is_ok_and(|answer| answer.shows())
    }

    /// What becomes of a form.
    pub fn probe(&self, expr: &Expr) -> Probe {
        let items = vec![(expr.clone(), None)];
        let body = Body::Select {
            distinct: false,
            items,
            from: From::Nothing,
            filter: None,
            groups: None,
        };
        let query = Query {
            body,
            order: Vec::new(),
            limit: None,
            offset: None,
        };
        let case = Statement::Query(query).case();
        let asked = &case.plain;
        match self.bind(asked).map(|bound| self.plan(&bound)) {
            Ok(Ok(_)) => Probe::Runs,
            Err((code, _)) if code != "0A000" => Probe::Fails,
            Ok(Err((code, message))) if code != "0A000" => panic!("{}: {message}", asked.sql),
            _ => Probe::Waits,
        }
    }

    /// The answer, or what the runs of one statement do not agree in.
    pub fn ask(&self, case: &Case) -> Result<Answer, String> {
        let mut answer = self.asked(&case.plain)?;
        if let (Some(table), None) = (&case.after, &answer.error) {
            let sql = format!("SELECT * FROM {table}");
            answer.after = Some(
                self.asked(&Asked {
                    sql,
                    params: Vec::new(),
                })?
                .rows,
            );
        }
        if let Some(Fault::Answer(spoil)) = PLANTED.get() {
            spoil(&mut answer);
        }
        Ok(answer)
    }

    fn asked(&self, asked: &Asked) -> Result<Answer, String> {
        let failed = |error| {
            Ok(Answer {
                error: Some(error),
                ..Answer::default()
            })
        };
        let bound = match self.bind(asked) {
            Ok(bound) => bound,
            Err(error) => return failed(error),
        };
        let plan = match self.plan(&bound) {
            Ok(plan) => plan,
            Err(error) => return failed(error),
        };
        let column = |c: &nucleus_sql::OutputColumn| {
            (c.name.clone(), nucleus_sql::types::format_type(c.r#type))
        };
        let types: Vec<u32> = bound.outputs.iter().map(|c| c.r#type.oid).collect();
        let params: Result<Vec<_>, _> = asked
            .params
            .iter()
            .map(|(ty, v)| {
                let value = self
                    .value(v, *ty)
                    .ok_or(format!("the parameter {v:?} is not read"))?;
                Ok::<_, String>((*ty, value))
            })
            .collect();
        let params = params?;
        let mut first: Option<Outcome> = None;
        for (size, storage) in RUNS {
            let got = self.run(&plan, &types, &params, (size, ROOM, storage))?;
            match &first {
                Some(first) if *first != got => {
                    return Err(format!(
                        "batches of {size} give {got:?}, those of 1 {first:?}"
                    ));
                }
                _ => first = Some(got),
            }
        }
        let (rows, error) = first.unwrap();
        // With little memory it is the same answer or a refusal.
        let sum: usize = asked.sql.bytes().map(usize::from).sum();
        // Of a full batch some amounts are enough for a part only, and it is cut in two.
        let rooms = if rows.len() > 1000 {
            0..14
        } else {
            sum % 9..sum % 9 + 1
        };
        for room in rooms.map(|n| 16 << n) {
            let (few, short) = self.run(&plan, &types, &params, (1024, room, 1))?;
            if short != error && short.as_ref().is_none_or(|(code, _)| code != "53200") {
                return Err(format!("with little memory {short:?} and not {error:?}"));
            }
            if short.is_none() && few != rows {
                return Err(format!("with little memory {few:?} and not {rows:?}"));
            }
        }
        let columns = bound.outputs.iter().map(column).collect();
        // A client is told the columns of a statement that then fails, but 17.11 is not asked.
        let columns = if error.is_some() { Vec::new() } else { columns };
        Ok(Answer {
            columns,
            rows,
            error,
            after: None,
        })
    }

    fn run(
        &self,
        plan: &Plan,
        types: &[u32],
        params: &[(u32, Value)],
        (size, cap, storage): (usize, usize, usize),
    ) -> Result<Outcome, String> {
        let (mut cx, account) = context(cap, size);
        let (_, callers) = context(ROOM, 1);
        let callers: Arc<dyn Account> = callers;
        let constant = |(ty, value): &(u32, Value)| {
            let one = vector(Type::of(*ty).form().unwrap(), &[*value], &callers).unwrap();
            Arc::new(one.into_constant().unwrap())
        };
        cx.parameters = Arc::new(List::of(params.iter().map(constant), &callers).unwrap());
        let mut rows = Vec::new();
        let mut error = None;
        match Run::new(plan, &cx, &self.storages[storage], ROOM) {
            Err(refused) => error = Some(told(&refused)),
            Ok(mut run) => loop {
                match run.next_batch() {
                    Ok(None) => break,
                    Err(raised) => {
                        error = Some(told(&raised));
                        break;
                    }
                    Ok(Some(batch)) => {
                        if batch.columns().len() != types.len() {
                            return Err(format!("{} columns", batch.columns().len()));
                        }
                        for row in batch.rows() {
                            let cells = batch.columns().iter().zip(types);
                            let cell = |(c, ty): (&Arc<Vector>, &u32)| shown(c, row.into(), *ty);
                            rows.push(cells.map(cell).collect::<Result<_, _>>()?);
                        }
                    }
                }
            },
        }
        drop(cx);
        if account.used() != 0 {
            return Err(format!(
                "{} bytes are still charged after the run",
                account.used()
            ));
        }
        // A client is shown no row of a statement that failed.
        if error.is_some() {
            rows.clear();
        }
        Ok((rows, error))
    }
}

fn told(error: &ExecError) -> (String, String) {
    let parts = error.parts();
    (parts.sqlstate.into_owned(), parts.message.into_owned())
}

/// A value as a client sees it: by the type's output function. What the kit prints as 17.11 does
/// must be the same text, so that a value is not hidden behind an output function's mistake.
fn shown(column: &Arc<Vector>, row: usize, ty: u32) -> Result<Text, String> {
    if column.is_null(row) {
        return Ok(None);
    }
    // An `unknown` literal is a text.
    let of = Type::of(if ty == 705 { 25 } else { ty });
    let kits = match of.oid {
        16 | 20 | 21 | 23 | 25 | 1043 | 2950 => Some(text(column, row)),
        1700 => Some(numeric_text(column, row)),
        _ => None,
    };
    let Some(output) = of.output().and_then(|output| hooked(output.oid)) else {
        return kits
            .map(Some)
            .ok_or(format!("no output function of the type {ty}"));
    };
    let (cx, account) = context(ROOM, 1);
    let account: Arc<dyn Account> = account;
    let mut one = Vector::new(column.form(), 1, &account).map_err(|e| e.to_string())?;
    one.copy(0, column, row).map_err(|e| e.to_string())?;
    let out =
        through(output, one, (of, TEXT), Kind::Bytes.into(), &cx).map_err(|e| e.to_string())?;
    let given = text(&out, 0);
    match kits {
        Some(kits) if kits != given => Err(format!("{kits:?} is put out as {given:?}")),
        _ => Ok(Some(given)),
    }
}

fn value_of(vector: &Vector, row: usize) -> Value {
    if vector.is_null(row) {
        return Value::Null;
    }
    let row = row * vector.stride();
    let leaked = |span| Box::leak(vector.bytes(span).unwrap().to_vec().into_boxed_slice());
    match vector.data() {
        Data::Bool(cells) => Value::Bool(cells[row]),
        Data::Int2(cells) => Value::Int2(cells[row]),
        Data::Int4(cells) => Value::Int(cells[row]),
        Data::Int8(cells) => Value::Int8(cells[row]),
        Data::Float4(cells) => Value::Float4(cells[row]),
        Data::Float8(cells) => Value::Float8(cells[row]),
        Data::Interval(cells) => Value::Interval(cells[row]),
        Data::Uuid(cells) => Value::Uuid(cells[row]),
        Data::Bytes(cells) => Value::Bytes(leaked(cells[row])),
        Data::Numeric(cells) => match cells[row] {
            Num::Big(span) => Value::Big(leaked(span)),
            small => Value::Num(small),
        },
        other => panic!("no value of {other:?}"),
    }
}
