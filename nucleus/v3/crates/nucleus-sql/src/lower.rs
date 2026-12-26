//! From bound expressions to the programs of `nucleus-exec` (docs/C-2-binder.md §1.3,
//! PLAN-v3 §3.6).
//!
//! Invariant owned: **the order of evaluation is PG 17's.** The steps come in the order in
//! which 17.11 evaluates a row's expressions as they are written: what its planner moves or
//! folds before (a cheaper condition first, `1 / 0` at plan time) is card C-3's, on the
//! bound tree, not here.
//!
//! The walk holds what is left to do in a list: no nesting of a statement recurses (B6). Its
//! lists are charged, and it ends at the first refusal of memory or cancel: a statement of a
//! few hundred bytes can stand for a program without an end (BETWEEN in BETWEEN, whose operand
//! PG 17 evaluates twice).

use std::sync::Arc;

use nucleus_exec::eval::Evaluator;
use nucleus_exec::functions::Function;
use nucleus_exec::memory::List;
use nucleus_exec::program::{Builder, Keep, Program, Reg, Test};
use nucleus_exec::{Batch, Context, ExecError, Form, Kind, Type, Vector};

use crate::catalog::{Catalog, CatalogId, FuncRef};
use crate::statement::{CastMethod, Expr, Head, Held, IsTest};
use crate::types::is_array;

/// What lowering reads beside the expressions.
#[derive(Clone, Copy)]
pub struct Lowering<'a> {
    /// The catalog the statement was bound in.
    pub catalog: &'a dyn Catalog,
    /// The place in the batch of a column, by its range-table entry and attribute number.
    pub column: &'a dyn Fn(usize, u16) -> Option<usize>,
    /// The functions, [`nucleus_exec::functions::function`] but in a test.
    pub functions: &'a dyn Fn(u32) -> Option<&'static Function>,
    /// The statement's: its account pays for the program and for the walk, its cancel stops the
    /// walk, and its settings are what the text of a constant is read by.
    pub cx: &'a Context,
}

/// What is left to do, the next last.
enum Task<'e> {
    /// Push the value of an expression.
    Value(&'e Expr, Held<'e>),
    /// Drop the rows where a condition is not true.
    Where(&'e Expr, Held<'e>),
    /// Do this to the builder.
    Do(Do<'e>),
}

enum Do<'e> {
    Filter,
    Output,
    /// A call with the values of these expressions, and its result.
    Call(CatalogId, &'e [Expr], Type),
    /// The same of a length coercion, which takes the modifier, an int4, and, some of them,
    /// whether the cast is explicit, a bool, as well.
    Coerce(CatalogId, &'e [Expr], (i32, bool), Type),
    /// The type's input function, of the last value.
    Read(CatalogId, Type),
    Not,
    Is(Test),
    Distinct,
    NullIf,
    /// Push the last two values again.
    AgainBoth,
    Fold(bool),
    /// Copy the last value to the register at the top of the open results.
    Copy,
    /// Narrow by the open result.
    Refine(Keep),
    /// Begin a CASE's result: the rows where its condition, the last value, is true.
    Then,
    /// End it: the rows where the condition is not true, which is forgotten.
    Otherwise,
    /// The last value is the operand of a CASE.
    Operand,
    Close,
    CloseCase(bool),
}

/// The program that drops the rows where one of `conditions` is not true, one after the
/// other, and gives the value of each of `outputs`.
///
/// **What the caller owes.** Aggregates and `DEFAULT` have no value here: a plan replaces them
/// by columns or expressions of its own first, or they are XX000. And a BETWEEN or an IN list
/// is given whole, with the AND or OR that it is ([`Head::Operand`]): its later comparisons read
/// the operand of the first, which is found from there alone, and one that is split off is
/// XX000. So a WHERE is split at the ANDs that the statement wrote and at no other.
///
/// What has no step yet is 0A000 by its name, a function that does not take as many arguments
/// as it is handed too.
pub fn lower(
    input: Lowering<'_>,
    conditions: &[&Expr],
    outputs: &[&Expr],
) -> Result<Program, ExecError> {
    lower_over(input, &|_, _| None, conditions, outputs)
}

/// The place in the batch of an expression whose value is a column already, by the expression and
/// what the walk down to it holds. It is asked before the parts of the expression are looked at.
pub(crate) type Computed<'a> = &'a dyn Fn(&Expr, Held<'_>) -> Option<usize>;

/// [`lower`] over rows that have the values of whole expressions, as those of a grouping do.
pub(crate) fn lower_over(
    input: Lowering<'_>,
    computed: Computed<'_>,
    conditions: &[&Expr],
    outputs: &[&Expr],
) -> Result<Program, ExecError> {
    let mut walk = Walk {
        input,
        computed,
        builder: Builder::new(&input.cx.account),
        tasks: List::new(&input.cx.account),
        results: List::new(&input.cx.account),
        operands: List::new(&input.cx.account),
    };
    for output in outputs.iter().rev() {
        walk.tasks.push(Task::Do(Do::Output))?;
        walk.tasks.push(Task::Value(output, Held::default()))?;
    }
    walk.tasks.extend(
        conditions
            .iter()
            .rev()
            .map(|c| Task::Where(c, Held::default())),
    )?;
    while let Some(task) = walk.tasks.pop() {
        input.cx.interrupted()?;
        match task {
            Task::Value(expr, held) => walk.value(expr, held)?,
            Task::Where(expr, held) => walk.condition(expr, held)?,
            Task::Do(step) => walk.step(step)?,
        }
        walk.builder.refused()?;
    }
    walk.builder.finish()
}

struct Walk<'a, 'e> {
    input: Lowering<'a>,
    computed: Computed<'a>,
    builder: Builder,
    tasks: List<Task<'e>>,
    /// The registers of the results being gathered, of AND, OR, CASE and COALESCE.
    results: List<Reg>,
    /// The registers of the operands of the simple CASEs around.
    operands: List<Reg>,
}

fn unsupported(what: &str) -> ExecError {
    ExecError::NotSupported(what.to_owned())
}

const BOOL: Type = Type::of(16);
const INT4: Type = Type::of(23);
const TEXT: Type = Type::of(25);

/// The type of an expression's values. An `unknown` literal that nothing gave a type is text
/// to PG 17.
pub(crate) fn typed(expr: &Expr) -> Type {
    if expr.ty().oid == crate::types::unknown().oid {
        return TEXT;
    }
    Type {
        oid: expr.ty().oid,
        typmod: expr.ty().typmod,
    }
}

/// The form of a type's values.
fn form(ty: Type) -> Result<Form, ExecError> {
    let refused = || unsupported(&format!("values of the type with OID {}", ty.oid));
    ty.form().ok_or_else(refused)
}

/// Call a function with the values pushed last, of these types.
fn call(
    builder: &mut Builder,
    function: &'static Function,
    types: &[Type],
    result: Type,
) -> Result<(), ExecError> {
    if !function.takes(types.len()) {
        let count = types.len();
        return Err(unsupported(&format!(
            "the function {} with {count} arguments",
            function.name
        )));
    }
    builder.call(function, types, result);
    Ok(())
}

/// The type of a call's result, when values of it have a form.
fn result(expr: &Expr) -> Result<Type, ExecError> {
    form(typed(expr)).map(|_| typed(expr))
}

impl<'e> Walk<'_, 'e> {
    fn function(&self, id: CatalogId) -> Result<&'static Function, ExecError> {
        let found = u32::try_from(id.0)
            .ok()
            .and_then(|oid| (self.input.functions)(oid));
        found.ok_or_else(|| unsupported(&format!("the function with OID {}", id.0)))
    }

    /// A condition's ANDs are a list of conditions to PG 17 (`make_ands_implicit`), of which
    /// a NULL ends the row as false does; an AND inside an expression goes on after a NULL.
    fn condition(&mut self, expr: &'e Expr, held: Held<'e>) -> Result<(), ExecError> {
        if matches!(expr.head(), Head::And) {
            let held = held.below(expr);
            for (place, arg) in expr.args().iter().enumerate().rev() {
                self.tasks.push(Task::Where(arg, held.of_argument(place)))?;
            }
        } else {
            self.tasks.push(Task::Do(Do::Filter))?;
            self.tasks.push(Task::Value(expr, held))?;
        }
        Ok(())
    }

    /// Put the arguments of `expr` before what is on the list already.
    fn arguments<const N: usize>(
        &mut self,
        expr: &'e Expr,
        held: Held<'e>,
        then: [Do<'e>; N],
    ) -> Result<(), ExecError> {
        self.tasks.extend(then.into_iter().rev().map(Task::Do))?;
        let held = held.below(expr);
        for (place, arg) in expr.args().iter().enumerate().rev() {
            self.tasks.push(Task::Value(arg, held.of_argument(place)))?;
        }
        Ok(())
    }

    fn value(&mut self, expr: &'e Expr, held: Held<'e>) -> Result<(), ExecError> {
        if let Some(column) = (self.computed)(expr, held) {
            self.builder.column(column);
            return Ok(());
        }
        let count = expr.args().len();
        match expr.head() {
            Head::Column { rte, attno, .. } => match (self.input.column)(*rte, *attno) {
                Some(column) => self.builder.column(column),
                None => return Err(unsupported("a column of an outer query")),
            },
            Head::Const { text } => {
                let value = self.constant(expr, text.as_deref())?;
                self.builder.constant(value);
            }
            Head::Param { index } => self.builder.parameter(index.saturating_sub(1)),
            Head::Operand => match (expr.operand_read(held), self.operands.last()) {
                // Of a BETWEEN or an IN list: evaluated again.
                (Some(operand), _) => self.tasks.push(Task::Value(operand, Held::default()))?,
                (None, Some(register)) => self.builder.again(*register),
                (None, None) => return Err(ExecError::Internal("an operand of nothing")),
            },
            Head::Func(call) if call.aggregate => {
                return Err(ExecError::Internal("an aggregate in an expression"));
            }
            Head::Func(call) => {
                let call = Do::Call(call.function.id, expr.args(), result(expr)?);
                self.arguments(expr, held, [call])?;
            }
            Head::Op(op) => {
                let call = Do::Call(op.function.id, expr.args(), result(expr)?);
                self.arguments(expr, held, [call])?;
            }
            Head::Not => self.arguments(expr, held, [Do::Not])?,
            Head::Is(test) => {
                let test = match test {
                    IsTest::Null => Test::Null,
                    IsTest::NotNull => Test::NotNull,
                    IsTest::True => Test::True,
                    IsTest::NotTrue => Test::NotTrue,
                    IsTest::False => Test::False,
                    IsTest::NotFalse => Test::NotFalse,
                };
                self.arguments(expr, held, [Do::Is(test)])?;
            }
            Head::IsDistinctFrom { operator } => {
                let equal = Do::Call(operator.function.id, expr.args(), BOOL);
                self.arguments(expr, held, [Do::AgainBoth, equal, Do::Distinct])?;
            }
            Head::Nullif { function } => {
                let equal = Do::Call(function.id, expr.args(), BOOL);
                self.arguments(expr, held, [Do::AgainBoth, equal, Do::NullIf])?;
            }
            Head::Cast(cast) => {
                let to = result(expr)?;
                match (&cast.method, &cast.function) {
                    (CastMethod::Binary | CastMethod::Relabel, _) => {
                        self.arguments(expr, held, [])?;
                    }
                    (CastMethod::Function, Some(function)) => {
                        self.arguments(expr, held, [Do::Call(function.id, expr.args(), to)])?;
                    }
                    (CastMethod::Io, _) => {
                        let from = expr.args().first().map_or(0, |arg| arg.ty().oid);
                        let output = self.type_function(from, false)?;
                        let input = self.type_function(expr.ty().oid, true)?;
                        let steps = [Do::Call(output, expr.args(), TEXT), Do::Read(input, to)];
                        self.arguments(expr, held, steps)?;
                    }
                    _ => return Err(unsupported("this cast")),
                }
            }
            // Of an array type the function is applied to each element (§3.4).
            Head::LengthCoercion { .. } if is_array(expr.ty().oid) => {
                return Err(unsupported("the length coercion of an array"));
            }
            Head::LengthCoercion { function, explicit } => {
                let with = (expr.ty().typmod, *explicit);
                let call = Do::Coerce(function.id, expr.args(), with, result(expr)?);
                self.arguments(expr, held, [call])?;
            }
            Head::And | Head::Or => self.gather(expr, held)?,
            Head::Coalesce => {
                self.open(form(typed(expr))?, None)?;
                let held = held.below(expr);
                self.tasks.push(Task::Do(Do::Close))?;
                for (place, arg) in expr.args().iter().enumerate().rev() {
                    if place + 1 < count {
                        self.tasks.push(Task::Do(Do::Refine(Keep::Null)))?;
                    }
                    self.tasks.push(Task::Do(Do::Copy))?;
                    self.tasks.push(Task::Value(arg, held.of_argument(place)))?;
                }
            }
            Head::Case { has_operand, .. } => self.case(expr, held, *has_operand)?,
            Head::Greatest | Head::Least => return Err(unsupported("GREATEST and LEAST")),
            Head::Quantified { .. } => return Err(unsupported("ANY and ALL")),
            Head::Array => return Err(unsupported("ARRAY[]")),
            Head::Exists | Head::ScalarSubquery => {
                return Err(unsupported("a subquery in an expression"));
            }
            Head::Default => return Err(ExecError::Internal("DEFAULT in an expression")),
        }
        Ok(())
    }

    /// The register of a construct's result, and the selection it narrows.
    fn open(&mut self, form: Form, value: Option<bool>) -> Result<(), ExecError> {
        self.builder.blank(form, value);
        self.results.push(self.builder.last())?;
        self.builder.open();
        Ok(())
    }

    /// AND and OR. One inside another of the same word is the same as their arguments in one
    /// list, evaluated in the same order and as far: an IN list of n columns, which is n
    /// nodes deep, takes one result and one selection, not n.
    fn gather(&mut self, expr: &'e Expr, held: Held<'e>) -> Result<(), ExecError> {
        let and = matches!(expr.head(), Head::And);
        self.open(Kind::Bool.into(), Some(and))?;
        let at = self.tasks.len();
        let mut nodes = List::of([(expr, held)], &self.input.cx.account)?;
        while let Some((node, held)) = nodes.pop() {
            if node.head() == expr.head() {
                let held = held.below(node);
                let args = node.args().iter().enumerate().rev();
                nodes.extend(args.map(|(place, arg)| (arg, held.of_argument(place))))?;
                continue;
            }
            if self.tasks.len() > at {
                let keep = if and { Keep::NotFalse } else { Keep::NotTrue };
                self.tasks.push(Task::Do(Do::Refine(keep)))?;
            }
            self.tasks.push(Task::Value(node, held))?;
            self.tasks.push(Task::Do(Do::Fold(and)))?;
        }
        self.tasks.push(Task::Do(Do::Close))?;
        self.tasks[at..].reverse();
        Ok(())
    }

    fn case(&mut self, expr: &'e Expr, held: Held<'e>, has_operand: bool) -> Result<(), ExecError> {
        self.open(form(typed(expr))?, None)?;
        let held = held.below(expr);
        let (operand, rest) = expr.args().split_at(usize::from(has_operand));
        let (whens, otherwise) = rest.as_chunks::<2>();
        self.tasks.push(Task::Do(Do::CloseCase(has_operand)))?;
        for arg in otherwise.iter().rev() {
            self.tasks.push(Task::Do(Do::Copy))?;
            self.tasks.push(Task::Value(arg, held))?;
        }
        for [condition, result] in whens.iter().rev() {
            self.tasks.push(Task::Do(Do::Otherwise))?;
            self.tasks.push(Task::Do(Do::Copy))?;
            self.tasks.push(Task::Value(result, held))?;
            self.tasks.push(Task::Do(Do::Then))?;
            self.tasks.push(Task::Value(condition, held))?;
        }
        for operand in operand {
            self.tasks.push(Task::Do(Do::Operand))?;
            self.tasks.push(Task::Value(operand, Held::default()))?;
        }
        Ok(())
    }

    fn step(&mut self, step: Do<'e>) -> Result<(), ExecError> {
        let result = self.results.last().copied();
        let result = || result.ok_or(ExecError::Internal("a result of nothing"));
        match step {
            Do::Filter => self.builder.filter(),
            Do::Output => self.builder.output(),
            Do::Call(id, args, result) => {
                let types = List::of(args.iter().map(typed), &self.input.cx.account)?;
                let function = self.function(id)?;
                call(&mut self.builder, function, &types, result)?;
            }
            Do::Coerce(id, args, (typmod, explicit), result) => {
                let account = &self.input.cx.account;
                let function = self.function(id)?;
                let mut types = List::of(args.iter().map(typed), account)?;
                let mut modifier = Vector::new(Kind::Int4, 1, account)?;
                modifier.cells_mut::<i32>()?[0] = typmod;
                let mut flag = Vector::new(Kind::Bool, 1, account)?;
                flag.cells_mut::<bool>()?[0] = explicit;
                // One that takes no modifier is refused below: without it the value would keep
                // its length, and nobody would hear of it.
                self.builder.constant(Arc::new(modifier.into_constant()?));
                types.push(INT4)?;
                if types.len() < function.args {
                    self.builder.constant(Arc::new(flag.into_constant()?));
                    types.push(BOOL)?;
                }
                call(&mut self.builder, function, &types, result)?;
            }
            Do::Read(id, to) => {
                let function = self.function(id)?;
                call(&mut self.builder, function, &[TEXT], to)?;
            }
            Do::Not => self.builder.not(),
            Do::Is(test) => self.builder.is(test),
            Do::Distinct => self.builder.distinct(),
            Do::NullIf => self.builder.null_where(),
            Do::AgainBoth => {
                let last = self.builder.last();
                self.builder.again(last.saturating_sub(1));
                self.builder.again(last);
            }
            Do::Fold(and) => self.builder.fold(and),
            Do::Copy => self.builder.copy_to(result()?),
            Do::Refine(keep) => self.builder.refine(result()?, keep),
            Do::Then => {
                let condition = self.builder.last();
                self.builder.open();
                self.builder.refine(condition, Keep::True);
            }
            Do::Otherwise => {
                self.builder.close();
                self.builder.refine(self.builder.last(), Keep::NotTrue);
                self.builder.forget();
            }
            Do::Operand => self.operands.push(self.builder.last())?,
            Do::Close => {
                self.builder.close();
                self.results.pop();
            }
            Do::CloseCase(has_operand) => {
                self.builder.close();
                self.results.pop();
                if has_operand {
                    self.operands.pop();
                    self.builder.forget();
                }
            }
        }
        Ok(())
    }

    /// The type's input or output function.
    fn type_function(&self, oid: u32, input: bool) -> Result<CatalogId, ExecError> {
        let row = self.input.catalog.type_of(oid);
        let function: Option<FuncRef> =
            row.and_then(|row| if input { row.input } else { row.output });
        function
            .map(|f| f.id)
            .ok_or_else(|| unsupported(&format!("text of the type with OID {oid}")))
    }

    /// A constant's value, which its type's input function reads from its text. The binder
    /// has checked the text (`Catalog::input`), so an error here is no row's.
    fn constant(&self, expr: &Expr, text: Option<&str>) -> Result<Arc<Vector>, ExecError> {
        let account = &self.input.cx.account;
        let ty = typed(expr);
        let form = form(ty)?;
        let Some(text) = text else {
            let mut null = Vector::new(form, 1, account)?;
            null.set_all_null()?;
            return Ok(Arc::new(null.into_constant()?));
        };
        let mut bytes = Vector::new(Kind::Bytes, 1, account)?;
        bytes.set_bytes(0, text.as_bytes())?;
        if matches!(ty.oid, 25 | 1043) {
            return Ok(Arc::new(bytes.into_constant()?));
        }
        let mut program = Builder::new(account);
        program.column(0);
        let input = self.function(self.type_function(ty.oid, true)?)?;
        call(&mut program, input, &[TEXT], ty)?;
        program.output();
        let columns = List::of([Arc::new(bytes)], account)?;
        let batch = Batch::new(1, columns)?;
        let done = Evaluator::new().run(&program.finish()?, &batch, self.input.cx)?;
        if let Some(fault) = done.fault {
            return Err(fault.error);
        }
        let (mut columns, value) = (
            done.columns,
            ExecError::Internal("a constant without a value"),
        );
        let value = columns.pop().and_then(Arc::into_inner).ok_or(value)?;
        Ok(Arc::new(value.into_constant()?))
    }
}
