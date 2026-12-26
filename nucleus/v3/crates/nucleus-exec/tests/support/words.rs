//! A function's answer for words, by the input and the output functions of its types.

use std::sync::Arc;

use nucleus_exec::batch::Rows;
use nucleus_exec::functions::{Function, Stopped};
use nucleus_exec::{Kind, Type, Vector};
use nucleus_exec_testkit::kernels::{Answer, answer};
use nucleus_exec_testkit::values::{Value, context, vector};

pub const TEXT: Type = Type::of(25);

pub fn type_of(oid: &str) -> Type {
    Type::of(oid.parse().unwrap())
}

pub fn call(function: &Function, types: (&[Type], Type), args: Vec<Vector>, len: usize) -> Answer {
    let rows: Vec<u16> = (0..u16::try_from(len).unwrap()).collect();
    answer(function, types, args, len, &rows)
}

/// The value that the type's input function reads, as a column of one row.
pub fn typed(word: &'static str, ty: Type) -> Vector {
    let (cx, _) = context(1 << 20, 1);
    let args = [Arc::new(
        vector(Kind::Bytes, &[Value::Text(word)], &cx.account).unwrap(),
    )];
    let mut out = Vector::new(ty.form().unwrap(), 1, &cx.account).unwrap();
    let rows = Rows::new(&[0]).unwrap();
    let done = ty.input().unwrap();
    done.call(&args, &[TEXT], rows, &mut out, ty, &cx).unwrap();
    out
}

/// What the function gives for these words, by the output function of its result.
pub fn told(function: &Function, types: (&[Type], Type), words: &[&'static str]) -> String {
    let (cx, _) = context(1 << 20, 1);
    let typed = words.iter().zip(types.0).map(|(word, ty)| typed(word, *ty));
    let args: Vec<Arc<Vector>> = typed.map(Arc::new).collect();
    let rows = Rows::new(&[0]).unwrap();
    let mut out = Vector::new(types.1.form().unwrap(), 1, &cx.account).unwrap();
    let done = function.call(&args, types.0, rows, &mut out, types.1, &cx);
    if let Err(stopped) = done.map_err(Stopped::of_same_rows) {
        let nucleus_exec::functions::Stop::Fault(fault) = stopped else {
            panic!("{stopped:?}")
        };
        let parts = fault.error.parts();
        return format!("{} {}", parts.sqlstate, parts.message);
    }
    let output = types.1.output().unwrap();
    call(output, (&[types.1], TEXT), vec![out], 1).unwrap()[0].clone()
}
