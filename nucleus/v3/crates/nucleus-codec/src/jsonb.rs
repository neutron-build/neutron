//! jsonb in a row (docs/C-T6-rehost.md 3.1): a byte that says the form, then one tag byte a node,
//! containers with their counts, objects as pairs of a key and a node. The one reader of these
//! bytes is [`Walk`].
//!
//! Invariant owned: **an object has its keys in PostgreSQL's order, each once.** To see to that is
//! the input function's; here any other order is damage. So a jsonb's key is written in one pass.

use crate::bytes::{Reader, text};
use crate::error::{CodecError, Result};
use crate::value::Decimal;

/// A jsonb: bytes that were read to their end and are one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Jsonb<'a>(&'a [u8]);

/// How deep a node may lie, the outermost at 0.
pub(crate) const DEEPEST: usize = 1000;

/// The form without offsets. 2 is kept for one with them (D-2a).
pub(crate) const FORM: u8 = 1;

pub(crate) const NULL: u8 = 0;
pub(crate) const FALSE: u8 = 1;
pub(crate) const TRUE: u8 = 2;
pub(crate) const NUMBER: u8 = 3;
pub(crate) const STRING: u8 = 4;
pub(crate) const ARRAY: u8 = 5;
pub(crate) const OBJECT: u8 = 6;

impl<'a> Jsonb<'a> {
    /// The jsonb that these bytes, all of them, are.
    ///
    /// # Errors
    /// [`CodecError::Corrupt`] when they are none.
    pub fn new(bytes: &'a [u8]) -> Result<Jsonb<'a>> {
        let mut walk = Walk::new(bytes)?;
        while walk.next()?.is_some() {}
        Ok(Jsonb(bytes))
    }

    /// Its bytes, as the row has them.
    pub fn bytes(&self) -> &'a [u8] {
        self.0
    }
}

/// A node without what is in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Node<'a> {
    Null,
    Bool(bool),
    Number(Decimal<'a>),
    String(&'a str),
    /// How many elements it has.
    Array(usize),
    /// How many pairs it has.
    Object(usize),
}

/// A node, and its key when it is in an object.
pub(crate) type Place<'a> = (Option<&'a str>, Node<'a>);

/// A container that is open.
#[derive(Debug)]
struct Open<'a> {
    /// How many nodes are to come.
    left: usize,
    object: bool,
    /// The key of the last node, in an object.
    key: Option<&'a str>,
}

/// The nodes of a jsonb, each before those in it. It keeps a little for each container that is
/// open and does not recurse: a jsonb may be 1,000 deep, and a browser gives 1 MiB of stack.
#[derive(Debug)]
pub(crate) struct Walk<'a> {
    from: Reader<'a>,
    open: Vec<Open<'a>>,
    begun: bool,
}

/// The order in which PostgreSQL stores the keys of an object: the shorter first.
pub(crate) fn before(a: &str, b: &str) -> bool {
    (a.len(), a) < (b.len(), b)
}

pub(crate) const UNSORTED: CodecError =
    CodecError::Corrupt("a stored jsonb has keys out of their order");

impl<'a> Walk<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Result<Walk<'a>> {
        let mut from = Reader(bytes);
        if from.u8()? != FORM {
            return Err(CodecError::Corrupt("a stored jsonb has a form of no kind"));
        }
        Ok(Walk {
            from,
            open: Vec::new(),
            begun: false,
        })
    }

    /// The next node; none behind the last, when the bytes end there too.
    pub(crate) fn next(&mut self) -> Result<Option<Place<'a>>> {
        while self.open.last().is_some_and(|open| open.left == 0) {
            self.open.pop();
        }
        let depth = self.open.len();
        let mut key = None;
        match self.open.last_mut() {
            Some(open) => {
                open.left -= 1;
                if open.object {
                    let now = text(self.from.counted()?)?;
                    if open.key.is_some_and(|last| !before(last, now)) {
                        return Err(UNSORTED);
                    }
                    open.key = Some(now);
                    key = open.key;
                }
            }
            None if self.begun => return self.from.end().map(|()| None),
            None => self.begun = true,
        }
        if depth > DEEPEST {
            return Err(CodecError::Corrupt("a stored jsonb is too deep"));
        }
        let node = match self.from.u8()? {
            NULL => Node::Null,
            FALSE => Node::Bool(false),
            TRUE => Node::Bool(true),
            NUMBER => Node::Number(Decimal::decode(self.from.counted()?)?),
            STRING => Node::String(text(self.from.counted()?)?),
            ARRAY => Node::Array(self.from.count()?),
            OBJECT => Node::Object(self.from.count()?),
            _ => return Err(CodecError::Corrupt("a stored jsonb has a node of no kind")),
        };
        if let Node::Array(left) | Node::Object(left) = node {
            self.open.push(Open {
                left,
                object: matches!(node, Node::Object(_)),
                key: None,
            });
        }
        Ok(Some((key, node)))
    }
}
