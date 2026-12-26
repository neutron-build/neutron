//! jsonb in a row: one tag byte a node, containers with their counts, objects as pairs of a
//! sized key and a node. The one reader of these bytes is [`Walk`].
//!
//! The bytes keep the order and the doubles of an object as its writer gave them. That a jsonb
//! has its keys sorted and each once is the input function's to see to, as PostgreSQL's does; a
//! key has them so whatever the row has ([`crate::key`]).

use crate::bytes::{Reader, text};
use crate::error::{CodecError, Result};
use crate::value::Decimal;

/// A jsonb: bytes that were read to their end and are one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Jsonb<'a>(&'a [u8]);

/// How deep a node may lie, the outermost at 0.
pub(crate) const DEEPEST: usize = 1000;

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
        let mut walk = Walk::new(bytes);
        while walk.next()?.is_some() {}
        Ok(Jsonb(bytes))
    }

    /// Its bytes, as the row has them and the executor's vectors do.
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
    Array(u32),
    /// How many pairs it has.
    Object(u32),
}

/// A node where it stands.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Place<'a> {
    pub(crate) depth: usize,
    /// Its key, when it is in an object.
    pub(crate) key: Option<&'a str>,
    pub(crate) node: Node<'a>,
}

/// The nodes of a jsonb, each before those in it. It keeps a count for each container that is
/// open and does not recurse.
#[derive(Debug)]
pub(crate) struct Walk<'a> {
    from: Reader<'a>,
    /// For each open container how many nodes are to come, and whether it is an object.
    open: Vec<(u32, bool)>,
    begun: bool,
}

impl<'a> Walk<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Walk<'a> {
        Walk {
            from: Reader(bytes),
            open: Vec::new(),
            begun: false,
        }
    }

    /// The next node; none behind the last, when the bytes end there too.
    pub(crate) fn next(&mut self) -> Result<Option<Place<'a>>> {
        while self.open.last().is_some_and(|(left, _)| *left == 0) {
            self.open.pop();
        }
        let depth = self.open.len();
        let mut key = None;
        match self.open.last_mut() {
            Some((left, object)) => {
                *left -= 1;
                if *object {
                    key = Some(text(self.from.sized()?)?);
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
            NUMBER => Node::Number(Decimal::decode(&mut self.from)?),
            STRING => Node::String(text(self.from.sized()?)?),
            ARRAY => Node::Array(self.from.u32()?),
            OBJECT => Node::Object(self.from.u32()?),
            _ => return Err(CodecError::Corrupt("a stored jsonb has a node of no kind")),
        };
        match node {
            Node::Array(count) => self.open.push((count, false)),
            Node::Object(count) => self.open.push((count, true)),
            _ => {}
        }
        Ok(Some(Place { depth, key, node }))
    }
}
