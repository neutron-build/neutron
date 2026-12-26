//! A scan's committed rows with the transaction's own over them (C-T0 §2.1 "Own reads", §4).

use std::cmp::Ordering;
use std::iter::Peekable;

use super::Own;

/// A row of [`Merge`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Row<'a, K, V> {
    /// The transaction's own.
    Own(&'a [u8], &'a [u8]),
    /// A committed one, as the scan gave it.
    Committed(K, V),
}

/// Both sides ascending by user key and over the same range: an own value stands in the place
/// of the committed row of its key, an own delete takes that row away, every other row goes
/// through as it came. The first error of the committed side is the last thing given.
///
/// A limit belongs behind it: a committed side cut short would hide where own rows go.
pub struct Merge<O: Iterator, C: Iterator> {
    own: Peekable<O>,
    committed: Peekable<C>,
    failed: bool,
}

impl<'a, O, C, K, V, E> Merge<O, C>
where
    O: Iterator<Item = (&'a [u8], Own<'a>)>,
    C: Iterator<Item = Result<(K, V), E>>,
    K: AsRef<[u8]>,
{
    /// `own` is [`super::WriteSet::range`].
    pub fn new(own: O, committed: C) -> Merge<O, C> {
        Merge {
            own: own.peekable(),
            committed: committed.peekable(),
            failed: false,
        }
    }
}

impl<'a, O, C, K, V, E> Iterator for Merge<O, C>
where
    O: Iterator<Item = (&'a [u8], Own<'a>)>,
    C: Iterator<Item = Result<(K, V), E>>,
    K: AsRef<[u8]>,
{
    type Item = Result<Row<'a, K, V>, E>;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.failed {
            let side = match (self.own.peek(), self.committed.peek()) {
                (Some((own, _)), Some(Ok((key, _)))) => (*own).cmp(key.as_ref()),
                (Some(_), None) => Ordering::Less,
                (_, _) => Ordering::Greater,
            };
            if side == Ordering::Greater {
                let row = self.committed.next()?;
                self.failed = row.is_err();
                return Some(row.map(|(key, value)| Row::Committed(key, value)));
            }
            if side == Ordering::Equal {
                self.committed.next();
            }
            if let Some((key, Own::Value(value))) = self.own.next() {
                return Some(Ok(Row::Own(key, value)));
            }
        }
        None
    }
}
