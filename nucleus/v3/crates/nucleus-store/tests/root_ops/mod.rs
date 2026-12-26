//! The operations of a named tree as one enum, so that `root_names` and
//! `root_race` ask each the same question (card A-7b-N).

use nucleus_store::StoreError;
use nucleus_store::btree::{GcStep, LiveTree, Marks, Over, Rooted, SweepPos};
use nucleus_store::sync::Primitives;

use crate::btree_support::{ek, live};
use crate::wb_support::WbFile;

/// One operation on a tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Do {
    Get,
    Seek,
    Insert,
    Put,
    Delete,
    DeleteSame,
    Sweep,
}

impl Do {
    /// Run it at user key `u`, whose entry, if there is one, is `(ek(u, 5),
    /// live([1; 9]))`. The answer as text.
    pub fn run<P: Primitives>(
        self,
        t: &LiveTree<'_, WbFile, P>,
        u: u64,
    ) -> Result<Rooted<String>, StoreError> {
        /// An answer as text, `Gone` as it is.
        fn text<T: std::fmt::Debug>(got: Rooted<T>) -> Rooted<String> {
            match got {
                Rooted::Live(x) => Rooted::Live(format!("{x:?}")),
                Rooted::Gone => Rooted::Gone,
            }
        }
        let (key, value) = (ek(u, 5), live(&[1; 9])?);
        Ok(match self {
            Do::Get => text(t.get(&key)?),
            Do::Seek => text(t.seek_ge(&key)?),
            Do::Insert => text(t.insert(&ek(u, 6), &value, 0)?),
            Do::Put => text(t.put(&key, &live(&[2; 7])?, 0, Over::Any)?),
            Do::Delete => text(t.delete(&key)?),
            Do::DeleteSame => text(t.delete_same(&key, &value)?),
            Do::Sweep => text(t.sweep_step(&mut SweepPos::start(), &mut Only(key))?),
        })
    }
}

/// A rule that marks the entry with this key and no other.
pub struct Only(pub Vec<u8>);

impl GcStep for Only {
    fn marks(&mut self, l: &[(&[u8], &[u8])], r: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        let of = |leaf: &[(&[u8], &[u8])]| {
            let marked = |(i, e): (usize, &(&[u8], &[u8]))| (e.0 == self.0).then_some(i);
            leaf.iter().enumerate().filter_map(marked).collect()
        };
        Ok(Marks { l: of(l), r: of(r) })
    }
}
