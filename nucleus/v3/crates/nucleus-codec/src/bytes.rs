//! Bytes read from the front, and the pieces that the formats share. Numbers are big-endian.

use crate::error::{CodecError, Result};

/// What is left to read. Nothing is read past the end: that is XX001.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Reader<'a>(pub(crate) &'a [u8]);

const SHORT: CodecError = CodecError::Corrupt("stored bytes end too early");

macro_rules! number {
    ($($name:ident $type:ty),*) => {$(
        pub(crate) fn $name(&mut self) -> Result<$type> {
            self.array().map(<$type>::from_be_bytes)
        }
    )*};
}

impl<'a> Reader<'a> {
    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(len).ok_or(SHORT)?;
        self.0 = rest;
        Ok(taken)
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (taken, rest) = self.0.split_first_chunk().ok_or(SHORT)?;
        self.0 = rest;
        Ok(*taken)
    }

    number!(u8 u8, u16 u16, u32 u32, i16 i16, i32 i32, i64 i64);

    /// A length of four bytes and that many bytes.
    pub(crate) fn sized(&mut self) -> Result<&'a [u8]> {
        let len = self.u32()?;
        self.take(len as usize)
    }

    /// The end is here.
    pub(crate) fn end(self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(CodecError::Corrupt("stored bytes go on behind their end"))
        }
    }
}

/// A length, as the formats have it.
pub(crate) fn length(len: usize) -> Result<[u8; 4]> {
    let most = u32::MAX as usize;
    let len = u32::try_from(len).map_err(|_| CodecError::TooLong { size: len, most })?;
    Ok(len.to_be_bytes())
}

/// Write by `write` behind a length of four bytes that it gives them.
pub(crate) fn sized(
    out: &mut Vec<u8>,
    write: impl FnOnce(&mut Vec<u8>) -> Result<()>,
) -> Result<()> {
    let at = out.len();
    out.extend([0; 4]);
    write(out)?;
    let len = length(out.len() - at - 4)?;
    if let Some(place) = out.get_mut(at..at + 4) {
        place.copy_from_slice(&len);
    }
    Ok(())
}

/// B3: `write`, and `out` as it was when that refuses.
pub(crate) fn whole<T>(
    out: &mut Vec<u8>,
    write: impl FnOnce(&mut Vec<u8>) -> Result<T>,
) -> Result<T> {
    let len = out.len();
    let result = write(out);
    if result.is_err() {
        out.truncate(len);
    }
    result
}

pub(crate) fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| CodecError::Corrupt("a stored text is not UTF-8"))
}

/// A bit for each thing, set for one that is NULL, the first in the lowest bit of the first
/// byte. The bits behind the last are 0.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NullMap<'a>(&'a [u8]);

impl<'a> NullMap<'a> {
    pub(crate) fn read(count: usize, from: &mut Reader<'a>) -> Result<NullMap<'a>> {
        let map = from.take(count.div_ceil(8))?;
        match (map.last(), count % 8) {
            (Some(last), used @ 1..) if last >> used != 0 => {
                Err(CodecError::Corrupt("a null map with bits behind its end"))
            }
            _ => Ok(NullMap(map)),
        }
    }

    /// Whether the thing at `at`, from 0, is NULL.
    pub(crate) fn is_null(self, at: usize) -> bool {
        self.0.get(at / 8).is_some_and(|b| b >> (at % 8) & 1 == 1)
    }
}

/// Say in the map that begins at `map` in `out` that the thing at `at` is NULL.
pub(crate) fn set_null(out: &mut [u8], map: usize, at: usize) {
    if let Some(byte) = out.get_mut(map + at / 8) {
        *byte |= 1 << (at % 8);
    }
}
