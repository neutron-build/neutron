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
    #[inline]
    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(len).ok_or(SHORT)?;
        self.0 = rest;
        Ok(taken)
    }

    #[inline]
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

    /// `len(x)` of docs/C-T6-rehost.md 3.1, in its shortest form; none for [`OUTSIDE`].
    #[inline]
    pub(crate) fn length(&mut self) -> Result<Option<usize>> {
        let (len, least) = match self.u8()? {
            OUTSIDE => return Ok(None),
            TWO => (u32::from(self.u16()?), u32::from(TWO)),
            FOUR => (self.u32()?, 1 << 16),
            len => (u32::from(len), 0),
        };
        if len < least {
            return Err(CodecError::Corrupt("a stored length has a shorter form"));
        }
        Ok(Some(len as usize))
    }

    /// A number that is no mark.
    pub(crate) fn count(&mut self) -> Result<usize> {
        self.length()?.ok_or(NO_LENGTH)
    }

    /// A length and that many bytes.
    pub(crate) fn counted(&mut self) -> Result<&'a [u8]> {
        let len = self.count()?;
        self.take(len)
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

/// In place of a length: the value is outside its row.
pub(crate) const OUTSIDE: u8 = 0xFF;
/// The length is in the next four bytes, or in the next two.
const FOUR: u8 = 0xFE;
const TWO: u8 = 0xFD;

const NO_LENGTH: CodecError = CodecError::Corrupt("a stored length is none");

/// Add `len(x)` to `out`.
pub(crate) fn put_length(len: usize, out: &mut Vec<u8>) -> Result<()> {
    let bytes = length(len)?;
    let [_, _, high, low] = bytes;
    match len {
        0..0xFD => out.push(low),
        0xFD..0x1_0000 => out.extend([TWO, high, low]),
        _ => {
            out.push(FOUR);
            out.extend(bytes);
        }
    }
    Ok(())
}

/// Write by `write` behind the `len(x)` of what it gives.
pub(crate) fn counted(
    out: &mut Vec<u8>,
    write: impl FnOnce(&mut Vec<u8>) -> Result<()>,
) -> Result<()> {
    let at = out.len();
    out.push(0);
    write(out)?;
    let len = out.len() - at - 1;
    // Nearly always one byte, and what was written stays where it is.
    if let (0..0xFD, Some(place)) = (len, out.get_mut(at)) {
        *place = len as u8;
        return Ok(());
    }
    let mut head = Vec::new();
    put_length(len, &mut head)?;
    out.splice(at..=at, head);
    Ok(())
}

/// A length of four bytes.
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
