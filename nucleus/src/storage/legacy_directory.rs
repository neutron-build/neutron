//! Repair of a pre-v3 table directory whose overflow pages were damaged by the
//! NE-31 layout bug.
//!
//! Formats 1 and 2 stored each table-directory overflow page's payload from
//! byte 4. The buffer pool stamps every page it flushes with a checksum
//! (bytes 4..8) and an LSN (bytes 8..16), so once the directory outgrew the
//! meta page, every flush overwrote the first 12 payload bytes of every
//! overflow page. The next open then misparsed the directory: one entry read
//! garbage lengths, swallowed the entries after it, and the tables they named
//! came back empty or with a bogus first page.
//!
//! The damage is confined to known places — 12 bytes at the start of each
//! overflow chunk — and every other byte is intact. This module rebuilds the
//! directory without trusting a single damaged byte:
//!
//! - an entry that does not touch a damaged range is parsed as written;
//! - an entry that does is matched against the catalog (`catalog.json`, loaded
//!   before the engine opens), which holds the same name, columns and epoch.
//!   The catalog's serialization must agree with every intact byte of the
//!   entry and exactly one table may match, otherwise the repair refuses;
//! - a first page whose bytes were damaged is resolved by the caller (from the
//!   heap pages on disk), and must also resolve to exactly one candidate.
//!
//! After the last entry every intact byte must be zero (the writer zero-fills
//! the remainder), which proves the parse ended where the writer did.
//!
//! What it cannot do: tell a damaged epoch from a stale one. A damaged epoch
//! byte is taken from the catalog, so a directory entry left behind by a
//! drop+recreate whose directory flush was lost (T0.3) would be trusted
//! rather than abandoned. That needs a lost flush AND a damaged epoch at once.

use std::ops::Range;

use crate::types::DataType;

use super::disk_engine::{deserialize_data_type, serialize_data_type};
use super::page::INVALID_PAGE_ID;

/// Bytes the flusher stamps over the start of each legacy overflow payload:
/// the checksum (page bytes 4..8) and the LSN (8..16).
pub(crate) const STAMPED_BYTES: usize = 12;

/// A table definition as the catalog holds it — what the directory entry for
/// it would serialize to.
#[derive(Clone, Debug)]
pub(crate) struct KnownTable {
    pub name: String,
    pub epoch: u64,
    pub col_types: Vec<DataType>,
    pub col_names: Vec<String>,
}

/// One table-directory entry as recovered.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RecoveredEntry {
    pub name: String,
    /// `Ok` when every byte was intact; `Err` carries the four bytes with the
    /// damaged ones as `None`, for the caller to resolve against the heap.
    pub first_page: Result<u32, [Option<u8>; 4]>,
    pub epoch: u64,
    pub col_types: Vec<DataType>,
    pub col_names: Vec<String>,
    /// True when any byte of this entry was damaged and the entry was rebuilt
    /// from the catalog.
    pub rebuilt: bool,
}

/// Byte ranges of `dir_len` directory bytes damaged by the legacy layout:
/// the first `STAMPED_BYTES` of each overflow chunk.
pub(crate) fn damaged_ranges(
    meta_chunk_len: usize,
    overflow_chunk_len: usize,
    overflow_pages: usize,
    dir_len: usize,
) -> Vec<Range<usize>> {
    (0..overflow_pages)
        .map(|k| meta_chunk_len + k * overflow_chunk_len)
        .filter(|&start| start < dir_len)
        .map(|start| start..(start + STAMPED_BYTES).min(dir_len))
        .collect()
}

/// Rebuild the directory. `dir` is the concatenated payload (meta chunk, then
/// each overflow chunk) read in the legacy layout, and `damaged` the ranges
/// returned by [`damaged_ranges`].
pub(crate) fn recover(
    dir: &[u8],
    damaged: &[Range<usize>],
    has_epoch: bool,
    known: &[KnownTable],
) -> Result<Vec<RecoveredEntry>, String> {
    let intact = |i: usize| !damaged.iter().any(|r| r.contains(&i));
    let touches = |a: usize, b: usize| damaged.iter().any(|r| r.start < b && a < r.end);

    if dir.len() < 4 || touches(0, 4) {
        return Err("the entry count itself is damaged".into());
    }
    let count = u32::from_le_bytes([dir[0], dir[1], dir[2], dir[3]]) as usize;
    let mut used: Vec<bool> = vec![false; known.len()];
    let mut entries = Vec::with_capacity(count.min(1 << 16));
    let mut off = 4usize;

    for index in 0..count {
        if let Some((entry, end)) = parse_strict(dir, off, has_epoch)
            && !touches(off, end)
        {
            if let Some(k) = known.iter().position(|t| t.name == entry.name) {
                used[k] = true;
            }
            entries.push(entry);
            off = end;
            continue;
        }

        // This entry touches a damaged range (or its intact bytes do not
        // parse). Find the one catalog table whose serialization agrees with
        // every intact byte here.
        let mut hit: Option<(usize, Vec<Option<u8>>)> = None;
        for (k, table) in known.iter().enumerate() {
            if used[k] {
                continue;
            }
            let template = template(table, has_epoch);
            if off + template.len() > dir.len() {
                continue;
            }
            let agrees = template.iter().enumerate().all(|(i, want)| match want {
                Some(b) => !intact(off + i) || dir[off + i] == *b,
                None => true,
            });
            if !agrees {
                continue;
            }
            if let Some((other, _)) = hit {
                return Err(format!(
                    "entry {index} at directory offset {off} is damaged and matches both \
                     catalog tables '{}' and '{}'",
                    known[other].name, table.name
                ));
            }
            hit = Some((k, template));
        }
        let Some((k, template)) = hit else {
            return Err(format!(
                "entry {index} at directory offset {off} is damaged and matches no catalog \
                 table (an entry for a table the catalog no longer has, or a catalog that \
                 disagrees with the directory)"
            ));
        };
        used[k] = true;
        let table = &known[k];

        let fp_at = off + 2 + table.name.len();
        let mut fp_bytes = [None; 4];
        for (i, b) in fp_bytes.iter_mut().enumerate() {
            if intact(fp_at + i) {
                *b = Some(dir[fp_at + i]);
            }
        }
        let first_page = match fp_bytes {
            [Some(a), Some(b), Some(c), Some(d)] => Ok(u32::from_le_bytes([a, b, c, d])),
            partial => Err(partial),
        };
        // Epoch: intact bytes as written, damaged ones from the catalog.
        let epoch = if has_epoch {
            let ep_at = fp_at + 4;
            let cat = table.epoch.to_le_bytes();
            let mut e = [0u8; 8];
            for (i, b) in e.iter_mut().enumerate() {
                *b = if intact(ep_at + i) {
                    dir[ep_at + i]
                } else {
                    cat[i]
                };
            }
            u64::from_le_bytes(e)
        } else {
            0
        };
        entries.push(RecoveredEntry {
            name: table.name.clone(),
            first_page,
            epoch,
            col_types: table.col_types.clone(),
            col_names: table.col_names.clone(),
            rebuilt: true,
        });
        off += template.len();
    }

    if let Some(i) = (off..dir.len()).find(|&i| intact(i) && dir[i] != 0) {
        return Err(format!(
            "{count} entries end at directory offset {off}, but byte {i} after them is not \
             zero — the directory was not parsed the way it was written"
        ));
    }
    Ok(entries)
}

/// Resolve a first page whose bytes were partly or wholly damaged. A
/// candidate must agree with every intact byte; `INVALID_PAGE_ID` (an empty
/// table) is always a candidate when its bytes agree. Exactly one candidate
/// must remain.
pub(crate) fn resolve_first_page(
    partial: [Option<u8>; 4],
    heads: impl IntoIterator<Item = u32>,
) -> Result<u32, Vec<u32>> {
    let agrees = |p: u32| {
        p.to_le_bytes()
            .iter()
            .zip(partial.iter())
            .all(|(b, want)| want.is_none_or(|w| w == *b))
    };
    let mut candidates: Vec<u32> = heads.into_iter().filter(|&p| agrees(p)).collect();
    if agrees(INVALID_PAGE_ID) {
        candidates.push(INVALID_PAGE_ID);
    }
    candidates.sort_unstable();
    candidates.dedup();
    if candidates.len() == 1 {
        Ok(candidates[0])
    } else {
        Err(candidates)
    }
}

/// The serialized entry for `table` with its first page (and epoch, which is
/// merged separately) left open.
fn template(table: &KnownTable, has_epoch: bool) -> Vec<Option<u8>> {
    let mut t: Vec<Option<u8>> = Vec::new();
    let push = |t: &mut Vec<Option<u8>>, bytes: &[u8]| t.extend(bytes.iter().map(|b| Some(*b)));
    push(&mut t, &(table.name.len() as u16).to_le_bytes());
    push(&mut t, table.name.as_bytes());
    t.extend([None; 4]);
    if has_epoch {
        t.extend([None; 8]);
    }
    push(&mut t, &(table.col_types.len() as u16).to_le_bytes());
    let mut types = Vec::new();
    for ty in &table.col_types {
        serialize_data_type(ty, &mut types);
    }
    push(&mut t, &types);
    for i in 0..table.col_types.len() {
        let name = table.col_names.get(i).map(String::as_str).unwrap_or("");
        push(&mut t, &(name.len() as u16).to_le_bytes());
        push(&mut t, name.as_bytes());
    }
    t
}

/// Parse one entry exactly as `save_table_directory` writes it. `None` when the
/// bytes do not form a complete entry.
fn parse_strict(dir: &[u8], mut off: usize, has_epoch: bool) -> Option<(RecoveredEntry, usize)> {
    let take = |off: &mut usize, n: usize| -> Option<&[u8]> {
        let s = dir.get(*off..*off + n)?;
        *off += n;
        Some(s)
    };
    let u16_at = |off: &mut usize| take(off, 2).map(|b| u16::from_le_bytes([b[0], b[1]]) as usize);

    let name_len = u16_at(&mut off)?;
    let name = std::str::from_utf8(take(&mut off, name_len)?)
        .ok()?
        .to_string();
    let fp = take(&mut off, 4)?;
    let first_page = u32::from_le_bytes([fp[0], fp[1], fp[2], fp[3]]);
    let epoch = if has_epoch {
        let e = take(&mut off, 8)?;
        u64::from_le_bytes(e.try_into().ok()?)
    } else {
        0
    };
    let col_count = u16_at(&mut off)?;
    let mut col_types = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        col_types.push(deserialize_data_type(dir, &mut off)?);
    }
    let mut col_names = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        let n = u16_at(&mut off)?;
        col_names.push(std::str::from_utf8(take(&mut off, n)?).ok()?.to_string());
    }
    Some((
        RecoveredEntry {
            name,
            first_page: Ok(first_page),
            epoch,
            col_types,
            col_names,
            rebuilt: false,
        },
        off,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str, epoch: u64, cols: &[(&str, DataType)]) -> KnownTable {
        KnownTable {
            name: name.into(),
            epoch,
            col_types: cols.iter().map(|c| c.1.clone()).collect(),
            col_names: cols.iter().map(|c| c.0.to_string()).collect(),
        }
    }

    /// Serialize exactly as `save_table_directory` does.
    fn serialize(entries: &[(KnownTable, u32)]) -> Vec<u8> {
        let mut buf = (entries.len() as u32).to_le_bytes().to_vec();
        for (t, fp) in entries {
            buf.extend_from_slice(&(t.name.len() as u16).to_le_bytes());
            buf.extend_from_slice(t.name.as_bytes());
            buf.extend_from_slice(&fp.to_le_bytes());
            buf.extend_from_slice(&t.epoch.to_le_bytes());
            buf.extend_from_slice(&(t.col_types.len() as u16).to_le_bytes());
            for ty in &t.col_types {
                serialize_data_type(ty, &mut buf);
            }
            for n in &t.col_names {
                buf.extend_from_slice(&(n.len() as u16).to_le_bytes());
                buf.extend_from_slice(n.as_bytes());
            }
        }
        buf
    }

    fn fixture() -> Vec<(KnownTable, u32)> {
        vec![
            (
                table(
                    "alpha",
                    3,
                    &[("id", DataType::Int64), ("v", DataType::Text)],
                ),
                7,
            ),
            (
                table(
                    "beta_with_vectors",
                    11,
                    &[
                        ("id", DataType::Uuid),
                        ("emb", DataType::Vector(384)),
                        ("tags", DataType::Array(Box::new(DataType::Text))),
                        ("kind", DataType::UserDefined("mood".into())),
                    ],
                ),
                INVALID_PAGE_ID,
            ),
            (table("g", 12, &[("x", DataType::Bool)]), 0x0102_0304),
            (
                table(
                    "_neutron_migrations",
                    2,
                    &[
                        ("version", DataType::Int64),
                        ("name", DataType::Text),
                        ("checksum", DataType::Text),
                        ("applied_at", DataType::TimestampTz),
                    ],
                ),
                619,
            ),
            (table("delta", 40, &[]), INVALID_PAGE_ID),
        ]
    }

    /// Stamp 12 garbage bytes at `at`, as a flush of the legacy layout does.
    fn stamp(dir: &mut [u8], at: usize) -> Range<usize> {
        let end = (at + STAMPED_BYTES).min(dir.len());
        for (i, b) in dir[at..end].iter_mut().enumerate() {
            *b = 0xA5 ^ (i as u8).wrapping_mul(37);
        }
        at..end
    }

    /// Slide one damaged range across every byte of every entry (bar the
    /// count): every position must either rebuild the exact directory or
    /// leave only the first page for the heap scan, never a wrong answer.
    #[test]
    fn every_damage_position_rebuilds_the_written_directory() {
        let entries = fixture();
        let known: Vec<KnownTable> = entries.iter().map(|e| e.0.clone()).collect();
        let clean = serialize(&entries);
        let mut padded = clean.clone();
        padded.extend_from_slice(&[0u8; 64]);

        for at in 4..clean.len() {
            let mut dir = padded.clone();
            let range = stamp(&mut dir, at);
            let got = recover(&dir, std::slice::from_ref(&range), true, &known)
                .unwrap_or_else(|e| panic!("damage at {at}: {e}"));
            assert_eq!(got.len(), entries.len(), "damage at {at}");
            for (g, (want, fp)) in got.iter().zip(&entries) {
                assert_eq!(g.name, want.name, "damage at {at}");
                assert_eq!(g.epoch, want.epoch, "damage at {at}: {}", want.name);
                assert_eq!(g.col_types, want.col_types, "damage at {at}");
                assert_eq!(g.col_names, want.col_names, "damage at {at}");
                match g.first_page {
                    Ok(p) => assert_eq!(p, *fp, "damage at {at}: {}", want.name),
                    Err(partial) => {
                        // Whatever survived must agree with the truth, and the
                        // truth must be a candidate.
                        for (b, w) in fp.to_le_bytes().iter().zip(partial) {
                            assert!(w.is_none_or(|w| w == *b), "damage at {at}");
                        }
                        assert!(g.rebuilt);
                    }
                }
            }
        }
    }

    #[test]
    fn untouched_entries_are_parsed_not_rebuilt() {
        let entries = fixture();
        let known: Vec<KnownTable> = entries.iter().map(|e| e.0.clone()).collect();
        let mut dir = serialize(&entries);
        let got = recover(&dir, &[], true, &known).unwrap();
        assert!(got.iter().all(|e| !e.rebuilt && e.first_page.is_ok()));

        // Damage from `g`'s epoch through its first column name: only `g` is
        // rebuilt, and its first page (before the damage) is read as written.
        let g_at = dir.windows(3).position(|w| w == b"\x01\x00g").unwrap();
        let r = stamp(&mut dir, g_at + 3 + 4);
        dir.extend_from_slice(&[0u8; 16]);
        let got = recover(&dir, &[r], true, &known).unwrap();
        let rebuilt: Vec<&str> = got
            .iter()
            .filter(|e| e.rebuilt)
            .map(|e| e.name.as_str())
            .collect();
        assert_eq!(rebuilt, vec!["g"]);
        assert_eq!(got[2].first_page, Ok(0x0102_0304));
    }

    #[test]
    fn a_damaged_entry_the_catalog_does_not_know_is_refused() {
        let entries = fixture();
        let mut known: Vec<KnownTable> = entries.iter().map(|e| e.0.clone()).collect();
        known.retain(|t| t.name != "_neutron_migrations");
        let mut dir = serialize(&entries);
        let at = dir
            .windows(b"_neutron_migrations".len())
            .position(|w| w == b"_neutron_migrations")
            .unwrap();
        let r = stamp(&mut dir, at + 25);
        let err = recover(&dir, &[r], true, &known).unwrap_err();
        assert!(err.contains("matches no catalog table"), "{err}");
    }

    #[test]
    fn a_catalog_that_disagrees_with_intact_bytes_is_refused() {
        let entries = fixture();
        let mut known: Vec<KnownTable> = entries.iter().map(|e| e.0.clone()).collect();
        // The catalog renamed a column the directory still has the old name for.
        known[0].col_names[1] = "w".into();
        let mut dir = serialize(&entries);
        let r = stamp(&mut dir, 4);
        assert!(recover(&dir, &[r], true, &known).is_err());
    }

    #[test]
    fn trailing_garbage_is_refused() {
        let entries = fixture();
        let known: Vec<KnownTable> = entries.iter().map(|e| e.0.clone()).collect();
        let mut dir = serialize(&entries);
        dir.extend_from_slice(&[0, 0, 9, 0]);
        let err = recover(&dir, &[], true, &known).unwrap_err();
        assert!(err.contains("not zero"), "{err}");
    }

    #[test]
    fn first_page_resolution_needs_exactly_one_candidate() {
        // Two bytes survive: 0x63 0x02 .. .. — only page 611 (0x263) agrees.
        let partial = [Some(0x63), Some(0x02), None, None];
        assert_eq!(resolve_first_page(partial, [611, 612, 4]), Ok(611));
        // Nothing survives: an orphan head and "empty" both qualify.
        assert_eq!(
            resolve_first_page([None; 4], [611]),
            Err(vec![611, INVALID_PAGE_ID])
        );
        // Surviving 0xFF bytes and no matching head: the table was empty.
        assert_eq!(
            resolve_first_page([None, None, Some(0xFF), Some(0xFF)], [611, 612]),
            Ok(INVALID_PAGE_ID)
        );
    }

    #[test]
    fn damaged_ranges_follow_the_overflow_chunks() {
        assert_eq!(
            damaged_ranges(100, 50, 3, 220),
            vec![100..112, 150..162, 200..212]
        );
        // A final chunk shorter than the stamp.
        assert_eq!(damaged_ranges(100, 50, 2, 155), vec![100..112, 150..155]);
    }
}
