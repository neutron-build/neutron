//! Names: identifiers, qualified names and the search path (card C-2a; docs/C-2-binder.md §2.1 to §2.3).
//!
//! Invariant owned: **B-name** — an identifier folds and truncates exactly as
//! §2.1 says, a qualified name resolves exactly as §2.2 says, and the
//! effective path is computed by one function, [`effective_path`], which
//! the bound statement records and C-2b's reuse check calls again. A
//! qualified name whose schema fails `usage` is refused here with §5.3's
//! 42501, where the name resolves its schema (card C-2b, P4: USAGE is the
//! one privilege binding consults).

use sqlparser::ast::{Ident, ObjectName, ObjectNamePart};

use crate::bind::{BindInput, Binder};
use crate::catalog::SchemaId;
use crate::error::{BindError, Notice, Severity};

/// PG17's limit for identifiers (§2.1).
pub const NAMEDATALEN: usize = 64;

/// Fold an identifier as §2.1 says: an unquoted one folds ASCII `A`–`Z` to
/// lower case and keeps every other byte; a quoted one is kept as written.
/// Then the length rule: over 63 bytes, cut to the longest prefix of at most
/// 63 bytes that ends on a character boundary, with NOTICE 42622.
pub(crate) fn identifier(id: &Ident, notices: &mut Vec<Notice>) -> String {
    let folded = if id.quote_style.is_none() {
        id.value
            .chars()
            .map(|c| {
                if c.is_ascii_uppercase() {
                    c.to_ascii_lowercase()
                } else {
                    c
                }
            })
            .collect::<String>()
    } else {
        id.value.clone()
    };
    truncate_identifier(folded, notices)
}

/// Whether PG17 has a system column of that name in every table (`specialAttNum`).
pub(crate) fn is_system_column(name: &str) -> bool {
    matches!(
        name,
        "tableoid" | "xmin" | "cmin" | "xmax" | "cmax" | "ctid"
    )
}

/// §4's 0A000 for a name PG17 takes for a system column (card C-2x, D-1).
pub(crate) fn system_column() -> BindError {
    BindError::NotSupported {
        form: "system columns".to_owned(),
        hint: None,
    }
}

/// §2.1's length rule, with its NOTICE.
pub(crate) fn truncate_identifier(name: String, notices: &mut Vec<Notice>) -> String {
    if name.len() < NAMEDATALEN {
        return name;
    }
    let mut cut = NAMEDATALEN - 1;
    while !name.is_char_boundary(cut) {
        cut -= 1;
    }
    notices.push(Notice {
        severity: Severity::Notice,
        sqlstate: "42622",
        message: format!(
            "identifier \"{name}\" will be truncated to \"{}\"",
            &name[..cut]
        ),
    });
    name[..cut].to_owned()
}

/// A qualified name after §2.1: its parts, and as written without quotes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NameParts {
    /// The parts, folded or kept as written.
    pub parts: Vec<String>,
    /// The parts joined by periods, as written.
    pub written: String,
}

/// Read an `ObjectName`: every part must be an identifier.
pub(crate) fn object_name(
    name: &ObjectName,
    notices: &mut Vec<Notice>,
) -> Result<NameParts, BindError> {
    let mut parts = Vec::with_capacity(name.0.len());
    let mut written = Vec::with_capacity(name.0.len());
    for part in &name.0 {
        match part {
            ObjectNamePart::Identifier(id) => {
                parts.push(identifier(id, notices));
                written.push(id.value.as_str());
            }
            ObjectNamePart::Function(_) => {
                return Err(BindError::NotSupported {
                    form: "function parts in qualified names".to_owned(),
                    hint: None,
                });
            }
        }
    }
    Ok(NameParts {
        parts,
        written: written.join("."),
    })
}

/// The parts of an identifier list (a USING column is one part).
pub(crate) fn single_part(
    name: &ObjectName,
    notices: &mut Vec<Notice>,
) -> Result<String, BindError> {
    let parts = object_name(name, notices)?;
    if parts.parts.len() != 1 {
        return Err(BindError::NotSupported {
            form: "qualified names here".to_owned(),
            hint: None,
        });
    }
    Ok(parts.parts.into_iter().next().unwrap_or_default())
}

/// Where a name of one or more parts points (§2.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Target<'a> {
    /// One part: every schema of the effective path, in order.
    Path(&'a str),
    /// Two or three parts with the current database: that schema alone.
    Schema(SchemaId, &'a str),
}

/// Read a name of one to three parts as §2.2 says. A schema the catalog
/// lacks gives `missing`, called with the name as written. A schema a
/// two- or three-part name resolves needs USAGE (§5.3, card C-2b): the
/// question comes after the database check of a three-part name (§2.2) and
/// before the lookup inside the schema, for a relation, a function, an
/// operator or a type alike, since every one of them resolves here.
pub(crate) fn resolve_target<'a>(
    binder: &Binder<'_>,
    parts: &'a NameParts,
    missing: &mut dyn FnMut(&str) -> BindError,
) -> Result<Target<'a>, BindError> {
    match parts.parts.as_slice() {
        [name] => Ok(Target::Path(name)),
        [schema, name] => Ok(Target::Schema(
            schema_with_usage(binder, parts, schema, missing)?,
            name,
        )),
        [database, schema, name] => {
            if database != binder.input.database {
                return Err(BindError::CrossDatabase(parts.written.clone()));
            }
            Ok(Target::Schema(
                schema_with_usage(binder, parts, schema, missing)?,
                name,
            ))
        }
        _ => Err(BindError::ImproperQualifiedName(parts.written.clone())),
    }
}

/// The schema a two- or three-part name names (§2.2, §5.3): its id, when
/// the catalog has it and the current role holds USAGE on it. A schema the
/// catalog lacks gives `missing`, called with the name as written; one the
/// role may not use is 42501 `permission denied for schema %s`, asked
/// before anything in the schema is looked up (PG17 `LookupExplicitNamespace`;
/// card C-2b, T-5: USAGE before existence).
fn schema_with_usage(
    binder: &Binder<'_>,
    parts: &NameParts,
    schema: &str,
    missing: &mut dyn FnMut(&str) -> BindError,
) -> Result<SchemaId, BindError> {
    let Some(id) = binder.schema(schema) else {
        return Err(missing(&parts.written));
    };
    if !binder.cat.usage(binder.input.role, id) {
        return Err(BindError::SchemaDenied(schema.to_owned()));
    }
    Ok(id)
}

/// The effective search path (§2.3): `pg_catalog`, unless the setting names
/// it, then the setting's entries in order, `$user` meaning the current
/// role's name. An entry that names no schema, or a schema on which the
/// current role lacks USAGE, is skipped without error. One function: the
/// binder stores its result on the bound statement, and C-2b's reuse check
/// calls it again.
pub fn effective_path(input: &BindInput<'_>) -> Vec<SchemaId> {
    let mut path = Vec::new();
    let mut names_pg_catalog = false;
    for raw in input.search_path.split(',') {
        let entry = raw.trim();
        if entry.is_empty() {
            continue;
        }
        // `$user` is the role's name as it is; a quoted entry is kept as written; an
        // unquoted one folds ASCII letters (§2.1).
        let folded = if entry == "$user" || entry == "\"$user\"" {
            input.role.to_owned()
        } else if entry.starts_with('"') {
            unquote_entry(entry)
        } else {
            entry.to_ascii_lowercase()
        };
        if folded.is_empty() {
            continue;
        }
        let Some(schema) = input.catalog.namespace(&folded) else {
            continue;
        };
        if !input.catalog.usage(input.role, schema) {
            continue;
        }
        if folded == "pg_catalog" {
            names_pg_catalog = true;
        }
        if !path.contains(&schema) {
            path.push(schema);
        }
    }
    if !names_pg_catalog && let Some(pg_catalog) = input.catalog.namespace("pg_catalog") {
        let mut full = vec![pg_catalog];
        full.extend(path);
        return full;
    }
    path
}

/// A path entry: a quoted name has its quotes doubled inside.
fn unquote_entry(entry: &str) -> String {
    if entry.len() >= 2 && entry.starts_with('"') && entry.ends_with('"') {
        entry[1..entry.len() - 1].replace("\"\"", "\"")
    } else {
        entry.to_owned()
    }
}
