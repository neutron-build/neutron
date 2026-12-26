//! The in-memory catalog double (card C-2a, Work 4, D-8; docs/C-2-binder.md §6).
//!
//! One catalog serves every test. It is built from `pg17_fixture.tsv`, PG
//! 17.11's `pg_type`, `pg_cast`, `pg_operator` and `pg_proc` rows, copied
//! byte for byte with the query that produced them (`pg17_catalog.sql`,
//! revised by the card's review so that `<>` and the zero-argument `now()`
//! and `count()` are extracted too), and
//! from §6's fixture: the schemas, relations, one sequence, five functions,
//! the roles and their grants.
//!
//! What is the double's own, and why:
//! - **Schemas.** `public`, `s2`, `ps`, `r2` and `pg_catalog` take ids above
//!   60000 (T-6); so do the five `public` functions and the sequence.
//! - **Types outside §3.1.** `bpchar`, `name`, `oid` and `json` are added as
//!   type rows, so that §3.1's sentence for a type the catalog has outside
//!   the set can be run; the binder refuses a value of any of them.
//! - **`input`.** It validates what §3.3 and §3.7's pairs reach (integer,
//!   boolean, date, timestamptz, uuid) with the doc's messages, and accepts
//!   the other literals of §2 to §4 as they are written.
//! - **Grants** are stored per (role, object, privilege): on a table, or on
//!   a set of attribute numbers; a role's own entry wins over `PUBLIC`'s.
//!   `postgres` answers true to every `privilege` and `usage` call, through
//!   the same calls as any other role (card C-2b, Limit 5: nothing is
//!   exempt). A relation's key is its name in `public`, else
//!   `schema.name`, as §6 writes them (`ps.x`).
//! - **EXECUTE** (card C-2b). `PUBLIC` holds it on every function; a role's
//!   own entry says otherwise (`Some`, a grant of its own; `None`, revoked
//!   for the role alone). [`MemCatalog::revoke_function_from_public`] takes
//!   it from `PUBLIC`.
//! - **Grant changes** (card C-2b, Work 5): [`MemCatalog::revoke_relation`],
//!   [`MemCatalog::revoke_function_from_public`], [`MemCatalog::revoke_usage`]
//!   and [`MemCatalog::grant_relation`] each advance the catalog version
//!   by one, as D-11a will for every GRANT and REVOKE (§5.3).
//! - **The second file** (card C-2h; draft 4 of §1.2 and §5.1):
//!   `pg17_families.sql` and `pg17_families.tsv` sit beside the first pair and
//!   give the btree and hash operator families touching §3.1's types with
//!   their members and support procedures, every operator over those types
//!   with its negator, the types' input, output, equality and hash functions,
//!   and the bodies of the SQL functions. The double loads both files and
//!   keeps one row of two whose oid the first file already holds; it answers
//!   `type_families`, `family_operators`, `family_procs` and `function_body`
//!   from them. A `func` row naming a type the double has no OID for (the
//!   functions of the seven operators' negators over types outside the
//!   fixture's, which no row the record reads names) is not loaded. §6's
//!   `ca`, `cb`, `dd` and `gc` join its relations, their CHECK constraints,
//!   defaults and generated columns bound as the binder binds them, and `r2`
//!   holds INSERT and UPDATE on them.
//! - **Seed rows** (follow-up C-2-SPEC-4-F10; card C-2h, D-15): PG17 checks a
//!   written row's CHECK, default and generated expressions only when a row
//!   is written; the record holds them always. The double holds no row, so
//!   "seed rows" is a fact the fixture states, not data it keeps: `s4k.sql`
//!   seeds `INSERT INTO ca VALUES (1)`, `INSERT INTO cb VALUES (30)` and
//!   `INSERT INTO gc (i, j) VALUES (1, 1)`, so that §5.2's DML pairs'
//!   "17.11 denies" holds for the stated fixture.
//! - **The typmod'd array column** (card C-2i, D-2; verdict C-2f's mutant J2):
//!   `ta (a varchar(2)[])` joins `public`'s relations after `gc`, and the role
//!   `rw` holds USAGE on `public` and SELECT, INSERT and UPDATE on `ta`, the
//!   grants of the C-2e gate's `g2e3.sql` on PG 17.11 (`CREATE TABLE ta (a
//!   varchar(2)[]); CREATE ROLE rw; GRANT SELECT, INSERT, UPDATE ON ta TO rw;`).

// Test code: the double may unwrap and panic on a malformed fixture, and a
// test helper is used by some test files only (PLAN-v3 §6.1: "Tests may
// unwrap/expect/panic; the engine may not").
#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{HashMap, HashSet};

use nucleus_sql::{
    AccessMethod, BindInput, CastContext, CastRow, Catalog, CatalogId, Column, Const, Expr,
    FamilyOperator, FamilyProc, FamilyRow, FuncRef, FunctionRow, Head, InputError, Object, PgType,
    Privilege, Relation, RelationKind, SchemaId, SetExpr, TypeRow,
};

/// The committed rows, as the author extracted them.
const FIXTURE: &str = include_str!("pg17_fixture.tsv");

/// The committed query.
#[allow(dead_code)]
const QUERY: &str = include_str!("pg17_catalog.sql");

/// The second file's committed rows (card C-2h), as the drafter extracted them.
const FAMILIES: &str = include_str!("pg17_families.tsv");

/// The second file's committed query.
#[allow(dead_code)]
const FAMILIES_QUERY: &str = include_str!("pg17_families.sql");

/// The rows of the aggregates that neither file has (card C-4e-1), by `pg17_aggregates.sql`.
const AGGREGATES: &str = include_str!("pg17_aggregates.tsv");
/// The third file's rows (card C-4b-F1), as `pg17_functions.sql` gives them: what no operator, cast
/// or type names.
pub const FUNCTIONS: &str = include_str!("pg17_functions.tsv");

/// `pg_catalog`.
pub const PG_CATALOG: u64 = 60_005;
/// `public`.
pub const PUBLIC: u64 = 60_001;
/// `s2`.
pub const S2: u64 = 60_002;
/// `ps`.
pub const PS: u64 = 60_003;
/// `r2`.
pub const R2: u64 = 60_004;

/// A grant: on the relation itself, or on a set of its columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Grant {
    /// The privilege on the whole relation.
    Table,
    /// The privilege on these attribute numbers.
    Columns(Vec<u16>),
}

/// The in-memory catalog double.
#[derive(Debug, Clone)]
pub struct MemCatalog {
    /// How many times `type_of` was asked (card C-2w: work by a count, never a clock).
    pub type_reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    schemas: Vec<(&'static str, SchemaId)>,
    types: Vec<TypeRow>,
    /// §3.1's array types' rows, for `type_of` alone ([`array_type_rows`]).
    array_types: Vec<TypeRow>,
    relations: HashMap<SchemaId, Vec<(String, Relation)>>,
    functions: Vec<(SchemaId, FunctionRow)>,
    operators: Vec<(SchemaId, OperatorTypeRow)>,
    casts: HashMap<(u32, u32), CastRow>,
    grants: HashMap<(String, String, Privilege), Option<Grant>>,
    usage: HashMap<(String, u64), bool>,
    /// The functions EXECUTE was revoked from `PUBLIC` on (card C-2b).
    revoked_public_execute: HashSet<CatalogId>,
    version: u64,
    /// The families touching a type, by type oid, in the file's order (btree
    /// before hash, by family id; card C-2h).
    typefam: Vec<(u32, Vec<FamilyRow>)>,
    /// A family's members for a pair of input types, by strategy (card C-2h).
    amop: HashMap<(u64, u32, u32), Vec<FamilyOperator>>,
    /// A family's support procedures for a pair of input types, by number.
    amproc: HashMap<(u64, u32, u32), Vec<FamilyProc>>,
    /// A type's equality and default hash function, by type oid.
    typefn: HashMap<u32, (Option<FuncRef>, Option<FuncRef>)>,
    /// A type's input and output function, by type oid.
    typeio: HashMap<u32, (FuncRef, FuncRef)>,
    /// A relation's CHECK constraint expressions, by relation id (§6).
    checks: HashMap<CatalogId, Vec<Expr>>,
    /// A column's default expression, by relation id and attribute number.
    defaults: HashMap<(CatalogId, u16), Expr>,
    /// A stored generated column's expression, by relation id and attribute number.
    generated: HashMap<(CatalogId, u16), Expr>,
    /// An SQL function's body's calls, by function id: each a call node with its children.
    bodies: HashMap<CatalogId, Vec<Expr>>,
}

/// Keep the operator rows as the trait gives them.
type OperatorTypeRow = nucleus_sql::OperatorRow;

/// PG17's OIDs for the types a function text or a cast row names, by the
/// spelling `regtype` gives them.
fn type_by_regtype(name: &str) -> Option<u32> {
    Some(match name.trim() {
        "boolean" => 16,
        "smallint" => 21,
        "integer" => 23,
        "bigint" => 20,
        "real" => 700,
        "double precision" => 701,
        "numeric" => 1700,
        "text" => 25,
        "character varying" => 1043,
        "bytea" => 17,
        "date" => 1082,
        "time without time zone" => 1083,
        "timestamp without time zone" => 1114,
        "timestamp with time zone" => 1184,
        "interval" => 1186,
        "uuid" => 2950,
        "jsonb" => 3802,
        "character" => 1042,
        "cstring" => 2275,
        "internal" => 2281,
        "void" => 2278,
        "\"any\"" => 2276,
        "anyarray" => 2277,
        "anyelement" => 2283,
        "anynonarray" => 2776,
        "anyenum" => 3500,
        "anyrange" => 3831,
        "anymultirange" => 4537,
        "anycompatible" => 5077,
        "anycompatiblearray" => 5078,
        "anycompatiblenonarray" => 5079,
        "anycompatiblerange" => 5080,
        "anycompatiblemultirange" => 4538,
        "name" => 19,
        "oid" => 26,
        "json" => 114,
        "\"char\"" => 18,
        "money" => 790,
        "macaddr" => 829,
        "macaddr8" => 774,
        "bit" => 1560,
        "time with time zone" => 1266,
        "regclass" => 2205,
        "xml" => 142,
        other => {
            return other
                .strip_suffix("[]")
                .and_then(type_by_regtype)
                .map(|elem| {
                    TYPE_ARRAYS
                        .iter()
                        .find(|(e, _)| *e == elem)
                        .map(|(_, a)| *a)
                        .unwrap_or(0)
                });
        }
    })
}

const TYPE_ARRAYS: &[(u32, u32)] = &[
    (16, 1000),
    (21, 1005),
    (23, 1007),
    (20, 1016),
    (700, 1021),
    (701, 1022),
    (1700, 1231),
    (25, 1009),
    (1043, 1015),
    (17, 1001),
    (1082, 1182),
    (1083, 1183),
    (1114, 1115),
    (1184, 1185),
    (1186, 1187),
    (2950, 2951),
    (3802, 3807),
];

/// The committed type rows plus the double's, each with no function: the
/// second file's `typeio` and `typefn` rows give them (card C-2h).
fn type_rows() -> Vec<TypeRow> {
    let mut rows = Vec::new();
    for line in FIXTURE.lines() {
        if let Some(rest) = line.strip_prefix("type\t") {
            let fields: Vec<&str> = rest.split('\t').collect();
            // type: oid, name, array oid, category, preferred, kind.
            rows.push(TypeRow {
                oid: fields[0].parse().unwrap(),
                array_oid: fields[2].parse().unwrap(),
                category: fields[3].chars().next().unwrap(),
                preferred: fields[4] == "true",
                input: None,
                output: None,
                equality: None,
                hash: None,
            });
        }
    }
    // The second file's three pseudo-types (card C-2h, D-14), as its rows give them.
    for line in FAMILIES.lines() {
        if let Some(rest) = line.strip_prefix("type\t") {
            let fields: Vec<&str> = rest.split('\t').collect();
            rows.push(TypeRow {
                oid: fields[0].parse().unwrap(),
                array_oid: fields[2].parse().unwrap(),
                category: fields[3].chars().next().unwrap(),
                preferred: fields[4] == "true",
                input: None,
                output: None,
                equality: None,
                hash: None,
            });
        }
    }
    for (oid, array_oid, category) in [
        (1042u32, 1014u32, 'S'),
        (19, 1003, 'S'),
        (26, 1028, 'N'),
        (114, 199, 'U'),
    ] {
        rows.push(TypeRow {
            oid,
            array_oid,
            category,
            preferred: false,
            input: None,
            output: None,
            equality: None,
            hash: None,
        });
    }
    rows
}

/// §3.1's seventeen array types, each a row with no array of its own (as the
/// binder's own fallback gives it), which `type_of` answers and `type_named`
/// does not: their input, output, equality and hash functions come from the
/// second file's rows (card C-2h, D-14).
fn array_type_rows() -> Vec<TypeRow> {
    TYPE_ARRAYS
        .iter()
        .map(|(_, array_oid)| TypeRow {
            oid: *array_oid,
            array_oid: 0,
            category: nucleus_sql::types::CATEGORY_ARRAY,
            preferred: false,
            input: None,
            output: None,
            equality: None,
            hash: None,
        })
        .collect()
}

/// A cast row names its types as `pg_type.typname` spells them.
fn type_by_typname(name: &str) -> u32 {
    TYPE_NAMES
        .iter()
        .find(|(_oid, n)| *n == name)
        .map(|(oid, _)| *oid)
        .unwrap_or_else(|| panic!("typname {name}"))
}

/// Split a function text such as `"numeric"(numeric,integer)` into its name
/// and its argument types.
fn parse_function(text: &str) -> Option<(String, Vec<u32>)> {
    let open = text.find('(')?;
    let name = text[..open].trim_matches('"').to_owned();
    let args_text = text[open + 1..].strip_suffix(')')?;
    let args = if args_text.trim().is_empty() {
        Vec::new()
    } else {
        args_text
            .split(',')
            .map(type_by_regtype)
            .collect::<Option<Vec<_>>>()?
    };
    Some((name, args))
}

/// A `func` row (oid, schema, name, kind, nargs, args, result, variadic,
/// has_defaults) as the double keeps it; `None` when a type it names is one
/// the double has no OID for.
fn function_row(f: &[&str]) -> Option<FunctionRow> {
    let args: Vec<u32> = if f[5].is_empty() {
        Vec::new()
    } else {
        f[5].split(',')
            .map(type_by_regtype)
            .collect::<Option<Vec<_>>>()?
    };
    let polymorphic = args.iter().any(|a| nucleus_sql::types::is_polymorphic(*a));
    let variadic = if f[7] == "-" {
        None
    } else {
        Some(type_by_regtype(f[7])?)
    };
    Some(FunctionRow {
        id: CatalogId(f[0].parse().unwrap()),
        name: f[2].to_owned(),
        args,
        result: type_by_regtype(f[6])?,
        aggregate: f[3] == "a",
        polymorphic,
        variadic,
        has_defaults: f[8] == "true",
    })
}

/// Whether a node is a call whose node a body keeps (card C-2h, D-12): a
/// function or operator call, a cast or a length coercion.
fn is_call(head: &Head) -> bool {
    matches!(
        head,
        Head::Func(_)
            | Head::Op(_)
            | Head::IsDistinctFrom { .. }
            | Head::Nullif { .. }
            | Head::Quantified { .. }
            | Head::Cast(_)
            | Head::LengthCoercion { .. }
    )
}

/// The call nodes of an expression, parent before children, each with the
/// nodes below it: a node below a call is reached through that call (card
/// C-2h, D-12).
fn call_nodes(expression: &Expr) -> Vec<Expr> {
    let mut calls = Vec::new();
    let mut stack = vec![expression];
    while let Some(node) = stack.pop() {
        if is_call(&node.head) {
            calls.push(node.clone());
            continue;
        }
        stack.extend(node.args.iter().rev());
    }
    calls
}

impl MemCatalog {
    /// Build the catalog: the committed rows of both files and §6's fixture.
    pub fn new() -> MemCatalog {
        let mut catalog = MemCatalog {
            schemas: Vec::new(),
            types: type_rows(),
            array_types: array_type_rows(),
            relations: HashMap::new(),
            functions: Vec::new(),
            operators: Vec::new(),
            casts: HashMap::new(),
            grants: HashMap::new(),
            usage: HashMap::new(),
            revoked_public_execute: HashSet::new(),
            version: 1,
            typefam: Vec::new(),
            amop: HashMap::new(),
            amproc: HashMap::new(),
            typefn: HashMap::new(),
            typeio: HashMap::new(),
            checks: HashMap::new(),
            defaults: HashMap::new(),
            generated: HashMap::new(),
            type_reads: std::sync::Arc::default(),
            bodies: HashMap::new(),
        };
        for (name, id) in [
            ("public", PUBLIC),
            ("s2", S2),
            ("ps", PS),
            ("r2", R2),
            ("pg_catalog", PG_CATALOG),
        ] {
            catalog.schemas.push((name, SchemaId(id)));
        }
        // The committed rows.
        let mut functions: Vec<(SchemaId, FunctionRow)> = Vec::new();
        for line in FIXTURE.lines() {
            if let Some(rest) = line.strip_prefix("func\t") {
                let f: Vec<&str> = rest.split('\t').collect();
                // func: oid, schema, name, kind, nargs, args, result, variadic, has_defaults.
                functions.push((SchemaId(PG_CATALOG), function_row(&f).unwrap()));
            }
        }
        // The second file (card C-2h): a `func` row whose oid the first file
        // already holds repeats it, and the double keeps one; a row naming a
        // type the double has no OID for is not loaded (the module doc says which).
        let mut loaded: HashSet<u64> = functions.iter().map(|(_, row)| row.id.0).collect();
        let more = AGGREGATES.lines().chain(FUNCTIONS.lines());
        for line in FAMILIES.lines().chain(more) {
            if let Some(rest) = line.strip_prefix("func\t") {
                let f: Vec<&str> = rest.split('\t').collect();
                let oid: u64 = f[0].parse().unwrap();
                if loaded.contains(&oid) {
                    continue;
                }
                let Some(row) = function_row(&f) else {
                    continue;
                };
                loaded.insert(oid);
                functions.push((SchemaId(PG_CATALOG), row));
            }
        }
        catalog.functions = functions;
        for line in FIXTURE.lines() {
            if let Some(rest) = line.strip_prefix("oper\t") {
                // oper: oid, schema, name, kind, left, right, result, function.
                let f: Vec<&str> = rest.split('\t').collect();
                let arity = if f[3] == "b" { 2 } else { 1 };
                let (left, right) = if f[3] == "b" {
                    (
                        Some(type_by_regtype(f[4]).unwrap()),
                        type_by_regtype(f[5]).unwrap(),
                    )
                } else {
                    (None, type_by_regtype(f[5]).unwrap())
                };
                let function = catalog.function_ref(f[7]);
                catalog.operators.push((
                    SchemaId(PG_CATALOG),
                    OperatorTypeRow {
                        id: CatalogId(f[0].parse().unwrap()),
                        name: f[2].to_owned(),
                        left,
                        right,
                        result: type_by_regtype(f[6]).unwrap(),
                        function,
                        negator: None,
                    },
                ));
                let _ = arity;
            } else if let Some(rest) = line.strip_prefix("cast\t") {
                // cast: source, target, context, method, function.
                let f: Vec<&str> = rest.split('\t').collect();
                let function = if f[4] == "-" {
                    None
                } else {
                    Some(catalog.function_ref(f[4]))
                };
                catalog.casts.insert(
                    (type_by_typname(f[0]), type_by_typname(f[1])),
                    CastRow {
                        context: match f[2] {
                            "i" => CastContext::Implicit,
                            "a" => CastContext::Assignment,
                            "e" => CastContext::Explicit,
                            other => panic!("cast context {other}"),
                        },
                        binary: f[3] == "b",
                        function,
                    },
                );
            }
        }
        catalog.load_families();
        catalog.fixture_relations();
        catalog.fixture_functions();
        catalog.fixture_grants();
        // The second phase (card C-2h, D-14): the CHECK, default and generated
        // expressions and the SQL bodies bind on the catalog as it stands.
        catalog.fixture_expressions();
        catalog
    }

    /// The second file's rows (card C-2h, D-14): its `oper` rows, a row whose
    /// oid the first file already holds skipped; then every operator's
    /// negator (`neg`), by the function's row; the types' input, output,
    /// equality and hash functions (`typeio`, `typefn`); the families
    /// touching a type (`typefam`), in the file's order; and the families'
    /// members and procedures (`amop`, `amproc`), already by strategy and by
    /// number. The `body` rows bind in the second phase
    /// ([`MemCatalog::fixture_expressions`]).
    fn load_families(&mut self) {
        let mut loaded: HashSet<u64> = self.operators.iter().map(|(_, row)| row.id.0).collect();
        for line in FAMILIES.lines() {
            if let Some(rest) = line.strip_prefix("oper\t") {
                // oper: oid, schema, name, kind, left, right, result, function.
                let f: Vec<&str> = rest.split('\t').collect();
                let oid: u64 = f[0].parse().unwrap();
                if loaded.contains(&oid) {
                    continue;
                }
                let (left, right) = if f[3] == "b" {
                    (
                        Some(type_by_regtype(f[4]).unwrap()),
                        type_by_regtype(f[5]).unwrap(),
                    )
                } else {
                    (None, type_by_regtype(f[5]).unwrap())
                };
                let function = self.function_ref(f[7]);
                self.operators.push((
                    SchemaId(PG_CATALOG),
                    OperatorTypeRow {
                        id: CatalogId(oid),
                        name: f[2].to_owned(),
                        left,
                        right,
                        result: type_by_regtype(f[6]).unwrap(),
                        function,
                        negator: None,
                    },
                ));
                loaded.insert(oid);
            }
        }
        for line in FAMILIES.lines() {
            let Some(rest) = line.strip_prefix("neg\t") else {
                continue;
            };
            // neg: operator oid, negator operator oid, negator function oid (- none).
            let f: Vec<&str> = rest.split('\t').collect();
            let oid: u64 = f[0].parse().unwrap();
            // A row of an operator the double does not hold (the seven names
            // over a type outside the fixture's) names nothing it keeps.
            if self.operators.iter().any(|(_, row)| row.id.0 == oid) {
                let negator = (f[2] != "-")
                    .then(|| self.function_by_oid(f[2]).expect("a negator function row"));
                if let Some((_, row)) = self.operators.iter_mut().find(|(_, row)| row.id.0 == oid) {
                    row.negator = negator;
                }
            }
        }
        for line in FAMILIES.lines() {
            if let Some(rest) = line.strip_prefix("typeio\t") {
                // typeio: type oid, input function oid, output function oid.
                let f: Vec<&str> = rest.split('\t').collect();
                let oid: u32 = f[0].parse().unwrap();
                let input = self.function_by_oid(f[1]).expect("an input function row");
                let output = self.function_by_oid(f[2]).expect("an output function row");
                if let Some(row) = self
                    .types
                    .iter_mut()
                    .chain(self.array_types.iter_mut())
                    .find(|t| t.oid == oid)
                {
                    row.input = Some(input);
                    row.output = Some(output);
                }
            } else if let Some(rest) = line.strip_prefix("typefn\t") {
                // typefn: type oid, equality function oid (- none), default hash function oid (- none).
                let f: Vec<&str> = rest.split('\t').collect();
                let oid: u32 = f[0].parse().unwrap();
                let function = |text: &str| {
                    (text != "-").then(|| self.function_by_oid(text).expect("a type function row"))
                };
                let equality = function(f[1]);
                let hash = function(f[2]);
                if let Some(row) = self
                    .types
                    .iter_mut()
                    .chain(self.array_types.iter_mut())
                    .find(|t| t.oid == oid)
                {
                    row.equality = equality;
                    row.hash = hash;
                }
            }
        }
        for line in FAMILIES.lines() {
            if let Some(rest) = line.strip_prefix("typefam\t") {
                // typefam: type oid, family oid, method, the input types of the family's classes that serve the type (, or -).
                let f: Vec<&str> = rest.split('\t').collect();
                let oid: u32 = f[0].parse().unwrap();
                let class_inputs = if f[3] == "-" {
                    Vec::new()
                } else {
                    f[3].split(',').map(|c| c.parse().unwrap()).collect()
                };
                let row = FamilyRow {
                    id: CatalogId(f[1].parse().unwrap()),
                    method: if f[2] == "btree" {
                        AccessMethod::Btree
                    } else {
                        AccessMethod::Hash
                    },
                    class_inputs,
                };
                match self.typefam.iter_mut().find(|(t, _)| *t == oid) {
                    Some((_, rows)) => rows.push(row),
                    None => self.typefam.push((oid, vec![row])),
                }
            } else if let Some(rest) = line.strip_prefix("amop\t") {
                // amop: family oid, left, right, strategy, operator oid, function oid, negator function oid (-).
                let f: Vec<&str> = rest.split('\t').collect();
                let key = (
                    f[0].parse().unwrap(),
                    f[1].parse().unwrap(),
                    f[2].parse().unwrap(),
                );
                let function = self.function_by_oid(f[5]).expect("a member function row");
                let negator = (f[6] != "-").then(|| {
                    self.function_by_oid(f[6])
                        .expect("a member negator function row")
                });
                self.amop.entry(key).or_default().push(FamilyOperator {
                    strategy: f[3].parse().unwrap(),
                    operator: CatalogId(f[4].parse().unwrap()),
                    function,
                    negator,
                });
            } else if let Some(rest) = line.strip_prefix("amproc\t") {
                // amproc: family oid, left, right, number, function oid.
                let f: Vec<&str> = rest.split('\t').collect();
                let key = (
                    f[0].parse().unwrap(),
                    f[1].parse().unwrap(),
                    f[2].parse().unwrap(),
                );
                let function = self
                    .function_by_oid(f[4])
                    .expect("a procedure function row");
                self.amproc.entry(key).or_default().push(FamilyProc {
                    number: f[3].parse().unwrap(),
                    function,
                });
            }
        }
    }

    /// The function of that oid, when the double holds its row: its `FuncRef`.
    fn function_by_oid(&self, oid: &str) -> Option<FuncRef> {
        let oid: u64 = oid.parse().unwrap();
        self.functions
            .iter()
            .map(|(_, row)| row)
            .find(|row| row.id.0 == oid)
            .map(|row| FuncRef {
                id: row.id,
                name: row.name.clone(),
            })
    }

    /// §6's CHECK, default and generated expressions and the SQL bodies, bound
    /// once, on the catalog as it stands without them (card C-2h, D-12, D-14):
    /// each through `nucleus_sql::parse` and `Parsed::bind`, as `postgres`, a
    /// body with its function's argument types as the parameters' types. Each
    /// expression is the one select item's; a body keeps the call nodes of
    /// its expression, parent before children, each with the nodes below it.
    /// A body that does not bind is a panic of the double.
    fn fixture_expressions(&mut self) {
        let one = |sql: &str, param_types: &[u32]| -> Expr {
            let parsed = nucleus_sql::parse(sql).unwrap();
            let input = BindInput {
                role: "postgres",
                database: "postgres",
                search_path: DEFAULT_PATH,
                catalog: self,
                param_types,
            };
            let bound = parsed
                .bind(0, &input)
                .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
            let Some(query) = &bound.query else {
                panic!("{sql}: no query");
            };
            let SetExpr::Select(select) = &query.body else {
                panic!("{sql}: not one SELECT");
            };
            select.select_list[0].expr.clone()
        };
        let check_ca = one("SELECT i < 10::int8 FROM ca", &[]);
        let default_dd_b = one("SELECT now() FROM dd", &[]);
        let default_dd_c = one("SELECT length('abc') FROM dd", &[]);
        let generated_gc_g = one("SELECT i * 2 FROM gc", &[]);
        // Every SQL body: `SELECT <body>`, its parameters of its function's argument types.
        let mut bodies: Vec<(CatalogId, Vec<Expr>)> = Vec::new();
        for line in FAMILIES.lines() {
            let Some(rest) = line.strip_prefix("body\t") else {
                continue;
            };
            // body: function oid, the body as one expression.
            let (oid, body) = rest.split_once('\t').unwrap();
            let id = CatalogId(oid.parse().unwrap());
            let args: Vec<u32> = self
                .functions
                .iter()
                .map(|(_, row)| row)
                .find(|row| row.id == id)
                .map(|row| row.args.clone())
                .unwrap_or_else(|| panic!("no function row for body {oid}"));
            let sql = format!("SELECT {body}");
            let expression = one(&sql, &args);
            bodies.push((id, call_nodes(&expression)));
        }
        let id_of = |relations: &HashMap<SchemaId, Vec<(String, Relation)>>, name: &str| {
            relations
                .get(&SchemaId(PUBLIC))
                .and_then(|rows| rows.iter().find(|(n, _)| n == name))
                .map(|(_, relation)| relation.id)
                .unwrap_or_else(|| panic!("no relation {name}"))
        };
        let ca = id_of(&self.relations, "ca");
        let dd = id_of(&self.relations, "dd");
        let gc = id_of(&self.relations, "gc");
        self.checks.insert(ca, vec![check_ca]);
        self.defaults.insert((dd, 2), default_dd_b);
        self.defaults.insert((dd, 3), default_dd_c);
        self.generated.insert((gc, 3), generated_gc_g);
        self.bodies.extend(bodies);
    }

    /// The one select item of `SELECT expression` or `SELECT expression FROM table`, bound
    /// on the catalog as it stands, its parameters of these types (cards C-2u and C-2w).
    fn bound_item(&self, item: &str, args: &[u32]) -> Expr {
        let bound = bind_with(
            self,
            "postgres",
            DEFAULT_PATH,
            &format!("SELECT {item}"),
            args,
        )
        .unwrap_or_else(|error| panic!("{item}: {error:?}"));
        let Some(SetExpr::Select(select)) = bound.query.as_ref().map(|query| &query.body) else {
            panic!("{item}: not one SELECT");
        };
        select.select_list[0].expr.clone()
    }

    /// Add a function of the schema `public` with an SQL body, which is one expression
    /// (card C-2u, rework R3).
    pub fn add_sql_function(&mut self, id: u64, name: &str, args: &[u32], body: &str) {
        let expression = self.bound_item(body, args);
        let row = FunctionRow {
            id: CatalogId(id),
            name: name.to_owned(),
            args: args.to_vec(),
            result: expression.ty.oid,
            aggregate: false,
            polymorphic: false,
            variadic: None,
            has_defaults: false,
        };
        self.functions.push((SchemaId(PUBLIC), row));
        self.bodies.insert(CatalogId(id), call_nodes(&expression));
    }

    /// Card C-2w's fixture, which 17.11 was asked over: `ng (c text CHECK (NOT (c LIKE
    /// 'a%')), d bool DEFAULT (NOT ('b' ~ now()::text)), g bool GENERATED ALWAYS AS (NOT (c
    /// ~* 'z')) STORED)`; `ty (i int4, x0 …)`, a column of each of `types`; the SQL functions
    /// `nl`, `nl2`, which calls it, and `pl`; and `r2` holding SELECT, INSERT, UPDATE and
    /// DELETE on `ng`, `ty`, `t` and `u`.
    pub fn add_gaps(&mut self, types: &[u32]) {
        let column = |attno: u16, name: &str, oid: u32| Column {
            attno,
            name: name.to_owned(),
            r#type: PgType::bare(oid),
            has_default: attno == 2,
            default: None,
            generated: None,
        };
        let columns = vec![column(1, "c", 25), column(2, "d", 16), column(3, "g", 16)];
        self.add_relation(PUBLIC, "ng", RelationKind::Table, columns, Vec::new());
        let id = relation_id(self, PUBLIC, "ng");
        let check = self.bound_item("NOT (c LIKE 'a%') FROM ng", &[]);
        let default = self.bound_item("NOT ('b' ~ now()::text)", &[]);
        let generated = self.bound_item("NOT (c ~* 'z') FROM ng", &[]);
        let mut columns = vec![column(1, "i", 23)];
        for (attno, oid) in (2..).zip(types) {
            columns.push(Column {
                has_default: false,
                ..column(attno, &format!("x{}", attno - 2), *oid)
            });
        }
        self.add_relation(PUBLIC, "ty", RelationKind::Table, columns, Vec::new());
        self.checks.insert(id, vec![check]);
        self.defaults.insert((id, 2), default);
        self.generated.insert((id, 3), generated);
        self.add_sql_function(61_101, "nl", &[25], "NOT ($1 ILIKE 'a%')");
        self.add_sql_function(61_102, "nl2", &[25], "nl($1)");
        self.add_sql_function(61_103, "pl", &[25], "$1 ILIKE 'a%'");
        for relation in ["ng", "ty", "t", "u"] {
            for privilege in [
                Privilege::Select,
                Privilege::Insert,
                Privilege::Update,
                Privilege::Delete,
            ] {
                self.grant("r2", relation, privilege, Some(Grant::Table));
            }
        }
    }

    /// The function a cast or operator row names: its `FuncRef`.
    fn function_ref(&self, text: &str) -> FuncRef {
        let (name, args) = parse_function(text).expect("a function text");
        for (schema, row) in &self.functions {
            let _ = schema;
            if row.name == name && row.args == args {
                return FuncRef {
                    id: row.id,
                    name: row.name.clone(),
                };
            }
        }
        panic!("no function row for {text}");
    }

    fn add_relation(
        &mut self,
        schema: u64,
        name: &str,
        kind: RelationKind,
        columns: Vec<Column>,
        unique_sets: Vec<Vec<u16>>,
    ) {
        let id =
            CatalogId(70_000 + self.relations.values().map(|v| v.len() as u64).sum::<u64>() + 1);
        self.relations.entry(SchemaId(schema)).or_default().push((
            name.to_owned(),
            Relation {
                id,
                kind,
                columns,
                unique_sets,
                checks: Vec::new(),
                index_methods: Vec::new(),
            },
        ));
    }

    /// §6's relations and the one sequence.
    fn fixture_relations(&mut self) {
        let int4 = || PgType::bare(23);
        let text = || PgType::bare(25);
        let int8 = || PgType::bare(20);
        let col = |attno: u16, name: &str, ty: PgType| Column {
            attno,
            name: name.to_owned(),
            r#type: ty,
            has_default: false,
            default: None,
            generated: None,
        };
        self.add_relation(
            PUBLIC,
            "t",
            RelationKind::Table,
            vec![
                col(1, "a", int4()),
                col(2, "b", text()),
                col(3, "c", int8()),
            ],
            vec![vec![1]],
        );
        // `t`'s unique index is a btree one (§6; card C-2h, D-14).
        for relation in self.relations.values_mut().flat_map(|rows| rows.iter_mut()) {
            if relation.0 == "t" {
                relation.1.index_methods = vec![AccessMethod::Btree];
            }
        }
        self.add_relation(
            PUBLIC,
            "u",
            RelationKind::Table,
            vec![col(1, "a", int4()), col(2, "d", text())],
            Vec::new(),
        );
        self.add_relation(
            PUBLIC,
            "tv",
            RelationKind::Table,
            vec![
                col(1, "v", PgType::with_typmod(1043, 7)),
                col(2, "n", PgType::with_typmod(1700, 327686)),
                col(3, "i", int4()),
                col(4, "tx", text()),
            ],
            Vec::new(),
        );
        self.add_relation(
            PUBLIC,
            "pt",
            RelationKind::Table,
            vec![col(1, "a", int4()), col(2, "b", int4())],
            Vec::new(),
        );
        self.add_relation(
            PUBLIC,
            "cp",
            RelationKind::Table,
            vec![col(1, "a", int4()), col(2, "b", int4())],
            Vec::new(),
        );
        self.add_relation(
            PUBLIC,
            "np",
            RelationKind::Table,
            vec![col(1, "a", int4())],
            Vec::new(),
        );
        self.add_relation(
            PUBLIC,
            "t2",
            RelationKind::Table,
            vec![col(1, "a", int4())],
            Vec::new(),
        );
        // §6's `ca`, `cb`, `dd` and `gc` (card C-2h, D-14), after `t2`: their
        // CHECK, default and generated expressions bind in the second phase.
        self.add_relation(
            PUBLIC,
            "ca",
            RelationKind::Table,
            vec![col(1, "i", int4())],
            Vec::new(),
        );
        self.add_relation(
            PUBLIC,
            "cb",
            RelationKind::Table,
            vec![col(1, "i", int4())],
            Vec::new(),
        );
        self.add_relation(
            PUBLIC,
            "dd",
            RelationKind::Table,
            vec![
                col(1, "a", int4()),
                Column {
                    attno: 2,
                    name: "b".to_owned(),
                    r#type: PgType::bare(1184),
                    has_default: true,
                    default: None,
                    generated: None,
                },
                Column {
                    attno: 3,
                    name: "c".to_owned(),
                    r#type: int8(),
                    has_default: true,
                    default: None,
                    generated: None,
                },
            ],
            Vec::new(),
        );
        self.add_relation(
            PUBLIC,
            "gc",
            RelationKind::Table,
            vec![
                col(1, "i", int4()),
                col(2, "j", int4()),
                col(3, "g", int4()),
            ],
            Vec::new(),
        );
        // `ta (a varchar(2)[])` (card C-2i, D-2): the double's one column of
        // a typmod'd array type, after `gc`. The array's typmod is its
        // element's, as PG17 encodes it: varchar(n) is n + 4.
        self.add_relation(
            PUBLIC,
            "ta",
            RelationKind::Table,
            vec![col(1, "a", PgType::with_typmod(1015, 6))],
            Vec::new(),
        );
        self.add_relation(
            PUBLIC,
            "pv",
            RelationKind::View,
            vec![col(1, "a", int4())],
            Vec::new(),
        );
        self.add_relation(PUBLIC, "sq", RelationKind::Sequence, Vec::new(), Vec::new());
        self.add_relation(
            S2,
            "t",
            RelationKind::Table,
            vec![col(1, "x", int4())],
            Vec::new(),
        );
        self.add_relation(
            S2,
            "only2",
            RelationKind::Table,
            vec![col(1, "y", int4())],
            Vec::new(),
        );
        self.add_relation(
            S2,
            "t2",
            RelationKind::Table,
            vec![col(1, "a", int4())],
            Vec::new(),
        );
        self.add_relation(
            PS,
            "x",
            RelationKind::Table,
            vec![col(1, "a", int4())],
            Vec::new(),
        );
        self.add_relation(
            R2,
            "t2",
            RelationKind::Table,
            vec![col(1, "a", int4())],
            Vec::new(),
        );
    }

    /// §6's five functions, each returning int4.
    fn fixture_functions(&mut self) {
        for (n, name, args) in [
            (0u64, "f1", vec![]),
            (1, "ff", vec![20u32]),
            (2, "ff", vec![1700]),
            (3, "gg", vec![20, 23]),
            (4, "gg", vec![23, 20]),
        ] {
            self.functions.push((
                SchemaId(PUBLIC),
                FunctionRow {
                    id: CatalogId(61_000 + n),
                    name: name.to_owned(),
                    args,
                    result: 23,
                    aggregate: false,
                    polymorphic: false,
                    variadic: None,
                    has_defaults: false,
                },
            ));
        }
    }

    fn grant(&mut self, role: &str, relation: &str, privilege: Privilege, grant: Option<Grant>) {
        self.grants
            .insert((role.to_owned(), relation.to_owned(), privilege), grant);
    }

    /// §6's roles and grants.
    fn fixture_grants(&mut self) {
        for role in [
            "r1", "r2", "r3", "r4", "r5", "r5m", "r6", "r7", "r8", "r9", "r10", "r12", "r13", "r14",
        ] {
            self.usage.insert((role.to_owned(), PUBLIC), true);
        }
        self.usage.insert(("r2".to_owned(), R2), true);
        self.usage.insert(("r9".to_owned(), PS), true);
        self.grant("r9", "ps.x", Privilege::Select, Some(Grant::Table));
        self.grant("r1", "f1", Privilege::Execute, None);
        self.grant("r1", "pt", Privilege::Select, Some(Grant::Columns(vec![1])));
        self.grant("r1", "ps.x", Privilege::Select, Some(Grant::Table));
        self.grant("r2", "t", Privilege::Select, Some(Grant::Table));
        // §6: "`r2` … holds SELECT on every table of `public`", the four of
        // card C-2h among them.
        for rel in ["u", "tv", "pt", "cp", "np", "t2", "ca", "cb", "dd", "gc"] {
            self.grant("r2", rel, Privilege::Select, Some(Grant::Table));
        }
        // §6: "… and holds INSERT and UPDATE on `ca`, `dd` and `gc`" (card C-2h,
        // D-14). That a CHECK's column references add no SELECT set,
        // `t_priv_check` reads as `r2` with SELECT on `ca` revoked (K03).
        for rel in ["ca", "dd", "gc"] {
            self.grant("r2", rel, Privilege::Insert, Some(Grant::Table));
            self.grant("r2", rel, Privilege::Update, Some(Grant::Table));
        }
        // The role `rw` of `g2e3.sql` (card C-2i, D-2): USAGE on `public`, as
        // PUBLIC holds it there, and SELECT, INSERT and UPDATE on `ta`.
        self.usage.insert(("rw".to_owned(), PUBLIC), true);
        for privilege in [Privilege::Select, Privilege::Insert, Privilege::Update] {
            self.grant("rw", "ta", privilege, Some(Grant::Table));
        }
        self.grant("r2", "s2.t", Privilege::Select, Some(Grant::Table));
        self.grant("r2", "s2.only2", Privilege::Select, Some(Grant::Table));
        self.grant("r2", "s2.t2", Privilege::Select, Some(Grant::Table));
        self.grant("r2", "r2.t2", Privilege::Select, Some(Grant::Table));
        self.grant("r3", "t", Privilege::Select, Some(Grant::Table));
        self.grant("r3", "cp", Privilege::Select, Some(Grant::Columns(vec![1])));
        self.grant("r3", "np", Privilege::Insert, Some(Grant::Columns(vec![1])));
        self.grant("r4", "t", Privilege::Select, Some(Grant::Table));
        self.grant("r4", "t", Privilege::Update, Some(Grant::Columns(vec![1])));
        self.grant("r5", "t", Privilege::Select, Some(Grant::Table));
        self.grant("r5", "u", Privilege::Select, Some(Grant::Columns(vec![2])));
        self.grant("r5m", "u", Privilege::Select, Some(Grant::Table));
        self.grant("r5m", "t", Privilege::Select, Some(Grant::Columns(vec![2])));
        self.grant("r6", "t", Privilege::Insert, Some(Grant::Table));
        self.grant("r7", "t", Privilege::Insert, Some(Grant::Table));
        self.grant("r7", "t", Privilege::Update, Some(Grant::Columns(vec![2])));
        self.grant("r7", "t", Privilege::Select, Some(Grant::Columns(vec![1])));
        self.grant("r8", "t", Privilege::Insert, Some(Grant::Table));
        self.grant("r8", "t", Privilege::Select, Some(Grant::Table));
        self.grant("r10", "t", Privilege::Insert, Some(Grant::Columns(vec![1])));
        self.grant("r10", "t", Privilege::Update, Some(Grant::Columns(vec![1])));
        self.grant("r12", "t", Privilege::Insert, Some(Grant::Table));
        self.grant("r12", "t", Privilege::Update, Some(Grant::Columns(vec![2])));
        self.grant(
            "r12",
            "t",
            Privilege::Select,
            Some(Grant::Columns(vec![1, 2])),
        );
        self.grant("r13", "t", Privilege::Insert, Some(Grant::Table));
        self.grant("r13", "t", Privilege::Update, Some(Grant::Columns(vec![2])));
        self.grant("r14", "t", Privilege::Delete, Some(Grant::Table));
    }

    /// The `FuncRef` of a function of that name and argument types.
    pub fn function(&self, name: &str, args: &[u32]) -> Option<&FunctionRow> {
        self.functions
            .iter()
            .map(|(_, row)| row)
            .find(|row| row.name == name && row.args == args)
    }

    /// The `FunctionRow` of the function of that id, when the double holds it
    /// (card C-2h: the tests name a function by oid where a name is ambiguous).
    pub fn function_by_id(&self, id: u64) -> Option<&FunctionRow> {
        self.functions
            .iter()
            .map(|(_, row)| row)
            .find(|row| row.id.0 == id)
    }

    /// The `CastRow` of a pair.
    pub fn cast_row(&self, source: u32, target: u32) -> Option<&CastRow> {
        self.casts.get(&(source, target))
    }

    /// Every cast row the catalog has.
    pub fn all_casts(&self) -> Vec<((u32, u32), &CastRow)> {
        let mut rows: Vec<((u32, u32), &CastRow)> =
            self.casts.iter().map(|(k, v)| (*k, v)).collect();
        rows.sort_by_key(|(k, _)| *k);
        rows
    }

    /// The catalog version (C-2b's mutations raise it).
    pub fn set_version(&mut self, version: u64) {
        self.version = version;
    }

    /// A GRANT or REVOKE changes the catalog: the version grows by one, as
    /// D-11a will make every GRANT and REVOKE do (§5.3).
    fn changed(&mut self) {
        self.version += 1;
    }

    /// `REVOKE privilege (columns) ON relation FROM role` (card C-2b, Work
    /// 5): each column leaves the role's grant, a table-level grant becoming
    /// one on its other columns; a role that held nothing keeps nothing.
    /// The version grows by one.
    pub fn revoke_relation(
        &mut self,
        role: &str,
        relation: &str,
        privilege: Privilege,
        columns: &[u16],
    ) {
        let key = (role.to_owned(), relation.to_owned(), privilege);
        let left = match self.grants.get(&key).cloned().flatten() {
            None => None,
            Some(Grant::Table) => {
                let kept: Vec<u16> = self
                    .relation_columns(relation)
                    .into_iter()
                    .filter(|c| !columns.contains(c))
                    .collect();
                Some(Grant::Columns(kept))
            }
            Some(Grant::Columns(held)) => Some(Grant::Columns(
                held.into_iter().filter(|c| !columns.contains(c)).collect(),
            )),
        };
        self.grants.insert(key, left);
        self.changed();
    }

    /// `GRANT privilege ON relation TO role` (card C-2b: the control of the
    /// lock pair), on the whole relation (`None`) or on these columns. The
    /// version grows by one.
    pub fn grant_relation(
        &mut self,
        role: &str,
        relation: &str,
        privilege: Privilege,
        columns: Option<&[u16]>,
    ) {
        let grant = Some(match columns {
            None => Grant::Table,
            Some(columns) => Grant::Columns(columns.to_vec()),
        });
        self.grant(role, relation, privilege, grant);
        self.changed();
    }

    /// `REVOKE EXECUTE ON FUNCTION name(args) FROM PUBLIC` (card C-2b, Work
    /// 5): a role without an entry of its own on the function no longer
    /// holds EXECUTE on it. The version grows by one.
    pub fn revoke_function_from_public(&mut self, name: &str, args: &[u32]) {
        let Some(row) = self.function(name, args) else {
            panic!("no function {name}({args:?})");
        };
        self.revoked_public_execute.insert(row.id);
        self.changed();
    }

    /// EXECUTE revoked from PUBLIC on every function of that name: how many there are
    /// (card C-2w).
    pub fn revoke_by_name(&mut self, name: &str) -> usize {
        let rows = self.functions.iter().filter(|(_, row)| row.name == name);
        let ids: Vec<CatalogId> = rows.map(|(_, row)| row.id).collect();
        self.revoked_public_execute.extend(&ids);
        self.changed();
        ids.len()
    }

    /// `REVOKE USAGE ON SCHEMA schema FROM role` (card C-2b, Work 5). The
    /// version grows by one.
    pub fn revoke_usage(&mut self, role: &str, schema: SchemaId) {
        self.usage.insert((role.to_owned(), schema.0), false);
        self.changed();
    }

    /// The attribute numbers of a relation, by its grant key.
    fn relation_columns(&self, key: &str) -> Vec<u16> {
        for relations in self.relations.values() {
            for (name, relation) in relations {
                if name == key || key.ends_with(&format!(".{name}")) {
                    return relation.columns.iter().map(|c| c.attno).collect();
                }
            }
        }
        Vec::new()
    }

    /// A relation's grant key (§6's spelling): its name in `public`, else
    /// `schema.name`.
    fn relation_key(&self, id: CatalogId) -> Option<String> {
        for (schema, relations) in &self.relations {
            for (name, relation) in relations {
                if relation.id == id {
                    let schema_name = self
                        .schemas
                        .iter()
                        .find(|(_, s)| s == schema)
                        .map(|(n, _)| *n)
                        .unwrap_or("");
                    return Some(if schema.0 == PUBLIC {
                        name.to_owned()
                    } else {
                        format!("{schema_name}.{name}")
                    });
                }
            }
        }
        None
    }
}

impl Default for MemCatalog {
    fn default() -> Self {
        MemCatalog::new()
    }
}

/// The input function of the double (§3.3): it validates the integer, boolean,
/// date, timestamptz and uuid literals the doc's pairs reach, with the doc's
/// messages, and accepts every other literal as written.
fn input(r#type: PgType, text: &str) -> Result<Const, InputError> {
    let error = |code: &str, message: String| InputError {
        code: code.to_owned(),
        message,
        detail: None,
    };
    let invalid = |spelling: &str| {
        error(
            "22P02",
            format!("invalid input syntax for type {spelling}: \"{text}\""),
        )
    };
    let constant = |out: String| {
        Ok(Const {
            r#type,
            text: Some(out),
        })
    };
    if let Some(element) = nucleus_sql::types::array_element(r#type.oid) {
        return match array_input(PgType::bare(element), text) {
            Ok(true) => constant(text.to_owned()),
            Ok(false) => Err(error(
                "22P02",
                format!("malformed array literal: \"{text}\""),
            )),
            Err(refused) => Err(refused),
        };
    }
    match r#type.oid {
        21 | 23 | 20 => {
            let value: i128 = text.parse().map_err(|_| {
                invalid(if r#type.oid == 21 {
                    "smallint"
                } else if r#type.oid == 23 {
                    "integer"
                } else {
                    "bigint"
                })
            })?;
            let fits = match r#type.oid {
                21 => value >= i16::MIN as i128 && value <= i16::MAX as i128,
                23 => value >= i32::MIN as i128 && value <= i32::MAX as i128,
                _ => value >= i64::MIN as i128 && value <= i64::MAX as i128,
            };
            if !fits {
                return Err(error(
                    "22003",
                    format!(
                        "value \"{}\" is out of range for type {}",
                        text,
                        if r#type.oid == 21 {
                            "smallint"
                        } else if r#type.oid == 23 {
                            "integer"
                        } else {
                            "bigint"
                        }
                    ),
                ));
            }
            constant(value.to_string())
        }
        16 => match text.to_ascii_lowercase().as_str() {
            "t" | "true" | "yes" | "on" | "1" => constant("true".to_owned()),
            "f" | "false" | "no" | "off" | "0" => constant("false".to_owned()),
            _ => Err(invalid("boolean")),
        },
        1082 => {
            let parts: Vec<i32> = text
                .split('-')
                .map(|p| p.parse().map_err(|_| 0))
                .collect::<Result<_, _>>()
                .map_err(|_| invalid("date"))?;
            if parts.len() != 3 {
                return Err(invalid("date"));
            }
            let valid = parts[1] >= 1 && parts[1] <= 12 && parts[2] >= 1 && parts[2] <= 31;
            if !valid {
                return Err(error(
                    "22008",
                    format!("date/time field value out of range: \"{text}\""),
                ));
            }
            constant(text.to_owned())
        }
        1184 => {
            let date = text.split_whitespace().next().unwrap_or("");
            let looks_like = date.len() == 10
                && date.as_bytes().get(4) == Some(&b'-')
                && date.as_bytes().get(7) == Some(&b'-');
            if !looks_like {
                return Err(error(
                    "22007",
                    format!("invalid input syntax for type timestamp with time zone: \"{text}\""),
                ));
            }
            let parts: Vec<i32> = date
                .split('-')
                .map(|p| p.parse().map_err(|_| 0))
                .collect::<Result<_, _>>()
                .map_err(|_| {
                    error(
                        "22007",
                        format!(
                            "invalid input syntax for type timestamp with time zone: \"{text}\""
                        ),
                    )
                })?;
            let valid = parts[1] >= 1 && parts[1] <= 12 && parts[2] >= 1 && parts[2] <= 31;
            if !valid {
                return Err(error(
                    "22008",
                    format!("date/time field value out of range: \"{text}\""),
                ));
            }
            constant(text.to_owned())
        }
        2950 => {
            let groups: Vec<&str> = text.split('-').collect();
            let ok = groups.len() == 5
                && [8usize, 4, 4, 4, 12]
                    .iter()
                    .zip(&groups)
                    .all(|(n, g)| g.len() == *n && g.bytes().all(|b| b.is_ascii_hexdigit()));
            if !ok {
                return Err(invalid("uuid"));
            }
            constant(text.to_ascii_lowercase())
        }
        700 | 701 | 1700 => {
            let spelling = if r#type.oid == 700 {
                "real"
            } else if r#type.oid == 701 {
                "double precision"
            } else {
                "numeric"
            };
            text.parse::<f64>().map_err(|_| invalid(spelling))?;
            constant(text.to_owned())
        }
        _ => constant(text.to_owned()),
    }
}

/// Whether an array literal is well formed; each element goes through its type's input
/// function (PG17 `array_in`; card C-2y, Work 2). A literal with bounds (`[1:2]={1,2}`) is
/// not read: it counts as malformed.
fn array_input(element: PgType, text: &str) -> Result<bool, InputError> {
    /// What stands before the next token.
    #[derive(PartialEq)]
    enum Last {
        Open,
        Item,
        Comma,
    }
    let mut chars = text.trim().chars().peekable();
    // Each open brace's members so far, and every depth's number once one is closed.
    let mut open: Vec<usize> = Vec::new();
    let mut sizes: Vec<Option<usize>> = Vec::new();
    // The depth the elements are at.
    let mut leaves = None;
    let mut last = Last::Comma;
    while let Some(c) = chars.next() {
        match c {
            c if c.is_ascii_whitespace() => {}
            '{' if last != Last::Item && leaves != Some(open.len()) => {
                open.push(0);
                if sizes.len() < open.len() {
                    sizes.push(None);
                }
                last = Last::Open;
            }
            '}' if last != Last::Comma => {
                let Some(count) = open.pop() else {
                    return Ok(false);
                };
                if *sizes[open.len()].get_or_insert(count) != count {
                    return Ok(false);
                }
                let Some(outer) = open.last_mut() else {
                    // The outermost brace: nothing may follow.
                    return Ok(chars.next().is_none());
                };
                *outer += 1;
                last = Last::Item;
            }
            ',' if last == Last::Item => last = Last::Comma,
            '{' | '}' | ',' => return Ok(false),
            _ => {
                if last == Last::Item || *leaves.get_or_insert(open.len()) != open.len() {
                    return Ok(false);
                }
                let mut item = String::new();
                let quoted = c == '"';
                let mut next = if quoted { chars.next() } else { Some(c) };
                loop {
                    match next {
                        Some('"') if quoted => break,
                        Some('\\') => match chars.next() {
                            Some(escaped) => item.push(escaped),
                            None => return Ok(false),
                        },
                        Some('"') | None => return Ok(false),
                        Some(c) => item.push(c),
                    }
                    if !quoted && matches!(chars.peek(), Some(',' | '{' | '}') | None) {
                        break;
                    }
                    next = chars.next();
                }
                // An element is read where a comma or a brace ends it.
                let rest = chars.clone().find(|c| !c.is_ascii_whitespace());
                if !matches!(rest, Some(',' | '}')) || open.is_empty() {
                    return Ok(false);
                }
                if quoted || !item.trim_end().eq_ignore_ascii_case("null") {
                    input(element, if quoted { &item } else { item.trim_end() })?;
                }
                if let Some(members) = open.last_mut() {
                    *members += 1;
                }
                last = Last::Item;
            }
        }
    }
    Ok(false)
}

impl Catalog for MemCatalog {
    fn namespace(&self, name: &str) -> Option<SchemaId> {
        self.schemas
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, id)| *id)
    }

    fn relation(&self, schema: SchemaId, name: &str) -> Option<Relation> {
        let (_, mut relation) = self
            .relations
            .get(&schema)?
            .iter()
            .find(|(n, _)| n == name)
            .cloned()?;
        // The CHECK, default and generated expressions of the second phase
        // join the row here (card C-2h, D-14).
        if let Some(checks) = self.checks.get(&relation.id) {
            relation.checks = checks.clone();
        }
        for column in &mut relation.columns {
            column.default = self.defaults.get(&(relation.id, column.attno)).cloned();
            column.generated = self.generated.get(&(relation.id, column.attno)).cloned();
        }
        Some(relation)
    }

    fn type_named(&self, schema: SchemaId, name: &str) -> Option<TypeRow> {
        if schema.0 == PG_CATALOG {
            self.types
                .iter()
                .find(|t| t.oid == type_by_regtype(name).unwrap_or(0) || spelling(t.oid) == name)
                .cloned()
        } else {
            None
        }
    }

    fn type_of(&self, oid: u32) -> Option<TypeRow> {
        self.type_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.types
            .iter()
            .chain(self.array_types.iter())
            .find(|t| t.oid == oid)
            .cloned()
    }

    fn functions(&self, schema: SchemaId, name: &str) -> Vec<FunctionRow> {
        self.functions
            .iter()
            .filter(|(s, row)| *s == schema && row.name == name)
            .map(|(_, row)| row.clone())
            .collect()
    }

    fn operators(&self, schema: SchemaId, name: &str, arity: u8) -> Vec<OperatorTypeRow> {
        self.operators
            .iter()
            .filter(|(s, row)| {
                *s == schema
                    && row.name == name
                    && if row.left.is_some() {
                        arity == 2
                    } else {
                        arity == 1
                    }
            })
            .map(|(_, row)| row.clone())
            .collect()
    }

    fn type_families(&self, r#type: u32) -> Vec<FamilyRow> {
        self.typefam
            .iter()
            .find(|(t, _)| *t == r#type)
            .map(|(_, rows)| rows.clone())
            .unwrap_or_default()
    }

    fn family_operators(&self, family: CatalogId, left: u32, right: u32) -> Vec<FamilyOperator> {
        self.amop
            .get(&(family.0, left, right))
            .cloned()
            .unwrap_or_default()
    }

    fn family_procs(&self, family: CatalogId, left: u32, right: u32) -> Vec<FamilyProc> {
        self.amproc
            .get(&(family.0, left, right))
            .cloned()
            .unwrap_or_default()
    }

    fn function_body(&self, function: CatalogId) -> Vec<Expr> {
        self.bodies.get(&function).cloned().unwrap_or_default()
    }

    fn cast(&self, source: u32, target: u32) -> Option<CastRow> {
        self.casts.get(&(source, target)).cloned()
    }

    fn input(&self, r#type: PgType, text: &str) -> Result<Const, InputError> {
        input(r#type, text)
    }

    fn privilege(&self, role: &str, object: Object, privilege: Privilege, columns: &[u16]) -> bool {
        if role == "postgres" {
            return true;
        }
        let Object::Relation(id) = object else {
            // EXECUTE: the role's own entry says whether it holds it (`Some`
            // by a grant of its own, `None` revoked for the role alone);
            // with none, PUBLIC holds it unless it was revoked from PUBLIC.
            let Object::Function(function) = object else {
                return false;
            };
            let name = self
                .functions
                .iter()
                .map(|(_, row)| row)
                .find(|row| row.id == function)
                .map(|row| row.name.clone())
                .unwrap_or_default();
            return match self.grants.get(&(role.to_owned(), name, privilege)) {
                Some(grant) => grant.is_some(),
                None => !self.revoked_public_execute.contains(&function),
            };
        };
        let Some(name) = self.relation_key(id) else {
            return false;
        };
        let lookup = |who: &str| self.grants.get(&(who.to_owned(), name.clone(), privilege));
        let held = lookup(role).or_else(|| lookup("PUBLIC")).cloned().flatten();
        match held {
            None => false,
            Some(Grant::Table) => true,
            // With no columns asked, the question is the relation's alone
            // (the trait's contract): a column-level grant answers no.
            Some(Grant::Columns(held)) => {
                !columns.is_empty() && columns.iter().all(|c| held.contains(c))
            }
        }
    }

    fn usage(&self, role: &str, schema: SchemaId) -> bool {
        if role == "postgres" || schema.0 == PG_CATALOG {
            return true;
        }
        self.usage
            .get(&(role.to_owned(), schema.0))
            .copied()
            .unwrap_or(false)
    }

    fn version(&self) -> u64 {
        self.version
    }
}

/// How `pg_type.typname` spells an OID of the committed rows.
fn spelling(oid: u32) -> &'static str {
    TYPE_NAMES
        .iter()
        .find(|(o, _)| *o == oid)
        .map(|(_, n)| *n)
        .unwrap_or("")
}

const TYPE_NAMES: &[(u32, &str)] = &[
    (16, "bool"),
    (21, "int2"),
    (23, "int4"),
    (20, "int8"),
    (700, "float4"),
    (701, "float8"),
    (1700, "numeric"),
    (25, "text"),
    (1043, "varchar"),
    (17, "bytea"),
    (1082, "date"),
    (1083, "time"),
    (1114, "timestamp"),
    (1184, "timestamptz"),
    (1186, "interval"),
    (2950, "uuid"),
    (3802, "jsonb"),
    (705, "unknown"),
    (2276, "any"),
    (1042, "bpchar"),
    (19, "name"),
    (26, "oid"),
    (114, "json"),
];

/// Bind one statement as a role with a search path.
pub fn bind(
    catalog: &MemCatalog,
    role: &str,
    search_path: &str,
    sql: &str,
) -> Result<nucleus_sql::BoundStatement, nucleus_sql::BindError> {
    let parsed = nucleus_sql::parse(sql)?;
    let input = nucleus_sql::BindInput {
        role,
        database: "postgres",
        search_path,
        catalog,
        param_types: &[],
    };
    parsed.bind(0, &input)
}

/// The default search path of §6.
pub const DEFAULT_PATH: &str = "\"$user\", public";

/// Run `f` on a thread with `stack` bytes of stack, and return what it
/// returned (card C-2i): the stack §1.3 and `lib.rs`'s contract give a
/// caller in a debug build, 16 MiB, which the test harness's own threads
/// lack (2 MiB). A test whose statements nest as deeply as the binder's
/// contract allows binds them here; `tests/bind_limits.rs` has the same
/// helper of its own.
pub fn on_stack<T: Send + 'static>(stack: usize, f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(stack)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap()
}

/// What a session gives the binder for a role and a search path over a
/// catalog (card C-2b: the reuse predicate reads the role and the path, and
/// the catalog's version).
pub fn binder_input<'a>(
    catalog: &'a MemCatalog,
    role: &'a str,
    search_path: &'a str,
) -> nucleus_sql::BindInput<'a> {
    nucleus_sql::BindInput {
        role,
        database: "postgres",
        search_path,
        catalog,
        param_types: &[],
    }
}

/// A relation's id in the catalog, by schema id and name.
pub fn relation_id(catalog: &MemCatalog, schema: u64, name: &str) -> CatalogId {
    catalog
        .relation(SchemaId(schema), name)
        .unwrap_or_else(|| panic!("no relation {name}"))
        .id
}

/// An error's SQLSTATE, message, DETAIL and HINT as the tests compare them.
pub fn parts(error: &nucleus_sql::BindError) -> (String, String, Option<String>, Option<String>) {
    let parts = error.parts();
    (parts.sqlstate, parts.message, parts.detail, parts.hint)
}

/// The output columns' names and types.
pub fn outputs(statement: &nucleus_sql::BoundStatement) -> Vec<(String, String)> {
    statement
        .outputs
        .iter()
        .map(|c| (c.name.clone(), nucleus_sql::types::format_type(c.r#type)))
        .collect()
}

/// The exposed name (else the relation's name) of each range-table entry.
pub fn rte_names(statement: &nucleus_sql::BoundStatement) -> Vec<String> {
    statement
        .range_table
        .iter()
        .map(|r| {
            r.exposed.clone().unwrap_or_else(|| match &r.kind {
                nucleus_sql::RteKind::Relation { name, .. } => name.clone(),
                nucleus_sql::RteKind::Join { .. } => "<join>".to_owned(),
                nucleus_sql::RteKind::Subquery { .. } => "<subquery>".to_owned(),
                nucleus_sql::RteKind::Values => "<values>".to_owned(),
                nucleus_sql::RteKind::Excluded { .. } => "excluded".to_owned(),
            })
        })
        .collect()
}

/// Bind one statement with the parameter types a client gave.
pub fn bind_with(
    catalog: &MemCatalog,
    role: &str,
    search_path: &str,
    sql: &str,
    param_types: &[u32],
) -> Result<nucleus_sql::BoundStatement, nucleus_sql::BindError> {
    let parsed = nucleus_sql::parse(sql)?;
    let input = nucleus_sql::BindInput {
        role,
        database: "postgres",
        search_path,
        catalog,
        param_types,
    };
    parsed.bind(0, &input)
}

/// What a pair says of its statement.
#[derive(Debug, Clone, Copy)]
pub enum Expect {
    /// Binds, with these output columns: name and type.
    Outputs(&'static [(&'static str, &'static str)]),
    /// Binds, with these output columns and these parameter types.
    Params(&'static [(&'static str, &'static str)], &'static [u32]),
    /// Fails with this SQLSTATE, message, DETAIL and HINT (`""` for none).
    Err(&'static str, &'static str, &'static str, &'static str),
}

impl std::fmt::Display for Expect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Expect::Outputs(columns) => write!(f, "outputs {columns:?}"),
            Expect::Params(columns, params) => {
                write!(f, "outputs {columns:?}, parameters {params:?}")
            }
            Expect::Err(code, message, detail, hint) => {
                write!(f, "error {code} {message:?} {detail:?} {hint:?}")
            }
        }
    }
}

fn as_outputs(wanted: &[(&str, &str)]) -> Vec<(String, String)> {
    wanted
        .iter()
        .map(|(n, t)| (n.to_string(), t.to_string()))
        .collect()
}

/// Run one case of a table and check its outcome exactly.
pub fn run(catalog: &MemCatalog, role: &str, path: &str, sql: &str, expected: Expect) {
    let found = bind(catalog, role, path, sql);
    match (&found, expected) {
        (Ok(statement), Expect::Outputs(wanted)) => {
            assert_eq!(outputs(statement), as_outputs(wanted), "{sql}");
        }
        (Ok(statement), Expect::Params(wanted, params)) => {
            assert_eq!(outputs(statement), as_outputs(wanted), "{sql}");
            assert_eq!(statement.param_types, params, "{sql}");
        }
        (Err(error), Expect::Err(code, message, detail, hint)) => {
            let want = (
                code.to_string(),
                message.to_string(),
                (!detail.is_empty()).then(|| detail.to_string()),
                (!hint.is_empty()).then(|| hint.to_string()),
            );
            assert_eq!(parts(error), want, "{sql}");
        }
        (found, expected) => panic!("{sql}: expected {expected}, found {found:?}"),
    }
}

impl MemCatalog {
    /// Add a table of the schema `public` (card C-4-0f).
    pub fn add_table(&mut self, name: &str, columns: &[(&str, u32)]) {
        let column = |(place, (name, oid)): (usize, &(&str, u32))| Column {
            attno: place as u16 + 1,
            name: (*name).to_owned(),
            r#type: PgType::bare(*oid),
            has_default: false,
            default: None,
            generated: None,
        };
        let columns = columns.iter().enumerate().map(column).collect();
        self.add_relation(PUBLIC, name, RelationKind::Table, columns, Vec::new());
    }

    /// Add a function of the schema `public` that is no SQL function (card C-4-0f).
    pub fn add_function(&mut self, id: u64, name: &str, args: &[u32], result: u32) {
        let row = FunctionRow {
            id: CatalogId(id),
            name: name.to_owned(),
            args: args.to_vec(),
            result,
            aggregate: false,
            polymorphic: false,
            variadic: None,
            has_defaults: false,
        };
        self.functions.push((SchemaId(PUBLIC), row));
    }
}
