//! `BindError`: the one error enum of this crate (PLAN-v3 §6.1).
//!
//! Invariant owned: **the error surface** (card C-2a, D-4). The parse step
//! and the binder return one of these variants and nothing else, and each
//! gives its SQLSTATE, message, DETAIL and HINT through [`BindError::parts`].
//! Every SQLSTATE and every text is the one `docs/C-2-binder.md` gives for
//! its `statement` → outcome pair, byte for byte (B5); `%s` and `%d` are
//! filled where the pair shows. A parser error carries the parser's own
//! text. The privilege errors of §5 (card C-2b) are here as three 42501s:
//! §5.2's `permission denied for table %s` and `permission denied for
//! function %s`, and `permission denied for schema %s`, which §2.4 raises
//! for a reference of three or four parts whose schema the role lacks USAGE
//! on and §5.3 for a named schema.

use crate::catalog::InputError;

/// SQLSTATE 42601: a syntax error.
pub const SYNTAX_ERROR: &str = "42601";
/// SQLSTATE 42P01: an undefined table, or a FROM-clause entry that cannot be referenced.
pub const UNDEFINED_TABLE: &str = "42P01";
/// SQLSTATE 42703: an undefined column.
pub const UNDEFINED_COLUMN: &str = "42703";
/// SQLSTATE 42704: an undefined object (here a type).
pub const UNDEFINED_OBJECT: &str = "42704";
/// SQLSTATE 42712: a duplicate alias.
pub const DUPLICATE_ALIAS: &str = "42712";
/// SQLSTATE 42702: an ambiguous column.
pub const AMBIGUOUS_COLUMN: &str = "42702";
/// SQLSTATE 42701: a duplicate column.
pub const DUPLICATE_COLUMN: &str = "42701";
/// SQLSTATE 42P10: an invalid column reference.
pub const INVALID_COLUMN_REFERENCE: &str = "42P10";
/// SQLSTATE 42803: a grouping error.
pub const GROUPING_ERROR: &str = "42803";
/// SQLSTATE 42P18: an indeterminate datatype.
pub const INDETERMINATE_DATATYPE: &str = "42P18";
/// SQLSTATE 42P02: an undefined parameter (card C-2m).
pub const UNDEFINED_PARAMETER: &str = "42P02";
/// SQLSTATE 42P08: an ambiguous parameter (card C-2n).
pub const AMBIGUOUS_PARAMETER: &str = "42P08";
/// SQLSTATE 0A000: a feature not supported.
pub const FEATURE_NOT_SUPPORTED: &str = "0A000";
/// SQLSTATE 54001: a statement too complex for the stack.
pub const STATEMENT_TOO_COMPLEX: &str = "54001";
/// SQLSTATE 54011: too many columns (card C-2m).
pub const TOO_MANY_COLUMNS: &str = "54011";
/// SQLSTATE 42804: a datatype mismatch.
pub const DATATYPE_MISMATCH: &str = "42804";
/// SQLSTATE 42846: a cast that cannot be made.
pub const CANNOT_COERCE: &str = "42846";
/// SQLSTATE 42883: an undefined function.
pub const UNDEFINED_FUNCTION: &str = "42883";
/// SQLSTATE 42809: an object of the wrong kind, as a function called as only
/// an aggregate can be (card C-2o).
pub const WRONG_OBJECT_TYPE: &str = "42809";
/// SQLSTATE 42725: an ambiguous function.
pub const AMBIGUOUS_FUNCTION: &str = "42725";
/// SQLSTATE 3F000: an undefined schema.
pub const INVALID_SCHEMA_NAME: &str = "3F000";
/// SQLSTATE 42P09: an ambiguous table reference (a qualifier two items share).
pub const AMBIGUOUS_ALIAS: &str = "42P09";
/// SQLSTATE 42501: an insufficient privilege (a schema without USAGE, §2.4
/// and §5.3; a table, a function, §5.2).
pub const INSUFFICIENT_PRIVILEGE: &str = "42501";

/// The SQLSTATE, message, DETAIL and HINT of one error, as a client reads
/// them (docs/C-2-binder.md §1.3, §2, §3, §4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorParts {
    /// The five-character SQLSTATE.
    pub sqlstate: String,
    /// The message, with its `%s` and `%d` filled.
    pub message: String,
    /// The DETAIL, when the pair gives one.
    pub detail: Option<String>,
    /// The HINT, when the pair gives one.
    pub hint: Option<String>,
}

/// The severity of a message the binder returns on the bound statement
/// instead of printing it (card C-2a, D-4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Severity {
    /// A NOTICE (42622, an identifier truncated).
    Notice,
    /// A WARNING (22023, a precision reduced).
    Warning,
}

/// A NOTICE or WARNING raised while binding (docs/C-2-binder.md §2.1, §3.1).
/// Binding reads no row and writes nothing (B2), so these are returned on
/// the bound statement and never printed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    /// NOTICE or WARNING.
    pub severity: Severity,
    /// The SQLSTATE of the message.
    pub sqlstate: &'static str,
    /// The message, with its `%s` and `%d` filled.
    pub message: String,
}

/// Everything the parse step and the binder can refuse (card C-2a, D-4).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BindError {
    /// 42601: the tokenizer's or the parser's own text (card C-2a, T-4).
    #[error("{0}")]
    Syntax(String),
    /// 42601: a name of four or more parts (§2.2).
    #[error("improper qualified name (too many dotted names): {0}")]
    ImproperQualifiedName(String),
    /// 54001: an operator depth over 10,000 (§1.3).
    #[error("stack depth limit exceeded")]
    OperatorDepth,
    /// 54001: nesting past the parser's limit (§1.3).
    #[error("stack depth limit exceeded")]
    NestingDepth,
    /// 0A000 `not supported yet: %s`: a form outside the slice (§4).
    #[error("not supported yet: {form}")]
    NotSupported {
        /// The form, named as §4's last list names it.
        form: String,
        /// The HINT the doc gives for the form, if it gives one.
        hint: Option<String>,
    },
    /// 0A000: a name qualified by another database (§2.2).
    #[error("cross-database references are not implemented: \"{0}\"")]
    CrossDatabase(String),
    /// 0A000: a column reference of four parts qualified by another database,
    /// which PG17 names without quotes (§2.4:
    /// `otherdb.public.t.a`).
    #[error("cross-database references are not implemented: {0}")]
    CrossDatabaseReference(String),
    /// 42P01 `relation "%s" does not exist` (§2.3).
    #[error("relation \"{0}\" does not exist")]
    RelationNotFound(String),
    /// 42P01 `missing FROM-clause entry for table "%s"` (§2.4).
    #[error("missing FROM-clause entry for table \"{0}\"")]
    MissingFromEntry(String),
    /// 42P01 `invalid reference to FROM-clause entry for table "%s"`, when
    /// the relation is aliased; HINT `Perhaps you meant to reference the
    /// table alias "%s".` (§2.4).
    #[error("invalid reference to FROM-clause entry for table \"{table}\"")]
    AliasedFromEntry {
        /// The relation's own name, as written.
        table: String,
        /// Its alias.
        alias: String,
    },
    /// 42P01 `invalid reference to FROM-clause entry for table "%s"`, when
    /// only a LATERAL subquery could see it (§2.4).
    #[error("invalid reference to FROM-clause entry for table \"{0}\"")]
    LateralFromEntry(String),
    /// 42P01 `invalid reference to FROM-clause entry for table "%s"`, with
    /// DETAIL `There is an entry for table "%s", but it cannot be referenced
    /// from this part of the query.`, when an item named so is there but a
    /// reference of three or four parts cannot reach it (§2.4).
    #[error("invalid reference to FROM-clause entry for table \"{0}\"")]
    UnreachableFromEntry(String),
    /// 42P09 `table reference "%s" is ambiguous`: a qualifier two items share,
    /// two unaliased relations of one name (§2.4).
    #[error("table reference \"{0}\" is ambiguous")]
    AmbiguousTable(String),
    /// 42501 `permission denied for schema %s`: a schema the statement names,
    /// which the role lacks USAGE on (§5.3, asked where a qualified name
    /// resolves; card C-2b), or a reference of three or four parts with no
    /// matching item, whose schema the role lacks USAGE on (§2.4; checked
    /// before the 42P01 forms, as PG17's `errorMissingRTE` looks the relation
    /// up first).
    #[error("permission denied for schema {0}")]
    SchemaDenied(String),
    /// 42501 `permission denied for table %s` (§5.2): the check of a bound
    /// statement's privilege record found a privilege the role lacks on a
    /// relation (card C-2b).
    #[error("permission denied for table {0}")]
    PermissionDeniedTable(String),
    /// 42501 `permission denied for function %s` (§5.2): the check of a bound
    /// statement's privilege record found EXECUTE the role lacks on a
    /// function the statement calls (card C-2b).
    #[error("permission denied for function {0}")]
    PermissionDeniedFunction(String),
    /// 42P01 `relation "%s" in %s clause not found in FROM clause` (§4), with the
    /// words of the clause that names the relation (card C-2p, D-4).
    #[error("relation \"{relation}\" in {lock} clause not found in FROM clause")]
    LockRelationNotFound {
        /// The locking clause: `FOR UPDATE` or `FOR SHARE`.
        lock: &'static str,
        /// The name OF gives.
        relation: String,
    },
    /// 42712 `table name "%s" specified more than once` (§2.4).
    #[error("table name \"{0}\" specified more than once")]
    TableNameRepeated(String),
    /// 42703 `column "%s" does not exist` (§2.4, §2.6, §3.8); with DETAIL
    /// `There is a column named "%s" in table "%s", but it cannot be
    /// referenced from this part of the query.` when `unreachable` names the
    /// relation that has the column and the reference cannot reach, an
    /// INSERT's target from its source (§3.8; PG 17.11's `errorMissingColumn`;
    /// card C-2i, D-8).
    #[error("column \"{column}\" does not exist")]
    ColumnNotFound {
        /// The column.
        column: String,
        /// The exposed name of the relation that has the column, when a
        /// reference from here cannot reach it.
        unreachable: Option<String>,
    },
    /// 42703 `column %s.%s does not exist` (§2.4).
    #[error("column {qualifier}.{column} does not exist")]
    QualifiedColumnNotFound {
        /// The item's exposed name.
        qualifier: String,
        /// The column, as written after §2.1.
        column: String,
    },
    /// 42703 `column %s.%s does not exist`, DETAIL `There is a column named
    /// "%s" in table "%s", but it cannot be referenced from this part of the
    /// query.` (§2.4: the item has no such column, and another item of that
    /// name in the statement has it).
    #[error("column {qualifier}.{column} does not exist")]
    QualifiedColumnUnreachable {
        /// The item's exposed name.
        qualifier: String,
        /// The column, as written after §2.1.
        column: String,
    },
    /// 42703 `column "%s" of relation "%s" does not exist` (§3.8).
    #[error("column \"{column}\" of relation \"{relation}\" does not exist")]
    ColumnOfRelationNotFound {
        /// The column.
        column: String,
        /// The relation's exposed name.
        relation: String,
    },
    /// 42703 `column "%s" specified in USING clause does not exist in %s table` (§2.4).
    #[error("column \"{column}\" specified in USING clause does not exist in {side} table")]
    UsingColumnMissing {
        /// The column.
        column: String,
        /// `left` or `right`.
        side: &'static str,
    },
    /// 42702 `common column name "%s" appears more than once in %s table`
    /// (§2.4: a USING or NATURAL join's common column that one input repeats).
    #[error("common column name \"{column}\" appears more than once in {side} table")]
    CommonColumnRepeated {
        /// The column.
        column: String,
        /// `left` or `right`.
        side: &'static str,
    },
    /// 42701 `column name "%s" appears more than once in USING clause` (§2.4).
    #[error("column name \"{0}\" appears more than once in USING clause")]
    UsingColumnRepeated(String),
    /// 42702 `column reference "%s" is ambiguous` (§2.4).
    #[error("column reference \"{0}\" is ambiguous")]
    AmbiguousColumn(String),
    /// 42702 `ORDER BY "%s" is ambiguous` (§2.6).
    #[error("ORDER BY \"{0}\" is ambiguous")]
    AmbiguousOrderBy(String),
    /// 42702 `GROUP BY "%s" is ambiguous`: a bare GROUP BY name that is no
    /// input column and names two output columns (PG17 `findTargetlistEntrySQL92`).
    #[error("GROUP BY \"{0}\" is ambiguous")]
    AmbiguousGroupBy(String),
    /// 42701 `column "%s" specified more than once` (§3.8).
    #[error("column \"{0}\" specified more than once")]
    ColumnRepeated(String),
    /// 42P10 `ORDER BY position %d is not in select list` (§2.6). The
    /// position is signed: a negative one prints as PG 17.11 prints it
    /// (`ORDER BY position -1 is not in select list`).
    #[error("ORDER BY position {0} is not in select list")]
    OrderByPosition(i64),
    /// 42P10 `GROUP BY position %d is not in select list` (§2.6), signed as
    /// `OrderByPosition`'s is (card C-2k, D-2).
    #[error("GROUP BY position {0} is not in select list")]
    GroupByPosition(i64),
    /// 42P10 `for SELECT DISTINCT, ORDER BY expressions must appear in select list` (§2.6).
    #[error("for SELECT DISTINCT, ORDER BY expressions must appear in select list")]
    DistinctOrderBy,
    /// 42P10 `there is no unique or exclusion constraint matching the ON CONFLICT specification` (§3.8).
    #[error("there is no unique or exclusion constraint matching the ON CONFLICT specification")]
    NoUniqueConstraint,
    /// 42803 `column "%s" must appear in the GROUP BY clause or be used in an aggregate function` (§2.6).
    #[error(
        "column \"{0}\" must appear in the GROUP BY clause or be used in an aggregate function"
    )]
    Ungrouped(String),
    /// 42803 `subquery uses ungrouped column "%s" from outer query` (§2.6; card C-2v).
    #[error("subquery uses ungrouped column \"{0}\" from outer query")]
    UngroupedOuter(String),
    /// 42803 `aggregate functions are not allowed in %s` (§2.6).
    #[error("aggregate functions are not allowed in {0}")]
    AggregateNotAllowed(String),
    /// 42803 `aggregate function calls cannot be nested` (§2.6).
    #[error("aggregate function calls cannot be nested")]
    NestedAggregate,
    /// 42704 `type "%s" does not exist` (§2.3, §3.1).
    #[error("type \"{0}\" does not exist")]
    TypeNotFound(String),
    /// 42601 `type modifier is not allowed for type "%s"`: a typmod written
    /// for a type that takes none (`int4(5)`, `text(5)`). A pair of the doc
    /// (§3.1; card C-2k); PG17's text for it.
    #[error("type modifier is not allowed for type \"{0}\"")]
    TypmodNotAllowed(String),
    /// XX000: no statement at that index of the parsed query string. A
    /// caller's mistake, which no client's statement can cause.
    #[error("no statement {0} in the query string")]
    NoStatement(usize),
    /// 3F000 `schema "%s" does not exist`: a qualified name whose schema is
    /// missing. A pair of the doc, for a type (§3.1; card C-2k); PG17's text
    /// for it.
    #[error("schema \"{0}\" does not exist")]
    SchemaNotFound(String),
    /// 42P18 `could not determine data type of parameter $%d` (§3.3).
    #[error("could not determine data type of parameter ${0}")]
    UndeterminedParameter(usize),
    /// 42P08 `inconsistent types deduced for parameter $%d`: a use of a
    /// parameter that has a type is coerced to another, which the DETAIL
    /// names after the first (§3.3; card C-2n, D-1).
    #[error("inconsistent types deduced for parameter ${index}")]
    InconsistentParameter {
        /// The parameter's number.
        index: usize,
        /// The type it has: the first one it was coerced to.
        registered: String,
        /// The type this use is coerced to.
        target: String,
    },
    /// 42P08 `could not determine data type of parameter $%d`: a use that
    /// nothing gave a type, of a parameter another use gave one (§3.3; card
    /// C-2n, D-2).
    #[error("could not determine data type of parameter ${0}")]
    UntypedParameterUse(usize),
    /// 42P02 `there is no parameter $%d`: a parameter's number that is 0 or
    /// negative as PG17's lexer reads it, cut to an int4 (card C-2m, D-4).
    #[error("there is no parameter ${0}")]
    NoParameter(i32),
    /// 54011 `target lists can have at most 1664 entries`: a query's select
    /// list or VALUES list, its sort and group keys that are no select item
    /// counted, is longer (card C-2m, D-5).
    #[error(
        "target lists can have at most {} entries",
        crate::bind::MAX_TARGET_LIST
    )]
    TargetListTooLong,
    /// 22023: a typmod the type does not take; the message is §3.1's
    /// (complete), or PG 17.11's `invalid type modifier` for a wrong count
    /// (verdict C-2a, follow-up C-2a-F4; a pair of the doc, §3.1; card C-2k), or its
    /// `invalid INTERVAL type modifier` for a quoted interval's modifiers
    /// (verdict C-2c, follow-up C-2c-F2; card C-2d).
    #[error("{0}")]
    InvalidTypmod(String),
    /// 22003 `value "%s" is out of range for type integer`: a written type
    /// modifier past int4, read as PG17 reads a typmod. A pair of the doc
    /// (§3.1; card C-2k); PG 17.11's text for it (verdict C-2a, follow-up
    /// C-2a-F4).
    #[error("value \"{0}\" is out of range for type integer")]
    TypmodOutOfRange(String),
    /// 42804 `column "%s" is of type %s but expression is of type %s`, HINT
    /// `You will need to rewrite or cast the expression.` (§3.4, §3.8).
    #[error(
        "column \"{column}\" is of type {column_type} but expression is of type {expression_type}"
    )]
    ColumnTypeMismatch {
        /// The target column.
        column: String,
        /// Its type.
        column_type: String,
        /// The expression's type.
        expression_type: String,
    },
    /// 42804 `argument of %s must be type boolean, not type %s` (§3.7).
    #[error("argument of {construct} must be type boolean, not type {found}")]
    BooleanArgument {
        /// `WHERE`, `HAVING`, `JOIN/ON`, `CASE/WHEN`, `AND`, `OR` or `NOT`.
        construct: &'static str,
        /// The argument's type.
        found: String,
    },
    /// 42804 `argument of %s must be type bigint, not type %s`: LIMIT,
    /// OFFSET and FETCH. Not a pair of the doc; PG17's text for it (§3.7).
    #[error("argument of {construct} must be type bigint, not type {found}")]
    LimitArgument {
        /// `LIMIT`, `OFFSET` or `FETCH`.
        construct: &'static str,
        /// The argument's type.
        found: String,
    },
    /// 42804 `%s types %s and %s cannot be matched` (§3.6).
    #[error("{construct} types {first} and {second} cannot be matched")]
    TypesCannotBeMatched {
        /// The construct: `UNION`, `CASE`, `COALESCE`, ...
        construct: String,
        /// The first type.
        first: String,
        /// The second type.
        second: String,
    },
    /// 42846 `%s could not convert type %s to %s`: an input of a construct whose common
    /// type it does not convert to (§3.6; card C-2y, D-3).
    #[error("{construct} could not convert type {from} to {to}")]
    CannotConvert {
        /// The construct: `UNION`, `CASE`, `COALESCE`, ...
        construct: String,
        /// The input's type.
        from: String,
        /// The common type.
        to: String,
    },
    /// 42809: the right operand of `op ANY` or `op ALL` is no array and no subquery (card
    /// C-2y, D-4).
    #[error("op ANY/ALL (array) requires array on right side")]
    ArrayRequired,
    /// 42846 `cannot cast type %s to %s` (§3.4).
    #[error("cannot cast type {0} to {1}")]
    CannotCast(String, String),
    /// 42883 `operator does not exist: %s` (§3.5).
    #[error("operator does not exist: {0}")]
    OperatorNotFound(String),
    /// 42883 `function %s(%s) does not exist`; the field is the call as
    /// written, `length(integer)` (§3.5).
    #[error("function {0} does not exist")]
    FunctionNotFound(String),
    /// 42809 `%s(*) must be used to call a parameterless aggregate function`:
    /// `count()`; the field is the name as 42883 prints it (card C-2o, D-5).
    #[error("{0}(*) must be used to call a parameterless aggregate function")]
    AggregateNeedsStar(String),
    /// 42809 `%s(*) specified, but %s is not an aggregate function`: `now(*)`;
    /// the field is the name as 42883 prints it (card C-2o, D-5).
    #[error("{0}(*) specified, but {0} is not an aggregate function")]
    StarOnFunction(String),
    /// 42809 `DISTINCT specified, but %s is not an aggregate function`:
    /// `abs(DISTINCT 1)`, a function-style cast too; the field is the name as
    /// 42883 prints it (card C-2o, D-5).
    #[error("DISTINCT specified, but {0} is not an aggregate function")]
    DistinctOnFunction(String),
    /// 42725 `operator is not unique: %s` (§3.5).
    #[error("operator is not unique: {0}")]
    OperatorNotUnique(String),
    /// 42725 `function %s(%s) is not unique`; the field is the call as written (§3.5).
    #[error("function {0} is not unique")]
    FunctionNotUnique(String),
    /// 42601 `INSERT has more expressions than target columns` (§3.8).
    #[error("INSERT has more expressions than target columns")]
    InsertMoreExpressions,
    /// 42601 `INSERT has more target columns than expressions` (§3.8).
    #[error("INSERT has more target columns than expressions")]
    InsertMoreTargets,
    /// 42601 `ON CONFLICT DO UPDATE requires inference specification or constraint name`,
    /// HINT `For example, ON CONFLICT (column_name).` (§3.8).
    #[error("ON CONFLICT DO UPDATE requires inference specification or constraint name")]
    ConflictUpdateNeedsTarget,
    /// 0A000 `%s is not allowed with %s`: §4's restrictions on a row-locking
    /// clause, each naming its own clause (`FOR UPDATE is not allowed with
    /// aggregate functions`). `lock` is `FOR UPDATE` or `FOR SHARE`; `what`
    /// is the rest of the message. No HINT.
    #[error("{lock} is not allowed with {what}")]
    LockNotAllowed {
        /// The locking clause: `FOR UPDATE` or `FOR SHARE`.
        lock: &'static str,
        /// What it is not allowed with.
        what: &'static str,
    },
    /// 42601 `subquery must return only one column` (§3.7).
    #[error("subquery must return only one column")]
    SubqueryNotScalar,
    /// 42601 `subquery has too many columns` (§3.7).
    #[error("subquery has too many columns")]
    SubqueryTooManyColumns,
    /// 42601 `each %s query must have the same number of columns` (§3.6).
    #[error("each {0} query must have the same number of columns")]
    SetOperationColumnCount(String),
    /// 0A000 `invalid UNION/INTERSECT/EXCEPT ORDER BY clause`, DETAIL
    /// `Only result column names can be used, not expressions or functions.`,
    /// HINT `Add the expression/function to every SELECT, or move the UNION
    /// into a FROM clause.`: an ORDER BY item of a set operation that is
    /// neither an output column's position nor its name (§2.6; PG 17.11
    /// `transformSetOperationStmt`, observed by the C-2d gate, `pg/g2d2.out`
    /// L3 and L15; card C-2e, follow-up C-2d-F3). A pair of the doc since
    /// draft 4 (§2.6; card C-2k).
    #[error("invalid UNION/INTERSECT/EXCEPT ORDER BY clause")]
    SetOperationOrderBy,
    /// 42601 `multiple ORDER BY clauses not allowed`: an ORDER BY written
    /// over a parenthesized query whose innermost query has one of its own
    /// (PG17 `insertSelectOptions`; card C-2f, D-9 (a)). A pair of the doc (§2.6;
    /// card C-2k, D-3, with `MultipleLimit` and `MultipleOffset`); PG 17.11's text
    /// for it, with no DETAIL and no HINT.
    #[error("multiple ORDER BY clauses not allowed")]
    MultipleOrderBy,
    /// 42601 `multiple LIMIT clauses not allowed`: a LIMIT or FETCH written over a parenthesized query whose own already holds one (PG17 `insertSelectOptions`; §2.6; card C-2k, D-3).
    #[error("multiple LIMIT clauses not allowed")]
    MultipleLimit,
    /// 42601 `multiple OFFSET clauses not allowed`: an OFFSET written over a parenthesized query whose own already holds one (PG17 `insertSelectOptions`; §2.6; card C-2k, D-3).
    #[error("multiple OFFSET clauses not allowed")]
    MultipleOffset,
    /// 42601 `multiple limit options not allowed`: an OFFSET, LIMIT or FETCH
    /// written over a parenthesized query that holds a FETCH … WITH TIES (PG17
    /// `insertSelectOptions`; card C-2p, D-1).
    #[error("multiple limit options not allowed")]
    MultipleLimitOptions,
    /// 42601 `WITH TIES cannot be specified without ORDER BY clause`: the query,
    /// through its parentheses, has no ORDER BY when the FETCH is reached (PG17
    /// `insertSelectOptions`; card C-2p, D-1).
    #[error("WITH TIES cannot be specified without ORDER BY clause")]
    TiesWithoutOrderBy,
    /// 42601 `SKIP LOCKED and WITH TIES options cannot be used together` (PG17
    /// `insertSelectOptions`; card C-2p, D-1).
    #[error("SKIP LOCKED and WITH TIES options cannot be used together")]
    TiesWithSkipLocked,
    /// 42601 `%s must specify unqualified relation names`: a name of more than one
    /// part in a locking clause's OF (PG17 `transformLockingClause`; card C-2p,
    /// D-4).
    #[error("{0} must specify unqualified relation names")]
    LockNameQualified(&'static str),
    /// 42P10 `argument of %s must not contain variables`: a LIMIT, OFFSET or FETCH
    /// count that reads a column of its own query, a subquery's read included; an
    /// outer query's column is legal (PG17 `checkExprIsVarFree`; card C-2p, D-2).
    #[error("argument of {0} must not contain variables")]
    LimitVariables(&'static str),
    /// 42601 `non-integer constant in ORDER BY`: a constant of an ORDER BY
    /// item that is not an integer position, of any body: a string, a number
    /// past int4 (PG17's lexer reading an integer past int4 as a float
    /// constant), NULL, TRUE or FALSE (PG17 `findTargetlistEntrySQL92`;
    /// card C-2f, D-9 (e); card C-2k, D-2). A pair of the doc (§2.6); PG
    /// 17.11's text for it, with no DETAIL and no HINT.
    #[error("non-integer constant in ORDER BY")]
    NonIntegerOrderBy,
    /// 42601 `non-integer constant in GROUP BY`: a GROUP BY item that is a constant and not an integer position (§2.6; PG17 `findTargetlistEntrySQL92`; card C-2k, D-2).
    #[error("non-integer constant in GROUP BY")]
    NonIntegerGroupBy,
    /// 0A000 `%s cannot be applied to VALUES`: a query's own locking clause
    /// over a VALUES body, through the parentheses of nested queries (PG17
    /// `transformValuesClause`, `CheckSelectLocking`; card C-2f, D-6).
    /// `lock` is `FOR UPDATE` or `FOR SHARE`. A pair of the doc (§4; card
    /// C-2k); PG 17.11's text for it, with no DETAIL and no HINT.
    #[error("{lock} cannot be applied to VALUES")]
    LockOnValues {
        /// The locking clause: `FOR UPDATE` or `FOR SHARE`.
        lock: &'static str,
    },
    /// 42601 `DEFAULT is not allowed in this context`: a DEFAULT item of a
    /// general VALUES list, one bound as a query (PG17 `transformExprRecurse`
    /// on a `SetToDefault`; card C-2f, D-7). A pair of the doc (§3.8; card
    /// C-2k); PG 17.11's text for it, with no DETAIL and no HINT.
    #[error("DEFAULT is not allowed in this context")]
    DefaultNotAllowed,
    /// 42601 `syntax error at or near "%s"`: §3.1's spelling of a type, written
    /// unquoted and unqualified in function position, which PG17's grammar has no
    /// call for (§3.5; spec card C-2-SPEC-4 D-4). `token` is of ours where 17.11's
    /// depends on where its grammar stops (card C-2k, D-6).
    #[error("syntax error at or near \"{token}\"")]
    TypeKeywordCall {
        /// The first token of the argument list as written.
        token: String,
    },
    /// An input function's own error, through `Catalog::input` (§3.3).
    #[error("{0}")]
    Input(#[from] InputError),
}

const HINT_NO_OPERATOR: &str = "No operator matches the given name and argument types. You might need to add explicit type casts.";
const HINT_NO_FUNCTION: &str = "No function matches the given name and argument types. You might need to add explicit type casts.";
const HINT_AMBIGUOUS_OPERATOR: &str =
    "Could not choose a best candidate operator. You might need to add explicit type casts.";
const HINT_AMBIGUOUS_FUNCTION: &str =
    "Could not choose a best candidate function. You might need to add explicit type casts.";
const DETAIL_SET_OPERATION_ORDER: &str =
    "Only result column names can be used, not expressions or functions.";
const HINT_SET_OPERATION_ORDER: &str =
    "Add the expression/function to every SELECT, or move the UNION into a FROM clause.";

impl BindError {
    /// The error's SQLSTATE, message, DETAIL and HINT, each the text of the
    /// doc's pair for it (card C-2a, D-4).
    pub fn parts(&self) -> ErrorParts {
        use BindError::*;
        // An input function's error keeps the code it came with (22P02, 22008, 22007, ...).
        if let Input(e) = self {
            return ErrorParts {
                sqlstate: e.code.clone(),
                message: e.message.clone(),
                detail: e.detail.clone(),
                hint: None,
            };
        }
        // (SQLSTATE, message, DETAIL, HINT)
        let (sqlstate, message, detail, hint): (
            &'static str,
            String,
            Option<String>,
            Option<String>,
        ) = match self {
            Syntax(_) => (SYNTAX_ERROR, self.to_string(), None, None),
            ImproperQualifiedName(_) | TypmodNotAllowed(_) => {
                (SYNTAX_ERROR, self.to_string(), None, None)
            }
            InsertMoreExpressions
            | InsertMoreTargets
            | SubqueryNotScalar
            | SubqueryTooManyColumns
            | SetOperationColumnCount(_)
            | MultipleOrderBy
            | NonIntegerGroupBy
            | MultipleLimit
            | MultipleOffset
            | MultipleLimitOptions
            | TiesWithoutOrderBy
            | TiesWithSkipLocked
            | LockNameQualified(_)
            | TypeKeywordCall { .. }
            | NonIntegerOrderBy
            | DefaultNotAllowed => (SYNTAX_ERROR, self.to_string(), None, None),
            LockNotAllowed { .. } | LockOnValues { .. } => {
                (FEATURE_NOT_SUPPORTED, self.to_string(), None, None)
            }
            SetOperationOrderBy => (
                FEATURE_NOT_SUPPORTED,
                self.to_string(),
                Some(DETAIL_SET_OPERATION_ORDER.to_owned()),
                Some(HINT_SET_OPERATION_ORDER.to_owned()),
            ),
            ConflictUpdateNeedsTarget => (
                SYNTAX_ERROR,
                self.to_string(),
                None,
                Some("For example, ON CONFLICT (column_name).".to_owned()),
            ),
            OperatorDepth => (
                STATEMENT_TOO_COMPLEX,
                self.to_string(),
                Some("The statement nests operators more than 10000 deep.".to_owned()),
                None,
            ),
            NestingDepth => (
                STATEMENT_TOO_COMPLEX,
                self.to_string(),
                Some("The statement nests more deeply than the parser allows.".to_owned()),
                None,
            ),
            NotSupported { hint, .. } => {
                (FEATURE_NOT_SUPPORTED, self.to_string(), None, hint.clone())
            }
            CrossDatabase(_) | CrossDatabaseReference(_) => {
                (FEATURE_NOT_SUPPORTED, self.to_string(), None, None)
            }
            // Returned above, before the match: an input error keeps its own code.
            Input(_) => (SYNTAX_ERROR, self.to_string(), None, None),
            RelationNotFound(_) | MissingFromEntry(_) | LockRelationNotFound { .. } => {
                (UNDEFINED_TABLE, self.to_string(), None, None)
            }
            UnreachableFromEntry(name) => (
                UNDEFINED_TABLE,
                self.to_string(),
                Some(format!(
                    "There is an entry for table \"{name}\", but it cannot be referenced from this part of the query."
                )),
                None,
            ),
            AmbiguousTable(_) => (AMBIGUOUS_ALIAS, self.to_string(), None, None),
            SchemaDenied(_) | PermissionDeniedTable(_) | PermissionDeniedFunction(_) => {
                (INSUFFICIENT_PRIVILEGE, self.to_string(), None, None)
            }
            AliasedFromEntry { alias, .. } => (
                UNDEFINED_TABLE,
                self.to_string(),
                None,
                Some(format!(
                    "Perhaps you meant to reference the table alias \"{alias}\"."
                )),
            ),
            LateralFromEntry(name) => (
                UNDEFINED_TABLE,
                self.to_string(),
                Some(format!(
                    "There is an entry for table \"{name}\", but it cannot be referenced from this part of the query."
                )),
                Some(
                    "To reference that table, you must mark this subquery with LATERAL.".to_owned(),
                ),
            ),
            TableNameRepeated(_) => (DUPLICATE_ALIAS, self.to_string(), None, None),
            ColumnNotFound {
                unreachable: None, ..
            }
            | QualifiedColumnNotFound { .. }
            | ColumnOfRelationNotFound { .. }
            | UsingColumnMissing { .. } => (UNDEFINED_COLUMN, self.to_string(), None, None),
            // The column is a table's that the reference cannot reach (§3.8; card C-2i, D-8).
            ColumnNotFound {
                column,
                unreachable: Some(table),
            } => (
                UNDEFINED_COLUMN,
                self.to_string(),
                Some(format!(
                    "There is a column named \"{column}\" in table \"{table}\", but it cannot be referenced from this part of the query."
                )),
                None,
            ),
            QualifiedColumnUnreachable { qualifier, column } => (
                UNDEFINED_COLUMN,
                self.to_string(),
                Some(format!(
                    "There is a column named \"{column}\" in table \"{qualifier}\", but it cannot be referenced from this part of the query."
                )),
                None,
            ),
            AmbiguousColumn(_)
            | CommonColumnRepeated { .. }
            | AmbiguousOrderBy(_)
            | AmbiguousGroupBy(_) => (AMBIGUOUS_COLUMN, self.to_string(), None, None),
            ColumnRepeated(_) | UsingColumnRepeated(_) => {
                (DUPLICATE_COLUMN, self.to_string(), None, None)
            }
            OrderByPosition(_) | GroupByPosition(_) | DistinctOrderBy | NoUniqueConstraint
            | LimitVariables(_) => (INVALID_COLUMN_REFERENCE, self.to_string(), None, None),
            Ungrouped(_) | UngroupedOuter(_) | AggregateNotAllowed(_) | NestedAggregate => {
                (GROUPING_ERROR, self.to_string(), None, None)
            }
            TypeNotFound(_) => (UNDEFINED_OBJECT, self.to_string(), None, None),
            NoStatement(_) => ("XX000", self.to_string(), None, None),
            SchemaNotFound(_) => (INVALID_SCHEMA_NAME, self.to_string(), None, None),
            UndeterminedParameter(_) => (INDETERMINATE_DATATYPE, self.to_string(), None, None),
            InconsistentParameter {
                registered, target, ..
            } => (
                AMBIGUOUS_PARAMETER,
                self.to_string(),
                Some(format!("{registered} versus {target}")),
                None,
            ),
            UntypedParameterUse(_) => (AMBIGUOUS_PARAMETER, self.to_string(), None, None),
            NoParameter(_) => (UNDEFINED_PARAMETER, self.to_string(), None, None),
            TargetListTooLong => (TOO_MANY_COLUMNS, self.to_string(), None, None),
            InvalidTypmod(_) => ("22023", self.to_string(), None, None),
            TypmodOutOfRange(_) => ("22003", self.to_string(), None, None),
            ColumnTypeMismatch { .. } => (
                DATATYPE_MISMATCH,
                self.to_string(),
                None,
                Some("You will need to rewrite or cast the expression.".to_owned()),
            ),
            BooleanArgument { .. } | LimitArgument { .. } | TypesCannotBeMatched { .. } => {
                (DATATYPE_MISMATCH, self.to_string(), None, None)
            }
            CannotCast(_, _) | CannotConvert { .. } => {
                (CANNOT_COERCE, self.to_string(), None, None)
            }
            OperatorNotFound(_) => (
                UNDEFINED_FUNCTION,
                self.to_string(),
                None,
                Some(HINT_NO_OPERATOR.to_owned()),
            ),
            FunctionNotFound(_) => (
                UNDEFINED_FUNCTION,
                self.to_string(),
                None,
                Some(HINT_NO_FUNCTION.to_owned()),
            ),
            AggregateNeedsStar(_) | StarOnFunction(_) | DistinctOnFunction(_) | ArrayRequired => {
                (WRONG_OBJECT_TYPE, self.to_string(), None, None)
            }
            OperatorNotUnique(_) => (
                AMBIGUOUS_FUNCTION,
                self.to_string(),
                None,
                Some(HINT_AMBIGUOUS_OPERATOR.to_owned()),
            ),
            FunctionNotUnique(_) => (
                AMBIGUOUS_FUNCTION,
                self.to_string(),
                None,
                Some(HINT_AMBIGUOUS_FUNCTION.to_owned()),
            ),
        };
        ErrorParts {
            sqlstate: sqlstate.to_owned(),
            message,
            detail,
            hint,
        }
    }
}
