# C-2: The binder (normative)

Status: draft 1 (card C-2-SPEC, 2026-11-28: names and scopes, the type set, literals, unknown and parameters, casts, operator and function resolution, common types, fixed-type contexts, DML targets, the slice surface, and the privilege record and its check, for PLAN-v3 row C-2, read through the catalog trait of §1.2; every quoted outcome observed on PostgreSQL 17.11 unless §8 says otherwise)

**Scope.** PLAN-v3 §3.6: "Binder: scopes, types and coercion per C-Q3s, privileges, the RLS rewrite." Row C-2: "binder (scopes, types per C-Q3s, coercion, privileges)". This file owns name resolution (§2), types and coercion (§3), the forms the binder accepts (§4), and the privilege record and its check (§5). It does not own: the parse step (the `sqlparser` crate, PostgreSQL dialect, PLAN-v3 §3.6); the IR that C-3 builds from a bound statement; type kernels and the execution of casts (C-4's function registry); sessions, settings and the plan cache (C-5, C-6); roles, GRANT and the RLS rewrite (D-11a/b); catalog storage (B-4a, C-T6-rehost); or ordering, equality and key encoding (C-Q3s, `nucleus/v2/docs/C-Q3s-types-ordering.md`, which wins for those).

**Reference point.** PostgreSQL 17 (PLAN-v3 §1, principle 1). Each `statement` → outcome pair below was observed on PostgreSQL 17.11 in `docker.io/library/postgres:17@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3` (NBench's pinned PG17) on 2026-11-28, against §6's fixture. A message is PG17's `errmsg` text, with `%s` and `%d` where a name or number goes; a rule names the PG17 function or manual section that implements it, and §3.5's and §3.6's procedures are quoted from the PG17 manual, chapter 10. §8 lists what was not observed.

## 1. Interfaces

### 1.1 The bound statement
The binder takes one statement as the parse step produced it, with the session's current role, current database, `search_path` setting and catalog snapshot, and, for a prepared statement, the parameter types the client gave (Parse's OIDs; 0 means unspecified). It returns one error, or a **bound statement**:
1. its kind (§4);
2. its range table: an entry per FROM item and per DML target, each a relation (catalog id, kind, exposed name, columns), a subquery, a join (kind, USING columns) or a VALUES list;
3. typed expressions: every node has a type OID and a typmod (−1 when none), every coercion is an explicit cast node, and every constant coerced from unknown is a typed constant (§3.3);
4. the output columns, in order: name (§2.5), type OID, typmod and, for a plain column reference, its relation's id and attribute number (RowDescription's table OID and column number; 0 otherwise);
5. the types of `$1` … `$n`, every one determined (§3.3);
6. the privilege record (§5.1), the effective search path it used (§2.3) and the catalog version it read.

Binding reads no row and writes nothing. C-3 builds its IR from the bound statement and owns the IR (row C-3).

### 1.2 The catalog trait
The binder reads the catalog only through these calls, each in the snapshot it was given. C-2 is built and tested with an in-memory double, and B-4a's catalog implements the trait (row C-2's soft edge `~B-4a`). The double never counts toward a §8 criterion or a spec-named test (PLAN-v3 §9 legend), so each test of §6 counts in its full form only (§7).

| Call | Returns |
|---|---|
| `namespace(name)` | the schema's id, or none |
| `relation(schema, name)` | none, or: kind (table, view, sequence), id, its columns in order (name, type, typmod, attribute number, has a default), and the column set of each unique index and each unique or primary-key constraint |
| `type_named(schema, name)`, `type_of(oid)` | §3.1's row for the type, or none |
| `functions(schema, name)` | the candidates: id, argument types, result type, whether it is an aggregate, and whether a parameter is polymorphic, variadic or has a default |
| `operators(schema, name, arity)` | the candidates: id, argument types, result type, implementing function |
| `cast(source, target)` | the `pg_cast` row for the pair (context, method), or none (§3.4) |
| `input(type, typmod, text)` | the type's input function applied to `text`: a constant, or that function's error |
| `privilege(role, object, privilege, columns)` | whether `role` holds the privilege on the relation or function, or on those of its columns (§5.2) |
| `usage(role, schema)` | whether `role` holds USAGE on the schema |
| `version()` | the catalog version |

The grant model behind `privilege` and `usage` (roles, membership, PUBLIC, ownership, superusers, GRANT and REVOKE) is D-11a/b's.

## 2. Names

### 2.1 Identifiers
- An unquoted identifier folds ASCII `A`–`Z` to lower case and keeps every other byte (PG17 `downcase_identifier`, UTF-8 database): `SELECT 1 AS Mixed2` → column `mixed2`; `SELECT 1 AS ÄbC` → column `Äbc`.
- A quoted identifier is kept as written: `SELECT 1 AS "Mixed"` → column `Mixed`; `SELECT "A" FROM t` → 42703 `column "A" does not exist`.
- An identifier longer than 63 bytes is cut to its longest prefix of at most 63 bytes that ends on a character boundary, with NOTICE 42622 `identifier "%s" will be truncated to "%s"` (PG17 `truncate_identifier`): a column alias of 85 `a`s → column of 63 `a`s.

### 2.2 Qualified names
One part is looked up through the search path (§2.3); two are `schema.name`; three are `database.schema.name`, and the database must be the current one (`SELECT * FROM otherdb.public.t` → 0A000 `cross-database references are not implemented: "otherdb.public.t"`; `SELECT * FROM postgres.public.t` binds); four or more fail (`SELECT * FROM a.b.c.d` → 42601 `improper qualified name (too many dotted names): a.b.c.d`).

### 2.3 The search path
- The effective path is `pg_catalog`, unless the setting names it, then the setting's entries in order, `$user` meaning the current role's name. An entry that names no schema, or a schema on which the current role lacks USAGE (`usage`), is skipped without error (PG17 `recomputeNamespacePath`). The default setting is `"$user", public`.
- An unqualified relation or type is the first match along the effective path, else 42P01 `relation "%s" does not exist` or 42704 `type "%s" does not exist`: with `search_path = s2, public`, `SELECT * FROM t` binds `s2.t`; with `search_path = nosuch, public`, `SELECT a FROM t` binds `public.t`; as role `r2` with `search_path = s2, public`, `SELECT * FROM t` binds `public.t`; with the default path, `SELECT * FROM only2` → 42P01 `relation "only2" does not exist`.
- A qualified relation in a missing schema fails naming it as written (`SELECT * FROM nosuch_schema.t` → 42P01 `relation "nosuch_schema.t" does not exist`); a named schema on which the role lacks USAGE fails with 42501 (§5.3).
- An unqualified function or operator collects candidates from every schema on the effective path, and of two candidates with identical argument types only the one in the earlier schema is considered (PG17 manual §10.2 step 1.a, §10.3 step 1.a); a qualified one considers that schema alone.
- A bound statement depends on the effective path. Whoever reuses one (C-6) reuses it only under the same effective path, and binds afresh otherwise (§8).

### 2.4 Scopes and column references
- Each query level has a FROM scope: its items in order, each with an exposed name (its alias, else the relation's name; an unaliased subquery has none) and its columns. Two items at one level with one exposed name fail: `SELECT 1 FROM t, t`, `SELECT 1 FROM t x, u x` and `SELECT * FROM (SELECT 1) s, (SELECT 2) s` → 42712 `table name "%s" specified more than once`. `SELECT * FROM (SELECT 1 AS x), (SELECT 2 AS x)` binds, and `SELECT x FROM (SELECT 1 AS x), (SELECT 2 AS x)` → 42702 `column reference "x" is ambiguous`.
- An unqualified column `c` is looked up in every item of the innermost level: one match binds; two or more fail (`SELECT a FROM t, u` → 42702 `column reference "a" is ambiguous`); none moves to the next level out, under the same rules, which makes a correlated reference (`SELECT (SELECT a FROM u LIMIT 1) FROM t` binds `a` to `u`; `SELECT (SELECT b FROM u LIMIT 1) FROM t` binds `b` to the outer `t`); none at any level fails (`SELECT zz FROM t` → 42703 `column "zz" does not exist`).
- A join with USING or NATURAL exposes each common column once, so it is not ambiguous, and each input's copy stays reachable by its qualified name (`SELECT a FROM t JOIN u USING (a)` and `SELECT t.a, u.a FROM t JOIN u USING (a)` bind). A USING column missing on one side fails: `SELECT * FROM t JOIN u USING (d)` → 42703 `column "d" specified in USING clause does not exist in left table`; `SELECT * FROM t JOIN u USING (b)` → 42703 `column "b" specified in USING clause does not exist in right table`.
- A qualified column `q.c`: `q` is matched against exposed names, innermost level first. No item named `q` → `SELECT q.a FROM t` → 42P01 `missing FROM-clause entry for table "q"`; `q` names a relation whose item has another alias → `SELECT t.a FROM t AS x` → 42P01 `invalid reference to FROM-clause entry for table "t"`; `c` not a column of `q` → `SELECT t.zz FROM t` → 42703 `column t.zz does not exist`.
- A subquery in FROM sees the outer levels' items, never its siblings: `SELECT * FROM t, (SELECT t.a) s` → 42P01 `invalid reference to FROM-clause entry for table "t"`, DETAIL `There is an entry for table "t", but it cannot be referenced from this part of the query.` (LATERAL is outside the slice, §4.)
- `*` and `q.*` expand to columns in order; a USING or NATURAL join gives its common columns first, once (`SELECT * FROM t NATURAL JOIN u` → columns `a, b, c, d`).

### 2.5 Output column names
PG17 `FigureColname`; an alias wins. A column reference gives its column's name; a function or aggregate call its function's name; `CAST(x AS t)` and `x::t` give `x`'s name if it has one, else the type's name; CASE gives `case`; COALESCE, NULLIF and GREATEST give their keyword in lower case (LEAST likewise); EXISTS gives `exists`; `ARRAY[…]` gives `array`; anything else gives `?column?`. `SELECT 1, a+1, count(*), CASE WHEN true THEN 1 END, coalesce(1,2), 1::int4, 'x'::text, 'y', NULL, (SELECT 1), EXISTS(SELECT 1), ARRAY[1], a, s.a, -a, a IS NULL, nullif(1,1), greatest(1,2), cast(a AS int8) FROM (SELECT 1 AS a) s GROUP BY a` → columns `?column?`, `?column?`, `count`, `case`, `coalesce`, `int4`, `text`, `?column?`, `?column?`, `?column?`, `exists`, `array`, `a`, `a`, `?column?`, `?column?`, `nullif`, `greatest`, `a`, of types int4, int4, int8, int4, int4, int4, text, text, text, int4, bool, int4[], int4, int4, int4, bool, int4, int4, int8.

### 2.6 Grouping and ordering
- ORDER BY: a bare name matches an output column's name first, then an input column (`SELECT a AS b FROM t ORDER BY b` orders by the output `b`, which is `t.a`); two output columns of that name fail (`SELECT a AS x, b AS x FROM t ORDER BY x` → 42702 `ORDER BY "x" is ambiguous`). An integer constant `k` is output column `k` (`SELECT a FROM t ORDER BY 3` and `… ORDER BY 0` → 42P10 `ORDER BY position %d is not in select list`). Anything else is an expression over the input. A set operation's ORDER BY sees only its output columns (`SELECT a FROM t UNION SELECT a FROM u ORDER BY b` → 42703 `column "b" does not exist`; `… ORDER BY 1` binds). Under SELECT DISTINCT an ORDER BY expression must be in the select list (`SELECT DISTINCT a FROM t ORDER BY b` → 42P10 `for SELECT DISTINCT, ORDER BY expressions must appear in select list`).
- GROUP BY: a bare name matches an input column first, then an output column's name (`SELECT a AS b, b AS a FROM t GROUP BY b ORDER BY 1` groups by `t.b`, so it fails as below with `"t.a"`); an integer `k` is output column `k` (`SELECT a FROM t GROUP BY 2` → 42P10 `GROUP BY position 2 is not in select list`).
- A level is grouped if it has GROUP BY, HAVING, or an aggregate belonging to it. In a grouped level, a column reference of that level outside every aggregate's arguments, in the select list, HAVING or ORDER BY, must be a grouping column or lie inside an expression equal to a GROUP BY expression, else 42803 `column "%s" must appear in the GROUP BY clause or be used in an aggregate function`, named `relation.column`: `SELECT a, count(*) FROM t` (`"t.a"`), `SELECT b FROM t GROUP BY a` (`"t.b"`), `SELECT a FROM t HAVING a > 1` (`"t.a"`), `SELECT a FROM t GROUP BY a HAVING b = 'x'` (`"t.b"`); `SELECT a + 1 AS a FROM t GROUP BY a` binds.
- An aggregate belongs to the innermost level among those of the variables in its arguments, and to the level where it is written if its arguments have none (PG17 manual §4.2.7): `SELECT (SELECT max(t.a) FROM u) FROM t` is an aggregate of the outer level, so `SELECT a, (SELECT max(t.a) FROM u) FROM t` → 42803 as above (`"t.a"`).
- An aggregate fails with 42803 where its level forbids one: `aggregate functions are not allowed in WHERE`, `… in JOIN conditions`, `… in GROUP BY`, `… in VALUES`, `… in UPDATE` and `… in LIMIT`; `SELECT count(count(*)) FROM t` → 42803 `aggregate function calls cannot be nested`.

## 3. Types and coercion

### 3.1 The type set
C-Q3s §4's scalar types, their arrays, and `unknown`. OIDs, categories and preferred flags are PG17's `pg_type` rows (observed), which drivers read from RowDescription and ParameterDescription.

| Type | Spellings | OID | Array OID | Category | Preferred |
|---|---|---|---|---|---|
| bool | boolean, bool | 16 | 1000 | B | yes |
| int2 | smallint, int2 | 21 | 1005 | N | no |
| int4 | integer, int, int4 | 23 | 1007 | N | no |
| int8 | bigint, int8 | 20 | 1016 | N | no |
| float4 | real, float4, float(1) to float(24) | 700 | 1021 | N | no |
| float8 | double precision, float8, float, float(25) to float(53) | 701 | 1022 | N | yes |
| numeric | numeric, decimal | 1700 | 1231 | N | no |
| text | text | 25 | 1009 | S | yes |
| varchar | character varying, varchar | 1043 | 1015 | S | no |
| bytea | bytea | 17 | 1001 | U | no |
| date | date | 1082 | 1182 | D | no |
| time | time, time without time zone | 1083 | 1183 | D | no |
| timestamp | timestamp, timestamp without time zone | 1114 | 1115 | D | no |
| timestamptz | timestamptz, timestamp with time zone | 1184 | 1185 | D | yes |
| interval | interval | 1186 | 1187 | T | yes |
| uuid | uuid | 2950 | 2951 | U | no |
| jsonb | jsonb | 3802 | 3807 | U | no |
| unknown | none | 705 | none | X | no |

- An array type has category A and is not preferred. A message names a type as PG17's `format_type` does: boolean, smallint, integer, bigint, real, double precision, numeric, text, character varying, bytea, date, time without time zone, timestamp without time zone, timestamp with time zone, interval, uuid, jsonb, unknown; with a typmod, `character varying(3)`, `numeric(5,2)`, `timestamp(3) without time zone`, `timestamp(3) with time zone`, `time(3) without time zone`; an array with `[]` (`integer[]`).
- A type the catalog lacks fails with 42704 (`SELECT 1::nosuchtype` → `type "nosuchtype" does not exist`). A type the catalog has outside this set (bpchar, json, name, oid, or any other) fails with 0A000 `not supported yet: type %s`, a message of ours, since PG17 supports them (§8 O-1).
- Typmods: `varchar(n)` needs 1 ≤ n ≤ 10485760 (22023 `length for type varchar must be at least 1`; 22023 `length for type varchar cannot exceed 10485760`); `numeric(p[, s])` needs 1 ≤ p ≤ 1000 and −1000 ≤ s ≤ 1000 (22023 `NUMERIC precision %d must be between 1 and 1000`; 22023 `NUMERIC scale %d must be between -1000 and 1000`); `float(p)` needs 1 ≤ p ≤ 53 (22023 `precision for type float must be at least 1 bit`; 22023 `precision for type float must be less than 54 bits`); `time(p)`, `timestamp(p)`, `timestamptz(p)` and `interval(p)` with p > 6 take p = 6, with WARNING 22023 `TIME(%d) precision reduced to maximum allowed, 6`, `TIMESTAMP(%d) precision reduced to maximum allowed, 6`, `TIMESTAMP(%d) WITH TIME ZONE precision reduced to maximum allowed, 6` and `INTERVAL(%d) precision reduced to maximum allowed, 6`.

### 3.2 Literals
A numeric literal with no point and no exponent, a leading minus folded in, is int4 if it fits, else int8, else numeric (`2147483647` int4, `2147483648` int8, `9223372036854775808` numeric, `-2147483648` int4, `0x10` int4); one with a point or an exponent is numeric (`1.5`, `1e3`). A string constant and NULL are unknown; TRUE and FALSE are bool; `type 'string'` is `CAST('string' AS type)`.

### 3.3 Unknown and parameters
- When an unknown expression is coerced to a known type T, by a cast, by §3.5, by an assignment (§3.8), by a common type (§3.6) or by a fixed-type context (§3.7), a string constant is converted then by `input(T, typmod, text)`, so a bad literal fails at binding, and in the extended protocol at Parse (PG17 `coerce_type`): `SELECT 1 = 'abc'` → 22P02 `invalid input syntax for type integer: "abc"`; `SELECT '2024-13-01'::date` → 22008 `date/time field value out of range: "2024-13-01"`; `SELECT '1'::uuid::int4` → 22P02 `invalid input syntax for type uuid: "1"`. NULL becomes a typed NULL, and a parameter takes type T.
- An unknown left unresolved in a select list, a VALUES list, a subquery's output or RETURNING becomes text (PG17 manual §10.6): `SELECT 'y'`, `SELECT NULL` and `SELECT x FROM (SELECT 'a' AS x) s` give text.
- A parameter's type is the client's when it gave one, else the first type it is coerced to; one parameter has one type in a statement. A parameter still undetermined fails with 42P18 `could not determine data type of parameter $%d`. Parameter types observed: `SELECT $1 + 1` (int4); `SELECT $1` (text); `SELECT $1 || 'a'` (text); `SELECT * FROM t WHERE a = $1 AND b = $2` (int4, text); `INSERT INTO t(a, c) VALUES ($1, $2)` (int4, int8); `SELECT $1 = $1` (text); `SELECT $1::int4, $1` (int4); `SELECT * FROM t LIMIT $1` (int8); `SELECT * FROM t WHERE $1` (bool); `SELECT CASE WHEN true THEN $1 ELSE 1 END` (int4); `SELECT 1 WHERE 1 IN ($1, 2)` (int4); `SELECT $2 + 1` → 42P18 `could not determine data type of parameter $1`.

### 3.4 Casts
- Contexts: **implicit** (§3.5's arguments, §3.6's common types), **assignment** (§3.7, §3.8) and **explicit** (`CAST`, `::`, typed literals, function-style casts). A cast allowed in one context is allowed in each later one.
- The `pg_cast` rows among §3.1's types are PG17's (observed): `i` implicit, `a` assignment, `e` explicit; `b` marks a binary-coercible row, the rest use a cast function; a same-type row is that type's length coercion (below).

```text
bool        -> int4 e, text a, varchar a
int2        -> int4 i, int8 i, float4 i, float8 i, numeric i
int4        -> int2 a, int8 i, float4 i, float8 i, numeric i, bool e
int8        -> int2 a, int4 a, float4 i, float8 i, numeric i
float4      -> int2 a, int4 a, int8 a, float8 i, numeric a
float8      -> int2 a, int4 a, int8 a, float4 a, numeric a
numeric     -> int2 a, int4 a, int8 a, float4 i, float8 i, numeric i
text        -> varchar i b
varchar     -> text i b, varchar i
date        -> timestamp i, timestamptz i
time        -> interval i, time i
timestamp   -> date a, time a, timestamptz i, timestamp i
timestamptz -> date a, time a, timestamp a, timestamptz i
interval    -> time a, interval i
jsonb       -> bool e, int2 e, int4 e, int8 e, float4 e, float8 e, numeric e
```

- With no row, a value converts by I/O to text or varchar (category S) in assignment or explicit context, and from text or varchar in explicit context only (PG17 `find_coercion_pathway`): `INSERT INTO t(b) VALUES (1)` binds; `INSERT INTO t(a) SELECT '1'::text` → 42804 `column "a" is of type integer but expression is of type text`, HINT `You will need to rewrite or cast the expression.`; `SELECT 1::text, '1'::text::int4, 1::varchar, true::text` binds; `SELECT length(1)` fails (§3.5). An array converts to another array type when its element type converts in that context. An unknown constant converts to any type (§3.3).
- No path fails: in assignment as above (`INSERT INTO t(a) VALUES (true)` → 42804 `column "a" is of type integer but expression is of type boolean`); explicitly with 42846 (`SELECT 1::date` → `cannot cast type integer to date`; `SELECT true::date` → `cannot cast type boolean to date`); implicitly through §3.5's errors.
- A value of the target type with another typmod gets a length-coercion node carrying the target typmod (PG17 manual §10.4 step 3), which C-4's kernel applies: for `varchar(n)`, an assignment fails with 22001 `value too long for type character varying(%d)` unless every character past n is a space, which is dropped (`INSERT INTO tv(v) VALUES ('abcd')` fails, and `… VALUES ('abc   ')` runs), and an explicit cast truncates (`SELECT 'abcdef'::varchar(3)` → `abc`); `numeric(p, s)` rounds to s digits and fails with 22003 `numeric field overflow` (`INSERT INTO tv(n) VALUES (1234.567)` → DETAIL `A field with precision 5, scale 2 must round to an absolute value less than 10^3.`).

### 3.5 Operator and function resolution
PG17's procedures (manual §10.2 and §10.3; `oper_select_candidate`, `func_select_candidate`), quoted below without their domain sub-steps, since the slice has no domains. Convertible means an implicit path of §3.4; an unknown argument is convertible to anything.
- **Candidates.** Those with the call's name and argument count, collected as §2.3 says. A candidate with a polymorphic, variadic or defaulted parameter is outside the slice: if one is collected, the call fails with 0A000 `not supported yet: polymorphic, variadic or defaulted parameters in %s`, a message of ours (§8 O-3).
- **Operators, step 2.** "Check for an operator accepting exactly the input argument types. If one exists (there can be only one exact match in the set of operators considered), use it." "If one argument of a binary operator invocation is of the unknown type, then assume it is the same type as the other argument for this check. Invocations involving two unknown inputs, or a prefix operator with an unknown input, will never find a match at this step." Step 3 is the best match below.
- **Functions, steps 2 and 3.** "Check for a function accepting exactly the input argument types. If one exists (there can be only one exact match in the set of functions considered), use it. (Cases involving unknown will never find a match at this step.)" "If no exact match is found, see if the function call appears to be a special type conversion request. This happens if the function call has just one argument and the function name is the same as the (internal) name of some data type. Furthermore, the function argument must be either an unknown-type literal, or a type that is binary-coercible to the named data type, or a type that could be converted to the named data type by applying that type's I/O functions (that is, the conversion is either to or from one of the standard string types). When these conditions are met, the function call is treated as a form of CAST specification." Step 4 is the best match below.
- **The best match**, the same for both (the manual: "the "best match" rules are identical for operator and function type resolution"):
  - a. "Discard candidate [operators/functions] for which the input types do not match and cannot be converted (using an implicit conversion) to match. unknown literals are assumed to be convertible to anything for this purpose. If only one candidate remains, use it; else continue to the next step."
  - c. "Run through all candidates and keep those with the most exact matches on input types. Keep all candidates if none have exact matches. If only one candidate remains, use it; else continue to the next step."
  - d. "Run through all candidates and keep those that accept preferred types (of the input data type's type category) at the most positions where type conversion will be required. Keep all candidates if none accept preferred types. If only one candidate remains, use it; else continue to the next step." An unknown argument's position is not counted here (PG17 `func_select_candidate`).
  - e. "If any input arguments are unknown, check the type categories accepted at those argument positions by the remaining candidates. At each position, select the string category if any candidate accepts that category. (This bias towards string is appropriate since an unknown-type literal looks like a string.) Otherwise, if all the remaining candidates accept the same type category, select that category; otherwise fail because the correct choice cannot be deduced without more clues. Now discard candidates that do not accept the selected type category. Furthermore, if any candidate accepts a preferred type in that category, discard candidates that accept non-preferred types for that argument. Keep all candidates if none survive these tests. If only one candidate remains, use it; else continue to the next step."
  - f. "If there are both unknown and known-type arguments, and all the known-type arguments have the same type, assume that the unknown arguments are also of that type, and check which candidates can accept that type at the unknown-argument positions. If exactly one candidate passes this test, use it. Otherwise, fail."
- **Errors.** No candidate survives a: 42883 `operator does not exist: %s`, the call written as `integer || integer` or `- unknown`, HINT `No operator matches the given name and argument types. You might need to add explicit type casts.`; or 42883 `function %s(%s) does not exist`, HINT `No function matches the given name and argument types. You might need to add explicit type casts.` More than one at the end, or e's failure: 42725 `operator is not unique: %s`, HINT `Could not choose a best candidate operator. You might need to add explicit type casts.`; or 42725 `function %s(%s) is not unique`, HINT `Could not choose a best candidate function. You might need to add explicit type casts.`
- **Observed**, with §6's candidate sets: `SELECT 1 + 1.5` numeric; `SELECT 1 + '1'` int4; `SELECT int2 '1' + int4 '1'` int4; `SELECT round(1)` float8; `SELECT abs(-1::int2)` int2; `SELECT 1.5::float4 + 1` float8; `SELECT 1::int8 = 1::int4` bool; `SELECT 'a' || 'b'` text; `SELECT 'a'::text || 'b'::varchar` text; `SELECT now() - '1 day'::interval` timestamptz; `SELECT now() - '1 day'` resolves to timestamptz − timestamptz by step 2's unknown rule, so → 22007 `invalid input syntax for type timestamp with time zone: "1 day"`; `SELECT int4('5'), text(1)` are casts by step 3; `SELECT text(b = 'x'), float8(a) FROM t` calls the functions text(bool) and float8(int4) by step 2 (PG17's EXPLAIN VERBOSE shows `text((b = 'x'::text)), float8(a)`); `SELECT 1 || 2` → 42883 `operator does not exist: integer || integer`; `SELECT * FROM t WHERE b = 1` → 42883 `operator does not exist: text = integer`; `SELECT 1::int4 = true` → 42883 `operator does not exist: integer = boolean`; `SELECT length(1)` → 42883 `function length(integer) does not exist`; `SELECT nosuchfunc(1)` → 42883 `function nosuchfunc(integer) does not exist`; `SELECT sum(b) FROM t` → 42883 `function sum(text) does not exist`; `SELECT '1' + '1'` → 42725 `operator is not unique: unknown + unknown`; `SELECT -'1'` → 42725 `operator is not unique: - unknown`; `SELECT ff(1)` → 42725 `function ff(integer) is not unique`; `SELECT gg(1, 1)` → 42725 `function gg(integer, integer) is not unique`; `SELECT avg(a), sum(a), sum(c), count(a), max(b) FROM t` → numeric, int8, numeric, int8, text.

### 3.6 Common types
UNION, INTERSECT and EXCEPT (each output column, pairwise, left to right), CASE (its ELSE first, then its THEN results in order: PG17 manual §10.5, footnote), COALESCE, GREATEST, LEAST, VALUES (each column, every row at once) and `ARRAY[…]` take one type by PG17's procedure (manual §10.5, `select_common_type`), quoted without its domain step:
1. "If all inputs are of the same type, and it is not unknown, resolve as that type."
2. "If all inputs are of type unknown, resolve as type text (the preferred type of the string category). Otherwise, unknown inputs are ignored for the purposes of the remaining rules."
3. "If the non-unknown inputs are not all of the same type category, fail."
4. "Select the first non-unknown input type as the candidate type, then consider each other non-unknown input type, left to right. If the candidate type can be implicitly converted to the other type, but not vice-versa, select the other type as the new candidate type. Then continue considering the remaining inputs. If, at any stage of this process, a preferred type is selected, stop considering additional inputs."
5. "Convert all inputs to the final candidate type. Fail if there is not an implicit conversion from a given input type to the candidate type."

- A failure at 3 or 5 is 42804 `%s types %s and %s cannot be matched`, the first `%s` naming the construct (`SELECT 1 UNION SELECT true` → 42804 `UNION types integer and boolean cannot be matched`). Unknown inputs are then coerced to the result (§3.3): `SELECT 1 UNION SELECT 'a'`, `SELECT COALESCE(1, 'a')`, `SELECT CASE WHEN true THEN 1 ELSE 'x' END`, `SELECT ARRAY[1, 'a']` and `SELECT 1 FROM t WHERE a = ANY(ARRAY[1, 'x'])` → 22P02 `invalid input syntax for type integer: "%s"`.
- Observed: `SELECT 1 UNION SELECT 2.5` numeric; `SELECT 'a' UNION SELECT 'b'` text; `SELECT NULL UNION SELECT NULL` text; `SELECT 1::int2 UNION SELECT 1::int8` int8; `SELECT 1 UNION SELECT 1.5::float4` float4; `SELECT 'a'::varchar UNION SELECT 'b'::text` varchar; `SELECT 'a'::text UNION SELECT 'b'::varchar` text; `CASE WHEN true THEN 'a'::varchar ELSE 'b'::text END` text; `CASE WHEN true THEN 1 ELSE 2.5 END` numeric; `COALESCE(1, 2::int8)` int8; `COALESCE(NULL, NULL)` text; `coalesce(1::int2, 1::int4, 1.5)` numeric; `greatest(1, 2.5)` numeric; `VALUES (1), (2.5), (NULL)` numeric; `ARRAY[1, 2.5]` numeric[]; `ARRAY['a']` text[]; `SELECT 1 UNION SELECT 1, 2` → 42601 `each UNION query must have the same number of columns`.
- NULLIF(a, b) is not a common type: it resolves `a = b` by §3.5 and returns `a` coerced to that operator's left input type (`nullif(1, 2.5)` numeric).

### 3.7 Fixed-type contexts
- WHERE, HAVING, JOIN … ON, CASE WHEN, and the operands of AND, OR and NOT coerce to bool in assignment context, else 42804 `argument of %s must be type boolean, not type %s`, the first `%s` one of `WHERE`, `HAVING`, `JOIN/ON`, `CASE/WHEN`, `AND`, `OR`, `NOT` (each observed with `integer`). `SELECT * FROM t WHERE 'true'` and `… WHERE NULL` bind; `… WHERE 'maybe'` → 22P02 `invalid input syntax for type boolean: "maybe"`.
- LIMIT and OFFSET coerce to int8 in assignment context: `SELECT * FROM t LIMIT 1.5` binds; `… LIMIT 'x'` → 22P02 `invalid input syntax for type bigint: "x"`.
- A scalar subquery has one column (`SELECT (SELECT a, d FROM u) FROM t` → 42601 `subquery must return only one column`); an IN, ANY or ALL subquery has one column (`SELECT * FROM t WHERE a IN (SELECT a, d FROM u)` and `SELECT 1 FROM t WHERE a = ANY(SELECT a, d FROM u)` → 42601 `subquery has too many columns`).

### 3.8 DML targets
- INSERT: each listed column must exist (`INSERT INTO t(zz) VALUES (1)` → 42703 `column "zz" of relation "t" does not exist`) and appear once (`INSERT INTO t(a, a) VALUES (1, 2)` → 42701 `column "a" specified more than once`). With no list, n values go to the table's first n columns (`INSERT INTO t VALUES (1, 'x')` binds). More values than targets fail (`INSERT INTO t(a) VALUES (1, 2)`, `INSERT INTO t VALUES (1, 'x', 3, 4)` → 42601 `INSERT has more expressions than target columns`), and fewer values than listed targets fail (`INSERT INTO t(a, b) VALUES (1)` → 42601 `INSERT has more target columns than expressions`). Each value coerces to its column's type and typmod in assignment context (PG17 manual §10.4): `INSERT INTO t(a) VALUES ('7')`, `… VALUES (1.5)` and `… VALUES (1.5::float8)` bind. DEFAULT in VALUES or SET, and DEFAULT VALUES, take the column's default (`UPDATE t SET a = DEFAULT, b = DEFAULT` and `INSERT INTO t DEFAULT VALUES` bind).
- UPDATE: each SET column must exist (`UPDATE t SET zz = 1` → 42703 `column "zz" of relation "t" does not exist`), and values coerce as for INSERT (`UPDATE t SET a = 'x'` → 22P02 `invalid input syntax for type integer: "x"`). UPDATE … FROM and DELETE … USING add their items to the statement's scope (`UPDATE t SET b = u.d FROM u WHERE t.a = u.a` and `DELETE FROM t USING u WHERE t.a = u.a` bind).
- RETURNING binds over the target's columns and those items (`INSERT INTO t VALUES (2) RETURNING zz` → 42703 `column "zz" does not exist`).
- ON CONFLICT: the conflict target's column set must equal that of one of the target's unique indexes or unique constraints (`INSERT INTO t VALUES (1) ON CONFLICT (b) DO NOTHING` → 42P10 `there is no unique or exclusion constraint matching the ON CONFLICT specification`); DO UPDATE needs a target (`INSERT INTO t VALUES (1) ON CONFLICT DO UPDATE SET b = 'x'` → 42601 `ON CONFLICT DO UPDATE requires inference specification or constraint name`, HINT `For example, ON CONFLICT (column_name).`); in DO UPDATE's SET and WHERE, `excluded` is an item holding the proposed row, with the target's columns (`INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET b = excluded.b RETURNING a, b` binds); elsewhere it is an ordinary name (`SELECT excluded.a FROM t` → 42P01 `missing FROM-clause entry for table "excluded"`).

## 4. The slice surface
The binder binds SELECT, INSERT, UPDATE and DELETE statements built from the forms below. Any other form that parses fails with 0A000 `not supported yet: %s`, `%s` naming the form as the last list below does (a message of ours; PG17 supports most of them). No form is accepted and ignored (PLAN rev 2 Appendix A.0, kept).
- **Queries.** FROM with relations, subqueries (aliased or not) and joins (INNER, LEFT, RIGHT, FULL, CROSS and comma) with ON, USING or NATURAL; WHERE; GROUP BY by expression or position; HAVING; plain aggregate calls, `count(*)` and DISTINCT inside an aggregate; the select list with `*`, `q.*` and aliases; DISTINCT; ORDER BY with ASC, DESC, NULLS FIRST and NULLS LAST; LIMIT, OFFSET and FETCH FIRST n ROWS ONLY; UNION, INTERSECT and EXCEPT, with or without ALL; VALUES; scalar, EXISTS, IN, NOT IN, ANY, SOME and ALL subqueries; and FOR UPDATE, FOR NO KEY UPDATE, FOR SHARE and FOR KEY SHARE, with OF, NOWAIT or SKIP LOCKED, recorded on the relations they lock (C-T0's row-lock modes), with PG17's restrictions, each naming its own clause: `SELECT count(*) FROM t FOR UPDATE` → 0A000 `FOR UPDATE is not allowed with aggregate functions` (and `FOR SHARE`, `FOR NO KEY UPDATE`, `FOR KEY SHARE`, each observed); `SELECT a FROM t GROUP BY a FOR UPDATE` → 0A000 `FOR UPDATE is not allowed with GROUP BY clause` (`… FOR SHARE` → `FOR SHARE is not allowed with GROUP BY clause`); `SELECT DISTINCT a FROM t FOR UPDATE` → 0A000 `FOR UPDATE is not allowed with DISTINCT clause`; `SELECT a FROM t UNION SELECT a FROM u FOR UPDATE` → 0A000 `FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT`; `SELECT a FROM t FOR UPDATE OF u` → 42P01 `relation "u" in FOR UPDATE clause not found in FROM clause`.
- **Expressions.** Column references; constants; parameters; operator calls, with LIKE and ILIKE as their operators, BETWEEN as two comparisons, IS [NOT] NULL, IS [NOT] DISTINCT FROM, IS [NOT] TRUE and IS [NOT] FALSE; function and aggregate calls; CAST, `::` and typed literals; both CASE forms; COALESCE, NULLIF, GREATEST and LEAST; IN lists; `ARRAY[…]`; `x op ANY (array)` and `x op ALL (array)`.
- **INSERT, UPDATE, DELETE.** INSERT with a column list; VALUES with one or more rows, a query, or DEFAULT VALUES; ON CONFLICT (columns) DO NOTHING or DO UPDATE SET … [WHERE …]; ON CONFLICT DO NOTHING; RETURNING. UPDATE with SET column = expression or DEFAULT; FROM; WHERE; RETURNING. DELETE with USING; WHERE; RETURNING.
- **Outside, by name:** `WITH`; `window functions`; `LATERAL`; `GROUPING SETS`; `ROLLUP`; `CUBE`; `DISTINCT ON`; `FILTER`; `ORDER BY in an aggregate`; `ordered-set aggregates`; `TABLESAMPLE`; `MERGE`; `row constructors`; `subscripts`; `field selection`; `set-returning functions in FROM`; `WITH ORDINALITY`; `ON CONFLICT ON CONSTRAINT`; `ON CONFLICT WHERE`; `multiple-column SET`; `WHERE CURRENT OF`; `COLLATE`; `AT TIME ZONE`; `named arguments`; the parameters of §3.5; and every type outside §3.1 (§3.1's own message).
- Other statements are not the binder's. Session statements (BEGIN, COMMIT, SET, PREPARE, EXECUTE and the like) are C-5's; COPY is C-1b's; DDL is the catalog's (B-4a, C-T6-rehost) and binds its names by §2.1–§2.3, its type names by §3.1, its DEFAULT expressions in assignment context to the column's type, and its CHECK expressions to bool as §3.7 binds WHERE; EXPLAIN binds the statement it explains.

## 5. Privileges
This section is C-2's privilege part, risk tier R (PLAN-v3 §7.7.2: "C-2's privilege checks are security, so its card puts them in their own part").

### 5.1 The record
Binding records, for no role in particular (PG17 `RTEPermissionInfo`):
- per relation: SELECT, with every column the statement reads (the select list, WHERE, ON, GROUP BY, HAVING, ORDER BY, RETURNING, subqueries, `*` expanded, and the target's columns that UPDATE's SET and WHERE and DELETE's WHERE read); INSERT, with the columns inserted; UPDATE, with the columns set; DELETE; and, for a row-locking clause, UPDATE with an empty column set on each relation it locks;
- per function: EXECUTE, for every function the statement calls, including an operator's implementing function and a cast's function.

A relation read with no column (`SELECT count(*) FROM t`) has SELECT with an empty column set.

### 5.2 The check
- At the start of each execution of a bound statement (its first, each EXECUTE of a prepared statement, each reuse of a cached plan, and EXPLAIN), and before any row is read or written, the record is checked against the role current then, through `privilege`. A relation privilege passes if the role holds it on the relation, or on every column of its set; an empty set passes if the role holds it on the relation or on at least one of its columns. A failure is 42501 `permission denied for table %s` (`view` or `sequence` instead of `table`, by the relation's kind); a function's is 42501 `permission denied for function %s`.
- The check is C-2's function. C-5 calls it at every execution and C-6 at every reuse of a cached plan, each before the statement's first row.
- Observed: as `r1`, `SELECT * FROM t` → `permission denied for table t`; `SELECT a FROM pt` runs, and `SELECT b FROM pt`, `SELECT * FROM pt` and `INSERT INTO pt(a) VALUES (1)` → `permission denied for table pt`; `SELECT f1()` → `permission denied for function f1`; `SELECT * FROM pv` → `permission denied for view pv`; `PREPARE pp AS SELECT a FROM pt` then `EXECUTE pp` runs, and after `REVOKE SELECT (a) ON pt FROM r1` both `EXECUTE pp` and `EXPLAIN SELECT a FROM pt` → `permission denied for table pt`. As `r3`, `SELECT a FROM t FOR UPDATE` and `SELECT a FROM t FOR SHARE` → `permission denied for table t`, and as `r4` both run; `SELECT count(*) FROM t`, `SELECT count(*) FROM cp` and `SELECT 1 FROM cp` run; `INSERT INTO np VALUES (1)` runs, and `SELECT count(*) FROM np`, `INSERT INTO np VALUES (1) RETURNING a`, `UPDATE np SET a = 1` and `DELETE FROM np` → `permission denied for table np`.

### 5.3 Schemas
A schema named in a statement needs USAGE, checked at binding through `usage`: as `r1`, `SELECT * FROM ps.x` → 42501 `permission denied for schema ps`. On the search path, a schema without USAGE is skipped (§2.3). Binding consults the role for nothing else, so the record holds no role's verdict, and a cached plan is never exempt from §5.2.

## 6. Invariants and tests
**The fixture.** One catalog serves every test. Schema `public` holds `t (a int4, b text, c int8)` with a unique index on `t (a)`, `u (a int4, d text)`, `tv (v varchar(3), n numeric(5,2), i int4, tx text)`, `pt (a int4, b int4)`, `cp (a int4, b int4)`, `np (a int4)` and the view `pv (a int4)`; schema `s2` holds `s2.t (x int4)` and `s2.only2 (y int4)`; schema `ps` holds `ps.x (a int4)`. Functions `f1()`, `ff(int8)`, `ff(numeric)`, `gg(int8, int4)` and `gg(int4, int8)` each return int4. Roles: `postgres` holds every privilege; `r1` holds USAGE on `public`, SELECT on `pt (a)` and SELECT on `ps.x`, and neither USAGE on `ps` nor EXECUTE on `f1`; `r2` holds USAGE on `public` only, and SELECT on every table of `public` and `s2`; `r3` holds USAGE on `public`, SELECT on `t`, SELECT on `cp (a)` and INSERT on `np (a)`; `r4` holds USAGE on `public`, SELECT on `t` and UPDATE on `t (a)`. The current database is `postgres`. Beside the tests, as committed data, are PG17's `pg_operator`, `pg_proc` and `pg_cast` rows for every operator and function name used in §2–§5 whose argument types are all in §3.1, extracted from PostgreSQL 17.11 by the card that builds the fixture, with the query it ran.

Each test runs, as a table of cases, every `statement` → outcome pair in the sections its row names, as the role and with the search path the pair names (else `postgres` and the default path), and checks the outcome exactly: the output columns' names and types, the parameter types, the binding of the reference the pair names, or the SQLSTATE, message, DETAIL and HINT the pair gives. A pair whose outcome is "runs" or a 42501 is checked as binding then §5.2's check.

| ID | Statement | Test (its pairs) | Named mutants |
|---|---|---|---|
| I-BIND-NAMES | §2: identifiers, qualified names, the search path, scopes, output names, grouping and ordering bind as §2 says, or fail with its SQLSTATE and message | `t_bind_names` (§2) | FOLD-NON-ASCII, OUTER-LEVEL-FIRST, USING-AMBIGUOUS, ORDER-BY-INPUT-FIRST, GROUP-BY-OUTPUT-FIRST, PATH-KEEPS-NO-USAGE, AGG-LEVEL-WRITTEN |
| I-BIND-TYPES | §3.1–§3.4, §3.7 and §3.8: type names, typmods, literals, unknown, parameters, casts and their contexts, fixed-type contexts and DML targets | `t_bind_types` (§3.1–§3.4, §3.7, §3.8) | LITERAL-SKIPS-INT8, UNKNOWN-AT-RUN, PARAM-DEFAULT-TEXT, IO-CAST-IMPLICIT, ASSIGN-AS-IMPLICIT, BOOL-CONTEXT-EXPLICIT |
| I-BIND-RESOLVE | §3.5: operator and function resolution equals PG17's | `t_bind_resolve` (§3.5) | NO-UNKNOWN-EXACT, NO-PREFERRED-STEP, NO-STRING-BIAS, CAST-STEP-FIRST |
| I-BIND-COMMON | §3.6: common types equal PG17's | `t_bind_common` (§3.6) | COMMON-FIRST-WINS, CASE-ELSE-LAST |
| I-BIND-SURFACE | §4: every form outside the slice fails with 0A000, and none is accepted and ignored | `t_bind_surface` (§4: each form of its last list but the parameters and types, in one statement each) | SILENT-ACCEPT |
| I-PRIV-RECORD | §5.1: the record holds every privilege and column the statement needs | `t_priv_record` (§5.1, §5.2) | PRIV-RETURNING-UNRECORDED, PRIV-LOCK-UNRECORDED |
| I-PRIV-CHECK | §5.2 and §5.3: the check runs at every execution against the role current then; a named schema needs USAGE at binding | `t_priv_check` (§5.2, §5.3) | PRIV-AT-BIND-ONLY, PRIV-ANY-COLUMN, PRIV-EMPTY-SET-PASSES, USAGE-UNCHECKED |

**The mutants**, each with a pair that fails on it:
- **FOLD-NON-ASCII** (unquoted folding lowers every letter): `SELECT 1 AS ÄbC` gives `äbc`. **OUTER-LEVEL-FIRST** (outer levels are searched before the innermost): `SELECT (SELECT a FROM u LIMIT 1) FROM t` binds `a` to `t`. **USING-AMBIGUOUS** (USING exposes both copies unqualified): `SELECT a FROM t JOIN u USING (a)` fails with 42702. **ORDER-BY-INPUT-FIRST**: `SELECT a AS b FROM t ORDER BY b` orders by `t.b`. **GROUP-BY-OUTPUT-FIRST**: `SELECT a AS b, b AS a FROM t GROUP BY b ORDER BY 1` binds. **PATH-KEEPS-NO-USAGE**: as `r2`, `SELECT * FROM t` binds `s2.t`. **AGG-LEVEL-WRITTEN** (an aggregate belongs where it is written): `SELECT a, (SELECT max(t.a) FROM u) FROM t` binds.
- **LITERAL-SKIPS-INT8** (a literal past int4 is numeric): `2147483648` gives numeric. **UNKNOWN-AT-RUN** (unknown constants are left to execution): `SELECT 1 = 'abc'` binds. **PARAM-DEFAULT-TEXT** (an undetermined parameter becomes text): `SELECT $2 + 1` binds. **IO-CAST-IMPLICIT** (I/O casts to text are implicit): `SELECT length(1)` binds. **ASSIGN-AS-IMPLICIT** (assignment uses implicit context): `INSERT INTO t(a) VALUES (1.5)` fails with 42804. **BOOL-CONTEXT-EXPLICIT** (fixed-type contexts use explicit context): `SELECT 1 FROM t JOIN u ON 1` binds.
- **NO-UNKNOWN-EXACT** (operator step 2 drops its unknown rule): `SELECT now() - '1 day'` fails with 42725 instead of 22007. **NO-PREFERRED-STEP** (step d is skipped): `SELECT round(1)` fails with 42725. **NO-STRING-BIAS** (step e does not prefer the string category): `SELECT 'a' || 'b'` fails with 42725. **CAST-STEP-FIRST** (function step 3 runs before step 2): `SELECT text(b = 'x') FROM t` binds a cast, not the function text(bool).
- **COMMON-FIRST-WINS** (step 4 keeps the first type): `SELECT 1 UNION SELECT 2.5` fails with 42804. **CASE-ELSE-LAST** (CASE takes its ELSE last): `CASE WHEN true THEN 'a'::varchar ELSE 'b'::text END` gives varchar.
- **SILENT-ACCEPT** (a form outside the slice is bound without it): `WITH w AS (SELECT 1) SELECT * FROM w` binds.
- **PRIV-RETURNING-UNRECORDED** (RETURNING's columns are left out of the record): as `r3`, `INSERT INTO np VALUES (1) RETURNING a` runs. **PRIV-LOCK-UNRECORDED** (a row-locking clause records no UPDATE): as `r3`, `SELECT a FROM t FOR UPDATE` runs.
- **PRIV-AT-BIND-ONLY** (the check runs at binding only): after the REVOKE, `EXECUTE pp` runs. **PRIV-ANY-COLUMN** (one column of the set suffices): as `r1`, `SELECT * FROM pt` runs. **PRIV-EMPTY-SET-PASSES** (an empty set needs nothing): as `r3`, `SELECT count(*) FROM np` runs. **USAGE-UNCHECKED** (a named schema's USAGE is not checked): as `r1`, `SELECT * FROM ps.x` runs.

## 7. Test ownership
| Test | Card | Needs | Form | Mutants judged here |
|---|---|---|---|---|
| `t_bind_names`, `t_bind_types`, `t_bind_resolve`, `t_bind_common`, `t_bind_surface` | C-2 | none | double: §6's fixture in the catalog double; it counts toward nothing (§1.2) | every mutant of its row |
| the same | C-2's adapter card (row C-2, cut after B-4a: PLAN-v3 §9 legend, "~") | B-4a; C-4's registry, for `input` and the candidate rows | full: §6's fixture made through B-4a's catalog | every mutant of its row |
| `t_priv_record`, `t_priv_check` | C-2's privilege part | none | double | every mutant of its row |
| the same | D-11a | C-2, B-4a | full: §6's roles and grants made through D-11a's grant model | every mutant of its row |
| `t_priv_check`, its execution pairs | C-5 | C-2 | each execution, EXECUTE included, runs the check before its first row | PRIV-AT-BIND-ONLY |
| `t_priv_check`, a cached-plan pair (`EXECUTE pp` after the REVOKE, its plan cached) | C-6 | C-2, C-5 | a reused plan runs the check before its first row | PRIV-AT-BIND-ONLY |

## 8. Open points and what was not observed
- **Not observed on 17.11**; each comes from PG17's sources or manual, and C-8's G3 checks it: `$user` in the path; the 63-byte cut on a character boundary for a multibyte name; that a prepared statement is bound afresh when the effective path changes (§2.3; PG17's PREPARE reference page, Notes); EXECUTE recorded for operators' and casts' functions (§5.1); that step d counts no unknown argument's position (§3.5, PG17 `func_select_candidate`); the 42804 message's construct word for COALESCE, GREATEST, LEAST, VALUES and ARRAY; the HINTs of the `… is not unique` operator form and of 42883 for functions.
- **O-1, bpchar.** sysbench's and TPC-C's schemas use CHAR(n) (NBench OLTP, row C-9), and C-Q3s §9 item 5 defers bpchar until C-Q3s has a section for it. Until a C-Q3s spec card adds one, CHAR(n) fails with 0A000 (§3.1).
- **O-2, collations.** C-Q3s defines only C; `COLLATE` is outside (§4).
- **O-3, polymorphic, variadic and defaulted parameters.** Outside (§3.5). Known cost: `SELECT '1' || 2` and `SELECT 2 || '1'` give text in PG17, through text || anynonarray and anynonarray || text, and fail here with 42883 until a spec card extends §3.5; it is due before C-11, whose catalog queries use polymorphic functions.
- **O-4, the parse step.** No PLAN-v3 §9 row names it; the binder's input is the `sqlparser` crate's AST (PLAN-v3 §3.6), so C-2's card carries it, with the version pinned when that card is written.

## Changelog
- **Draft 1** (2026-11-28, card C-2-SPEC): the file.
