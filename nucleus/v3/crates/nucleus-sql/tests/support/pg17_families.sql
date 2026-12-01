-- Card C-2h's fixture extraction (2026-11-30): the operator families, the operators over section 3.1's types with
-- their negators, the types' input, output, equality and hash functions and the SQL bodies, from PostgreSQL 17.11 in
-- NBench's pinned image docker.io/library/postgres:17@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3
-- (run.sh beside this file: a throwaway initdb, then psql -A -t). Read-only catalog queries.
-- Each row is ONE column; fields are separated by U+001F, replaced by TAB in pg17_families.tsv beside this file.
\pset pager off
\pset format unaligned
\pset tuples_only on
SELECT version();
CREATE TEMP VIEW c2h_types AS
  -- section 3.1's scalar types, their arrays, anyarray, and name, bpchar, oid and json (the double's extra types)
  SELECT unnest(ARRAY[16,21,23,20,700,701,1700,25,1043,17,1082,1083,1114,1184,1186,2950,3802,
    1000,1005,1007,1016,1021,1022,1231,1009,1015,1001,1182,1183,1115,1185,1187,2951,3807,2277,19,1042,26,114]::oid[]) AS t;
CREATE TEMP VIEW c2h_base AS
  -- the types whose families, equality, hash and I/O functions the rows give: every base type the double has a row for
  SELECT t FROM c2h_types WHERE t <> 2277
    AND t NOT IN (SELECT typarray FROM pg_type WHERE typarray <> 0 AND typarray IN (SELECT t FROM c2h_types))
  UNION SELECT typarray FROM pg_type WHERE typarray <> 0 AND oid IN (SELECT t FROM c2h_types) AND typtype = 'b';
CREATE TEMP VIEW c2h_serve AS
  -- the input type of a type's own default class, per access method (section 1.2): the type itself when a default
  -- class has it as input type; else a type a binary-coercible cast leads to that has one; an array type's is anyarray
  SELECT ty.oid AS t, am.oid AS am,
    CASE WHEN EXISTS (SELECT 1 FROM pg_opclass c WHERE c.opcmethod = am.oid AND c.opcdefault AND c.opcintype = ty.oid) THEN ty.oid
         WHEN ty.typcategory = 'A' AND EXISTS (SELECT 1 FROM pg_opclass c WHERE c.opcmethod = am.oid AND c.opcdefault AND c.opcintype = 2277) THEN 2277::oid
         ELSE (SELECT min(c.opcintype) FROM pg_opclass c JOIN pg_cast k ON k.casttarget = c.opcintype AND k.castmethod = 'b'
               WHERE c.opcmethod = am.oid AND c.opcdefault AND k.castsource = ty.oid)
    END AS s
  FROM pg_type ty CROSS JOIN pg_am am WHERE ty.oid IN (SELECT t FROM c2h_base) AND am.amname IN ('btree','hash');
CREATE TEMP VIEW c2h_touch AS
  -- section 1.2: a btree or hash family touches a type when one of its classes has as input type the type or the
  -- input type of the type's own default classes, or it has a member operator or support procedure over the type
  SELECT DISTINCT ty.t, f.oid AS f, f.amname AS am
  FROM c2h_base ty CROSS JOIN LATERAL (SELECT f.oid, am.amname FROM pg_opfamily f JOIN pg_am am ON am.oid = f.opfmethod WHERE am.amname IN ('btree','hash')) f
  WHERE EXISTS (SELECT 1 FROM c2h_serve s WHERE s.t = ty.t AND s.s IS NOT NULL
                AND EXISTS (SELECT 1 FROM pg_opclass c WHERE c.opcfamily = f.oid AND c.opcmethod = s.am AND c.opcintype IN (ty.t, s.s)) AND f.amname = (SELECT amname FROM pg_am WHERE oid = s.am))
     OR EXISTS (SELECT 1 FROM pg_amop m WHERE m.amopfamily = f.oid AND ty.t IN (m.amoplefttype, m.amoprighttype))
     OR EXISTS (SELECT 1 FROM pg_amproc p WHERE p.amprocfamily = f.oid AND ty.t IN (p.amproclefttype, p.amprocrighttype));
CREATE TEMP VIEW c2h_newops AS
  -- the operators pg17_families.tsv adds: every operator over section 3.1's types, arrays and pseudo-types but the
  -- seven names pg17_fixture.tsv holds
  SELECT o.oid, o.oprnegate, o.oprcode FROM pg_operator o
  WHERE o.oprname NOT IN ('+', '-', '=', '<>', '<', '>', '||')
    AND COALESCE(o.oprleft, 0) IN (SELECT t FROM c2h_types UNION SELECT 0)
    AND o.oprright IN (SELECT t FROM c2h_types) AND o.oprresult IN (SELECT t FROM c2h_types);
CREATE TEMP VIEW c2h_need AS
  -- the functions the rows above name
  SELECT o.oprcode AS oid FROM pg_operator o JOIN pg_amop m ON m.amopopr = o.oid WHERE m.amopfamily IN (SELECT f FROM c2h_touch)
  UNION SELECT n.oprcode FROM pg_operator o JOIN pg_operator n ON n.oid = o.oprnegate JOIN pg_amop m ON m.amopopr = o.oid WHERE m.amopfamily IN (SELECT f FROM c2h_touch)
  UNION SELECT p.amproc FROM pg_amproc p WHERE p.amprocfamily IN (SELECT f FROM c2h_touch)
  UNION SELECT oprcode FROM c2h_newops
  UNION SELECT n.oprcode FROM c2h_newops o JOIN pg_operator n ON n.oid = o.oprnegate
  UNION SELECT g.typinput FROM pg_type g WHERE g.oid IN (SELECT t FROM c2h_types)
  UNION SELECT g.typoutput FROM pg_type g WHERE g.oid IN (SELECT t FROM c2h_types)
  UNION SELECT n.oprcode FROM pg_operator o JOIN pg_operator n ON n.oid = o.oprnegate WHERE o.oprname IN ('+', '-', '=', '<>', '<', '>', '||');
\echo ===type oid|name|array oid|category|preferred|kind : the three pseudo-types the function rows name that pg17_fixture.tsv lacks
SELECT E'type\x1f' || t.oid || E'\x1f' || t.typname || E'\x1f' || t.typarray || E'\x1f' || t.typcategory::text || E'\x1f' || t.typispreferred::text || E'\x1f' || t.typtype::text
FROM pg_type t WHERE t.typname IN ('cstring','internal','void') ORDER BY t.oid;
\echo ===typefam type oid|family oid|method|the input types of the family's classes that serve the type (, by oid): the type itself, or the input type of its own default classes
SELECT E'typefam\x1f' || t.t || E'\x1f' || k.f || E'\x1f' || k.am || E'\x1f' ||
  COALESCE((SELECT string_agg(DISTINCT c.opcintype::text, ',' ORDER BY c.opcintype::text) FROM pg_opclass c
            WHERE c.opcfamily = k.f AND c.opcintype IN (t.t, (SELECT s FROM c2h_serve WHERE c2h_serve.t = t.t AND c2h_serve.am = (SELECT oid FROM pg_am WHERE amname = k.am)))), '-')
FROM c2h_base t JOIN c2h_touch k ON k.t = t.t ORDER BY t.t, (k.am = 'hash'), k.f;
\echo ===typefn type oid|equality function oid (- none)|default hash function oid (- none)
SELECT E'typefn\x1f' || t.t || E'\x1f' || COALESCE(
    (SELECT o.oprcode::oid::text FROM pg_opclass c JOIN pg_amop m ON m.amopfamily = c.opcfamily AND m.amopstrategy = 3
      JOIN pg_operator o ON o.oid = m.amopopr
      WHERE c.opcmethod = (SELECT oid FROM pg_am WHERE amname = 'btree') AND c.opcdefault
        AND c.opcintype = (SELECT s FROM c2h_serve WHERE c2h_serve.t = t.t AND c2h_serve.am = c.opcmethod)
        AND m.amoplefttype = c.opcintype AND m.amoprighttype = c.opcintype LIMIT 1),
    (SELECT o.oprcode::oid::text FROM pg_opclass c JOIN pg_amop m ON m.amopfamily = c.opcfamily AND m.amopstrategy = 1
      JOIN pg_operator o ON o.oid = m.amopopr
      WHERE c.opcmethod = (SELECT oid FROM pg_am WHERE amname = 'hash') AND c.opcdefault
        AND c.opcintype = (SELECT s FROM c2h_serve WHERE c2h_serve.t = t.t AND c2h_serve.am = c.opcmethod)
        AND m.amoplefttype = c.opcintype AND m.amoprighttype = c.opcintype LIMIT 1), '-') || E'\x1f' ||
  COALESCE(
    (SELECT p.amproc::oid::text FROM pg_opclass c JOIN pg_amproc p ON p.amprocfamily = c.opcfamily
      WHERE c.opcmethod = (SELECT oid FROM pg_am WHERE amname = 'hash') AND c.opcdefault
        AND c.opcintype = (SELECT s FROM c2h_serve WHERE c2h_serve.t = t.t AND c2h_serve.am = c.opcmethod)
        AND p.amproclefttype = c.opcintype AND p.amprocrighttype = c.opcintype AND p.amprocnum = 1 LIMIT 1), '-')
FROM c2h_base t ORDER BY t.t;
\echo ===typeio type oid|input function oid|output function oid
SELECT E'typeio\x1f' || g.oid || E'\x1f' || g.typinput::oid || E'\x1f' || g.typoutput::oid FROM pg_type g WHERE g.oid IN (SELECT t FROM c2h_types) ORDER BY g.oid;
\echo ===oper oid|schema|name|kind|left(- prefix)|right|result|function : every operator over the types, arrays and pseudo-types of section 3.1 but the seven names of pg17_fixture.tsv
SELECT E'oper\x1f' || o.oid || E'\x1f' || n.nspname || E'\x1f' || o.oprname || E'\x1f' || o.oprkind::text || E'\x1f' ||
  COALESCE(o.oprleft::regtype::text, '-') || E'\x1f' || o.oprright::regtype::text || E'\x1f' || o.oprresult::regtype::text || E'\x1f' || o.oprcode::regprocedure::text
FROM c2h_newops x JOIN pg_operator o ON o.oid = x.oid JOIN pg_namespace n ON n.oid = o.oprnamespace ORDER BY o.oid;
\echo ===neg operator oid|negator operator oid|negator function oid (-) : of every operator the two files hold and of every btree or hash member of a touching family
WITH ops AS (
  SELECT o.oid, o.oprnegate FROM pg_operator o WHERE o.oprname IN ('+', '-', '=', '<>', '<', '>', '||')
  UNION SELECT oid, oprnegate FROM c2h_newops
  UNION SELECT m.amopopr, o.oprnegate FROM pg_amop m JOIN pg_operator o ON o.oid = m.amopopr WHERE m.amopfamily IN (SELECT f FROM c2h_touch))
SELECT E'neg\x1f' || ops.oid || E'\x1f' || ops.oprnegate || E'\x1f' || COALESCE(n.oprcode::oid::text, '-')
FROM ops JOIN pg_operator n ON n.oid = ops.oprnegate WHERE ops.oprnegate <> 0 ORDER BY ops.oid;
\echo ===amop family oid|left|right|strategy|operator oid|function oid|negator function oid (-) : every btree or hash member of a family touching a type of the fixture
SELECT E'amop\x1f' || m.amopfamily || E'\x1f' || m.amoplefttype || E'\x1f' || m.amoprighttype || E'\x1f' || m.amopstrategy || E'\x1f' ||
  m.amopopr || E'\x1f' || o.oprcode::oid || E'\x1f' || COALESCE(n.oprcode::oid::text, '-')
FROM pg_amop m JOIN pg_operator o ON o.oid = m.amopopr LEFT JOIN pg_operator n ON n.oid = o.oprnegate
WHERE m.amopfamily IN (SELECT f FROM c2h_touch) ORDER BY m.amopfamily, m.amoplefttype, m.amoprighttype, m.amopstrategy;
\echo ===amproc family oid|left|right|number|function oid
SELECT E'amproc\x1f' || p.amprocfamily || E'\x1f' || p.amproclefttype || E'\x1f' || p.amprocrighttype || E'\x1f' || p.amprocnum || E'\x1f' || p.amproc::oid
FROM pg_amproc p WHERE p.amprocfamily IN (SELECT f FROM c2h_touch) ORDER BY p.amprocfamily, p.amproclefttype, p.amprocrighttype, p.amprocnum;
\echo ===func oid|schema|name|kind|nargs|args(,)|result|variadic|has_defaults : every function the rows above name, and the aggregates and lpad of section 5 over the types of section 3.1
SELECT E'func\x1f' || p.oid || E'\x1f' || n.nspname || E'\x1f' || p.proname || E'\x1f' || p.prokind::text || E'\x1f' || p.pronargs::text || E'\x1f' ||
  COALESCE((SELECT string_agg(a::regtype::text, ',') FROM unnest(p.proargtypes::oid[]) AS a), '') || E'\x1f' || p.prorettype::regtype::text || E'\x1f' ||
  CASE WHEN p.provariadic = 0 THEN '-' ELSE p.provariadic::regtype::text END || E'\x1f' || (p.proargdefaults IS NOT NULL)::text
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE p.oid IN (SELECT oid FROM c2h_need)
   OR (p.proname IN ('string_agg','corr','covar_pop','covar_samp','regr_avgx','regr_avgy','regr_count','regr_intercept','regr_r2','regr_slope','regr_sxx','regr_sxy','regr_syy','starts_with','lpad')
       AND NOT EXISTS (SELECT 1 FROM unnest(p.proargtypes::oid[]) AS a WHERE a NOT IN (SELECT t FROM c2h_types)))
ORDER BY p.oid;
\echo ===body function oid|the body as one expression : every SQL-language function the two files hold whose parameters are of the types of section 3.1 and whose body is one expression
SELECT E'body\x1f' || p.oid || E'\x1f' || regexp_replace(replace(pg_get_function_sqlbody(p.oid), E'\t', ' '), '^\s*(RETURN|SELECT)\s+', '', 'i')
FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang
WHERE l.lanname = 'sql' AND p.prokind = 'f' AND pg_get_function_sqlbody(p.oid) !~* '^\s*BEGIN'
  AND (p.oid IN (SELECT oid FROM c2h_need)
       OR p.oid IN (SELECT oprcode FROM pg_operator WHERE oprname IN ('+', '-', '=', '<>', '<', '>', '||'))
       OR p.proname IN ('count','avg','sum','max','round','abs','length','now','text','float8','int4','array_length','bool','int2','int8','float4','numeric','varchar','date','time','timestamp','timestamptz','interval','bytea','uuid','jsonb','string_agg','starts_with','lpad'))
  AND NOT EXISTS (SELECT 1 FROM unnest(p.proargtypes::oid[]) AS a WHERE a NOT IN (16,21,23,20,700,701,1700,25,1043,17,1082,1083,1114,1184,1186,2950,3802,
    1000,1005,1007,1016,1021,1022,1231,1009,1015,1001,1182,1183,1115,1185,1187,2951,3807))
ORDER BY p.oid;
\echo ===done
