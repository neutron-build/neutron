-- Card C-2a's fixture extraction (2026-11-28, GLM 5.4 design sub-agent): the pg_cast, pg_operator and
-- pg_proc rows of docs/C-2-binder.md §6's fixture, from PostgreSQL 17.11 in NBench's pinned image
-- docker.io/library/postgres:17@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3
-- (run through bench/nbench/bin/nb-podman: a throwaway initdb, then psql -A -t). Read-only catalog queries.
-- Revised 2026-11-29 (card C-2a's review): `<>` joins the operator names (§1.3's AND-tree pair), and a function
-- with no arguments gets an empty argument list, not NULL (string_agg over no rows is NULL, which dropped now() and count()).
-- Each row is ONE column; fields are separated by U+001F, so an operator named `|` or `||` cannot split a row.
\pset format unaligned
\pset tuples_only on
SELECT version();
SELECT E'cast\x1f' || s.typname || E'\x1f' || t.typname || E'\x1f' || c.castcontext::text || E'\x1f' || c.castmethod::text || E'\x1f' || COALESCE(c.castfunc::regprocedure::text, '-')
FROM pg_cast c JOIN pg_type s ON s.oid = c.castsource JOIN pg_type t ON t.oid = c.casttarget
WHERE s.typname IN ('bool','int2','int4','int8','float4','float8','numeric','text','varchar','bytea','date','time','timestamp','timestamptz','interval','uuid','jsonb')
  AND t.typname IN ('bool','int2','int4','int8','float4','float8','numeric','text','varchar','bytea','date','time','timestamp','timestamptz','interval','uuid','jsonb')
ORDER BY 1;
SELECT E'oper\x1f' || o.oid || E'\x1f' || n.nspname || E'\x1f' || o.oprname || E'\x1f' || o.oprkind::text || E'\x1f' || COALESCE(o.oprleft::regtype::text, '-') || E'\x1f' || o.oprright::regtype::text || E'\x1f' || o.oprresult::regtype::text || E'\x1f' || o.oprcode::regprocedure::text
FROM pg_operator o JOIN pg_namespace n ON n.oid = o.oprnamespace
WHERE o.oprname IN ('+', '-', '=', '<>', '<', '>', '||') ORDER BY 1;
SELECT E'func\x1f' || p.oid || E'\x1f' || n.nspname || E'\x1f' || p.proname || E'\x1f' || p.prokind::text || E'\x1f' || p.pronargs::text || E'\x1f' || COALESCE((SELECT string_agg(a::regtype::text, ',') FROM unnest(p.proargtypes::oid[]) AS a), '') || E'\x1f' || p.prorettype::regtype::text || E'\x1f' || CASE WHEN p.provariadic = 0 THEN '-' ELSE p.provariadic::regtype::text END || E'\x1f' || (p.proargdefaults IS NOT NULL)::text
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE p.proname IN ('count','avg','sum','max','round','abs','length','now','text','float8','int4','array_length','bool','int2','int8','float4','numeric','varchar','date','time','timestamp','timestamptz','interval','bytea','uuid','jsonb')
   OR p.oid IN (SELECT oprcode FROM pg_operator WHERE oprname IN ('+', '-', '=', '<>', '<', '>', '||'))
   OR p.oid IN (SELECT c.castfunc FROM pg_cast c JOIN pg_type s ON s.oid = c.castsource WHERE s.typname IN ('bool','int2','int4','int8','float4','float8','numeric','text','varchar','bytea','date','time','timestamp','timestamptz','interval','uuid','jsonb') AND c.castfunc != 0)
ORDER BY 1;
SELECT E'type\x1f' || t.oid || E'\x1f' || t.typname || E'\x1f' || t.typarray || E'\x1f' || t.typcategory::text || E'\x1f' || t.typispreferred::text || E'\x1f' || t.typtype::text
FROM pg_type t
WHERE t.typname IN ('bool','int2','int4','int8','float4','float8','numeric','text','varchar','bytea','date','time','timestamp','timestamptz','interval','uuid','jsonb','unknown','any','anyelement','anyarray','anynonarray','anyenum','anyrange','anymultirange','anycompatible','anycompatiblearray','anycompatiblenonarray','anycompatiblerange','anycompatiblemultirange')
ORDER BY 1;
