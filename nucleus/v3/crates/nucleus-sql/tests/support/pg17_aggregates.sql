-- Card C-4e-1: the rows of pg_proc for min, bool_and, bool_or and every, which pg17_catalog.sql does not name, from PostgreSQL 17.11
-- (docker.io/library/postgres:17@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3): psql -X -q -At -f pg17_catalog_aggregates.sql.
-- Each row as pg17_fixture.tsv has it, TAB-separated: func, oid, schema, name, kind, nargs, args, result, variadic, has_defaults.
SELECT concat_ws(E'\t', 'func', p.oid, n.nspname, p.proname, p.prokind, p.pronargs, (SELECT string_agg(a::regtype::text, ',') FROM unnest(p.proargtypes::oid[]) a), p.prorettype::regtype, CASE WHEN p.provariadic = 0 THEN '-' ELSE p.provariadic::regtype::text END, (p.proargdefaults IS NOT NULL)::text)
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE p.proname IN ('min', 'bool_and', 'bool_or', 'every') AND p.proargtypes[0] IN (SELECT oid FROM pg_type WHERE typname IN ('bool','int2','int4','int8','float4','float8','numeric','text','date','time','timestamp','timestamptz','interval','anyarray','anyenum'))
ORDER BY p.oid;
