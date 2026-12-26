-- 17.11's answers for the booleans' and the integers' functions, recorded as pg17_int.txt:
-- psql -X -At -f pg17_int.sql >pg17_int.txt. A boolean's text here is the output function's.
-- V: the values of an argument. F: each function of pg_proc over these types alone, with its answer
-- for each combination of the values, the first argument's slowest. I: a word read as each type.
\set VERBOSITY verbose
\set QUIET on
CREATE FUNCTION answer(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE x text; BEGIN EXECUTE q INTO x; RETURN CASE x WHEN 'true' THEN 't' WHEN 'false' THEN 'f' ELSE x END;
EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE || ' ' || SQLERRM; END $$;
CREATE TABLE v (kind text, ty regtype, all_of text[]);
INSERT INTO v VALUES
 ('of', 'bool', '{f,t}'),
 ('of', 'int2', '{0,1,-1,6,-4,182,32767,-32768}'),
 ('of', 'int4', '{0,1,-1,6,-4,46341,2147483647,-2147483648}'),
 ('of', 'int8', '{0,1,-1,6,-4,3037000500,9223372036854775807,-9223372036854775808}'),
 ('one', 'bool', '{f,t}'),
 ('one', 'int2', '{0,1,-1,6,182,32767,-32767,-32768}'),
 ('one', 'int4', '{0,1,-1,32767,32768,-32768,-32769,2147483647,-2147483647,-2147483648}'),
 ('one', 'int8', '{0,1,-1,32767,32768,-32768,-32769,2147483647,2147483648,-2147483648,-2147483649,4294967296,9223372036854775807,-9223372036854775807,-9223372036854775808}'),
 ('by', 'int4', '{0,1,-1,6,15,16,17,31,32,33,63,64,-31,2147483647,-2147483648}');
SELECT 'V|' || kind || '|' || ty::oid || '|' || array_to_string(all_of, ' ') FROM v ORDER BY kind, ty::oid;
WITH f AS (
 SELECT p.oid, p.proname, p.pronargs AS n, p.proargtypes[0]::regtype AS a, p.proargtypes[1]::regtype AS b,
  p.prorettype, p.provolatile, p.proisstrict, p.proname ~ 'sh[lr]$' AS shift
 FROM pg_proc p
 WHERE p.pronamespace = 'pg_catalog'::regnamespace AND p.prokind = 'f' AND NOT p.proretset
  AND p.oid < 16384 AND p.proname !~ '^(pg|lo)_' AND p.pronargs > 0 AND p.prorettype IN (16, 20, 21, 23)
  AND p.proargtypes::oid[] <@ '{16,20,21,23}'::oid[]
), done AS (
 SELECT f.*, (
  SELECT string_agg(answer(format('SELECT %I(%L::%s%s)', f.proname, x.v, f.a,
    CASE f.n WHEN 1 THEN '' ELSE format(', %L::%s', y.v, f.b) END)), ';' ORDER BY x.n, y.n)
  FROM unnest((SELECT all_of FROM v WHERE ty = f.a AND kind = CASE f.n WHEN 1 THEN 'one' ELSE 'of' END)) WITH ORDINALITY x(v, n),
   unnest(CASE f.n WHEN 1 THEN '{-}' ELSE (SELECT all_of FROM v WHERE ty = f.b AND kind = CASE WHEN f.shift THEN 'by' ELSE 'of' END) END) WITH ORDINALITY y(v, n)
  WHERE f.n < 3 AND f.provolatile = 'i') AS answers
 FROM f)
SELECT concat_ws('|', 'F', oid, proname, a::oid || CASE n WHEN 1 THEN '' ELSE ' ' || coalesce(b::oid::text, '') END, prorettype, n, provolatile, proisstrict,
 coalesce(answers, '-'))
FROM done ORDER BY oid;
WITH words AS (
 SELECT w, n FROM unnest(ARRAY['0','-0','+7',' 12 ',E'\t5\n',E'\x0b5\x0c',E'\r5\r','- 5','--5','+','-','',' ','1 2','007','1.0','1e3',
  '32767','32768','-32768','-32769','32769','327670','99999','32767x','99999x',
  '9223372036854775807','9223372036854775808','-9223372036854775808','-9223372036854775809','9223372036854775809',
  '9223372036854775807x','32769x','2147483649x','9223372036854775809x','32770x','2147483650x','9223372036854775810x','92233720368547758070','99999999999999999999999x',
  '0x7fff','0x8000','-0x8000','-0x8001','0x7FFFFFFFFFFFFFFF','0x8000000000000000','-0x8000000000000000','-0x8000000000000001','0xFFFFFFFFFFFFFFFFF',
  '0o77777','0o100000','-0o100000','0o777777777777777777777','0o1000000000000000000000','-0o1000000000000000000000',
  '0b111111111111111','0b1000000000000000','-0b1000000000000000','-0b1000000000000001',
  '0x1F','0X1f','0o17','0O17','0o8','0b101','0B101','0b2','0x','0b','0_1','1_000','1__000','_1','1_','-_1','0x_1F','0x1_F','0x1F_','0b_1','0x__1','+0x1f','abc','١',U&'\00a01'])
 WITH ORDINALITY u(w, n))
SELECT concat_ws('|', 'I', ty::oid, replace(replace(replace(replace(replace(w, E'\t', '\t'), E'\n', '\n'), E'\x0b', '\v'), E'\x0c', '\f'), E'\r', '\r'),
 replace(replace(replace(replace(replace(answer(format('SELECT %L::%s', w, ty)), E'\t', '\t'), E'\n', '\n'), E'\x0b', '\v'), E'\x0c', '\f'), E'\r', '\r'))
FROM words, unnest('{int2,int4,int8}'::regtype[]) t(ty) ORDER BY ty::oid, n;
