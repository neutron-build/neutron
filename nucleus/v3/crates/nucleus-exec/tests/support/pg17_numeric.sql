-- 17.11's answers for numeric, recorded as pg17_numeric.txt: psql -X -At -f pg17_numeric.sql >pg17_numeric.txt.
-- V: the values of an argument; a type modifier's are of the kind 'mod'. F: each function of pg_proc that takes or
-- gives a numeric and otherwise bool, integers and floats, with its answer for each combination of the values, the
-- first argument's slowest; '-' for those of pg17_powers.sql. I: a word read with a type modifier. L: two long
-- numbers and what + - * / % and div make of them. A: numbers, and their sum, avg, min and max.
-- 20 zeros or nines and more in a row are {0*20}. An answer that is long even so is its first 100 letters, its last
-- 100, and how often it has each digit.
\set VERBOSITY verbose
\set QUIET on
CREATE FUNCTION runs(x text) RETURNS text LANGUAGE sql AS $$
 SELECT CASE WHEN x !~ '0{20}|9{20}' THEN x ELSE (SELECT string_agg(CASE WHEN length(m[1]) >= 20 AND left(m[1], 1) IN ('0', '9')
   THEN '{' || left(m[1], 1) || '*' || length(m[1]) || '}' ELSE m[1] END, '' ORDER BY n)
  FROM regexp_matches(x, '(0+|9+|[^09]+)', 'g') WITH ORDINALITY t(m, n)) END $$;
CREATE FUNCTION short(x text) RETURNS text LANGUAGE sql AS $$
 SELECT CASE WHEN length(y) <= 600 THEN y ELSE left(x, 100) || '~' || right(x, 100) || '~' || (SELECT string_agg((length(x) - length(replace(x, d::text, '')))::text, ',' ORDER BY d) FROM generate_series(0, 9) d) END
 FROM (SELECT runs(x)) t(y) $$;
CREATE FUNCTION answer(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE x text; d text; BEGIN EXECUTE q INTO x; RETURN CASE x WHEN 'true' THEN 't' WHEN 'false' THEN 'f' ELSE coalesce(short(x), 'NULL') END;
EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS d = PG_EXCEPTION_DETAIL;
 RETURN short(SQLSTATE || ' ' || SQLERRM || CASE d WHEN '' THEN '' ELSE ' / ' || d END); END $$;
CREATE FUNCTION typmod(p int, s int) RETURNS int LANGUAGE sql AS $$ SELECT (p << 16 | s & 2047) + 4 $$;
CREATE TABLE v (kind text, ty regtype, all_of text[]);
INSERT INTO v VALUES
 ('of', 'numeric', '{0,0.00,1,-1,1.00,1.5,-2.5,0.1,3,-7,9999,10000,0.0001,0.00009999,12345678.87654321,-0.000000012345,9223372036854775807,-9223372036854775808,9223372036854775808,99999999999999999999.99999,-123456789012345678901234567890.12345,1e40,1e-20,1e131071,1e-16383,NaN,Infinity,-Infinity}'),
 ('one', 'numeric', '{0,0.00,1,-1,1.00,0.5,-0.5,1.5,2.5,-2.5,0.49999,-0.50001,0.1,10,100,120.0300,9999.5,99999999.5,-99999999.99999999,12345678.87654321,-0.000000012345,32767.4,32767.5,-32768.5,-32768.4,2147483647.4,2147483647.5,-2147483648.5,-2147483648.4,9223372036854775807,9223372036854775807.4,9223372036854775807.5,-9223372036854775808,-9223372036854775808.4,-9223372036854775808.5,9223372036854775808,922337203685477580.8,99999999999999999999.99999,-123456789012345678901234567890.12345,123456789012345678901234567890.00,0.30000000000000004,16777217,16777219,9007199254740993,9007199254740992.999,0.1000000000000000055511151231257827021181583404541015625,3.4028235677973365e38,3.4028235677973366e38,1.7976931348623157e308,1.7976931348623159e308,1e-45,1e-46,5e-324,2e-324,1e40,1e-19,5e-20,1e-20,1e131071,-9.9e131071,1e-16383,NaN,Infinity,-Infinity}'),
 ('by', 'int4', '{-2147483648,-131073,-131072,-41,-9,-8,-1,0,1,2,4,7,8,9,19,25,16383,16384,2147483647}'),
 ('one', 'int2', '{0,1,-1,182,32767,-32768}'),
 ('one', 'int4', '{0,1,-1,46341,2147483647,-2147483648}'),
 ('one', 'int8', '{0,1,-1,4294967296,-4294967297,9223372036854775807,-9223372036854775808}'),
 ('one', 'float4', '{0,-0,1,-1,1.5,0.1,16777216,1234567.8,3.4028235e38,-3.4028235e38,1e-45,1.1754944e-38,NaN,Infinity,-Infinity}'),
 ('one', 'float8', '{0,-0,1,-1,1.5,0.1,0.30000000000000004,16777217,123456789012345678,0.00001234,1.7976931348623157e308,-1.7976931348623157e308,5e-324,2.2250738585072014e-308,NaN,Infinity,-Infinity}');
INSERT INTO v SELECT 'mod', 'int4', array_agg(m::text ORDER BY n) FROM unnest(ARRAY[-1, 0, 3, typmod(1, 0), typmod(5, 2), typmod(3, 3), typmod(2, 5), typmod(5, -2),
 typmod(3, -5), typmod(18, 9), typmod(19, 0), typmod(20, 5), typmod(38, 10), typmod(1000, 0), typmod(1000, 1000), typmod(1000, -1000)]) WITH ORDINALITY t(m, n);
SELECT 'V|' || kind || '|' || ty::oid || '|' || array_to_string(all_of, ' ') FROM v ORDER BY kind, ty::oid;
WITH f AS (
 SELECT p.oid, p.proname, p.pronargs AS n, p.proargtypes[0]::regtype AS a, p.proargtypes[1]::regtype AS b, p.proargtypes::oid[] AS types,
  p.prorettype, p.provolatile, p.proisstrict,
  p.proname IN ('log10', 'sqrt', 'numeric_sqrt', 'exp', 'numeric_exp', 'ln', 'numeric_ln', 'log', 'numeric_log', 'pow', 'power', 'numeric_power',
   'factorial', 'gcd', 'lcm', 'width_bucket', 'hash_numeric', 'hash_numeric_extended', 'random') AS later
 FROM pg_proc p
 WHERE p.pronamespace = 'pg_catalog'::regnamespace AND p.prokind = 'f' AND NOT p.proretset
  AND p.oid < 16384 AND p.prorettype IN (16, 20, 21, 23, 700, 701, 1700)
  AND p.proargtypes::oid[] <@ '{16,20,21,23,700,701,1700}'::oid[]
  AND (p.prorettype = 1700 OR p.proargtypes::oid[] && '{1700}'::oid[])
), done AS (
 SELECT f.*, (
  SELECT string_agg(answer(format('SELECT pg_catalog.%I(%L::%s%s)', f.proname, x.v, f.a,
    CASE f.n WHEN 1 THEN '' ELSE format(', %L::%s', y.v, f.b) END)), ';' ORDER BY x.n, y.n)
  FROM unnest((SELECT all_of FROM v WHERE ty = f.a AND kind = CASE WHEN f.b = 'numeric'::regtype THEN 'of' ELSE 'one' END)) WITH ORDINALITY x(v, n),
   unnest(CASE f.n WHEN 1 THEN '{-}' ELSE (SELECT all_of FROM v WHERE ty = f.b AND kind = CASE WHEN f.b = 'numeric'::regtype THEN 'of' WHEN f.proname = 'numeric' THEN 'mod' ELSE 'by' END) END) WITH ORDINALITY y(v, n)
  WHERE f.n < 3) AS answers
 FROM f WHERE f.provolatile = 'i' AND f.proisstrict AND f.n < 3 AND NOT f.later
 UNION ALL SELECT f.*, NULL FROM f WHERE f.provolatile <> 'i' OR f.later OR f.n > 2 OR NOT f.proisstrict)
SELECT concat_ws('|', 'F', oid, proname, array_to_string(types, ' '), prorettype, n, provolatile, proisstrict,
 coalesce(answers, '-'))
FROM done ORDER BY oid;
WITH words AS (
 SELECT -1 AS m, w, n FROM unnest(ARRAY['0','-0','+7',' 12 ',E'\t5\n',E'\x0b5\x0c',E'\r5\r','- 5','--5','+-5','+','-','','  ','.','-.','1.','.5','+.5e1','.e1','1 2','007','1.5x','x1.5','-0.00',
  '1e3','1E+3','1e-3','1.50e1','1.5e5','1.500e-2','1e','1e+','1e-','1e 3','1e3.5','1ee3','1e03','1_000','1_000.000_1','1__0','_1','1_','1_.5','1._5','1.5_','1.5_0','1e1_0','1e_1','1e1_','1,5','0_1',
  'nan','NaN','NAN','+nan','-nan','nanx','na',' NaN ','nan nan','inf','Inf','+inf','-INF','infinity','Infinity','+Infinity','-iNfInItY','infinit','infinityx','in',' -infinity ','--inf','- inf',
  '1e131071','1e131072','-1e131072','1e131072x','0e131072','0e1000000','1e1073741823','1e1073741824','1e1073741824x','1e-1073741823','1e-1073741824','0e1073741824','1e99999999999999999999','1e-16383','1e-16384','0e-16383','0e-16384','1.5e-16383','15e-16384',
  '9223372036854775807','-9223372036854775808','9223372036854775808','-9223372036854775809','999999999999999999','1000000000000000000','0.999999999999999999','0.1234567890123456789','123456789012345678901234567890','00000000000000000000000000000000000001.50',
  '0.0000000000000000000000000000000000000000000000000001','0x','0x1','0X1F','-0x1f','+0xAbC','0x_1F','0x1_F','0x1__F','0x1F_','0x1.5','0xg','0x1g','0b101','0B1_01','0b2','0o17','-0O17','0o8','0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF','-0x8000000000000000','0x8000000000000000','0b','0o',
  '0x00000000000000000000000000000000000000001','1f','1d','abc','١',U&'\00a01','1e5 ','1..5','1.5.','0.','00.10','1e5x']) WITH ORDINALITY u(w, n)
), long(m, w, n) AS (VALUES (-1, repeat('0', 2000) || '1', 1), (-1, '1' || repeat('0', 2000), 2), (-1, '0.' || repeat('0', 2000) || '1', 3), (-1, repeat('9', 131072), 4), (-1, repeat('9', 131073), 5), (-1, '0.' || repeat('9', 16383), 6), (-1, '0.' || repeat('9', 16384), 7),
 (-1, repeat('1234567', 40) || '.' || repeat('7654321', 40), 8), (-1, '0x' || repeat('f', 300), 9), (-1, '0b' || repeat('10', 300), 10), (-1, '0o' || repeat('1234567', 30), 11), (-1, '1' || repeat('0', 3000) || 'e-3000', 12), (typmod(5, 2), '0.' || repeat('9', 16384), 13), (-1, repeat('12_34', 500), 14)
), fitted AS (SELECT m, w, row_number() OVER () AS n FROM unnest((SELECT all_of::int[] FROM v WHERE kind = 'mod')) m,
 unnest(ARRAY['0','1','-1.005','9.5','999.994','999.995','-999.995','0.00099949','0.0009995','99949','99950','99999949999','0.000009','1e17','999999999.9999999995','9999999999999999999','9999999999999999999.5','999999999999999.999995','1e-20000','1e999','1e1000','0.5e-1000','NaN','inf','-inf','x']) w)
SELECT concat_ws('|', 'I', m, runs(replace(replace(replace(replace(replace(w, E'\t', '\t'), E'\n', '\n'), E'\x0b', '\v'), E'\x0c', '\f'), E'\r', '\r')),
 replace(replace(replace(replace(replace(answer(format('SELECT numeric_in(%L, 0, %s)', w, m)), E'\t', '\t'), E'\n', '\n'), E'\x0b', '\v'), E'\x0c', '\f'), E'\r', '\r'))
FROM (SELECT m, w, n, 1 AS k FROM words UNION ALL SELECT m, w, n, 2 FROM long UNION ALL SELECT m, w, n, 3 FROM fitted) all_words ORDER BY k, n;
-- Numbers of pieces of eight digits, many of them at the ends of a limb.
DO $$ BEGIN PERFORM setseed(0.25); END $$;
CREATE FUNCTION piece() RETURNS text LANGUAGE sql VOLATILE AS $$ SELECT CASE WHEN random() < 0.5
 THEN (ARRAY['00000000','99999999','00000001','50000000','49999999','10000000','99990000','00009999'])[1 + floor(random() * 8)::int] ELSE lpad(floor(random() * 1e8)::text, 8, '0') END $$;
CREATE FUNCTION long_one(before int, after int) RETURNS numeric LANGUAGE plpgsql VOLATILE AS $$ DECLARE r text := ''; BEGIN
 FOR k IN 1..before LOOP r := r || piece(); END LOOP; r := substr(r, 1 + floor(random() * 8)::int) || '.';
 FOR k IN 1..after LOOP r := r || piece(); END LOOP; IF after > 0 THEN r := left(r, length(r) - floor(random() * 8)::int); END IF;
 RETURN (CASE WHEN random() < 0.4 THEN '-' ELSE '' END || r)::numeric; END $$;
CREATE TABLE l AS SELECT n, long_one(1 + floor(random() * 8)::int, floor(random() * 5)::int) AS a, long_one(floor(random() * 6)::int + 1, floor(random() * 5)::int) AS b FROM generate_series(1, 260) n;
UPDATE l SET a = trunc(a * b, 20) WHERE n % 5 = 0;
UPDATE l SET a = b + CASE WHEN n % 2 = 0 THEN 0 ELSE scale(b) * 1e-20 END WHERE n % 13 = 0;
-- Quotients that end with the 5 behind their last digit, short and long.
INSERT INTO l VALUES (261, 2999, 2097152), (262, -2999, 2097152), (263, 2999e20, 2097152e20), (264, 2999e20, -2097152e20);
-- A quotient's limb that is guessed 2 too great from the first limb alone.
INSERT INTO l VALUES (265, 49999996499999905000000449999999, 500000009999999950000000), (266, 4999999649999990500000044999999900000000, 500000009999999950000000), (267, -49999996499999905000000449999999, 500000009999999950000000.00000001);
-- Numbers that begin with a limb of 10000, of 1, or just below: PG 17's first digit of base 10,000 and its weight choose a quotient's scale.
INSERT INTO l SELECT 300 + row_number() OVER (), a, b FROM unnest('{1.0000000000000000000001,10000.0000000000000000001,-9999.9999999999999999999,1000000000000.00000000000000000005,0.00010000000000000000000001,0.00019999999999999999999999}'::numeric[]) a,
 unnest('{1.0000000000000000000003,10000.0000000000000000001,9999.9999999999999999997,1000000000000.00000000000000000001,-0.0001000000000000000000000001}'::numeric[]) b;
SELECT concat_ws('|', 'L', runs(a::text), runs(b::text), answer(format('SELECT %L::numeric + %L', a, b)), answer(format('SELECT %L::numeric - %L', a, b)), answer(format('SELECT %L::numeric * %L', a, b)),
 answer(format('SELECT %L::numeric / %L', a, b)), answer(format('SELECT %L::numeric %% %L', a, b)), answer(format('SELECT div(%L::numeric, %L)', a, b))) FROM l ORDER BY n;
CREATE FUNCTION all_of(w text) RETURNS text LANGUAGE sql AS $$ SELECT concat_ws('|', 'A', w, answer(format('SELECT sum(x::numeric) FROM unnest(string_to_array(%L, '' '', ''NULL'')) x', w)),
 answer(format('SELECT avg(x::numeric) FROM unnest(string_to_array(%L, '' '', ''NULL'')) x', w)), answer(format('SELECT min(x::numeric) FROM unnest(string_to_array(%L, '' '', ''NULL'')) x', w)), answer(format('SELECT max(x::numeric) FROM unnest(string_to_array(%L, '' '', ''NULL'')) x', w))) $$;
SELECT all_of(w) FROM unnest(ARRAY['1','0','0.00','1 2','1 2 4','1.0 1.00','-1 1','-1 1.000','1 NULL 2.5','NULL','NULL NULL','NaN 1','Infinity 1','Infinity -Infinity','-Infinity 1 -Infinity','Infinity NaN','1e131071 1e131071','9e131071 9e131071','9e131071 9e131071 -9e131071','1e-16383 1e131071',
 '1e-16383 -1e-16383','99999999 1','-99999999 -1','-99999999.99999999 -0.00000001','9999999999999999 1','100000000 -1','-100000000 1','1e40 -1e40 0.001','9223372036854775807 9223372036854775807 9223372036854775807','-9223372036854775808 -9223372036854775808','0.1 0.2 0.3','1 1 1 1 1 1 2',
 '10000 10000 10000','0.0001 0.0002','100000000000000000000.5 -100000000000000000000.25','1e-20 1','1 1e-9 1e-17 1e-25','-3 1e30 2']) WITH ORDINALITY u(w, n) ORDER BY n;
SELECT all_of((SELECT string_agg(long_one(floor(random() * 5)::int + 1, floor(random() * 4)::int)::text, ' ') FROM generate_series(1, 2 + n % 7))) FROM generate_series(1, 60) n;
