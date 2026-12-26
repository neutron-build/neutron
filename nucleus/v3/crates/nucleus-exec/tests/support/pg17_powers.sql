-- 17.11's answers for the numeric functions of card C-4b-F2b, recorded as pg17_powers.txt: psql -X -At -f pg17_powers.sql >pg17_powers.txt.
-- G: a function of pg_proc (one that has another's kernel is asked less), the values of each argument after '~', and its answer for each combination, the first
-- argument's slowest. P: two numbers, and what sqrt, exp, ln, log and hash_numeric make of the first and log, power, gcd,
-- lcm of both, and hash_numeric_extended of the first with the row's number, which is the last. All are written as pg17_numeric.sql says: {0*20} is 20 zeros in a row, and a long answer
-- is its first 100 letters, its last 100, and how often it has each digit.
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
DECLARE x text; d text; BEGIN EXECUTE q INTO x; RETURN coalesce(short(x), 'NULL');
EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS d = PG_EXCEPTION_DETAIL;
 RETURN short(SQLSTATE || ' ' || SQLERRM || CASE d WHEN '' THEN '' ELSE ' / ' || d END); END $$;
CREATE TABLE v (kind text, place int, all_of text);
INSERT INTO v VALUES
 ('one', 1, '0 0.00 1 1.00 -1 -0.5 0.5 2 3 4 10 100 1000 10000 65536 0.1 0.01 0.0001 0.9 0.90000000000001 0.8999999 0.91 1.1 1.0999999 1.1000000000001 1.10001 1.2 1.0000000001 0.9999999999999999999 '
  || '1.{0*99}1 1.{0*999}1 1.{0*16382}1 0.{9*2000} 2.718281828459045 22026 22027 22026.4657 0.367879441 0.36787943 0.36787945 9.9999999999999999 0.00999 0.0100001 -0.01 -0.02 5999.9 5999.999999 6000 -5999.9 -6000 -2302.5 -2302.6 36.8 36.9 '
  || '9223372036854775807 -9223372036854775808 9223372036854775808 99999999.99999999 100000000 10000000000000000 99999999999999999999.99999 -123456789012345678901234567890.12345 152399025 152399024.99 0.000000012345 1e40 1e-20 1e301 1e-301 2.{0*999}0 2.{0*1500}1 '
  || '1234567890.12345678901234567890123456789012345678901234567890123456789 1e20001 {9*131072} 1e-16383 1e-8191 2.5e-1000 NaN Infinity -Infinity'),
 ('power', 1, '0 0.00 1 1.00 -1 2 -2 -3.000 10 100 0.1 -0.5 0.3333 1.5 1.0000001 1.01 0.99 0.9999999999999998 9999999999999998 1000000000000001 99.99999999999998 99999.99999 123456789.123 1e10 1e131071 1e-16383 NaN Infinity -Infinity'),
 ('thin', 1, '1.{0*16382}1'),
 ('thin', 2, '0.5 5 -0.25'),
 ('power', 2, '0 0.00 1 1.0 1.000000000000000001 -1 -1.00 2 -2 3 -3 3.00 4 5 7 16 -16 0.5 -0.5 1.5 2.5 -7.25 0.3333333333333333333333 100 -100 999 1000 -1000 1001 -1001 1002 -1002 2147483647 -2147483648 2147483648 -2147483649 30000000001 1e30 -1e30 10001e8 1e-16383 0.{0*100}1 NaN Infinity -Infinity'),
 ('far', 1, '10 0.1'),
 ('far', 2, '131071 131072 131073 -131073'),
 ('long', 1, '2 100.5'),
 ('long', 2, '1300 13107'),
 ('near', 1, '494.444610115883 5379.838403443687 1105.295141126022 690.694049210208 9326033.46883220'),
 ('near', 2, '-85 -26 -92 -56 -33'),
 ('square', 1, '7777.{7*763}{5*237} 7777.{7*743}{4*257} 3333.{7*673}{5*327} 9999.{7*553}{9*447}'),
 ('square', 2, '2'),
 ('small', 1, '2 0.5'),
 ('small', 2, '3322 -3322'),
 ('short', 1, '0 1 -1 2 0.5 10 1234.5678 1e40 NaN Infinity -Infinity'),
 ('short', 2, '0 1 -1 2 0.5 10 1234.5678 1e40 NaN Infinity -Infinity'),
 ('log', 1, '0 -1 1 1.00 2 10 10.000 0.1 0.5 1.5 1.0000001 0.9999999999999998 1e10 1e-300 1e131071 1.{0*300}1 NaN Infinity -Infinity'),
 ('log', 2, '0.00 -2.5 1 1.000 2 3 0.5 10 100 1000 0.001 0.9 1.1 1.0000000000000001 1e40 1e-20 1234567890.123456789 1e131071 1e-301 1.{0*200}1 5.{0*300}7 NaN Infinity -Infinity'),
 ('gcd', 1, '0 0.00 1 -1 1.00 6 -4 0.6 0.45 12.5 9223372036854775807 -9223372036854775808 1e18 1e40 1e-20 1e-16383 9e131071 462068072803536855906378252728602401551 -46206807280353.6855906378252728 200000000000000000000000000000000 3e25 NaN Infinity -Infinity'),
 ('gcd', 2, '0 0.00 1 -1 1.00 6 -4 0.6 0.45 12.5 9223372036854775807 -9223372036854775808 1e18 1e40 1e-20 1e-16383 9e131071 462068072803536855906378252728602401551 -46206807280353.6855906378252728 200000000000000000000000000000000 3e25 NaN Infinity -Infinity'),
 ('bucket', 1, '0 0.00 1 -1 5.35 10 9.999999999999999999999999 9.9999999999999999999999999999999999999999 10.0000001 3.3333333333333333333333333 3.3333333333333333333333334 6.6666666666666667 -1e40 1e40 1e-16383 NaN Infinity -Infinity'),
 ('bucket', 2, '0 0.024 10 -5.5 1e30 NaN -Infinity'),
 ('bucket', 3, '10 10.06 0 0.00 5 1e131071 -1e-5 NaN Infinity'),
 ('bucket', 4, '1 3 5 0 -1 2147483647'),
 ('factorial', 1, '-9223372036854775808 -1 0 1 2 5 12 13 14 19 20 21 25 33 34 35 36 37 100 1000 3000 32177 32178 4294967296 9223372036854775807'),
 ('seeds', 2, '0 1 -1 9223372036854775807 -9223372036854775808 4294967296 12345678901');
-- 'square': squares whose last digit depends on how many digits a product is computed to. 'small': half a unit of the last place and more is not 0.
-- 'near': powers whose length is so near to a whole number that the last bit of the library's log10 decides it.
CREATE FUNCTION whole(x text) RETURNS text LANGUAGE sql IMMUTABLE AS $$
 SELECT CASE WHEN x !~ '\{' THEN x ELSE (SELECT string_agg(coalesce(repeat(m[2], m[3]::int), m[4]), '' ORDER BY n) FROM regexp_matches(x, '(\{(\d)\*(\d+)\})|([^{]+)', 'g') WITH ORDINALITY t(m, n)) END $$;
WITH f AS (
 SELECT p.oid, p.proname, p.pronargs AS n, p.proargtypes::oid[] AS types, p.prorettype, p.provolatile, p.proisstrict,
  unnest(CASE WHEN p.proname IN ('pow', 'numeric_power', 'numeric_log', 'numeric_sqrt', 'numeric_exp', 'numeric_ln') THEN '{short}'::text[] WHEN p.proname = 'power' THEN '{power,far,near,thin,long,square,small}' WHEN p.proname = 'log' AND p.pronargs = 2 THEN '{log}'
   WHEN p.proname IN ('gcd', 'lcm') THEN '{gcd}' WHEN p.proname = 'width_bucket' THEN '{bucket}' WHEN p.proname = 'factorial' THEN '{factorial}' ELSE '{one}' END) AS kind
 FROM pg_proc p
 WHERE p.pronamespace = 'pg_catalog'::regnamespace AND p.oid < 16384 AND (p.prorettype = 1700 OR p.proargtypes::oid[] && '{1700}'::oid[])
  AND p.proname IN ('log10', 'sqrt', 'numeric_sqrt', 'exp', 'numeric_exp', 'ln', 'numeric_ln', 'log', 'numeric_log', 'pow', 'power', 'numeric_power',
   'factorial', 'gcd', 'lcm', 'width_bucket', 'hash_numeric', 'hash_numeric_extended')
), a AS (SELECT f.*, x.lists FROM f, LATERAL (SELECT array_agg((SELECT all_of FROM v WHERE place = i AND kind = CASE WHEN f.proname = 'hash_numeric_extended' AND i = 2 THEN 'seeds' ELSE f.kind END) ORDER BY i) FROM generate_series(1, f.n) i) x(lists))
SELECT concat_ws('|', 'G', oid, proname, array_to_string(types, ' '), prorettype, n, provolatile, proisstrict, array_to_string(lists, '~'), (
  SELECT string_agg(answer(format('SELECT pg_catalog.%I(%s)', a.proname, concat_ws(', ', format('%L::%s', whole(x1.w), a.types[0]::regtype), CASE WHEN a.n > 1 THEN format('%L::%s', whole(x2.w), a.types[1]::regtype) END,
    CASE WHEN a.n > 2 THEN format('%L::%s', whole(x3.w), a.types[2]::regtype) END, CASE WHEN a.n > 3 THEN format('%L::%s', whole(x4.w), a.types[3]::regtype) END))), ';' ORDER BY x1.o, x2.o, x3.o, x4.o)
  FROM unnest(string_to_array(a.lists[1], ' ')) WITH ORDINALITY x1(w, o), unnest(string_to_array(coalesce(a.lists[2], '-'), ' ')) WITH ORDINALITY x2(w, o),
   unnest(string_to_array(coalesce(a.lists[3], '-'), ' ')) WITH ORDINALITY x3(w, o), unnest(string_to_array(coalesce(a.lists[4], '-'), ' ')) WITH ORDINALITY x4(w, o)))
FROM a ORDER BY oid, kind;
\if :{?seed}
\else
 \set seed 0.5
 \set many 300
\endif
SELECT setseed(:seed) \g /dev/null
CREATE FUNCTION pieces(most int) RETURNS text LANGUAGE sql VOLATILE AS $$ SELECT string_agg(CASE WHEN r < 0.15 THEN '0000' WHEN r < 0.3 THEN '9999' WHEN r < 0.35 THEN '5000' WHEN r < 0.4 THEN '0001' ELSE lpad(floor(random() * 9999)::text, 4, '0') END, '')
 FROM (SELECT random() AS r FROM generate_series(1, 1 + floor(random() * most)::int)) t $$;
CREATE FUNCTION number(most int, k float8) RETURNS numeric LANGUAGE sql VOLATILE AS $$ SELECT (CASE
  WHEN k < 0.2 THEN (1 + floor(random() * 100))::text
  WHEN k < 0.4 THEN left(pieces(most), 1 + floor(random() * 20)::int) || '.' || left(pieces(most), floor(random() * 30)::int)
  WHEN k < 0.5 THEN '1.' || repeat('0', floor(random() * 30)::int) || pieces(most)
  WHEN k < 0.6 THEN '0.' || repeat('9', floor(random() * 30)::int) || pieces(most)
  WHEN k < 0.7 THEN '0.' || repeat('0', floor(random() * 30)::int) || pieces(most)
  WHEN k < 0.8 THEN left(pieces(most), 5) || 'e' || floor(random() * 600 - 300)::text
  ELSE pieces(most) || '.' || pieces(most) END)::numeric $$;
CREATE TABLE p AS SELECT n, number(CASE WHEN n % 10 = 0 THEN 60 ELSE 6 END, random()) AS a, number(CASE WHEN n % 15 = 0 THEN 40 ELSE 5 END, random()) AS b FROM generate_series(1, :many) n;
UPDATE p SET b = CASE n % 3 WHEN 0 THEN floor(random() * 400 - 200) WHEN 1 THEN round((random() * 40 - 20)::numeric, floor(random() * 12)::int) ELSE b END;
UPDATE p SET a = a * b, b = CASE n % 8 WHEN 0 THEN a * 6 ELSE b END WHERE n % 4 = 0;
SELECT concat_ws('|', 'P', runs(a::text), runs(b::text), answer(format('SELECT sqrt(%L::numeric)', a)), answer(format('SELECT exp(%L::numeric)', a)), answer(format('SELECT exp(%L::numeric)', b)), answer(format('SELECT ln(%L::numeric)', a)), answer(format('SELECT log(%L::numeric)', a)),
 hash_numeric(a), answer(format('SELECT log(%L::numeric, %L)', a, b)), answer(format('SELECT power(%L::numeric, %L)', a, b)), answer(format('SELECT gcd(%L::numeric, %L)', a, b)), answer(format('SELECT lcm(%L::numeric, %L)', a, b)), hash_numeric_extended(a, n), n) FROM p ORDER BY n;
