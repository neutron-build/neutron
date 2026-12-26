-- 17.11's answers for the functions that take or give a float4 or a float8, and for the hash functions of
-- the integers and the floats, recorded as pg17_float.txt: psql -X -At -f pg17_float.sql >pg17_float.txt.
-- V: the values of an argument. F: each function of pg_proc over bool, the integers and the floats that has
-- a float or is a hash function, with its answer for each combination of the values, the first argument's
-- slowest; '-' for those of card C-4b-F1c and the volatile ones. I: a word read as each type. O: a value
-- written with extra_float_digits from -15 to 3. S: a value of 17 (float4: 9) digits, and how it is written.
-- W: width_bucket.
\set VERBOSITY verbose
\set QUIET on
CREATE FUNCTION answer(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE x text; BEGIN EXECUTE q INTO x; RETURN CASE x WHEN 'true' THEN 't' WHEN 'false' THEN 'f' ELSE x END;
EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE || ' ' || SQLERRM; END $$;
CREATE TABLE v (kind text, ty regtype, all_of text[]);
INSERT INTO v VALUES
 ('of', 'int2', '{0,1,-1,182,32767,-32768}'),
 ('of', 'int4', '{0,1,-1,46341,2147483647,-2147483648}'),
 ('of', 'int8', '{0,1,-1,4294967296,-4294967297,9223372036854775807,-9223372036854775808}'),
 ('of', 'float4', '{0,-0,1,-1,1.5,0.1,16777216,3.4028235e38,-3.4028235e38,1e-45,1.1754944e-38,NaN,Infinity,-Infinity}'),
 ('of', 'float8', '{0,-0,1,-1,1.5,0.1,0.10000000149011612,16777217,1.7976931348623157e308,-1.7976931348623157e308,5e-324,2.2250738585072014e-308,NaN,Infinity,-Infinity}'),
 ('one', 'int2', '{0,1,-1,182,32767,-32768}'),
 ('one', 'int4', '{0,1,-1,16777216,16777217,16777219,-16777217,2147483647,-2147483648}'),
 ('one', 'int8', '{0,1,-1,16777217,9007199254740992,9007199254740993,9007199254740995,-9007199254740993,9223372036854775807,9223372036854775295,9223372036854775296,-9223372036854775808}'),
 ('one', 'float4', '{0,-0,0.5,-0.5,1.5,2.5,-2.5,0.49999997,32766.5,32767,32767.5,32768,-32768,-32768.5,-32768.504,-32769.5,2147483500,2147483600,-2147483600,-2147483900,9223371500000000000,9223372000000000000,-9223372000000000000,-9223373000000000000,8388609,0.1,3.4028235e38,-3.4028235e38,1e-45,-1e-45,1.1754944e-38,NaN,Infinity,-Infinity}'),
 ('one', 'float8', '{0,-0,0.5,-0.5,1.5,2.5,-2.5,0.49999999999999994,4503599627370497.5,32766.5,32767.49999,32767.5,32768,-32768.5,-32768.50001,-32769.5,2147483646.5,2147483647,2147483647.4999998,2147483647.5,2147483648,-2147483648.5,-2147483648.5000005,-2147483649.5,9223372036854774784,9223372036854775807,-9223372036854775808,-9223372036854777856,3.4028234663852886e38,3.4028235677973362e38,3.4028235677973366e38,-3.4028235677973366e38,1.401298464324817e-45,7.006492321624086e-46,7.006492321624085e-46,-7.006492321624085e-46,0.1,180,1e307,3.1e306,3.2e306,1.7976931348623157e308,-1.7976931348623157e308,5e-324,-5e-324,2.2250738585072014e-308,NaN,Infinity,-Infinity}');
SELECT 'V|' || kind || '|' || ty::oid || '|' || array_to_string(all_of, ' ') FROM v ORDER BY kind, ty::oid;
WITH f AS (
 SELECT p.oid, p.proname, p.pronargs AS n, p.proargtypes[0]::regtype AS a, p.proargtypes[1]::regtype AS b, p.proargtypes::oid[] AS types,
  p.prorettype, p.provolatile, p.proisstrict,
  p.proname IN ('acos', 'acosd', 'acosh', 'asin', 'asind', 'asinh', 'atan', 'atan2', 'atan2d', 'atand', 'atanh',
   'cbrt', 'dcbrt', 'cos', 'cosd', 'cosh', 'cot', 'cotd', 'dexp', 'exp', 'dlog1', 'dlog10', 'ln', 'log', 'log10',
   'dpow', 'pow', 'power', 'erf', 'erfc', 'sin', 'sind', 'sinh', 'tan', 'tand', 'tanh') AS later
 FROM pg_proc p
 WHERE p.pronamespace = 'pg_catalog'::regnamespace AND p.prokind = 'f' AND NOT p.proretset
  AND p.oid < 16384 AND p.proname !~ '^pg_' AND p.prorettype IN (16, 20, 21, 23, 700, 701)
  AND p.proargtypes::oid[] <@ '{16,20,21,23,700,701}'::oid[]
  AND (p.proname ~ '^hash(int|float)' OR p.prorettype IN (700, 701) OR p.proargtypes::oid[] && '{700,701}'::oid[])
), done AS (
 SELECT f.*, CASE f.n WHEN 0 THEN answer(format('SELECT %I()', f.proname)) ELSE (
  SELECT string_agg(answer(format('SELECT %I(%L::%s%s)', f.proname, x.v, f.a,
    CASE f.n WHEN 1 THEN '' ELSE format(', %L::%s', y.v, f.b) END)), ';' ORDER BY x.n, y.n)
  FROM unnest((SELECT all_of FROM v WHERE ty = f.a AND kind = CASE f.n WHEN 1 THEN 'one' ELSE 'of' END)) WITH ORDINALITY x(v, n),
   unnest(CASE f.n WHEN 1 THEN '{-}' ELSE (SELECT all_of FROM v WHERE ty = f.b AND kind = 'of') END) WITH ORDINALITY y(v, n)
  WHERE f.n < 3) END AS answers
 FROM f WHERE f.provolatile = 'i' AND NOT f.later
 UNION ALL SELECT f.*, NULL FROM f WHERE f.provolatile <> 'i' OR f.later)
SELECT concat_ws('|', 'F', oid, proname, array_to_string(types, ' '), prorettype, n, provolatile, proisstrict,
 coalesce(answers, '-'))
FROM done ORDER BY oid;
WITH RECURSIVE five(n, v) AS (SELECT 0, 1::numeric UNION ALL SELECT n + 1, v * 5 FROM five WHERE n < 1075),
 -- Halfway between two float8 in 768 digits, the even one above and below; between two float4 in 113.
 half(eight, below, four) AS (SELECT (18014398509481983 * a.v)::text, (18014398509481981 * a.v)::text, (33554431 * b.v)::text
  FROM five a, five b WHERE a.n = 1075 AND b.n = 150), words AS (
 SELECT w, n FROM unnest(ARRAY['0','-0','+7',' 12 ',E'\t5\n',E'\x0b5\x0c',E'\r5\r','- 5','--5','+-5','+','-','','  ','.','-.','1.','.5','+.5e1','.e1','1 2','007','1.5x','x1.5',
  '1e3','1E+3','1e-3','1e','1e+','1e-','1e 3','1e3.5','1ee3','1e03','1_000','1.5_0','1,5',
  'nan','NaN','NAN','+nan','-nan','nan(','nan()','nan(abc_1)','nan(a-b)','nanx','na',' NaN ','nan nan',
  'inf','Inf','+inf','-INF','infinity','Infinity','+Infinity','-iNfInItY','infinit','infinityx','in',' -infinity ','--inf',
  '1e400','-1e400','1e400x','1e400 x',' 1e400 ','1e-400','-1e-400','0e400','-0e-400','0e99999999999999999999','1e99999999999999999999','1e-99999999999999999999','0.0e-99999999999999999999x',
  '1e39','-1e39','1e38','1e-45','1e-46','7.0064923216240853e-46','7.0064923216240854e-46','7.0064923216240862e-46','3.4028235e38','3.4028235677973366e38','3.4028235677973365e38','3.40282357e38',
  '1.7976931348623157e308','1.7976931348623158e308','1.7976931348623159e308','1.797693134862315807e308','1.797693134862315808e308','5e-324','2.4703282292062327e-324','2.4703282292062328e-324','2e-324','2.2250738585072011e-308','2.2250738585072014e-308',
  '16777217','16777219','16777216.999999','16777217.000000000000000000000000000000001','9007199254740993','9007199254740992.999999999','9007199254740993.00000000000000000000000000000000000001','0.1','0.30000000000000004','0.299999999999999988897769753748434595763683319091796875',
  '1e23','8.5e22','123456789012345678901234567890','0.000000000000000000000000000000000000000000000000001e51',
  '0x','0x1','0X1F','-0x1.8','0x.8','0x.','0x1.','0x1p3','0x1P-3','0x1p','0x1p+','0x1p-','0x1.8p1x','0x1g','0x1e3','+0x1p+1','0x1p1024','0x1.fffffffffffffp1023','0x1.fffffffffffff7p1023','0x1.fffffffffffff8p1023','0x1.fffffep127','0x1.ffffffp127','0x1.fffffefffffffp127','0x1p128',
  '0x1p-1074','0x1p-1075','0x1.8p-1075','0x1.00000000000001p-1075','0x1p-1076','0x1p-149','0x1p-150','0x1.8p-150','0x1.000001p0','0x1.000003p0','0x1.00000100000000000000000001p0','0x1.00000000000008p0','0x1.00000000000018p0','0x1.000000000000080000000000000000001p0','0x0p99999','0x1p99999999999999999999','0x1p-99999999999999999999','0x00000000000000000000000000000001','0x123456789abcdef0123456789',
  '0x0.00000000000000000000000000000001p128','0b1','0o7','1f','1d','1.5L','abc','١',U&'\00a01','1e5 ',U&'1\00a0','e5','E','0x1.8p1.5','1..5','1.5.','0.','-.0','00.10'])
 WITH ORDINALITY u(w, n)), long(w, n) AS (SELECT w, n FROM half, LATERAL (VALUES
 (1, repeat('0', 800) || '1'), (2, '1' || repeat('0', 400)), (3, '0.' || repeat('0', 400) || '1'), (4, '0.' || repeat('0', 400) || '1e401'), (5, '1' || repeat('0', 400) || 'e-400'),
 (6, '9007199254740993.' || repeat('0', 900)), (7, '9007199254740993.' || repeat('0', 900) || '1'), (8, '16777217.' || repeat('0', 900) || '1'), (9, '0x1.00000000000008' || repeat('0', 900) || '1p0'),
 (10, '1e' || repeat('0', 400) || '5'), (11, repeat('9', 309)), (12, repeat('1', 900) || 'e-899'),
 (13, eight || 'e-1075'), (14, eight || '0e-1076'), (15, eight || '1e-1076'), (16, below || 'e-1075'), (17, below || repeat('0', 900) || '1e-1976'),
 (18, substr(below, 1, 767) || '4' || repeat('9', 40) || 'e-1115'), (19, '0.' || repeat('0', 900) || eight || 'e593'), (20, '-0.' || repeat('0', 900) || below || '1e593'),
 (21, four || 'e-150'), (22, four || repeat('0', 900) || '1e-1051'), (23, '0.' || repeat('0', 900) || four || 'e863')) all_long(w, n))
SELECT concat_ws('|', 'I', ty::oid, replace(replace(replace(replace(replace(w, E'\t', '\t'), E'\n', '\n'), E'\x0b', '\v'), E'\x0c', '\f'), E'\r', '\r'),
 replace(replace(replace(replace(replace(answer(format('SELECT %L::%s', w, ty)), E'\t', '\t'), E'\n', '\n'), E'\x0b', '\v'), E'\x0c', '\f'), E'\r', '\r'))
FROM (SELECT w, n FROM words UNION ALL SELECT n, 1000 + w FROM long) all_words, unnest('{float4,float8}'::regtype[]) t(ty) ORDER BY ty::oid, n;
CREATE FUNCTION written(v text, ty regtype) RETURNS text LANGUAGE plpgsql AS $$
DECLARE x text; r text := ''; BEGIN
 FOR d IN -15..3 LOOP PERFORM set_config('extra_float_digits', d::text, false); EXECUTE format('SELECT %L::%s', v, ty) INTO x; r := r || ';' || x; END LOOP;
 PERFORM set_config('extra_float_digits', '1', false); RETURN substr(r, 2); END $$;
SELECT concat_ws('|', 'O', ty::oid, v, written(v, ty))
FROM unnest(ARRAY['0','-0','1','-1.5','0.1','0.30000000000000004','2.5','0.25','0.125','12345678','123456.789','999999.5','99999.95','0.0001','0.00001234567','0.000099999','1e15','123456789012345','999999999999999.9','1e14','1e-5','NaN','Infinity','-Infinity','3.4028235e38','1e-45','1.1754944e-38','16777216','8388608.5','1048576.5','1e22','1e23','9.5','99.5','0.95']) WITH ORDINALITY u(v, n), unnest('{float4,float8}'::regtype[]) t(ty) ORDER BY ty::oid, n;
SELECT concat_ws('|', 'O', 701, v, written(v, 'float8'))
FROM unnest(ARRAY['1.7976931348623157e308','5e-324','2.2250738585072014e-308','4.35','1.005','1e100','123456789012345678','4503599627370497.5','2251799813685248.25','0.00012345678901234567']) WITH ORDINALITY u(v, n) ORDER BY n;
-- Halfway between two of its neighbours' texts, powers of two and ten, whole numbers near 2^53 and 2^24.
CREATE FUNCTION whole(v numeric, digits int) RETURNS text LANGUAGE sql AS $$ SELECT ltrim(to_char(v, '9.' || repeat('0', digits - 1) || 'EEEE')) $$;
CREATE TABLE s (ty regtype, v text);
INSERT INTO s SELECT 'float8', whole(power(2::numeric, n), 17) FROM generate_series(0, 1023, 11) n;
INSERT INTO s SELECT 'float8', whole(1 / power(2::numeric, n), 17) FROM generate_series(1, 200, 3) n;
INSERT INTO s SELECT 'float8', '1e' || n FROM generate_series(-30, 40) n;
INSERT INTO s SELECT 'float8', whole((9007199254740992 + 2 * k) * power(2::numeric, j) , 17) FROM generate_series(0, 3) k, generate_series(0, 24, 3) j;
INSERT INTO s SELECT 'float8', (d * power(10::numeric, e))::text FROM unnest(ARRAY[1,2,3,5,7,9,11,13,37,99]) d, generate_series(15, 25) e;
INSERT INTO s SELECT 'float8', (15232435994323112 + 2 * n)::numeric / 100 FROM generate_series(0, 40) n;
INSERT INTO s SELECT 'float8', (90134870740790624 + 4 * n)::numeric / 100000 FROM generate_series(0, 40) n;
INSERT INTO s SELECT 'float4', whole(power(2::numeric, n), 9) FROM generate_series(0, 127, 3) n;
INSERT INTO s SELECT 'float4', whole(1 / power(2::numeric, n), 9) FROM generate_series(1, 120, 3) n;
INSERT INTO s SELECT 'float4', '1e' || n FROM generate_series(-20, 38) n;
INSERT INTO s SELECT 'float4', (d * power(10::numeric, e))::text FROM unnest(ARRAY[1,2,3,5,7,9,11,13,37,99]) d, generate_series(6, 14) e;
INSERT INTO s SELECT 'float4', (16777216 + 2 * k)::text FROM generate_series(0, 12) k;
SELECT 'S|' || ty::oid || '|' || v || '|' || CASE ty WHEN 'float4'::regtype THEN v::float4::text ELSE v::float8::text END FROM (SELECT DISTINCT ty, v FROM s) d ORDER BY ty::oid, v COLLATE "C";
SELECT concat_ws('|', 'W', concat_ws(' ', x, a, b, n), answer(format('SELECT width_bucket(%L::float8, %L::float8, %L::float8, %s)', x, a, b, n)))
FROM unnest(ARRAY['-1','0','3.5','5','9.999999999999998','10','Infinity','-Infinity','NaN']) WITH ORDINALITY u(x, i),
 (VALUES ('0','10',4,1), ('10','0',4,2), ('0','10',2147483647,3), ('10','0',2147483647,4), ('-1.7976931348623157e308','1.7976931348623157e308',3,5), ('1.7976931348623157e308','-1.7976931348623157e308',3,6),
  ('0','0',4,7), ('NaN','1',4,8), ('0','NaN',4,9), ('0','Infinity',4,10), ('-Infinity','0',4,11), ('0','10',0,12), ('0','10',-1,13), ('0','NaN',0,14), ('0','1e-320',7,15), ('-1','1e-17',4,16)) r(a, b, n, j) ORDER BY j, i;
