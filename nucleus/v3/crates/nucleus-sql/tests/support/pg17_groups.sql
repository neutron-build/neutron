-- Card C-4e-1: whole statements with GROUP BY, aggregates and HAVING, as PostgreSQL 17.11 (docker.io/library/postgres:17@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3)
-- answers them, with its calls and its errors: psql -X -At -e -f pg17_groups.sql > pg17_groups.out 2>&1.
-- The groups come out of a hash table, for a sort evaluates the keys of all rows first. Their order is its own.
\set VERBOSITY verbose
\pset null NULL
SET plan_cache_mode = force_generic_plan;
SET enable_sort = off;
SET enable_presorted_aggregate = off;
CREATE TABLE z(id int, a int, b int, s text);
INSERT INTO z VALUES (1,1,1,'1'),(2,1,0,'x'),(3,0,1,'3'),(4,NULL,0,'4'),(5,0,0,'y');
CREATE FUNCTION e(t text, x int) RETURNS int VOLATILE COST 1 LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '% %', t, x; RETURN x; END $$;
CREATE FUNCTION es(t text, x int) RETURNS int STRICT VOLATILE COST 1 LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '% %', t, x; RETURN x; END $$;
CREATE FUNCTION eb(t text, x bool) RETURNS bool VOLATILE COST 1 LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '% %', t, x; RETURN x; END $$;
VACUUM ANALYZE z;
-- No row, with GROUP BY and without.
SELECT count(*), count(a), sum(a), avg(a), min(a), max(a), min(s), max(s) FROM z;
SELECT count(*), count(a), sum(a), avg(a), min(a), max(a), bool_and(a > 0), bool_or(a > 0) FROM z WHERE id > 9;
SELECT count(*), count(a), sum(a), avg(a) FROM z WHERE id > 9 GROUP BY b;
SELECT count(*), sum(a) FROM z WHERE a IS NULL;
SELECT 7 FROM z WHERE id > 9 HAVING true;
SELECT count(*), sum(3), avg(3), max('x') HAVING true;
SELECT 7 FROM z GROUP BY a;
-- NULL is a group.
SELECT a, count(*), count(a), sum(b), avg(id), min(s), max(s) FROM z GROUP BY a;
SELECT a, b, count(*), max(id) FROM z GROUP BY a, b;
SELECT s, count(*) FROM z GROUP BY s;
SELECT a IS NULL, count(*), bool_and(b = 0), bool_or(b = 1), every(id > 3) FROM z GROUP BY a IS NULL;
-- What is a key is read from the group, wherever it stands; its parts are not.
SELECT a + 1, (a + 1) * 2, count(*) FROM z GROUP BY a + 1;
SELECT a + 1, a * 2 FROM z GROUP BY a;
SELECT a + b, count(*), a + b + max(id) FROM z GROUP BY 1, a, b;
SELECT count(*), 5 - a FROM z GROUP BY 2;
SELECT a BETWEEN 0 AND 0, CASE a WHEN 1 THEN 'one' WHEN 0 THEN 'none' END, count(*) FROM z GROUP BY a;
SELECT a + 1 BETWEEN 1 AND 1, NOT a + 1 BETWEEN 2 AND 1, count(*) FROM z GROUP BY a + 1;
SELECT a BETWEEN 0 AND 0, count(*) FROM z GROUP BY a BETWEEN 0 AND 0;
SELECT count(*) FROM z GROUP BY a, a, a + 0;
SELECT 'k', count(*) FROM z GROUP BY 1;
SELECT x, n FROM (SELECT 1 + 1 AS x, count(*) AS n FROM z GROUP BY 1 + 1) v WHERE 1 + 1 > 0;
SELECT 1 + 1, x, n FROM (SELECT a AS x, max(id) AS n FROM z GROUP BY a) v;
SELECT x, count(*), sum(n), avg(n), max(n) FROM (SELECT b AS x, count(*) AS n FROM z GROUP BY a, b) v GROUP BY x;
SELECT max(n), min(x) FROM (SELECT max(id) AS n, min(s) AS x FROM z GROUP BY a) v;
SELECT max(1 / b) FROM (SELECT b, min(id) AS x FROM z GROUP BY b) v WHERE x < 2;
-- Aggregates within expressions, and one that is written twice.
SELECT CASE WHEN max(a) > 0 THEN min(s) ELSE max(s) END, max(id) - min(id), 0 - max(b), max(id + b) FROM z;
SELECT a, max(id) - min(id), max(id) - 1 FROM z GROUP BY a HAVING max(id) > 2;
SELECT max(id) FROM z GROUP BY a HAVING a = 0;
SELECT a FROM z GROUP BY a HAVING min(id) = 1 AND max(id) = 2;
SELECT count(*) FROM z HAVING max(a) = 0;
SELECT count(*) FROM z GROUP BY b HAVING bool_or(a IS NULL);
SELECT count(DISTINCT a), sum(DISTINCT a), avg(DISTINCT b), count(DISTINCT s), max(DISTINCT id), count(a), count(DISTINCT a + b) FROM z;
SELECT b, count(DISTINCT a), sum(DISTINCT a), sum(a), count(DISTINCT 7), sum(DISTINCT id / 2) FROM z GROUP BY b;
SELECT bool_and(a > 0), bool_or(a > 0), every(b >= 0), bool_and(a = 9), bool_and(NULL), min(NULL::int) FROM z;
-- The calls come row by row, a row's keys first, then each aggregate's argument in the order of the select list and HAVING.
SELECT sum(e('X', a)), sum(e('Y', b)) FROM z;
SELECT max(e('X', a)), e('K', b * 0) FROM z GROUP BY 2 HAVING eb('H', min(e('M', id)) = 1);
SELECT count(es('X', a)) FROM z GROUP BY es('K', 0), es('L', 1);
SELECT sum(e('X', a)), sum(e('X', a)) FROM z;
SELECT max(id + 1), e('P', max(id + 1)) FROM z;
SELECT e('P', max(b)), e('Q', min(b)) FROM z HAVING eb('H', max(b) = 1);
SELECT e('P', max(b)) FROM z HAVING eb('H', max(b) = 0);
SELECT e('P', max(b)) FROM z HAVING eb('H', false);
SELECT max(e('P', a)) + max(e('Q', b)), min(e('R', id)) FROM z;
SELECT a, count(*) FROM z GROUP BY a HAVING eb('H', true);
SELECT a, count(*) FROM z GROUP BY a HAVING eb('H', false);
SELECT e('P', max(b)) FROM z HAVING eb('H', true) AND eb('I', NULL) AND eb('J', true);
SELECT sum(e('X', a)) FROM z LIMIT 0;
SELECT max(e('X', a)) FROM (SELECT a FROM z LIMIT 2) v;
-- The errors.
SELECT sum(10 / b) FROM z;
SELECT count(10 / b), a FROM z GROUP BY a;
SELECT sum(10 / b) FROM z WHERE b > 0;
SELECT count(*) FROM z GROUP BY 10 / b;
SELECT max(e('X', a)), max(e('Y', 10 / b)) FROM z;
SELECT 10 / min(b) FROM z;
SELECT 10 / max(a), max(id) FROM z WHERE id < 3 GROUP BY b;
SELECT max(id) FROM z HAVING 10 / min(b) > 0;
SELECT max(2147483647 + a) FROM z;
SELECT sum(1 / b) FROM (SELECT b FROM z LIMIT 1) v;
-- A HAVING that reads no group is asked once, before a row; one with a parameter is no constant to the planner.
PREPARE g1(int, int, int) AS SELECT sum(e('X', a)) FROM z HAVING 1 / $1 > 0;
EXECUTE g1(1, 0, 0);
EXECUTE g1(2, 0, 0);
EXECUTE g1(0, 0, 0);
PREPARE g2(int, int, int) AS SELECT $1, count(*), max(id + $2) FROM z GROUP BY 1;
EXECUTE g2(5, 1, 0);
EXECUTE g2(NULL, NULL, 0);
PREPARE g3(int, int, int) AS SELECT a + $1, count(*) FROM z WHERE id < $2 GROUP BY a + $1 HAVING max(b) = $3;
EXECUTE g3(5, 9, 1);
EXECUTE g3(5, 9, 0);
EXECUTE g3(5, 0, 1);
EXECUTE g3(NULL, 9, 1);
PREPARE g4(int, int, int) AS SELECT count(*) FROM z GROUP BY $1 + 0 HAVING $1 + 0 = $2;
EXECUTE g4(1, 1, 0);
EXECUTE g4(1, 2, 0);
-- Over joins: each kind, a merged column as a key and as an argument, an empty side.
SELECT l.a, count(*), count(r.id), sum(r.id), min(r.s) FROM z l JOIN z r ON l.a = r.b GROUP BY l.a;
SELECT r.a, l.b, count(DISTINCT l.id), avg(DISTINCT r.id), max(l.s) FROM z l JOIN z r ON l.id = r.id + 1 GROUP BY r.a, l.b;
SELECT id, count(*), max(l.a), max(r.a) FROM z l JOIN (SELECT id + 2 AS id, a FROM z) r USING (id) GROUP BY id;
SELECT id, count(l.a), sum(id) FROM z l JOIN (SELECT (id + 2)::bigint AS id, a FROM z) r USING (id) GROUP BY id;
SELECT count(id), sum(id), avg(DISTINCT id), min(id), max(id), count(*) FROM z l JOIN (SELECT (id + 2)::bigint AS id, a FROM z) r USING (id);
SELECT a, count(*), sum(DISTINCT l.b) FROM z l JOIN z r USING (a) GROUP BY a HAVING max(r.id) > 2;
SELECT a, count(*), count(l.id), sum(r.b) FROM z l JOIN (SELECT id, a, b, s FROM z WHERE id > 9) r USING (a) GROUP BY a;
SELECT a, count(*), count(l.id), sum(r.b) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l JOIN z r USING (a) GROUP BY a;
SELECT count(*), sum(a), max(l.s), bool_and(r.b = 0) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l JOIN z r USING (a);
SELECT count(*), sum(a), max(l.s) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l JOIN (SELECT id, a, b, s FROM z WHERE id > 9) r USING (a);
SELECT a + 1, a, max(l.id + r.id) FROM z l JOIN z r USING (a) WHERE l.b = 0 GROUP BY a;
SELECT l.a, count(*), count(r.id), sum(r.id), min(r.s) FROM z l LEFT JOIN z r ON l.a = r.b GROUP BY l.a;
SELECT r.a, l.b, count(DISTINCT l.id), avg(DISTINCT r.id), max(l.s) FROM z l LEFT JOIN z r ON l.id = r.id + 1 GROUP BY r.a, l.b;
SELECT id, count(*), max(l.a), max(r.a) FROM z l LEFT JOIN (SELECT id + 2 AS id, a FROM z) r USING (id) GROUP BY id;
SELECT id, count(l.a), sum(id) FROM z l LEFT JOIN (SELECT (id + 2)::bigint AS id, a FROM z) r USING (id) GROUP BY id;
SELECT count(id), sum(id), avg(DISTINCT id), min(id), max(id), count(*) FROM z l LEFT JOIN (SELECT (id + 2)::bigint AS id, a FROM z) r USING (id);
SELECT a, count(*), sum(DISTINCT l.b) FROM z l LEFT JOIN z r USING (a) GROUP BY a HAVING max(r.id) > 2;
SELECT a, count(*), count(l.id), sum(r.b) FROM z l LEFT JOIN (SELECT id, a, b, s FROM z WHERE id > 9) r USING (a) GROUP BY a;
SELECT a, count(*), count(l.id), sum(r.b) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l LEFT JOIN z r USING (a) GROUP BY a;
SELECT count(*), sum(a), max(l.s), bool_and(r.b = 0) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l LEFT JOIN z r USING (a);
SELECT count(*), sum(a), max(l.s) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l LEFT JOIN (SELECT id, a, b, s FROM z WHERE id > 9) r USING (a);
SELECT a + 1, a, max(l.id + r.id) FROM z l LEFT JOIN z r USING (a) WHERE l.b = 0 GROUP BY a;
SELECT l.a, count(*), count(r.id), sum(r.id), min(r.s) FROM z l RIGHT JOIN z r ON l.a = r.b GROUP BY l.a;
SELECT r.a, l.b, count(DISTINCT l.id), avg(DISTINCT r.id), max(l.s) FROM z l RIGHT JOIN z r ON l.id = r.id + 1 GROUP BY r.a, l.b;
SELECT id, count(*), max(l.a), max(r.a) FROM z l RIGHT JOIN (SELECT id + 2 AS id, a FROM z) r USING (id) GROUP BY id;
SELECT id, count(l.a), sum(id) FROM z l RIGHT JOIN (SELECT (id + 2)::bigint AS id, a FROM z) r USING (id) GROUP BY id;
SELECT count(id), sum(id), avg(DISTINCT id), min(id), max(id), count(*) FROM z l RIGHT JOIN (SELECT (id + 2)::bigint AS id, a FROM z) r USING (id);
SELECT a, count(*), sum(DISTINCT l.b) FROM z l RIGHT JOIN z r USING (a) GROUP BY a HAVING max(r.id) > 2;
SELECT a, count(*), count(l.id), sum(r.b) FROM z l RIGHT JOIN (SELECT id, a, b, s FROM z WHERE id > 9) r USING (a) GROUP BY a;
SELECT a, count(*), count(l.id), sum(r.b) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l RIGHT JOIN z r USING (a) GROUP BY a;
SELECT count(*), sum(a), max(l.s), bool_and(r.b = 0) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l RIGHT JOIN z r USING (a);
SELECT count(*), sum(a), max(l.s) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l RIGHT JOIN (SELECT id, a, b, s FROM z WHERE id > 9) r USING (a);
SELECT a + 1, a, max(l.id + r.id) FROM z l RIGHT JOIN z r USING (a) WHERE l.b = 0 GROUP BY a;
SELECT l.a, count(*), count(r.id), sum(r.id), min(r.s) FROM z l FULL JOIN z r ON l.a = r.b GROUP BY l.a;
SELECT r.a, l.b, count(DISTINCT l.id), avg(DISTINCT r.id), max(l.s) FROM z l FULL JOIN z r ON l.id = r.id + 1 GROUP BY r.a, l.b;
SELECT id, count(*), max(l.a), max(r.a) FROM z l FULL JOIN (SELECT id + 2 AS id, a FROM z) r USING (id) GROUP BY id;
SELECT id, count(l.a), sum(id) FROM z l FULL JOIN (SELECT (id + 2)::bigint AS id, a FROM z) r USING (id) GROUP BY id;
SELECT count(id), sum(id), avg(DISTINCT id), min(id), max(id), count(*) FROM z l FULL JOIN (SELECT (id + 2)::bigint AS id, a FROM z) r USING (id);
SELECT a, count(*), sum(DISTINCT l.b) FROM z l FULL JOIN z r USING (a) GROUP BY a HAVING max(r.id) > 2;
SELECT a, count(*), count(l.id), sum(r.b) FROM z l FULL JOIN (SELECT id, a, b, s FROM z WHERE id > 9) r USING (a) GROUP BY a;
SELECT a, count(*), count(l.id), sum(r.b) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l FULL JOIN z r USING (a) GROUP BY a;
SELECT count(*), sum(a), max(l.s), bool_and(r.b = 0) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l FULL JOIN z r USING (a);
SELECT count(*), sum(a), max(l.s) FROM (SELECT id, a, b, s FROM z WHERE id > 9) l FULL JOIN (SELECT id, a, b, s FROM z WHERE id > 9) r USING (a);
SELECT a + 1, a, max(l.id + r.id) FROM z l FULL JOIN z r USING (a) WHERE l.b = 0 GROUP BY a;
SELECT v.n, count(*), sum(v.a) FROM (SELECT a, max(l.id) AS n FROM z l JOIN z r USING (a) GROUP BY a) v LEFT JOIN z ON v.n = z.id GROUP BY v.n;
SELECT l.a, max(10 / r.b) FROM z l JOIN z r ON l.a = r.a GROUP BY l.a;
SELECT id, count(*) FROM (SELECT id FROM z) x FULL JOIN (SELECT (id + 2)::bigint AS id FROM z) y USING (id) RIGHT JOIN (SELECT id + 1 AS id FROM z) w USING (id) JOIN z v USING (id) GROUP BY id;
-- Two keys are evaluated in the select list's order, whatever that of GROUP BY.
SELECT e('A', b), max(id), e('B', a) FROM z GROUP BY 3, 1;
SELECT 10 / (a - 1), 2147483647 + id, count(*) FROM z GROUP BY 2, 1;
SELECT 2147483647 + id, 10 / (a - 1), count(*) FROM z GROUP BY 2, 1;
SELECT count(*), 10 / (a - 1) FROM z GROUP BY 2147483647 + id, 10 / (a - 1);
SELECT count(*) FROM z GROUP BY 2147483647 + id, 10 / (a - 1);
