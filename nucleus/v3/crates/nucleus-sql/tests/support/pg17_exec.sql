-- Card C-4-0f: what PostgreSQL 17.11 (docker.io/library/postgres:17@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3)
-- answers, evaluates and raises, in its order: psql -X -At -e -f pg17_exec.sql > pg17_exec.out 2>&1.
-- A condition whose parts the planner would reorder stands in an IS TRUE: the order is card C-3's.
\set VERBOSITY verbose
\pset null NULL
CREATE TABLE z(id int, a int, b int, s text);
INSERT INTO z VALUES (1,1,1,'1'),(2,1,0,'x'),(3,0,1,'3'),(4,NULL,0,'4'),(5,0,0,'y');
CREATE FUNCTION e(t text, x int) RETURNS int VOLATILE COST 1 LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '% %', t, x; RETURN x; END $$;
CREATE FUNCTION es(t text, x int) RETURNS int STRICT VOLATILE COST 1 LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '% %', t, x; RETURN x; END $$;
CREATE FUNCTION eb(t text, x bool) RETURNS bool VOLATILE COST 1 LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '% %', t, x; RETURN x; END $$;
VACUUM ANALYZE z;
-- Which row's error, and which of a row's.
SELECT 1/a, s::int FROM z;
SELECT s::int, 1/a FROM z;
SELECT 1/a + 1/b FROM z WHERE id = 5;
SELECT 1/b, s::int FROM z WHERE id = 5;
SELECT s::int, 1/b FROM z WHERE id = 5;
SELECT 1/a FROM z WHERE s::int > 0;
SELECT s::int FROM z WHERE 1/a > 0;
SELECT s::int FROM z WHERE s::bool;
SELECT 2147483647 + id FROM z;
SELECT (-2147483648)::int4 / (id - 2) FROM z;
SELECT (-2147483648)::int4 % (id - 2) FROM z WHERE id <> 2;
SELECT id * 1073741824 FROM z;
SELECT -2147483647 - id FROM z;
-- A row that a filter dropped raises nothing; LIMIT hides what comes later.
SELECT 1/a FROM z WHERE a <> 0;
SELECT 1/b FROM z WHERE a = 1 AND b = 1;
SELECT id, 1/b FROM z LIMIT 1;
SELECT id, 1/b FROM z LIMIT 2;
SELECT id, 1/b FROM z LIMIT 0;
SELECT 1/a FROM z WHERE id = 3 LIMIT 0;
SELECT e('A',id) FROM z LIMIT 0;
SELECT 1/b FROM z OFFSET 2 LIMIT 1;
SELECT id FROM z WHERE (a <> 0 AND 1/a > 0) IS TRUE;
SELECT id FROM z WHERE (1/a > 0 AND a <> 0) IS TRUE;
SELECT id FROM z WHERE a = 1 AND 1/b = 1;
SELECT id FROM z WHERE id > 1 AND a > 0 AND b >= 0 AND id <= 4;
-- A NULL ends a condition of a WHERE, and not an AND inside an expression.
SELECT id FROM z WHERE id = 4 AND eb('A',a = 1) AND eb('B',b = 0);
SELECT id FROM z WHERE id = 4 AND (eb('A',a = 1) AND eb('B',b = 0)) IS TRUE;
SELECT id FROM z WHERE id < 3 AND eb('A',id = 2) AND e('B',id) > 1;
-- A strict function's arguments are all evaluated; it is not called for a NULL.
SELECT a + 1/b FROM z WHERE id = 4;
SELECT es('S', a) FROM z WHERE id > 2;
SELECT e('A',a) + e('B',b) FROM z WHERE id = 4;
SELECT es('A',a) + es('B',b) FROM z WHERE id = 4;
-- Three-valued AND and OR.
SELECT a = 1 AND 1/b = 1 FROM z WHERE id = 4;
SELECT a = 1 OR 1/b = 1 FROM z WHERE id = 4;
SELECT b = 1 AND 1/b = 1 FROM z;
SELECT b = 0 OR 1/b = 1 FROM z;
SELECT eb('A',a = 1) AND eb('B',b = 1) AND eb('C',id < 3) FROM z;
SELECT eb('A',a = 0) OR eb('B',b = 1) OR eb('C',id < 3) FROM z;
SELECT NOT (a = 1), a = 1 IS NOT FALSE, (a = 1) IS NOT TRUE, a IS NULL, a IS NOT NULL FROM z;
SELECT NOT (eb('A',a = 1) AND eb('B',b = 1)) FROM z;
-- CASE, COALESCE, NULLIF, IS DISTINCT FROM, BETWEEN, IN.
SELECT CASE WHEN b = 0 THEN 0 ELSE 1/b END FROM z;
SELECT CASE WHEN b <> 0 THEN 1/b END FROM z;
SELECT CASE WHEN a = 1 THEN 1/b WHEN a = 0 THEN s::int ELSE 7 END FROM z;
SELECT CASE WHEN a = 0 THEN s::int WHEN a = 1 THEN 1/b ELSE 7 END FROM z;
SELECT CASE e('A',a) WHEN e('B',2) THEN 1 WHEN e('C',1) THEN 2 WHEN e('D',1) THEN 3 END FROM z WHERE id < 5;
SELECT CASE a WHEN 1 THEN CASE b WHEN 1 THEN 'x' ELSE 'y' END WHEN 0 THEN 'z' ELSE s END FROM z;
SELECT CASE a WHEN CASE b WHEN 0 THEN 1 ELSE 0 END THEN 'x' ELSE 'y' END FROM z;
SELECT CASE WHEN a = 1 AND (b = 0 OR 1/b = 2) THEN e('T',id) ELSE e('E',id) END FROM z;
SELECT coalesce(a, 1/b) FROM z;
SELECT coalesce(b, 1/a) FROM z;
SELECT coalesce(e('A',a), e('B',a), e('C',id)) FROM z;
SELECT nullif(e('A',a), e('B',b)) FROM z;
SELECT nullif(a, b) FROM z;
SELECT e('A',a) IS DISTINCT FROM e('B',b), a IS NOT DISTINCT FROM NULL FROM z;
SELECT e('A',id) BETWEEN e('B',2) AND e('C',3) FROM z;
SELECT e('A',id) NOT BETWEEN e('B',2) AND e('C',3) FROM z;
SELECT id FROM z WHERE id BETWEEN a AND 3;
SELECT e('A',id) IN (e('B',1), e('C',a), e('D',b)) FROM z;
SELECT id FROM z WHERE id IN (a, b, 3);
SELECT CASE WHEN (CASE a WHEN 1 THEN 2 ELSE 3 END) BETWEEN b AND 2 THEN 1/a END FROM z;
SELECT CASE a WHEN 1 THEN id + 3 BETWEEN b AND 3 ELSE id BETWEEN 1 AND 3 END FROM z;
-- Rows go through all levels one after another.
SELECT e('A',id), e('B',id) FROM z WHERE id < 4;
SELECT e('A',id), e('B',id) FROM z LIMIT 2;
SELECT e('O',x) FROM (SELECT e('I',id) AS x FROM z OFFSET 0) q LIMIT 2;
SELECT e('O',x) FROM (SELECT e('I',id) AS x FROM z OFFSET 0) q WHERE x > 1 LIMIT 1;
SELECT e('O',x) FROM (SELECT e('I',id) AS x FROM z LIMIT 2) q;
SELECT 1/(x-1) FROM (SELECT 1/b AS x FROM z OFFSET 0) q;
SELECT 1/(x-1) FROM (SELECT 1/b AS x, id FROM z OFFSET 0) q WHERE id > 1;
SELECT 1/x FROM (SELECT s::int - 1 AS x, id FROM z OFFSET 0) q WHERE id = 1;
-- Texts of values.
SELECT id::text, a::text, s::text FROM z;
SELECT s::text::int FROM z WHERE id <> 2;
-- An operand that is held below an AND or OR with others beside it.
SELECT id FROM z WHERE b = 1 AND id BETWEEN a AND 3;
SELECT id FROM z WHERE b = 1 OR id BETWEEN a AND 3;
SELECT b = 1 AND id BETWEEN a AND 3, b = 1 OR id NOT BETWEEN a AND 3 FROM z;
SELECT b = 0 OR id IN (a, b, 4), b = 0 AND id NOT IN (a, b, 4) FROM z;
SELECT eb('A',b = 0) AND e('B',id) BETWEEN e('C',2) AND e('D',4) FROM z;
SELECT eb('A',b = 1) OR e('B',id) NOT BETWEEN e('C',2) AND e('D',4) OR eb('E',a = 0) FROM z;
SELECT eb('A',b = 0) AND e('B',id) NOT IN (e('C',a), e('D',b), 4) FROM z;
SELECT id FROM z WHERE (id BETWEEN a AND 3) IS TRUE AND (a = 1 OR id IN (b, 5) OR b = 1);
-- A literal whose type nothing ever says.
SELECT 'x', id, NULL FROM z;
SELECT 'x' IS NULL, 'x' IS NOT NULL, NULL IS NULL, id FROM z;
-- A WHERE and outputs that only the rows it leaves can bear.
SELECT 1/a, 1/(b - 1) FROM z WHERE a <> 0 AND b = 0;
SELECT 1/a, 1/b FROM z WHERE (a IS NOT NULL AND id > 1) IS TRUE;
SELECT e('O',id) FROM z WHERE (eb('W',b = 0) AND id < 5) IS TRUE;
