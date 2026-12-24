-- Recorded from PostgreSQL 17.11: psql -XAt -F' ' -f pg17_types.sql > pg17_types.txt
select t.oid, t.typarray, t.typinput::oid, t.typinput, t.typoutput::oid, t.typoutput,
       a.typinput::oid, a.typinput, a.typoutput::oid, a.typoutput
from pg_type t join pg_type a on a.oid = t.typarray
where t.oid in (16, 17, 20, 21, 23, 25, 700, 701, 1043, 1082, 1083, 1114, 1184, 1186, 1700, 2950, 3802)
order by t.oid;
