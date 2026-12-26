-- The functions that no operator, cast or type names, from 17.11, as pg17_functions.tsv holds them beside
-- this file. A card of C-4b adds its names to the list, with every function of the name, for 17.11 picks
-- among all of them, and records again: psql -X -At -F "$(printf '\t')" -f pg17_functions.sql >pg17_functions.tsv
SELECT 'func', p.oid, n.nspname, p.proname, p.prokind, p.pronargs,
  coalesce((SELECT string_agg(a::regtype::text, ',') FROM unnest(p.proargtypes::oid[]) a), ''),
  p.prorettype::regtype, CASE WHEN p.provariadic = 0 THEN '-' ELSE p.provariadic::regtype::text END,
  (p.proargdefaults IS NOT NULL)::text
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE n.nspname = 'pg_catalog' AND p.proname IN ('mod', 'gcd', 'lcm', 'random', 'dround', 'dtrunc',
  'abs', 'ceil', 'ceiling', 'degrees', 'floor', 'pi', 'radians', 'round', 'setseed', 'sign', 'sqrt', 'trunc', 'width_bucket',
  'div', 'min_scale', 'numeric_div_trunc', 'scale', 'trim_scale',
  'exp', 'factorial', 'hash_numeric', 'hash_numeric_extended', 'ln', 'log', 'log10', 'numeric_exp', 'numeric_ln',
  'numeric_log', 'numeric_power', 'numeric_sqrt', 'pow', 'power',
  'hashfloat4', 'hashfloat4extended', 'hashfloat8', 'hashfloat8extended', 'hashint2', 'hashint2extended', 'hashint4',
  'hashint4extended', 'hashint8', 'hashint8extended')
ORDER BY p.oid;
