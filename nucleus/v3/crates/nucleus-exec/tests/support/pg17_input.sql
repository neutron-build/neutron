\set VERBOSITY verbose
\pset null NULL
CREATE FUNCTION r(t text, w text) RETURNS text LANGUAGE plpgsql AS $$ DECLARE x text; BEGIN EXECUTE format('SELECT %L::%s::text', w, t) INTO x; RETURN CASE x WHEN 'true' THEN 't' WHEN 'false' THEN 'f' ELSE x END; EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE || ' ' || SQLERRM; END $$;
\echo '/// What 17.11 answers to `text::int4` (its text, or its SQLSTATE and message).'
\echo '#[rustfmt::skip]'
\echo 'const INT4: &[(&str, &str)] = &['
SELECT '    (' || '"' || replace(replace(replace(replace(w,E'\\','\\'),'"','\"'),E'\t','\t'),E'\n','\n') || '", "' || replace(replace(replace(r('int4',w),'"','\"'),E'\t','\t'),E'\n','\n') || '"),' FROM unnest(ARRAY['0','-0','+7',' 12 ',E'\t5\n','- 5','--5','+','-','',' ','1 2','007','2147483647','2147483648','-2147483648','-2147483649','99999999999999999999','1.0','1e3','0x1F','0X1f','-0x80000000','0x80000000','0o17','0O17','0o8','0b101','0B101','0b2','0x','0b','0_1','1_000','1__000','_1','1_','0x_1F','0x1_F','0x1F_','0b_1','0x__1','abc','2147483647x','99999999999x','١']) WITH ORDINALITY u(w,n) ORDER BY n;
\echo '];'
\echo
\echo '/// What 17.11 answers to `text::bool`.'
\echo '#[rustfmt::skip]'
\echo 'const BOOL: &[(&str, &str)] = &['
SELECT '    ("' || replace(w,E'\t','\t') || '", "' || replace(replace(r('bool',w),'"','\"'),E'\t','\t') || '"),' FROM unnest(ARRAY['t','T','tr','true','TRUE','truex','f','fa','false','y','ye','yes','n','no','nope','on','of','off','o','1','0','01','10','',' ',E' \ttrue ','null']) WITH ORDINALITY u(w,n) ORDER BY n;
\echo '];'
