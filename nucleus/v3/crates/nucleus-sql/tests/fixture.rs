//! The committed fixture (card C-2a, Work 4, Work 10): PG 17.11's rows as
//! the author extracted them, read back through the double's `Catalog`.

mod support;

use nucleus_sql::{AccessMethod, CastContext, CastMethod, Catalog, CatalogId, Head};
use support::MemCatalog;

/// `t_fixture_pg17_rows`: the committed files are the author's, with their
/// counts; the rows the card names are present and `text(xml)` is absent;
/// and §3.4's table read back from `Catalog::cast` equals the doc's 59 rows.
#[test]
fn t_fixture_pg17_rows() {
    let sql = include_bytes!("support/pg17_catalog.sql");
    let tsv = include_bytes!("support/pg17_fixture.tsv");
    assert_eq!(
        hex(&sha256(sql)),
        "180469f12e3aa11eeaa11acaaa95f180383f171a598bf81e9bb880e35ce05bad"
    );
    assert_eq!(
        hex(&sha256(tsv)),
        "eb205dc67a9ee3fd17b678b4e028e8ec8b77ce81ae4fd68be1fa4338060f3eff"
    );
    let text = std::str::from_utf8(tsv).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 640);
    assert_eq!(lines.iter().filter(|l| l.starts_with('#')).count(), 6);
    assert_eq!(lines.iter().filter(|l| l.starts_with("type\t")).count(), 30);
    assert_eq!(lines.iter().filter(|l| l.starts_with("cast\t")).count(), 59);
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("oper\t")).count(),
        215
    );
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("func\t")).count(),
        330
    );

    let c = MemCatalog::new();
    let pg = c.namespace("pg_catalog").unwrap();
    let f = |name: &str, args: &[u32]| c.function(name, args).is_some();
    // The rows the card names are present.
    assert!(f("int4pl", &[23, 23]));
    assert!(f("int4lt", &[23, 23]));
    assert!(f("int8", &[23]));
    assert!(f("int4", &[16]));
    assert!(f("text", &[16]));
    assert!(f("count", &[2276]));
    assert!(f("array_length", &[2277, 23]));
    let concat: Vec<_> = c.operators(pg, "||", 2);
    assert!(
        concat
            .iter()
            .any(|o| o.left == Some(25) && o.right == 2776 && o.function.name == "textanycat")
    );
    assert!(
        concat
            .iter()
            .any(|o| o.left == Some(2776) && o.right == 25 && o.function.name == "anytextcat")
    );
    let eq: Vec<_> = c.operators(pg, "=", 2);
    assert!(
        eq.iter()
            .any(|o| o.left == Some(2277) && o.right == 2277 && o.function.name == "array_eq")
    );
    // The zero-argument rows and `<>`, which the first extraction lost
    // (`string_agg` over no arguments is NULL; `<>` was not among the names).
    assert!(
        c.function("now", &[])
            .is_some_and(|r| r.id.0 == 1299 && r.result == 1184)
    );
    assert!(
        c.function("count", &[])
            .is_some_and(|r| r.id.0 == 2803 && r.result == 20 && r.aggregate)
    );
    assert!(
        c.operators(pg, "<>", 2)
            .iter()
            .any(|o| o.left == Some(23) && o.right == 23 && o.function.name == "int4ne")
    );
    // A row with an argument outside §3.1 is absent.
    assert!(!f("text", &[142]));
    // The polymorphic, VARIADIC and defaulted rows are kept for the collection.
    assert!(f("max", &[2277]));
    assert!(f("max", &[3500]));
    assert!(
        c.function("jsonb_delete", &[3802, 1009])
            .is_some_and(|r| r.variadic.is_some())
    );

    // §3.4's table: source, target, context (i, a, e), and `b` for binary.
    let table: &[(&str, &str, CastContext, bool)] = &[
        ("bool", "int4", CastContext::Explicit, false),
        ("bool", "text", CastContext::Assignment, false),
        ("bool", "varchar", CastContext::Assignment, false),
        ("int2", "int4", CastContext::Implicit, false),
        ("int2", "int8", CastContext::Implicit, false),
        ("int2", "float4", CastContext::Implicit, false),
        ("int2", "float8", CastContext::Implicit, false),
        ("int2", "numeric", CastContext::Implicit, false),
        ("int4", "int2", CastContext::Assignment, false),
        ("int4", "int8", CastContext::Implicit, false),
        ("int4", "float4", CastContext::Implicit, false),
        ("int4", "float8", CastContext::Implicit, false),
        ("int4", "numeric", CastContext::Implicit, false),
        ("int4", "bool", CastContext::Explicit, false),
        ("int8", "int2", CastContext::Assignment, false),
        ("int8", "int4", CastContext::Assignment, false),
        ("int8", "float4", CastContext::Implicit, false),
        ("int8", "float8", CastContext::Implicit, false),
        ("int8", "numeric", CastContext::Implicit, false),
        ("float4", "int2", CastContext::Assignment, false),
        ("float4", "int4", CastContext::Assignment, false),
        ("float4", "int8", CastContext::Assignment, false),
        ("float4", "float8", CastContext::Implicit, false),
        ("float4", "numeric", CastContext::Assignment, false),
        ("float8", "int2", CastContext::Assignment, false),
        ("float8", "int4", CastContext::Assignment, false),
        ("float8", "int8", CastContext::Assignment, false),
        ("float8", "float4", CastContext::Assignment, false),
        ("float8", "numeric", CastContext::Assignment, false),
        ("numeric", "int2", CastContext::Assignment, false),
        ("numeric", "int4", CastContext::Assignment, false),
        ("numeric", "int8", CastContext::Assignment, false),
        ("numeric", "float4", CastContext::Implicit, false),
        ("numeric", "float8", CastContext::Implicit, false),
        ("numeric", "numeric", CastContext::Implicit, false),
        ("text", "varchar", CastContext::Implicit, true),
        ("varchar", "text", CastContext::Implicit, true),
        ("varchar", "varchar", CastContext::Implicit, false),
        ("date", "timestamp", CastContext::Implicit, false),
        ("date", "timestamptz", CastContext::Implicit, false),
        ("time", "interval", CastContext::Implicit, false),
        ("time", "time", CastContext::Implicit, false),
        ("timestamp", "date", CastContext::Assignment, false),
        ("timestamp", "time", CastContext::Assignment, false),
        ("timestamp", "timestamptz", CastContext::Implicit, false),
        ("timestamp", "timestamp", CastContext::Implicit, false),
        ("timestamptz", "date", CastContext::Assignment, false),
        ("timestamptz", "time", CastContext::Assignment, false),
        ("timestamptz", "timestamp", CastContext::Assignment, false),
        ("timestamptz", "timestamptz", CastContext::Implicit, false),
        ("interval", "time", CastContext::Assignment, false),
        ("interval", "interval", CastContext::Implicit, false),
        ("jsonb", "bool", CastContext::Explicit, false),
        ("jsonb", "int2", CastContext::Explicit, false),
        ("jsonb", "int4", CastContext::Explicit, false),
        ("jsonb", "int8", CastContext::Explicit, false),
        ("jsonb", "float4", CastContext::Explicit, false),
        ("jsonb", "float8", CastContext::Explicit, false),
        ("jsonb", "numeric", CastContext::Explicit, false),
    ];
    assert_eq!(table.len(), 59);
    let oid = |name: &str| {
        c.type_named(pg, name)
            .map(|t| t.oid)
            .unwrap_or_else(|| panic!("type {name}"))
    };
    let mut found: Vec<((u32, u32), CastContext, bool)> = c
        .all_casts()
        .into_iter()
        .map(|(pair, row)| (pair, row.context, row.binary))
        .collect();
    found.sort_by_key(|(pair, _, _)| *pair);
    let mut wanted: Vec<((u32, u32), CastContext, bool)> = table
        .iter()
        .map(|(s, t, ctx, b)| ((oid(s), oid(t)), *ctx, *b))
        .collect();
    wanted.sort_by_key(|(pair, _, _)| *pair);
    assert_eq!(found, wanted);
    // The same-type rows carry the length-coercion functions of §3.4.
    let varchar = oid("varchar");
    let row = c.cast(varchar, varchar).unwrap();
    assert_eq!(row.function.map(|f| f.name).as_deref(), Some("varchar"));
    let numeric = oid("numeric");
    assert_eq!(
        c.cast(numeric, numeric)
            .unwrap()
            .function
            .map(|f| f.name)
            .as_deref(),
        Some("numeric")
    );
}

/// The third file (card C-4e-1): it has `min`, `bool_and`, `bool_or` and `every`, whose rows neither of the
/// others has, and the double answers them.
#[test]
fn t_fixture_pg17_aggregates() {
    let tsv = include_str!("support/pg17_aggregates.tsv");
    assert_eq!(
        hex(&sha256(tsv.as_bytes())),
        "58e1af20454183a7d0d0515d037a71bda95c7d9f2fdce0aa42401707e9b1a4c5"
    );
    let others = [
        include_str!("support/pg17_fixture.tsv"),
        include_str!("support/pg17_families.tsv"),
    ];
    let c = MemCatalog::new();
    let rows: Vec<Vec<&str>> = tsv
        .lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| line.split('\t').collect())
        .collect();
    assert_eq!(rows.len(), 17);
    for row in rows {
        let [kind, oid, schema, name, "a", ..] = row[..] else {
            panic!("{row:?}");
        };
        let head = format!("{kind}\t{oid}\t");
        assert!(
            !others
                .iter()
                .any(|file| file.lines().any(|line| line.starts_with(&head)))
        );
        let schema = c.namespace(schema).unwrap();
        let found = c.functions(schema, name);
        let found = found
            .iter()
            .any(|f| f.id.0.to_string() == oid && f.aggregate);
        assert!(found, "{row:?}");
    }
}

/// `t_fixture_pg17_families` (card C-2h, Work 5): the second file is the
/// drafter's, with its counts; for every type of §3.1 and every array type
/// the type row's input, output, equality and hash functions are §1.2's
/// lists, and its families, by method and id, §1.2's; the counts of §1.2 hold
/// over the types the families cover; every function the rows name has a
/// `func` row; the nine bodies bind; and §6's `ca`, `dd`, `gc` and `t` carry
/// their CHECK, defaults, generated column and access method as bound.
#[test]
fn t_fixture_pg17_families() {
    let sql = include_bytes!("support/pg17_families.sql");
    let tsv = include_bytes!("support/pg17_families.tsv");
    assert_eq!(
        hex(&sha256(sql)),
        "f22c72f00dbfce085719723f689cc4145329c039bce8a334631e473417e55df1"
    );
    assert_eq!(
        hex(&sha256(tsv)),
        "647cc396a9e9fc5c14f56d828101fc3188c3ca3308949fe322b26f8ff8626c22"
    );
    let text = std::str::from_utf8(tsv).unwrap();
    let families: Vec<&str> = text.lines().collect();
    assert_eq!(families.len(), 1680);
    assert_eq!(families.iter().filter(|l| l.starts_with('#')).count(), 9);
    let rows = |kind: &str| {
        families
            .iter()
            .filter(|l| l.starts_with(&format!("{kind}\t")))
            .count()
    };
    // The row kinds of the file's header (card C-2h, D-14).
    assert_eq!(rows("type"), 3);
    assert_eq!(rows("typefam"), 91);
    assert_eq!(rows("typefn"), 42);
    assert_eq!(rows("typeio"), 39);
    assert_eq!(rows("oper"), 192);
    assert_eq!(rows("neg"), 339);
    assert_eq!(rows("amop"), 227);
    assert_eq!(rows("amproc"), 133);
    assert_eq!(rows("func"), 596);
    assert_eq!(rows("body"), 9);
    assert_eq!(
        families.len(),
        9 + 3 + 91 + 42 + 39 + 192 + 339 + 227 + 133 + 596 + 9
    );
    // Of the file's `func` rows, 130 repeat the first file's rows by oid, and
    // 466 are new.
    let first = include_str!("support/pg17_fixture.tsv");
    let first_oids: std::collections::HashSet<&str> = first
        .lines()
        .filter_map(|l| l.strip_prefix("func\t"))
        .map(|rest| rest.split('\t').next().unwrap_or(""))
        .collect();
    let repeated = families
        .iter()
        .filter(|l| l.starts_with("func\t"))
        .filter(|l| {
            l.split('\t')
                .nth(1)
                .is_some_and(|oid| first_oids.contains(oid))
        })
        .count();
    assert_eq!(repeated, 130);
    assert_eq!(rows("func") - repeated, 466);
    // Every function the type, negator, member, procedure and body rows name
    // has a `func` row of the two files.
    let mut function_oids: std::collections::HashSet<&str> = first_oids.clone();
    for line in families.iter().filter(|l| l.starts_with("func\t")) {
        function_oids.insert(line.split('\t').nth(1).unwrap_or(""));
    }
    let mut named = 0;
    for line in families {
        let fields: Vec<&str> = line.split('\t').collect();
        let oids: &[&str] = match fields[0] {
            "typefn" => &fields[2..4],
            "typeio" => &fields[2..4],
            "neg" => &fields[3..4],
            "amop" => &fields[6..8],
            "amproc" => &fields[5..6],
            "body" => &fields[1..2],
            _ => continue,
        };
        for oid in oids.iter().filter(|oid| **oid != "-") {
            assert!(
                function_oids.contains(oid),
                "{line:?} names function {oid} without a func row"
            );
            named += 1;
        }
    }
    assert!(named >= 1_090, "{named} function references checked");

    let c = MemCatalog::new();
    let pg = c.namespace("pg_catalog").unwrap();
    // §3.1's scalar types and their array types, with the type row's four
    // functions as §1.2 lists them: input, output, equality and hash.
    let scalars: &[(u32, &str, &str, &str, &str)] = &[
        (16, "boolin", "boolout", "booleq", "hashchar"),
        (21, "int2in", "int2out", "int2eq", "hashint2"),
        (23, "int4in", "int4out", "int4eq", "hashint4"),
        (20, "int8in", "int8out", "int8eq", "hashint8"),
        (700, "float4in", "float4out", "float4eq", "hashfloat4"),
        (701, "float8in", "float8out", "float8eq", "hashfloat8"),
        (
            1700,
            "numeric_in",
            "numeric_out",
            "numeric_eq",
            "hash_numeric",
        ),
        (25, "textin", "textout", "texteq", "hashtext"),
        (1043, "varcharin", "varcharout", "texteq", "hashtext"),
        (17, "byteain", "byteaout", "byteaeq", "hashvarlena"),
        (1082, "date_in", "date_out", "date_eq", "hashint4"),
        (1083, "time_in", "time_out", "time_eq", "time_hash"),
        (
            1114,
            "timestamp_in",
            "timestamp_out",
            "timestamp_eq",
            "timestamp_hash",
        ),
        (
            1184,
            "timestamptz_in",
            "timestamptz_out",
            "timestamptz_eq",
            "timestamp_hash",
        ),
        (
            1186,
            "interval_in",
            "interval_out",
            "interval_eq",
            "interval_hash",
        ),
        (2950, "uuid_in", "uuid_out", "uuid_eq", "uuid_hash"),
        (3802, "jsonb_in", "jsonb_out", "jsonb_eq", "jsonb_hash"),
    ];
    assert_eq!(scalars.len(), 17);
    let arrays: [u32; 17] = [
        1000, 1005, 1007, 1016, 1021, 1022, 1231, 1009, 1015, 1001, 1182, 1183, 1115, 1185, 1187,
        2951, 3807,
    ];
    let functions = |oid: u32| {
        let row = c.type_of(oid).unwrap_or_else(|| panic!("type {oid}"));
        [
            row.input.map(|f| f.name),
            row.output.map(|f| f.name),
            row.equality.map(|f| f.name),
            row.hash.map(|f| f.name),
        ]
    };
    let names = |wanted: [&str; 4]| wanted.map(|name| Some(name.to_owned()));
    for (oid, input, output, equality, hash) in scalars {
        let row = c.type_of(*oid).unwrap();
        assert_eq!(
            row.array_oid,
            arrays[scalars.iter().position(|s| s.0 == *oid).unwrap()]
        );
        assert_eq!(functions(*oid), names([*input, *output, *equality, *hash]));
        // For every type of §3.1, the equality function is also the function
        // of the negator `=` of the type's `<>` (§1.2); varchar has no
        // operator row of its own, and takes text's.
        let own = if *oid == 1043 { 25 } else { *oid };
        let ne = c
            .operators(pg, "<>", 2)
            .into_iter()
            .find(|o| o.left == Some(own) && o.right == own)
            .unwrap_or_else(|| panic!("no <> over type {oid}"));
        assert_eq!(
            ne.negator.map(|f| f.name).as_deref(),
            Some(*equality),
            "the negator of <> over {oid}"
        );
    }
    for array in arrays {
        assert_eq!(
            functions(array),
            names(["array_in", "array_out", "array_eq", "hash_array"])
        );
    }
    // The families touching each type of §3.1 (§1.2, observed), by method and
    // id, with the input types of the classes that serve the type.
    let families_of = |oid: u32| -> Vec<(AccessMethod, u64, Vec<u32>)> {
        c.type_families(oid)
            .into_iter()
            .map(|f| (f.method, f.id.0, f.class_inputs.clone()))
            .collect()
    };
    let b = AccessMethod::Btree;
    let h = AccessMethod::Hash;
    let own = |t: u32| vec![t];
    let integer = |t: u32| vec![(b, 1976, own(t)), (h, 1977, own(t))];
    let floating = |t: u32| vec![(b, 1970, own(t)), (h, 1971, own(t))];
    assert_eq!(families_of(16), vec![(b, 424, own(16)), (h, 2222, own(16))]);
    assert_eq!(families_of(21), integer(21));
    assert_eq!(families_of(23), integer(23));
    assert_eq!(families_of(20), integer(20));
    assert_eq!(families_of(700), floating(700));
    assert_eq!(families_of(701), floating(701));
    assert_eq!(
        families_of(1700),
        vec![(b, 1988, own(1700)), (h, 1998, own(1700))]
    );
    // Text and varchar: over text, both (the narrow reading of card C-2h, D-10).
    for t in [25u32, 1043] {
        assert_eq!(
            families_of(t),
            vec![
                (b, 1994, vec![25]),
                (b, 2095, vec![25]),
                (h, 1995, vec![25]),
                (h, 2229, vec![25]),
            ]
        );
    }
    assert_eq!(families_of(17), vec![(b, 428, own(17)), (h, 2223, own(17))]);
    assert_eq!(
        families_of(1082),
        vec![(b, 434, own(1082)), (h, 435, own(1082))]
    );
    assert_eq!(
        families_of(1083),
        vec![(b, 1996, own(1083)), (h, 1997, own(1083))]
    );
    assert_eq!(
        families_of(1114),
        vec![(b, 434, own(1114)), (h, 2040, own(1114))]
    );
    assert_eq!(
        families_of(1184),
        vec![(b, 434, own(1184)), (h, 1999, own(1184))]
    );
    // Interval: `interval_ops`, and `datetime_ops`, `time_ops` and `timetz_ops`
    // by their `in_range` procedures alone (card C-2h, open point T-9).
    assert_eq!(
        families_of(1186),
        vec![
            (b, 434, vec![]),
            (b, 1982, own(1186)),
            (b, 1996, vec![]),
            (b, 2000, vec![]),
            (h, 1983, own(1186)),
        ]
    );
    assert_eq!(
        families_of(2950),
        vec![(b, 2968, own(2950)), (h, 2969, own(2950))]
    );
    assert_eq!(
        families_of(3802),
        vec![(b, 4033, own(3802)), (h, 4034, own(3802))]
    );
    // Every array type: `array_ops` over anyarray; anyarray itself has no row.
    for array in arrays {
        assert_eq!(
            families_of(array),
            vec![(b, 397, vec![2277]), (h, 627, vec![2277])]
        );
    }
    assert!(c.type_families(2277).is_empty());

    // The counts of §1.2, over the families of the types named: members by
    // method, `=` members with a negator by method, and procedures.
    let counts = |types: &[u32]| {
        let mut families: Vec<(u64, AccessMethod)> = Vec::new();
        for t in types {
            for f in c.type_families(*t) {
                if !families.iter().any(|(id, _)| *id == f.id.0) {
                    families.push((f.id.0, f.method));
                }
            }
        }
        let (mut members, mut btree, mut eq_neg, mut eq_neg_btree, mut procs) = (0, 0, 0, 0, 0);
        for (family, method) in &families {
            for left in types {
                for right in types {
                    let family = CatalogId(*family);
                    for operator in c.family_operators(family, *left, *right) {
                        members += 1;
                        if *method == AccessMethod::Btree {
                            btree += 1;
                        }
                        let equality =
                            operator.strategy == if *method == AccessMethod::Btree { 3 } else { 1 };
                        if equality && operator.negator.is_some() {
                            eq_neg += 1;
                            if *method == AccessMethod::Btree {
                                eq_neg_btree += 1;
                            }
                        }
                    }
                    procs += c.family_procs(family, *left, *right).len();
                }
            }
        }
        (families.len(), members, btree, eq_neg, eq_neg_btree, procs)
    };
    let mut every: Vec<u32> = scalars.iter().map(|s| s.0).collect();
    every.extend(arrays);
    every.push(2277);
    assert_eq!(
        counts(&every),
        (29, 186, 160, 58, 32, 108),
        "over §3.1's 17 scalars, their arrays and anyarray"
    );
    let mut scalars_anyarray: Vec<u32> = scalars.iter().map(|s| s.0).collect();
    scalars_anyarray.push(2277);
    assert_eq!(
        counts(&scalars_anyarray),
        (27, 180, 155, 56, 31, 105),
        "over §3.1's 17 scalars and anyarray"
    );

    // §5.1's worked example, read from the trait: int4's members of btree
    // `integer_ops` by strategy, its procedures by number, the `=` member's
    // negator, and hash `integer_ops`' member and procedures.
    let names = |functions: Vec<String>| functions;
    let btree = CatalogId(1976);
    let members: Vec<String> = c
        .family_operators(btree, 23, 23)
        .into_iter()
        .map(|member| member.function.name)
        .collect();
    assert_eq!(
        names(members),
        ["int4lt", "int4le", "int4eq", "int4ge", "int4gt"]
    );
    let procs: Vec<String> = c
        .family_procs(btree, 23, 23)
        .into_iter()
        .map(|proc| proc.function.name)
        .collect();
    assert_eq!(
        names(procs),
        ["btint4cmp", "btint4sortsupport", "in_range", "btequalimage"]
    );
    let equality = c
        .family_operators(btree, 23, 23)
        .into_iter()
        .find(|member| member.strategy == 3)
        .unwrap();
    assert_eq!(equality.operator.0, 96);
    assert_eq!(equality.function.name, "int4eq");
    assert_eq!(
        equality.negator.map(|negator| negator.name).as_deref(),
        Some("int4ne")
    );
    let hash = CatalogId(1977);
    let members: Vec<(u8, String)> = c
        .family_operators(hash, 23, 23)
        .into_iter()
        .map(|member| (member.strategy, member.function.name))
        .collect();
    assert_eq!(members, vec![(1, "int4eq".to_owned())]);
    let procs: Vec<String> = c
        .family_procs(hash, 23, 23)
        .into_iter()
        .map(|proc| proc.function.name)
        .collect();
    assert_eq!(names(procs), ["hashint4", "hashint4extended"]);
    // A pair the family has nothing for.
    assert!(c.family_operators(btree, 23, 25).is_empty());
    assert!(c.family_procs(btree, 23, 25).is_empty());

    // The nine bodies bind (the double built without a panic), and the double
    // keeps their call nodes (card C-2h, D-12).
    let function = |name: &str, args: &[u32]| {
        c.function(name, args)
            .unwrap_or_else(|| panic!("no function {name}({args:?})"))
            .id
    };
    let lpad_2 = function("lpad", &[25, 23]);
    assert_eq!(lpad_2.0, 879);
    let body = c.function_body(lpad_2);
    assert_eq!(body.len(), 1);
    assert!(matches!(&body[0].head, Head::Func(call) if call.function.id.0 == 873));
    assert_eq!(body[0].args.len(), 3);
    let integer_pl_date = function("integer_pl_date", &[23, 1082]);
    assert_eq!(integer_pl_date.0, 2550);
    let body = c.function_body(integer_pl_date);
    assert_eq!(body.len(), 1);
    assert!(
        matches!(&body[0].head, Head::Op(op) if op.function.id.0 == 1141 && op.function.name == "date_pli")
    );
    let round_numeric = function("round", &[1700]);
    assert_eq!(round_numeric.0, 1708);
    let body = c.function_body(round_numeric);
    assert_eq!(body.len(), 1);
    assert!(matches!(&body[0].head, Head::Func(call) if call.function.id.0 == 1707));
    // `now()` is internal: no body.
    assert!(c.function_body(function("now", &[])).is_empty());
    // A function of another language than SQL has no body.
    assert!(c.function_body(function("lpad", &[25, 23, 25])).is_empty());

    // §6's relations, as the second phase bound them (card C-2h, D-14).
    let public = c.namespace("public").unwrap();
    let relation = |name: &str| {
        c.relation(public, name)
            .unwrap_or_else(|| panic!("no relation {name}"))
    };
    let ca = relation("ca");
    assert_eq!(ca.columns.len(), 1);
    assert_eq!(ca.index_methods, Vec::<AccessMethod>::new());
    assert_eq!(ca.checks.len(), 1);
    let mut calls = Vec::new();
    ca.checks[0].for_each(&mut |node| {
        let called = match &node.head {
            Head::Func(call) => Some(call.function.id.0),
            Head::Op(op)
            | Head::IsDistinctFrom { operator: op, .. }
            | Head::Quantified { op, .. } => Some(op.function.id.0),
            Head::Nullif { function } | Head::LengthCoercion { function, .. } => {
                Some(function.id.0)
            }
            Head::Cast(cast) => cast.function.as_ref().map(|f| f.id.0),
            _ => None,
        };
        if let Some(id) = called {
            calls.push(id);
        }
    });
    // `int48lt(int4, int8)`, then the function cast `int8(int4)` of `10::int8`
    // over the constant, as `SELECT 10::int8` binds.
    assert_eq!(calls, vec![854, 481]);
    assert!(matches!(&ca.checks[0].head, Head::Op(op) if op.function.id.0 == 854));
    assert!(matches!(
        &ca.checks[0].args[1].head,
        Head::Cast(cast) if cast.method == CastMethod::Function && cast.function.as_ref().is_some_and(|f| f.id.0 == 481)
    ));
    let dd = relation("dd");
    assert_eq!(dd.columns.len(), 3);
    assert_eq!(
        dd.columns
            .iter()
            .map(|column| (column.attno, column.has_default))
            .collect::<Vec<_>>(),
        vec![(1, false), (2, true), (3, true)]
    );
    for (attno, oid) in [(2u16, 1299u64), (3, 1317)] {
        let default = dd
            .columns
            .iter()
            .find(|column| column.attno == attno)
            .unwrap()
            .default
            .as_ref()
            .unwrap_or_else(|| panic!("dd.{attno} has no default"));
        assert!(matches!(&default.head, Head::Func(call) if call.function.id.0 == oid));
        assert!(dd.columns.iter().all(|column| column.generated.is_none()));
    }
    let gc = relation("gc");
    let generated = gc
        .columns
        .iter()
        .find(|column| column.attno == 3)
        .unwrap()
        .generated
        .as_ref()
        .expect("gc.g is not a stored generated column");
    assert!(matches!(&generated.head, Head::Op(op) if op.function.id.0 == 141));
    assert!(gc.checks.is_empty());
    let t = relation("t");
    assert_eq!(t.index_methods, vec![AccessMethod::Btree]);
    assert!(t.checks.is_empty());
    // The double keeps one row of the two files' by oid: `int4eq` is loaded once.
    assert_eq!(
        c.functions(pg, "int4eq").len(),
        1,
        "a func row of the second file whose oid the first holds is skipped"
    );
    // The operator rows: the seven names' rows of the first file, and the rest.
    let eq = c.operators(pg, "=", 2);
    assert!(
        eq.iter()
            .any(|o| o.left == Some(23) && o.right == 23 && o.function.name == "int4eq")
    );
    // The LIKE operator, by PG17's name (card C-2h, D-4), with its negator.
    let like: Vec<_> = c.operators(pg, "~~", 2);
    assert!(
        like.iter()
            .any(|o| o.left == Some(25) && o.right == 25 && o.function.name == "textlike")
    );
    for operator in &like {
        if operator.left == Some(25) && operator.right == 25 {
            assert_eq!(
                operator.negator.as_ref().map(|f| f.name.as_str()),
                Some("textnlike")
            );
        }
    }
    assert!(c.operators(pg, "LIKE", 2).is_empty());
}

/// A small SHA-256 for the fixture's digests (FIPS 180-4), so the test needs
/// no dependency beyond the card's two.
fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = data.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());
    for block in padded.chunks(64) {
        let mut w = [0u32; 64];
        for (i, word) in block.chunks(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let (mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh) =
            (h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]);
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }
    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
