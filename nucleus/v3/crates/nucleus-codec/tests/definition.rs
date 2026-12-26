//! T1 to T4 and L1 to L3: what DDL makes of a definition, and what rows of older versions show
//! under it. The scenes of the NULLs are those of docs/C-T6-rehost.md 3.3 and 12
//! (`t_era_null_*`, `t_lazy_upgrade_add_column_update`), as far as they need no table.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use nucleus_codec::{
    CodecError, Datum, Declared, NewColumn, ROW_LIMIT, Scalar, Stored, TableDef, ToastPointer,
    Type, Value,
};
use support::{chain, declared, encode_row, hex, show_row, unhex};

/// The row `1, NULL` at this version, as no encoder writes it when b is NOT NULL.
fn with_null(version: u32) -> Vec<u8> {
    unhex(&format!("01{version:02x}0202{:08x}", 1))
}

fn since(def: &TableDef) -> Vec<bool> {
    def.columns()
        .iter()
        .map(|column| column.not_null())
        .collect()
}

/// For which versions of `1, NULL` the last definition of the chain says XX001.
fn damaged(ddl: &str) -> Vec<u32> {
    let defs = chain(ddl);
    let last = defs.last().unwrap();
    // It is the same from its bytes: what the catalog has after a restart.
    let again = TableDef::decode(&last.encode().unwrap()).unwrap();
    assert_eq!(&again, last);
    let versions = 1..=last.version();
    versions
        .filter(|v| show_row(&again, &with_null(*v)) == "XX001")
        .collect()
}

#[test]
fn a_null_is_damage_since_its_column_forbids_it() {
    let table = "create a:int4! b:int4";
    assert_eq!(damaged(table), []);
    assert_eq!(damaged("create a:int4! b:int4!"), [1]);
    // The primary key, and DDL that has nothing to do with it.
    let key = "create a:int4! b:int4 pk=2 / add c int4 - / drop 3";
    assert_eq!(damaged(key), [1, 2, 3]);
    // The audit's probe: version 2 forbids it, and so does every later one.
    assert_eq!(damaged(&format!("{table} / set 2 / add c int4 -")), [2, 3]);
    // Doing it again does not begin anew.
    assert_eq!(
        damaged(&format!("{table} / set 2 / add c int4 - / set 2")),
        [2, 3, 4]
    );
    // Ending it does, and what was written meanwhile is served.
    assert_eq!(damaged(&format!("{table} / set 2 / unset 2")), []);
    assert_eq!(damaged(&format!("{table} / set 2 / unset 2 / set 2")), [4]);
    assert_eq!(damaged(&format!("{table} / set 2 / drop 2")), []);
}

#[test]
fn an_older_row_shows_what_came_later() {
    let ddl = "create a:int4 b:text / add c int4 ! 7 / add d text - / drop 1 / add a bool -";
    let defs = chain(ddl);
    let last = defs.last().unwrap();
    assert_eq!(last.version(), 5);
    let row = |at: usize, values: &str| encode_row(&defs[at], values).unwrap();
    assert_eq!(show_row(last, &row(0, "1 61")), "=61 =00000007 N N");
    assert_eq!(show_row(last, &row(1, "1 N 8")), "N =00000008 N N");
    // Written again it has every column, the dropped one as a NULL, and the version at hand.
    let new = row(4, "61 7 N t");
    assert_eq!(hex(&new[..4]), "01050509");
    assert_eq!(show_row(last, &new), "=61 =00000007 N =01");
    // A row that is newer than the definition, or has more columns.
    assert_eq!(show_row(&defs[3], &new), "XX001");
    let mut more = new.clone();
    more[1] = 4;
    assert_eq!(show_row(&defs[3], &more), "XX001");

    let names = last
        .live_columns()
        .map(|(number, column)| (number, column.name()));
    assert_eq!(
        names.collect::<Vec<_>>(),
        [(2, "b"), (3, "c"), (4, "d"), (5, "a")]
    );
    assert_eq!(since(last), [false, false, true, false, false]);
    assert_eq!(last.columns()[2].missing(), Some(&[0, 0, 0, 7][..]));
    assert!(last.columns()[0].dropped());
}

/// What is outside a dropped column's row goes with the row too.
#[test]
fn the_pointers_of_a_row_are_those_of_dropped_columns_too() {
    let defs = chain("create a:text b:text c:text / drop 1");
    let id = |n: u8| [n; 20];
    let pointer = |n| ToastPointer {
        id: id(n),
        len: 300_000,
    };
    let mut row = Vec::new();
    let values = [
        Some(Datum::Toast(pointer(1))),
        Some(Datum::Inline(Value::Text("x"))),
        Some(Datum::Toast(pointer(3))),
    ];
    defs[0].encode_row(&values, &mut row).unwrap();
    assert_eq!(
        defs[1].toast_pointers(&row),
        Ok(vec![(1, pointer(1)), (3, pointer(3))])
    );
    let mut longer = row.clone();
    longer.push(0);
    let damage = |row| defs[1].toast_pointers(row).unwrap_err().sqlstate();
    assert_eq!(damage(&longer), "XX001");
    assert_eq!(damage(&row[..row.len() - 1]), "XX001");
    let mut reader = defs[1].read_row(&row).unwrap();
    assert_eq!(reader.version(), 1);
    let first = reader.next_field().unwrap().unwrap();
    assert_eq!(
        (first.number, first.stored),
        (2, Some(Stored::Inline(b"x")))
    );
    let second = reader.next_field().unwrap().unwrap();
    assert_eq!(
        (second.number, second.stored),
        (3, Some(Stored::Toast(pointer(3))))
    );
    assert!(reader.next_field().unwrap().is_none());
    assert!(reader.next_field().unwrap().is_none());
}

#[test]
fn a_row_is_at_most_a_mebibyte() {
    let table = chain("create a:bytea").remove(0);
    // The header, the null map, the datum's length.
    let most = vec![1; ROW_LIMIT - 3 - 1 - 5];
    let mut out = vec![9];
    table
        .encode_row(&[Some(Datum::Inline(Value::Bytea(&most)))], &mut out)
        .unwrap();
    assert_eq!(out.len(), 1 + (1 << 20));
    assert_eq!(show_row(&table, &out[1..]).len(), 1 + 2 * most.len());
    let more = vec![1; most.len() + 1];
    let mut out = vec![9];
    let refused = table.encode_row(&[Some(Datum::Inline(Value::Bytea(&more)))], &mut out);
    let (size, most) = (ROW_LIMIT + 1, ROW_LIMIT);
    assert_eq!(refused, Err(CodecError::TooLong { size, most }));
    assert_eq!(refused.unwrap_err().sqlstate(), "54000");
    assert_eq!(out, [9]);
}

#[test]
fn a_row_is_refused_whole() {
    let table = chain("create a:int4 b:int4! / drop 1 / add c int4 -").remove(2);
    let some = |n| Some(Datum::Inline(Value::Int4(n)));
    let text = Some(Datum::Inline(Value::Text("x")));
    let mut out = vec![9];
    let mut refused = |values: &[Option<Datum<'_>>]| {
        let error = table.encode_row(values, &mut out).unwrap_err();
        assert_eq!(out, [9], "B3");
        error
    };
    assert_eq!(refused(&[None, some(1)]), CodecError::NotNull(2));
    let others = CodecError::Invalid("a row with other columns than its table");
    assert_eq!(refused(&[some(1)]), others);
    assert_eq!(refused(&[some(1), some(1), None]), others);
    let of_type = CodecError::Invalid("a value of another type than its column");
    assert_eq!(refused(&[some(1), text]), of_type);
}

#[test]
fn a_ddl_that_no_table_takes_is_refused() {
    let new = |name: &str| NewColumn {
        name: name.to_owned(),
        ty: declared("int4"),
        not_null: false,
    };
    let table = TableDef::create(vec![new("a"), new("b"), new("c")], vec![2]).unwrap();
    assert_eq!(since(&table), [false, true, false]);
    assert_eq!((table.version(), table.primary_key()), (1, &[2][..]));
    let refused = |result: Result<TableDef, CodecError>| {
        assert!(matches!(result, Err(CodecError::Invalid(_))), "{result:?}");
    };
    refused(TableDef::create(vec![new("a"), new("a")], vec![]));
    for key in [vec![0], vec![2], vec![1, 1]] {
        refused(TableDef::create(vec![new("a")], key));
    }
    refused(table.add_column(new("c"), None));
    refused(table.add_column(new("d"), Some(&Value::Int8(1))));
    refused(table.drop_column(0));
    refused(table.drop_column(2));
    refused(table.drop_column(4));
    refused(table.set_not_null(2, false));
    refused(table.set_not_null(4, true));
    let table = table.drop_column(3).unwrap();
    refused(table.drop_column(3));
    refused(table.set_not_null(3, true));
    // The name is free, the number is not.
    let table = table.add_column(new("c"), Some(&Value::Int4(5))).unwrap();
    assert_eq!((table.version(), table.columns().len()), (3, 4));
    // A column that goes takes its default along.
    let table = table.drop_column(4).unwrap();
    assert_eq!(table.columns()[3].missing(), None);

    let mut last = table.encode().unwrap();
    last[3..7].copy_from_slice(&u32::MAX.to_be_bytes());
    refused(TableDef::decode(&last).unwrap().set_not_null(1, true));
}

#[test]
fn a_table_has_1600_columns() {
    let new = |n: usize| NewColumn {
        name: n.to_string(),
        ty: declared("text[]"),
        not_null: false,
    };
    let table = TableDef::create((0..1600).map(new).collect(), vec![]).unwrap();
    // Dropped ones count: their numbers are never free again.
    let table = table.drop_column(7).unwrap();
    let refused = table.add_column(new(1600), None);
    assert_eq!(refused, Err(CodecError::TooManyColumns));
    assert_eq!(CodecError::TooManyColumns.sqlstate(), "54011");
    let refused = TableDef::create((0..1601).map(new).collect(), vec![]);
    assert_eq!(refused, Err(CodecError::TooManyColumns));
    let mut row = Vec::new();
    table.encode_row(&vec![None; 1599], &mut row).unwrap();
    assert_eq!(row.len(), 5 + 200);
    assert_eq!(show_row(&table, &row), ["N"; 1599].join(" "));
}

/// The OIDs that a session knows types by.
#[test]
fn a_type_is_found_by_its_oid() {
    for (oid, scalar, array) in [(23, Scalar::Int4, false), (1009, Scalar::Text, true)] {
        assert_eq!(Type::of(oid), Some(Type { scalar, array }));
    }
    assert_eq!(Type::of(1043), Type::of(25));
    assert_eq!(Type::of(1015), Type::of(1009));
    assert_eq!(Type::of(1042), Some(Scalar::Bpchar.into()));
    // json, bit, and none.
    for oid in [114, 1560, 0] {
        assert_eq!(Type::of(oid), None);
    }
    for (scalar, _) in support::SCALARS {
        assert_eq!(Type::array(scalar).width(), None);
    }
}

/// docs/C-T6-rehost.md 3.2: a type is kept with its modifier and its collation, which are of
/// those that PostgreSQL has.
#[test]
fn a_type_is_kept_as_it_was_declared() {
    let last = chain("create a:varchar#24 b:numeric[]#786438 / add c text~950 -").remove(1);
    let again = TableDef::decode(&last.encode().unwrap()).unwrap();
    let kept: Vec<_> = again.columns().iter().map(|c| c.declared()).collect();
    let kept: Vec<_> = kept
        .iter()
        .map(|ty| (ty.oid(), ty.typmod(), ty.collation()))
        .collect();
    assert_eq!(kept, [(1043, 24, 100), (1231, 786_438, 0), (25, -1, 950)]);

    let numeric = |precision: i32, scale: i32| (precision << 16 | (scale & 0x7FF)) + 4;
    let interval = |fields: i32, precision: i32| fields << 16 | precision;
    let there = [
        (1043, 5, 100),
        (1015, 10_485_764, 950),
        (1042, 5, 100),
        (1014, -1, 100),
        (1700, numeric(1, 0), 0),
        (1700, numeric(1000, 1000), 0),
        (1700, numeric(1000, -1000), 0),
        (1083, 0, 0),
        (1114, 6, 0),
        (1185, 3, 0),
        (1186, interval(0x7FFF, 0), 0),
        (1186, interval(0x7FFF, 6), 0),
        (1186, interval(4, 0xFFFF), 0),
        (1187, interval(7176, 6), 0),
    ];
    let none = [
        (1043, 4, 100),
        (1043, 0, 100),
        (1043, 10_485_765, 100),
        (1042, 4, 100),
        (1043, 24, 0),
        (1043, 24, 101),
        (25, 24, 100),
        (1009, 24, 100),
        (17, 24, 0),
        (17, -1, 100),
        (23, 4, 0),
        (1700, 3, 0),
        (1700, numeric(0, 0), 0),
        (1700, numeric(1001, 0), 0),
        (1700, numeric(5, 1001), 0),
        (1700, numeric(5, -1001), 0),
        // A bit above the scale's eleven.
        (1700, numeric(5, 0) + 2048, 0),
        (1700, -2, 0),
        (1083, 7, 0),
        (1083, -2, 0),
        (1186, interval(0x7FFF, 0xFFFF), 0),
        (1186, interval(0x7FFF, 7), 0),
        (1186, interval(4, 7), 0),
        (1186, interval(1, 3), 0),
        (1186, 3, 0),
        (114, -1, 0),
        (0, -1, 0),
    ];
    for (oid, typmod, collation) in there {
        let ty = Declared::new(oid, typmod, collation).unwrap();
        assert_eq!(
            (ty.oid(), ty.typmod(), ty.collation()),
            (oid, typmod, collation)
        );
    }
    for (oid, typmod, collation) in none {
        let refused = Declared::new(oid, typmod, collation);
        assert!(
            matches!(refused, Err(CodecError::Invalid(_))),
            "{oid} {typmod} {collation}"
        );
    }
    // PostgreSQL's masks: a unit alone and each range, by the bits of the units.
    let (year, month, day) = (1 << 2, 1 << 1, 1 << 3);
    let (hour, minute, second) = (1 << 10, 1 << 11, 1 << 12);
    let ranges = [
        year,
        month,
        day,
        hour,
        minute,
        second,
        year | month,
        day | hour,
        day | hour | minute,
        day | hour | minute | second,
        hour | minute,
        hour | minute | second,
        minute | second,
    ];
    for fields in 0..0x7FFF {
        let ty = Declared::new(1186, interval(fields, 0xFFFF), 0);
        assert_eq!(ty.is_ok(), ranges.contains(&fields), "{fields}");
    }
}
