package nucleus

import (
	"github.com/jackc/pgx/v5/pgtype"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestScanRowNativeValues(t *testing.T) {
	type row struct {
		Note *string   `db:"note"`
		Data []byte    `db:"data"`
		Nums []int64   `db:"nums"`
		TS   time.Time `db:"ts"`
	}
	var got row
	rows := &mockScanRows{cols: []string{"note", "data", "nums", "ts"}, oids: []uint32{pgtype.TextOID, pgtype.ByteaOID, pgtype.Int8ArrayOID, pgtype.TimestamptzOID}, vals: []*string{strPtr("present"), strPtr(`\x00ff4142`), strPtr(`{9007199254740993,-9223372036854775808}`), strPtr("2026-09-30 12:34:56.123456+05:30")}}
	if err := scanRow(rows, &got); err != nil {
		t.Fatal(err)
	}
	if got.Note == nil || *got.Note != "present" || !reflect.DeepEqual(got.Data, []byte{0, 255, 65, 66}) || !reflect.DeepEqual(got.Nums, []int64{9007199254740993, -9223372036854775808}) {
		t.Fatalf("decoded %+v", got)
	}
	want := time.Date(2026, 9, 30, 7, 4, 56, 123456000, time.UTC)
	if !got.TS.Equal(want) {
		t.Fatalf("timestamp %v", got.TS)
	}
	rows.vals = []*string{nil, nil, nil, nil}
	if err := scanRow(rows, &got); err != nil {
		t.Fatal(err)
	}
	if got.Note != nil || got.Data != nil || got.Nums != nil || !got.TS.IsZero() {
		t.Fatalf("NULL left stale values: %+v", got)
	}
}

func TestScanRowErrors(t *testing.T) {
	cases := []struct {
		name string
		dest any
		raw  string
		oid  uint32
	}{
		{"int overflow", &struct {
			V int8 `db:"v"`
		}{}, "128", pgtype.Int2OID},
		{"uint overflow", &struct {
			V uint8 `db:"v"`
		}{}, "256", pgtype.Int2OID},
		{"invalid bool", &struct {
			V bool `db:"v"`
		}{}, "maybe", pgtype.BoolOID},
		{"unexported", &struct {
			v string `db:"v"`
		}{}, "hidden", pgtype.TextOID},
		{"unsupported", &struct {
			V map[string]int `db:"v"`
		}{}, "{}", pgtype.TextOID},
		{"unknown array OID", &struct {
			V []int64 `db:"v"`
		}{}, "{1}", 999999},
		{"malformed array", &struct {
			V []int64 `db:"v"`
		}{}, "{bad}", pgtype.Int8ArrayOID},
		{"null array element", &struct {
			V []int64 `db:"v"`
		}{}, "{NULL}", pgtype.Int8ArrayOID},
		{"invalid timestamp", &struct {
			V time.Time `db:"v"`
		}{}, "infinity", pgtype.TimestamptzOID},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := scanRow(&mockScanRows{cols: []string{"v"}, oids: []uint32{tc.oid}, vals: []*string{strPtr(tc.raw)}}, tc.dest)
			if err == nil || !strings.Contains(err.Error(), `column "v"`) {
				t.Fatalf("expected qualified error, got %v", err)
			}
		})
	}
}

func TestScanRowArrayCodecSyntax(t *testing.T) {
	type row struct {
		V []*string `db:"v"`
	}
	var got row
	err := scanRow(&mockScanRows{cols: []string{"v"}, oids: []uint32{pgtype.TextArrayOID}, vals: []*string{strPtr(`{"comma,value","quote\"value",NULL,"NULL",""}`)}}, &got)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.V) != 5 || *got.V[0] != "comma,value" || *got.V[1] != `quote"value` || got.V[2] != nil || *got.V[3] != "NULL" || *got.V[4] != "" {
		t.Fatalf("array decoded incorrectly: %+v", got)
	}
}

// db:"-" opts a field out of scanning, and an explicit db tag keeps its column
// even when a later untagged field infers the same name from json or its Go
// name. Previously db:"-" fell back to the json tag and the last declared
// field silently took the column.
func TestScanRowTagPrecedence(t *testing.T) {
	type row struct {
		ID       string `db:"id"`
		Secret   string `db:"-" json:"secret"`
		Name     string `db:"display_name"`
		Shadow   string `json:"display_name"`
		Email    string
		EmailDup string `json:"email"`
	}
	rows := &mockScanRows{
		cols: []string{"id", "secret", "display_name", "email"},
		oids: []uint32{pgtype.TextOID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID},
		vals: []*string{strPtr("1"), strPtr("leaked"), strPtr("Ada"), strPtr("a@example.com")},
	}
	var got row
	if err := scanRow(rows, &got); err != nil {
		t.Fatal(err)
	}
	if got.Secret != "" {
		t.Errorf(`db:"-" field was written: %q`, got.Secret)
	}
	if got.Name != "Ada" || got.Shadow != "" {
		t.Errorf("explicit db tag lost its column: Name=%q Shadow=%q", got.Name, got.Shadow)
	}
	if got.Email != "a@example.com" || got.EmailDup != "" {
		t.Errorf("first inferred field should win: Email=%q EmailDup=%q", got.Email, got.EmailDup)
	}
	if got.ID != "1" {
		t.Errorf("ID = %q", got.ID)
	}
}

// A db tag's options (as go/orm writes them, db:"name,nullable") are not part
// of the column name. Previously such a field mapped to a column literally
// named "name,nullable" and was never filled.
func TestColumnFieldMapStripsDBTagOptions(t *testing.T) {
	type row struct {
		Name     string `db:"name,nullable"`
		Plain    string `db:"plain"`
		Inferred string `db:",nullable" json:"inferred_col"`
		Skipped  string `db:"-"`
		Shadow   string `json:"name"`
	}
	got := columnFieldMap(reflect.TypeOf(row{}))
	want := map[string]int{"name": 0, "plain": 1, "inferred_col": 2}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("columnFieldMap = %v, want %v", got, want)
	}

	rows := &mockScanRows{
		cols: []string{"name", "plain", "inferred_col"},
		oids: []uint32{pgtype.TextOID, pgtype.TextOID, pgtype.TextOID},
		vals: []*string{strPtr("Ada"), strPtr("p"), strPtr("i")},
	}
	var r row
	if err := scanRow(rows, &r); err != nil {
		t.Fatal(err)
	}
	if r.Name != "Ada" || r.Plain != "p" || r.Inferred != "i" || r.Shadow != "" {
		t.Errorf("scanned %+v", r)
	}
}

// PostgreSQL's text rendering of timestamps parses even when the column does
// not carry a timestamp OID (NI-004: "2026-08-13 02:56:38.833736+00" was
// rejected as an unrecognized time format).
func TestParseTimeValuePostgresText(t *testing.T) {
	cases := map[string]time.Time{
		"2026-08-13 02:56:38.833736+00": time.Date(2026, 8, 13, 2, 56, 38, 833736000, time.UTC),
		"2026-08-13 02:56:38+00":        time.Date(2026, 8, 13, 2, 56, 38, 0, time.UTC),
		"2026-08-13 08:26:38.5+05:30":   time.Date(2026, 8, 13, 2, 56, 38, 500000000, time.UTC),
		"1890-01-01 00:00:00-00:01:15":  time.Date(1890, 1, 1, 0, 1, 15, 0, time.UTC),
		"2026-08-13 02:56:38.833736":    time.Date(2026, 8, 13, 2, 56, 38, 833736000, time.UTC),
		"2026-08-13":                    time.Date(2026, 8, 13, 0, 0, 0, 0, time.UTC),
		"2026-08-13T02:56:38Z":          time.Date(2026, 8, 13, 2, 56, 38, 0, time.UTC),
		"1786589798000":                 time.UnixMilli(1786589798000).UTC(),
	}
	for in, want := range cases {
		got, err := parseTimeValue(in)
		if err != nil {
			t.Errorf("parseTimeValue(%q): %v", in, err)
			continue
		}
		if !got.Equal(want) {
			t.Errorf("parseTimeValue(%q) = %v, want %v", in, got, want)
		}
	}
	type row struct {
		TS time.Time `db:"ts"`
	}
	var got row
	rows := &mockScanRows{cols: []string{"ts"}, oids: []uint32{pgtype.TextOID}, vals: []*string{strPtr("2026-08-13 02:56:38.833736+00")}}
	if err := scanRow(rows, &got); err != nil {
		t.Fatal(err)
	}
	if !got.TS.Equal(cases["2026-08-13 02:56:38.833736+00"]) {
		t.Fatalf("scanned %v", got.TS)
	}
	if _, err := parseTimeValue("13/08/2026"); err == nil {
		t.Error("expected an error for an unrecognized layout")
	}
}
