package nucleus

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/neutron-build/neutron/go/neutron"
)

var timeType = reflect.TypeOf(time.Time{})

// querier is the interface satisfied by both *pgxpool.Pool and txQuerier.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// SQLModel provides type-safe SQL query execution.
type SQLModel struct {
	pool querier
}

// Query executes a query and scans all rows into a slice of T.
// T must be a struct with `db` tags matching column names.
func Query[T any](ctx context.Context, sql *SQLModel, query string, args ...any) ([]T, error) {
	// Use SimpleProtocol for SELECT queries. Nucleus extended protocol
	// returns incorrect results for COUNT/SUM aggregates.
	queryArgs := make([]any, 0, len(args)+1)
	queryArgs = append(queryArgs, pgx.QueryExecModeSimpleProtocol)
	queryArgs = append(queryArgs, args...)
	rows, err := sql.pool.Query(ctx, query, queryArgs...)
	if err != nil {
		return nil, fmt.Errorf("nucleus: query: %w", err)
	}
	defer rows.Close()

	// Initialise as empty slice (not nil) so handlers that pass results
	// straight back to JSON encoders emit `[]` for zero-row results
	// rather than `null`. Saves every consumer from writing the same
	// nil-to-empty shim.
	results := make([]T, 0)
	for rows.Next() {
		var item T
		if err := scanRow(rows, &item); err != nil {
			return nil, fmt.Errorf("nucleus: scan: %w", err)
		}
		results = append(results, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("nucleus: rows: %w", err)
	}

	return results, nil
}

// QueryOne executes a query and scans its first row into T.
// Additional rows are drained; this helper does not assert uniqueness.
// Returns ErrNotFound if no rows are returned.
func QueryOne[T any](ctx context.Context, sql *SQLModel, query string, args ...any) (result T, resultErr error) {
	queryArgs := make([]any, 0, len(args)+1)
	queryArgs = append(queryArgs, pgx.QueryExecModeSimpleProtocol)
	queryArgs = append(queryArgs, args...)
	rows, err := sql.pool.Query(ctx, query, queryArgs...)
	if err != nil {
		return result, fmt.Errorf("nucleus: query: %w", err)
	}
	missing := false
	defer func() {
		rows.Close()
		if err := rows.Err(); err != nil && !errors.Is(resultErr, err) {
			if missing {
				resultErr = fmt.Errorf("nucleus: rows: %w", err)
			} else {
				resultErr = errors.Join(resultErr, fmt.Errorf("nucleus: rows: %w", err))
			}
		}
		// Failed reads must not return a usable partial row, particularly for
		// callers using this helper for authorization or revocation lookups.
		if resultErr != nil {
			var zero T
			result = zero
		}
	}()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return result, fmt.Errorf("nucleus: rows: %w", err)
		}
		missing = true
		return result, neutron.ErrNotFound("no rows returned")
	}

	if err := scanRow(rows, &result); err != nil {
		return result, fmt.Errorf("nucleus: scan: %w", err)
	}

	return result, nil
}

// Exec executes a non-query SQL statement and returns the number of affected rows.
// Uses SimpleProtocol for Nucleus compatibility — its extended protocol types
// all parameters as TEXT which breaks arithmetic on BIGINT columns.
func (s *SQLModel) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	execArgs := make([]any, 0, len(args)+1)
	execArgs = append(execArgs, pgx.QueryExecModeSimpleProtocol)
	execArgs = append(execArgs, args...)
	tag, err := s.pool.Exec(ctx, query, execArgs...)
	if err != nil {
		return 0, fmt.Errorf("nucleus: exec: %w", err)
	}
	return tag.RowsAffected(), nil
}

// columnFieldMap maps result column names to struct field indices.
//
// A field's column is the name part of its `db` tag (options after a comma,
// such as go/orm's `db:"name,nullable"`, are ignored); without one, the name
// part of its `json` tag; without either (or with `json:"-"`), its lower-cased
// Go name. `db:"-"` excludes the field: it is never written by a scan, even
// when a column happens to share its json or Go name.
//
// When two fields claim the same column, an explicit `db` tag wins over a
// name inferred from `json` or the Go name, and otherwise the first declared
// field wins. Before this, the last declared field silently took the column,
// so an untagged field could steal the value meant for an explicitly tagged
// one.
func columnFieldMap(rt reflect.Type) map[string]int {
	const (
		inferred = iota
		explicit
	)
	tagMap := make(map[string]int, rt.NumField())
	rank := make(map[string]int, rt.NumField())
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		name, level := f.Tag.Get("db"), explicit
		if name == "-" {
			continue
		}
		if idx := strings.Index(name, ","); idx != -1 {
			name = name[:idx]
		}
		if name == "" {
			level = inferred
			name = f.Tag.Get("json")
			if idx := strings.Index(name, ","); idx != -1 {
				name = name[:idx]
			}
			if name == "" || name == "-" {
				name = strings.ToLower(f.Name)
			}
		}
		if prev, taken := rank[name]; taken && prev >= level {
			continue
		}
		tagMap[name] = i
		rank[name] = level
	}
	return tagMap
}

// scanRow scans a pgx row into a struct using `db` tags.
func scanRow(rows pgx.Rows, dest any) error {
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Ptr || rv.IsNil() {
		return fmt.Errorf("dest must be a non-nil pointer to struct")
	}
	rv = rv.Elem()
	rt := rv.Type()

	if rt.Kind() != reflect.Struct {
		// For non-struct types, try direct scan
		return rows.Scan(dest)
	}

	// Build column-name to field-index map
	fieldDescs := rows.FieldDescriptions()
	colNames := make([]string, len(fieldDescs))
	for i, fd := range fieldDescs {
		colNames[i] = fd.Name
	}

	tagMap := columnFieldMap(rt)

	// Scan all columns as nullable strings, then convert to target types.
	// The string intermediary handles NULL columns uniformly and sidesteps
	// typed-decode mismatches on the engine's text renderings (the engine
	// honors its declared text format for integer results; that contract is
	// pinned by nucleus's wire tests and by the migration round-trip test
	// here).
	rawVals := make([]any, len(colNames))
	rawPtrs := make([]*string, len(colNames))
	for i := range rawVals {
		rawVals[i] = &rawPtrs[i] // **string — allows NULL scanning
	}

	if err := rows.Scan(rawVals...); err != nil {
		return err
	}

	types := pgtype.NewMap()
	if conn := rows.Conn(); conn != nil {
		types = conn.TypeMap()
	}
	for i, col := range colNames {
		fieldIdx, ok := tagMap[col]
		if !ok {
			continue
		}
		field := rv.Field(fieldIdx)

		if !field.CanSet() {
			return fmt.Errorf("column %q: field %s is not exported", col, rt.Field(fieldIdx).Name)
		}
		if rawPtrs[i] == nil {
			field.SetZero()
			continue
		}
		if err := scanTextField(types, fieldDescs[i].DataTypeOID, *rawPtrs[i], field); err != nil {
			return fmt.Errorf("column %q: %w", col, err)
		}
	}

	return nil
}

// pgTextTimeLayouts are PostgreSQL's text renderings of timestamptz,
// timestamp and date values. Fractional seconds are optional in each.
var pgTextTimeLayouts = []string{
	"2006-01-02 15:04:05.999999999Z07:00:00",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999Z07",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02",
}

// parseTimeValue parses a time value from a string. Supports:
//   - Unix milliseconds: "1712000000000"
//   - RFC3339: "2024-04-01T12:00:00Z"
//   - RFC3339Nano: "2024-04-01T12:00:00.000000Z"
//   - PostgreSQL text: "2024-04-01 12:00:00.123456+00", without a zone
//     (read as UTC), or a bare date
//   - Empty or "0": zero time
func parseTimeValue(s string) (time.Time, error) {
	if s == "" || s == "0" {
		return time.Time{}, nil
	}
	// Try epoch milliseconds first (most common in MergeTree/Nucleus)
	if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.UnixMilli(ms).UTC(), nil
	}
	// Try RFC3339
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC(), nil
	}
	// Try RFC3339Nano
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), nil
	}
	// PostgreSQL's own text rendering ("2026-08-13 02:56:38.833736+00"): a
	// space separator and an hour-only or hour:minute offset. Columns with a
	// timestamp OID are decoded by pgtype before reaching here; this covers
	// the same rendering arriving under a text OID (an expression, a view, or
	// a server that reports TEXT for it). A value with no offset is a
	// TIMESTAMP WITHOUT TIME ZONE and is read as UTC, matching pgtype.
	for _, layout := range pgTextTimeLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized time format: %s", s)
}

// scanTextField preserves Nucleus scalar text conventions and delegates
// structured PostgreSQL values to actual OID codecs.
func scanTextField(types *pgtype.Map, oid uint32, raw string, field reflect.Value) error {
	if field.Kind() == reflect.Ptr {
		value := reflect.New(field.Type().Elem())
		if err := scanTextField(types, oid, raw, value.Elem()); err != nil {
			return err
		}
		field.Set(value)
		return nil
	}
	if field.Type() == timeType {
		if oid == pgtype.TimestampOID || oid == pgtype.TimestamptzOID || oid == pgtype.DateOID {
			var value time.Time
			if err := types.Scan(oid, pgtype.TextFormatCode, []byte(raw), &value); err == nil {
				field.Set(reflect.ValueOf(value))
				return nil
			}
		}
		value, err := parseTimeValue(raw)
		if err != nil {
			return err
		}
		field.Set(reflect.ValueOf(value))
		return nil
	}
	switch field.Kind() {
	case reflect.String:
		field.SetString(raw)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if raw == "" {
			field.SetInt(0)
			return nil
		}
		value, err := strconv.ParseInt(raw, 10, field.Type().Bits())
		if err != nil {
			return err
		}
		field.SetInt(value)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if raw == "" {
			field.SetUint(0)
			return nil
		}
		value, err := strconv.ParseUint(raw, 10, field.Type().Bits())
		if err != nil {
			return err
		}
		field.SetUint(value)
	case reflect.Float32, reflect.Float64:
		if raw == "" {
			field.SetFloat(0)
			return nil
		}
		value, err := strconv.ParseFloat(raw, field.Type().Bits())
		if err != nil {
			return err
		}
		field.SetFloat(value)
	case reflect.Bool:
		value, err := strconv.ParseBool(raw)
		if err != nil {
			return err
		}
		field.SetBool(value)
	case reflect.Slice, reflect.Array:
		if _, ok := types.TypeForOID(oid); !ok {
			return fmt.Errorf("unsupported OID %d for %s", oid, field.Type())
		}
		if err := types.Scan(oid, pgtype.TextFormatCode, []byte(raw), field.Addr().Interface()); err != nil {
			return fmt.Errorf("decode OID %d into %s: %w", oid, field.Type(), err)
		}
	default:
		return fmt.Errorf("unsupported target type %s", field.Type())
	}
	return nil
}
