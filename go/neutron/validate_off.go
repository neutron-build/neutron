//go:build neutron_novalidate

package neutron

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
)

// This file replaces validate.go when the binary is built with
// `-tags neutron_novalidate`. It drops github.com/go-playground/validator
// (about 2.7 MB of a small binary) for services that validate input
// themselves, or take none.
//
// The build fails closed: registering a typed route whose input type declares
// any `validate:` tag, or calling Validate on such a value, panics at that
// point. A binary built without the validator can therefore never accept
// input that its types say must be rejected.

// validatorCompiledIn reports whether go-playground/validator is linked in.
const validatorCompiledIn = false

// declaresValidateTags caches, per type, whether the type or any struct it
// contains carries a non-empty `validate` tag other than "-".
var declaresValidateTags sync.Map // reflect.Type -> bool

func hasValidateTags(t reflect.Type) bool {
	if v, ok := declaresValidateTags.Load(t); ok {
		return v.(bool)
	}
	has := hasValidation(t, map[reflect.Type]bool{})
	declaresValidateTags.Store(t, has)
	return has
}

// refuseValidateTags panics when t declares validate tags.
func refuseValidateTags(t reflect.Type) {
	if t != nil && hasValidateTags(t) {
		panic(fmt.Sprintf("neutron: built with -tags neutron_novalidate but %s declares validate tags", t))
	}
}

// checkValidateTags is the registration hook for typed routes: a route whose
// input type declares validate tags is refused when the route is registered,
// so the mistake surfaces at startup and not on the first request.
func checkValidateTags(t reflect.Type) { refuseValidateTags(t) }

// Validate has the same signature as in the default build. With the
// validator compiled out it reports no field errors for a type without
// validate tags, and panics for a type with them.
func Validate(v any) []ValidationError {
	errs, _ := validateInput(v)
	return errs
}

// validateInput mirrors the default build's contract without the validator.
// Targets the validator would reject as invalid (nil, a non-struct, or
// time.Time) still return a configuration error, so a handler maps them to
// a 500 exactly as it does in the default build.
func validateInput(v any) ([]ValidationError, error) {
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Ptr && !rv.IsNil() {
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct || rv.Type().ConvertibleTo(timeType) {
		return nil, fmt.Errorf("invalid validation target: %w", errInvalidValidationTarget)
	}
	refuseValidateTags(rv.Type())
	return nil, nil
}

var errInvalidValidationTarget = errors.New("validator: target must be a non-nil struct")
