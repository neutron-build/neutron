//go:build neutron_novalidate

package neutron

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

// mustPanicWith runs f and fails unless it panics with a message containing
// every one of want.
func mustPanicWith(t *testing.T, f func(), want ...string) {
	t.Helper()
	defer func() {
		t.Helper()
		r := recover()
		if r == nil {
			t.Fatal("expected a panic, got none")
		}
		msg, ok := r.(string)
		if !ok {
			t.Fatalf("panic value = %#v, want a string", r)
		}
		for _, w := range want {
			if !strings.Contains(msg, w) {
				t.Errorf("panic %q does not contain %q", msg, w)
			}
		}
	}()
	f()
}

type novalidateTagged struct {
	Name string `json:"name" validate:"required"`
}

type novalidateNested struct {
	Items []struct {
		Qty int `json:"qty" validate:"gte=1"`
	} `json:"items"`
}

type novalidatePlain struct {
	Name  string `json:"name"`
	Note  string `json:"note" validate:"-"`
	Inner struct {
		Count int `json:"count"`
	} `json:"inner"`
}

func TestNoValidateRegisterRefusesTaggedInput(t *testing.T) {
	r := newRouter()
	mustPanicWith(t, func() {
		Post(r, "/x", func(context.Context, novalidateTagged) (Empty, error) { return Empty{}, nil })
	}, "neutron_novalidate", "neutron.novalidateTagged", "declares validate tags")
}

func TestNoValidateRegisterRefusesNestedAndPointerInput(t *testing.T) {
	r := newRouter()
	mustPanicWith(t, func() {
		Post(r, "/nested", func(context.Context, novalidateNested) (Empty, error) { return Empty{}, nil })
	}, "novalidateNested")
	mustPanicWith(t, func() {
		Post(r, "/ptr", func(context.Context, *novalidateTagged) (Empty, error) { return Empty{}, nil })
	}, "novalidateTagged")
}

func TestNoValidateAppStartupRefusesTaggedRoute(t *testing.T) {
	app := New()
	mustPanicWith(t, func() {
		Post(app.Router(), "/users", func(context.Context, novalidateTagged) (Empty, error) { return Empty{}, nil })
	}, "declares validate tags")
}

func TestNoValidateUntaggedRouteServes(t *testing.T) {
	r := newRouter()
	Post(r, "/plain", func(_ context.Context, in novalidatePlain) (novalidatePlain, error) { return in, nil })

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/plain", strings.NewReader(`{"name":"","note":"n","inner":{"count":2}}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body %s", w.Code, w.Body)
	}
	if !strings.Contains(w.Body.String(), `"count":2`) {
		t.Errorf("body = %s", w.Body)
	}
}

func TestNoValidateValidate(t *testing.T) {
	if errs := Validate(novalidatePlain{}); errs != nil {
		t.Errorf("Validate(untagged) = %v, want nil", errs)
	}
	if errs := Validate(&novalidatePlain{}); errs != nil {
		t.Errorf("Validate(*untagged) = %v, want nil", errs)
	}
	mustPanicWith(t, func() { Validate(novalidateTagged{Name: "ok"}) }, "novalidateTagged")
	mustPanicWith(t, func() { Validate(&novalidateNested{}) }, "novalidateNested")
}

func TestNoValidateInvalidTargetStillErrors(t *testing.T) {
	for _, v := range []any{nil, 42, "s", (*novalidatePlain)(nil)} {
		if _, err := validateInput(v); err == nil {
			t.Errorf("validateInput(%#v) error = nil, want an invalid-target error", v)
		}
	}
}

func TestNoValidateTagCheckIsCached(t *testing.T) {
	typ := reflect.TypeFor[novalidateNested]()
	_ = hasValidateTags(typ)
	v, ok := declaresValidateTags.Load(typ)
	if !ok || v != true {
		t.Fatalf("cache entry = %v, %v; want true, true", v, ok)
	}
}
