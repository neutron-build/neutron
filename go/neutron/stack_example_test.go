package neutron_test

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/neutron-build/neutron/go/neutron"
)

// Composing an app's own stack: DefaultStack is a plain []Middleware, so an
// app-specific layer can go outside it, and the app's auth gate goes in the
// Auth slot.
func ExampleDefaultStack() {
	// Outermost, app-specific: runs before RequestID and Logging.
	maintenance := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Maintenance") == "on" {
				neutron.WriteError(w, r, neutron.ErrServiceUnavailable("Down for maintenance"))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	// The app's auth gate, in the Auth slot: after CORS, RateLimit and
	// CrossOrigin, before Timeout.
	requireKey := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/health" && r.Header.Get("X-Api-Key") != "secret" {
				neutron.WriteError(w, r, neutron.ErrUnauthorized("API key required"))
				return
			}
			next.ServeHTTP(w, r)
		})
	}

	stack := neutron.DefaultStack(neutron.DefaultStackConfig{
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		CrossOrigin: &neutron.CrossOriginOptions{},
		Auth:        requireKey,
		Timeout:     15 * time.Second,
	})
	app := neutron.New(
		neutron.WithMiddleware(maintenance),
		neutron.WithMiddleware(stack...),
	)
	app.Router().HandleFunc("POST /items", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})
	h := app.Handler()

	send := func(name string, hdr map[string]string) {
		req := httptest.NewRequest("POST", "https://api.example.com/items", nil)
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		fmt.Println(name, rec.Code)
	}
	send("maintenance:", map[string]string{"X-Maintenance": "on"})
	send("forged:", map[string]string{"Sec-Fetch-Site": "cross-site", "X-Api-Key": "secret"})
	send("no key:", nil)
	send("ok:", map[string]string{"X-Api-Key": "secret"})
	// Output:
	// maintenance: 503
	// forged: 403
	// no key: 401
	// ok: 201
}
