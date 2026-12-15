package neutron

import (
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCrossOrigin(t *testing.T) {
	h := CrossOrigin(CrossOriginOptions{
		TrustedOrigins:         []string{"https://app.example.com"},
		InsecureBypassPatterns: []string{"POST /webhooks/"},
	})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	cases := []struct {
		name    string
		method  string
		path    string
		headers map[string]string
		want    int
	}{
		{"cross-site POST", "POST", "/api/items", map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "https://evil.example"}, 403},
		{"same-site sibling POST", "POST", "/api/items", map[string]string{"Sec-Fetch-Site": "same-site", "Origin": "https://sub.api.example.com"}, 403},
		{"cross-origin DELETE by Origin only", "DELETE", "/api/items/1", map[string]string{"Origin": "https://evil.example"}, 403},
		{"forged PUT", "PUT", "/api/items/1", map[string]string{"Sec-Fetch-Site": "cross-site"}, 403},
		{"same-origin POST", "POST", "/api/items", map[string]string{"Sec-Fetch-Site": "same-origin", "Origin": "https://api.example.com"}, 200},
		{"user-initiated POST", "POST", "/api/items", map[string]string{"Sec-Fetch-Site": "none"}, 200},
		{"same-origin by Origin host", "POST", "/api/items", map[string]string{"Origin": "https://api.example.com"}, 200},
		{"trusted origin", "POST", "/api/items", map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "https://app.example.com"}, 200},
		{"non-browser client", "POST", "/api/items", nil, 200},
		{"cross-site GET", "GET", "/api/items", map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "https://evil.example"}, 200},
		{"cross-site WebSocket upgrade (GET)", "GET", "/ws", map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "https://evil.example", "Upgrade": "websocket", "Connection": "Upgrade"}, 200},
		{"cross-site OPTIONS", "OPTIONS", "/api/items", map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "https://evil.example", "Access-Control-Request-Method": "POST"}, 200},
		{"bypass pattern", "POST", "/webhooks/stripe", map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "https://stripe.example"}, 200},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "https://api.example.com"+tc.path, nil)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}
			if tc.want != http.StatusForbidden {
				return
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
				t.Fatalf("Content-Type = %q, want application/problem+json", ct)
			}
			var body map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("body is not JSON: %v: %s", err, rec.Body)
			}
			if body["status"] != float64(403) {
				t.Fatalf("problem status = %v, want 403", body["status"])
			}
		})
	}
}

func TestCrossOriginInvalidConfigPanics(t *testing.T) {
	for name, opts := range map[string]CrossOriginOptions{
		"origin with path":     {TrustedOrigins: []string{"https://app.example.com/path"}},
		"origin without host":  {TrustedOrigins: []string{"app.example.com"}},
		"invalid mux pattern":  {InsecureBypassPatterns: []string{"BAD PATTERN WITH SPACES"}},
		"conflicting patterns": {InsecureBypassPatterns: []string{"POST /a/", "POST /a/"}},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic at construction")
				}
			}()
			CrossOrigin(opts)
		})
	}
}

// H3: in DefaultStack, CrossOrigin sits after RateLimit and before Auth, and a
// CORS preflight is still answered by CORS.
func TestDefaultStackCrossOriginSlot(t *testing.T) {
	var authCalls, handlerCalls int
	stack := DefaultStack(DefaultStackConfig{
		Logger:      quietLogger(),
		CORS:        &CORSOptions{AllowOrigins: []string{"https://partner.example"}},
		RateLimit:   &RateLimitConfig{RPS: 0.000001, Burst: 2},
		CrossOrigin: &CrossOriginOptions{},
		Auth: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				authCalls++
				next.ServeHTTP(w, r)
			})
		},
	})
	if len(stack) != 7 {
		t.Fatalf("stack has %d layers, want 7", len(stack))
	}
	h := Chain(stack...)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalls++
	}))
	do := func(method string, hdr map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "https://api.example.com/items", nil)
		req.RemoteAddr = "192.0.2.1:1234"
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	forged := map[string]string{"Origin": "https://partner.example", "Sec-Fetch-Site": "cross-site"}

	// Preflight: CORS answers it before RateLimit, CrossOrigin and Auth run.
	pre := do("OPTIONS", map[string]string{"Origin": "https://partner.example", "Access-Control-Request-Method": "POST"})
	if pre.Code != http.StatusNoContent || pre.Header().Get("Access-Control-Allow-Origin") == "" {
		t.Fatalf("preflight = %d (ACAO %q), want 204 from CORS", pre.Code, pre.Header().Get("Access-Control-Allow-Origin"))
	}

	// Forged POST: refused 403 before Auth; CORS (outer) already acted.
	rec := do("POST", forged)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("forged POST = %d, want 403", rec.Code)
	}
	if rec.Header().Get("Access-Control-Allow-Origin") == "" {
		t.Error("no CORS header on the 403: CORS must run before CrossOrigin")
	}
	if authCalls != 0 || handlerCalls != 0 {
		t.Fatalf("auth %d / handler %d calls on a forged request; CrossOrigin must run before Auth", authCalls, handlerCalls)
	}

	// Same-origin POST passes through to Auth and the handler.
	if rec := do("POST", map[string]string{"Sec-Fetch-Site": "same-origin"}); rec.Code != http.StatusOK || authCalls != 1 {
		t.Fatalf("same-origin POST = %d, auth calls %d; want 200 through Auth", rec.Code, authCalls)
	}

	// The bucket (burst 2) is now empty: RateLimit answers 429 before
	// CrossOrigin can answer 403.
	if rec := do("POST", forged); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("forged POST with an empty bucket = %d, want 429 (RateLimit runs before CrossOrigin)", rec.Code)
	}
}

// W12: without Sec-Fetch-Site, an Origin on the same host but another scheme
// is cross-origin. http.CrossOriginProtection compares the host only, so it
// let a page on http://example.com post to https://example.com.
func TestCrossOriginSchemeWithoutSecFetchSite(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	tlsState := &tls.ConnectionState{}
	cases := []struct {
		name   string
		opts   CrossOriginOptions
		tls    bool
		origin string
		path   string
		want   int
	}{
		{"http origin to TLS site", CrossOriginOptions{}, true, "http://example.com", "/api", 403},
		{"https origin to TLS site", CrossOriginOptions{}, true, "https://example.com", "/api", 200},
		{"http origin, scheme unknown", CrossOriginOptions{}, false, "http://example.com", "/api", 200},
		{"https origin, scheme unknown", CrossOriginOptions{}, false, "https://example.com", "/api", 200},
		{"http origin behind TLS proxy", CrossOriginOptions{SiteScheme: "https"}, false, "http://example.com", "/api", 403},
		{"https origin behind TLS proxy", CrossOriginOptions{SiteScheme: "https"}, false, "https://example.com", "/api", 200},
		{"https origin to http site", CrossOriginOptions{SiteScheme: "http"}, false, "https://example.com", "/api", 403},
		{"trusted http origin", CrossOriginOptions{TrustedOrigins: []string{"http://example.com"}}, true, "http://example.com", "/api", 200},
		{"bypass pattern", CrossOriginOptions{InsecureBypassPatterns: []string{"POST /hooks/"}}, true, "http://example.com", "/hooks/x", 200},
		{"other host still refused", CrossOriginOptions{SiteScheme: "https"}, false, "https://evil.example", "/api", 403},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "http://example.com"+tc.path, nil)
			r.Header.Set("Origin", tc.origin)
			if tc.tls {
				r.TLS = tlsState
			}
			w := httptest.NewRecorder()
			CrossOrigin(tc.opts)(ok).ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Errorf("status = %d, want %d", w.Code, tc.want)
			}
			if w.Code == 403 && !strings.Contains(w.Header().Get("Content-Type"), "problem+json") {
				t.Errorf("Content-Type = %q, want problem+json", w.Header().Get("Content-Type"))
			}
		})
	}

	// With Sec-Fetch-Site present the browser has already decided.
	r := httptest.NewRequest("POST", "http://example.com/api", nil)
	r.TLS = tlsState
	r.Header.Set("Origin", "http://example.com")
	r.Header.Set("Sec-Fetch-Site", "same-origin")
	w := httptest.NewRecorder()
	CrossOrigin(CrossOriginOptions{})(ok).ServeHTTP(w, r)
	if w.Code != 200 {
		t.Errorf("same-origin by Sec-Fetch-Site: status = %d, want 200", w.Code)
	}

	defer func() {
		if recover() == nil {
			t.Error("SiteScheme \"ftp\" did not panic")
		}
	}()
	CrossOrigin(CrossOriginOptions{SiteScheme: "ftp"})
}
