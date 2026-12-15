package neutron

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// CrossOriginOptions configures CrossOrigin.
type CrossOriginOptions struct {
	// TrustedOrigins are origins (scheme://host[:port]) whose cross-origin
	// requests are allowed, for example a separate front-end domain. Same
	// meaning as CSRFOptions.TrustedOrigins. An invalid origin panics at
	// construction.
	TrustedOrigins []string
	// InsecureBypassPatterns are http.ServeMux patterns ("POST /webhooks/",
	// "/oauth/callback") exempt from the check. The name keeps the standard
	// library's warning: every pattern listed is open to cross-site requests.
	InsecureBypassPatterns []string
	// SiteScheme is the scheme browsers use to reach this site: "https" or
	// "http". It matters only for a request without Sec-Fetch-Site (older
	// browsers), where the Origin is compared with the request: an Origin
	// whose host matches Host is accepted only if its scheme is the site's
	// too, so a page on http://example.com cannot post to
	// https://example.com. Empty means "https" for a request received over
	// TLS and unknown otherwise, in which case the host alone is compared.
	// Set "https" when TLS ends at a proxy in front of the app. Any other
	// value panics at construction.
	SiteScheme string
}

// CrossOrigin returns middleware that rejects cross-origin browser requests
// with unsafe methods, using http.CrossOriginProtection: the Sec-Fetch-Site
// header (all major browsers since 2023), or else a comparison of the Origin
// header with the request: its host with Host, and its scheme with the
// site's (see CrossOriginOptions.SiteScheme). A rejected request gets a 403
// problem+json response.
//
// It is the recommended request-forgery defence for JSON APIs and for forms
// served to current browsers. It needs no token, cookie or client changes.
// Token CSRF remains for apps that must also protect old browsers that send
// neither header.
//
// What it does not cover:
//   - GET, HEAD and OPTIONS always pass. A WebSocket upgrade is a GET, so the
//     WebSocket handler has to check Origin itself.
//   - Requests with neither Sec-Fetch-Site nor Origin pass. They come from
//     non-browser clients (curl, server-to-server) or same-origin pages in old
//     browsers, so API clients keep working.
//
// In DefaultStack it sits after RateLimit and before Auth.
func CrossOrigin(opts CrossOriginOptions) Middleware {
	p := http.NewCrossOriginProtection()
	for _, origin := range opts.TrustedOrigins {
		if err := p.AddTrustedOrigin(origin); err != nil {
			panic(fmt.Errorf("neutron: invalid CrossOrigin trusted origin %q: %w", origin, err))
		}
	}
	for _, pattern := range opts.InsecureBypassPatterns {
		p.AddInsecureBypassPattern(pattern) // panics on an invalid pattern
	}
	deny := func(w http.ResponseWriter, r *http.Request) {
		WriteError(w, r, ErrForbidden("Cross-origin request rejected"))
	}
	p.SetDenyHandler(http.HandlerFunc(deny))

	switch opts.SiteScheme {
	case "", "http", "https":
	default:
		panic(fmt.Errorf("neutron: CrossOriginOptions.SiteScheme %q is not \"http\" or \"https\"", opts.SiteScheme))
	}
	s := &schemeCheck{site: opts.SiteScheme, trusted: make(map[string]bool), bypass: http.NewServeMux()}
	for _, origin := range opts.TrustedOrigins {
		s.trusted[origin] = true
	}
	for _, pattern := range opts.InsecureBypassPatterns {
		s.bypass.Handle(pattern, bypassMatch{})
	}
	return func(next http.Handler) http.Handler {
		protected := p.Handler(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if s.schemeMismatch(r) {
				deny(w, r)
				return
			}
			protected.ServeHTTP(w, r)
		})
	}
}

// schemeCheck closes the gap http.CrossOriginProtection leaves open when
// Sec-Fetch-Site is absent: it compares the Origin's host with Host but not
// its scheme, so it treats http://example.com as the same origin as
// https://example.com.
type schemeCheck struct {
	site    string // "", "http" or "https"
	trusted map[string]bool
	bypass  *http.ServeMux
}

// bypassMatch marks a bypass pattern in schemeCheck.bypass; it never serves.
type bypassMatch struct{}

func (bypassMatch) ServeHTTP(http.ResponseWriter, *http.Request) {}

// schemeMismatch reports a request that http.CrossOriginProtection would
// accept as same-origin by host but whose Origin scheme is not the site's.
// Trusted origins and bypass patterns are exempt, as they are there.
func (s *schemeCheck) schemeMismatch(r *http.Request) bool {
	switch r.Method {
	case "GET", "HEAD", "OPTIONS":
		return false
	}
	if r.Header.Get("Sec-Fetch-Site") != "" {
		return false
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		return false
	}
	o, err := url.Parse(origin)
	if err != nil || o.Host != r.Host {
		return false // not same-host: http.CrossOriginProtection decides
	}
	site := s.site
	if site == "" {
		if r.TLS == nil {
			return false // the site's scheme is unknown
		}
		site = "https"
	}
	if strings.EqualFold(o.Scheme, site) || s.trusted[origin] {
		return false
	}
	if h, _ := s.bypass.Handler(r); h == (bypassMatch{}) {
		return false
	}
	return true
}
