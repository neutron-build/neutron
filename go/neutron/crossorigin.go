package neutron

import (
	"fmt"
	"net/http"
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
}

// CrossOrigin returns middleware that rejects cross-origin browser requests
// with unsafe methods, using http.CrossOriginProtection: the Sec-Fetch-Site
// header (all major browsers since 2023), or else a comparison of the Origin
// header's host with the request's Host. A rejected request gets a 403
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
	p.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteError(w, r, ErrForbidden("Cross-origin request rejected"))
	}))
	return p.Handler
}
