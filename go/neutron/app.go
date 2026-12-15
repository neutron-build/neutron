package neutron

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// NucleusChecker is an interface for checking Nucleus status in health checks.
type NucleusChecker interface {
	IsNucleus() bool
}

// App is the Neutron application. It ties together routing, middleware,
// lifecycle management, configuration, and OpenAPI generation.
type App struct {
	router     *Router
	middleware []Middleware
	lifecycle  *lifecycle
	config     *Config
	logger     *slog.Logger
	// openapiMu guards the cached spec and its serialized bytes: with the
	// default /openapi.json endpoint resolving the spec per request (NA-05),
	// two concurrent first requests may both reach the cache.
	openapiMu sync.Mutex
	openapi   *OpenAPISpec
	// openapiGen is the router generation the cached spec was built at
	// (GO-13).
	openapiGen uint64
	// openapiJSON caches the serialized spec bytes for the default endpoint,
	// keyed to the same shared generation so a registration after Build()
	// still changes what /openapi.json serves (NA-05). Before, the bytes
	// were marshaled once at Build time, so even a root-level route added
	// afterwards never reached the wire.
	openapiJSON    []byte
	oaInfo         OpenAPIInfo
	nucleusChecker NucleusChecker
	// built records that Build() has already registered the default routes, so
	// Run() and Handler() can both call it without registering them twice.
	built bool
	// disableDefaultRoutes suppresses every framework-supplied route
	// (/openapi.json, /docs, /health) rather than just the docs pair.
	disableDefaultRoutes bool
	// disableDefaultDocs suppresses the built-in GET /docs (Swagger UI) route.
	// Callers can mount Swagger UI themselves at a different path.
	disableDefaultDocs bool
}

// Option configures the App.
type Option func(*App)

// WithConfig sets the application configuration.
func WithConfig(cfg *Config) Option {
	return func(a *App) { a.config = cfg }
}

// WithoutDefaultRoutes suppresses every framework-supplied route
// (/openapi.json, /docs, /docs/, /health).
//
// Defining any of them yourself already takes precedence without this — it is
// for the case where the route should not exist at all, such as an internal
// service that must not expose its schema.
func WithoutDefaultRoutes() Option {
	return func(a *App) { a.disableDefaultRoutes = true }
}

// WithMiddleware adds global middleware applied to all routes.
func WithMiddleware(mw ...Middleware) Option {
	return func(a *App) { a.middleware = append(a.middleware, mw...) }
}

// WithLifecycle adds lifecycle hooks for startup/shutdown.
func WithLifecycle(hooks ...LifecycleHook) Option {
	return func(a *App) { a.lifecycle.add(hooks...) }
}

// WithLogger sets the slog logger for the application.
func WithLogger(logger *slog.Logger) Option {
	return func(a *App) {
		a.logger = logger
		a.lifecycle.logger = logger
	}
}

// WithOpenAPIInfo sets the OpenAPI spec info.
func WithOpenAPIInfo(title, version string) Option {
	return func(a *App) {
		a.oaInfo = OpenAPIInfo{Title: title, Version: version}
	}
}

// WithNucleusChecker registers a NucleusChecker for the health endpoint.
func WithNucleusChecker(nc NucleusChecker) Option {
	return func(a *App) {
		a.nucleusChecker = nc
	}
}

// DisableDefaultDocs suppresses the auto-registered Swagger UI at /docs.
// /openapi.json is still served. Useful when an SPA wants to own /docs for
// its own in-product documentation page.
func DisableDefaultDocs() Option {
	return func(a *App) { a.disableDefaultDocs = true }
}

// New creates a new Neutron application.
func New(opts ...Option) *App {
	logger := slog.Default()
	a := &App{
		router:    newRouter(),
		lifecycle: newLifecycle(logger),
		logger:    logger,
		config: &Config{Server: ServerConfig{
			Addr:              ":8080",
			ReadTimeout:       5 * time.Second,
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       120 * time.Second,
			ShutdownTimeout:   30 * time.Second,
		}},
		oaInfo: OpenAPIInfo{Title: "Neutron API", Version: "1.0.0"},
	}
	for _, o := range opts {
		o(a)
	}
	return a
}

// Router returns the application router.
func (a *App) Router() *Router {
	return a.router
}

// OpenAPI returns the auto-generated OpenAPI 3.1 specification.
// The spec is built lazily on first access from registered routes and
// re-generated when routes were registered after the last build (GO-13):
// a spec cached before later registrations was silently stale. The
// generation counter is shared with every Group, so a grouped registration
// invalidates the cache exactly like a root one (NA-05).
func (a *App) OpenAPI() *OpenAPISpec {
	a.openapiMu.Lock()
	defer a.openapiMu.Unlock()
	return a.openapiLocked()
}

// openapiLocked is OpenAPI with a.openapiMu already held.
func (a *App) openapiLocked() *OpenAPISpec {
	gen := a.router.Generation()
	if a.openapi == nil || a.openapiGen != gen {
		routes := a.router.snapshotRoutes()
		a.openapi = generateOpenAPI(routes, a.oaInfo)
		a.openapiGen = gen
		a.openapiJSON = nil
	}
	return a.openapi
}

// openapiJSONBytes returns the marshaled spec, cached per generation so the
// endpoint does not re-marshal on every request but also cannot serve bytes
// from before a later registration (NA-05).
func (a *App) openapiJSONBytes() ([]byte, error) {
	a.openapiMu.Lock()
	defer a.openapiMu.Unlock()
	a.openapiLocked()
	if a.openapiJSON == nil {
		data, err := json.MarshalIndent(a.openapi, "", "  ")
		if err != nil {
			return nil, err
		}
		a.openapiJSON = data
	}
	return a.openapiJSON, nil
}

// Build registers the framework's default routes (/openapi.json, /docs,
// /health). It is idempotent, and both Run and Handler call it.
//
// These used to be registered inside Run, which meant the handler a test
// exercised through Handler() served a different set of routes than the one
// production served through Run() — the four routes most likely to be probed by
// a load balancer or an uptime check were exactly the ones no test could see.
//
// A route the application already registered is left alone rather than
// overwritten or treated as a collision: defining your own /health is normal,
// and a framework default should yield to it silently rather than panic on
// startup.
func (a *App) Build() {
	if a.built || a.disableDefaultRoutes {
		return
	}
	a.built = true

	// The default endpoint resolves the current spec for every request rather
	// than bytes serialized once here: a registration after Build() used to be
	// invisible to /openapi.json until the process restarted (NA-05). The
	// spec and its bytes are still cached, keyed to the shared generation, so
	// the common case is a map lookup, not a re-marshal.
	a.router.handleIfAbsent("GET /openapi.json", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := a.openapiJSONBytes()
		if err != nil {
			http.Error(w, "OpenAPI serialization failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = w.Write(data)
	}))
	if !a.disableDefaultDocs {
		a.router.handleIfAbsent("GET /docs", SwaggerUI(a.OpenAPI()))
		a.router.handleIfAbsent("GET /docs/", SwaggerUI(a.OpenAPI()))
	}
	a.registerHealthCheck()
}

// Handler returns the root http.Handler with all global middleware applied,
// including the framework's default routes — so a test drives the same routes
// production does.
func (a *App) Handler() http.Handler {
	a.Build()
	var h http.Handler = a.router
	for i := len(a.middleware) - 1; i >= 0; i-- {
		h = a.middleware[i](h)
	}
	return h
}

// Run starts the HTTP server with graceful shutdown on SIGTERM/SIGINT.
//
// A non-empty addr is used as given. An empty addr derives the listen address
// from NEUTRON_HOST and NEUTRON_PORT (contract §6), each falling back to the
// corresponding part of the configured Server.Addr (default ":8080" — all
// interfaces, port 8080). An invalid NEUTRON_PORT is an error.
//
// When the drain starts, every request context's ShutdownSignal fires, so
// streaming responses end promptly instead of holding the drain for the whole
// ShutdownTimeout; ordinary in-flight requests still finish normally. Run
// then waits, within the same ShutdownTimeout, for handlers that called
// HoldDrain (the neutronrealtime WebSocket and SSE handlers do), which
// http.Server.Shutdown does not track once they hijack the connection.
func (a *App) Run(addr string) error {
	return a.run(addr, runHooks{})
}

// runHooks lets tests drive run without real OS signals or a fixed port.
type runHooks struct {
	// signals replaces signal.Notify: it returns the channel that starts the
	// drain and a function that releases it.
	signals func() (<-chan os.Signal, func())
	// listening is called with the bound address once the server accepts.
	listening func(net.Addr)
}

func (a *App) run(addr string, hooks runHooks) error {
	addr, err := a.listenAddr(addr)
	if err != nil {
		return err
	}

	a.Build()

	// Start lifecycle hooks
	ctx := context.Background()
	if err := a.lifecycle.start(ctx); err != nil {
		return err
	}

	srv := a.newServer(addr)

	// H1: Server.Shutdown neither cancels request contexts nor tracks hijacked
	// connections, so streams would hold the drain for the full timeout and
	// WebSocket handlers would still be closing when Run returned. Every
	// request context carries the drain: its ShutdownSignal closes when the
	// drain starts, and HoldDrain registers the handlers Run waits for.
	drain := NewDrain()
	srv.BaseContext = func(net.Listener) context.Context {
		return drain.Context(context.Background())
	}
	srv.RegisterOnShutdown(drain.Start)

	a.logger.Info("server starting", "addr", addr)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		// GO-11: a bind/listen failure must still stop the hooks that
		// started successfully, or their resources leak on startup exit.
		if stopErr := a.lifecycle.stopWithBudget(ctx); stopErr != nil {
			a.logger.Error("lifecycle shutdown error", "error", stopErr)
			return errors.Join(err, stopErr)
		}
		return err
	}
	if hooks.listening != nil {
		hooks.listening(ln.Addr())
	}

	// Graceful shutdown
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	var quit <-chan os.Signal
	if hooks.signals != nil {
		var release func()
		quit, release = hooks.signals()
		defer release()
	} else {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
		defer signal.Stop(ch)
		quit = ch
	}

	select {
	case sig := <-quit:
		a.logger.Info("shutdown signal received", "signal", sig.String())
	case err := <-errCh:
		if err != http.ErrServerClosed {
			// GO-11: a serve failure must still stop the hooks that started.
			if stopErr := a.lifecycle.stopWithBudget(ctx); stopErr != nil {
				a.logger.Error("lifecycle shutdown error", "error", stopErr)
				return errors.Join(err, stopErr)
			}
			return err
		}
	}

	// Drain with timeout
	shutdownCtx, cancel := context.WithTimeout(ctx, a.config.Server.ShutdownTimeout)
	defer cancel()

	// GO-11: a shutdown timeout must not strand stop hooks with an expired
	// context. Force-close the connections Server.Shutdown was waiting on,
	// then run the hooks with a guaranteed-fresh bounded budget; hook errors
	// propagate instead of being logged and swallowed.
	if err := srv.Shutdown(shutdownCtx); err != nil {
		a.logger.Error("server shutdown error", "error", err)
		srv.Close()
	}
	// Shutdown does not wait for hijacked connections: wait for the
	// WebSocket handlers to send their close frames and run OnClose.
	if err := drain.Wait(shutdownCtx); err != nil {
		a.logger.Error("long-lived handlers still running at shutdown timeout",
			"handlers", drain.Held(), "error", err)
	}

	// Stop lifecycle hooks in reverse order
	if err := a.lifecycle.stopWithBudget(shutdownCtx); err != nil {
		a.logger.Error("lifecycle shutdown error", "error", err)
		return fmt.Errorf("neutron: lifecycle shutdown: %w", err)
	}

	a.logger.Info("server stopped")
	return nil
}

// newServer builds the http.Server Run serves with, from the configuration.
// A zero ReadHeaderTimeout or IdleTimeout is passed through, so net/http
// falls back to ReadTimeout exactly as before those fields existed.
func (a *App) newServer(addr string) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           a.Handler(),
		ReadTimeout:       a.config.Server.ReadTimeout,
		ReadHeaderTimeout: a.config.Server.ReadHeaderTimeout,
		WriteTimeout:      a.config.Server.WriteTimeout,
		IdleTimeout:       a.config.Server.IdleTimeout,
	}
}

// listenAddr resolves the address Run listens on. An explicit addr always
// wins; otherwise NEUTRON_HOST / NEUTRON_PORT override the host and port of
// the configured Server.Addr independently.
func (a *App) listenAddr(addr string) (string, error) {
	if addr != "" {
		return addr, nil
	}
	host, port := "", "8080"
	if cfg := a.config.Server.Addr; cfg != "" {
		h, p, err := net.SplitHostPort(cfg)
		if err != nil {
			return "", fmt.Errorf("neutron: invalid Server.Addr %q: %w", cfg, err)
		}
		host = h
		if p != "" {
			port = p
		}
	}
	if v, ok := os.LookupEnv("NEUTRON_HOST"); ok && v != "" {
		host = strings.TrimSuffix(strings.TrimPrefix(v, "["), "]")
	}
	if v, ok := os.LookupEnv("NEUTRON_PORT"); ok && v != "" {
		n, err := strconv.ParseUint(v, 10, 16)
		if err != nil || n < 1 {
			return "", fmt.Errorf("neutron: invalid NEUTRON_PORT %q: must be an integer between 1 and 65535", v)
		}
		port = strconv.FormatUint(n, 10)
	}
	return net.JoinHostPort(host, port), nil
}

func (a *App) registerHealthCheck() {
	a.router.handleIfAbsent("GET /health", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := map[string]any{
			"status":  "ok",
			"version": a.oaInfo.Version,
		}
		// Contract §7: nucleus reflects the HEALTH of the nucleus dependency.
		// No checker → "unconfigured". With a checker, prefer a LIVE probe:
		// `IsNucleus` reports features detected earlier by a version query —
		// a previously identified database can be down while identity stays
		// true (GO-12). Checkers that implement Ping get a real bounded
		// connectivity check; a failed probe degrades the response.
		if a.nucleusChecker == nil {
			resp["nucleus"] = "unconfigured"
		} else if pinger, ok := a.nucleusChecker.(interface {
			Ping(context.Context) error
		}); ok {
			probeCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			if err := pinger.Ping(probeCtx); err != nil {
				resp["status"] = "degraded"
				resp["nucleus"] = "disconnected"
				resp["error"] = "nucleus dependency unreachable"
				JSON(w, http.StatusServiceUnavailable, resp)
				return
			}
			resp["nucleus"] = "connected"
		} else if a.nucleusChecker.IsNucleus() {
			resp["nucleus"] = "connected"
		} else {
			resp["nucleus"] = "disconnected"
		}
		JSON(w, http.StatusOK, resp)
	}))
}
