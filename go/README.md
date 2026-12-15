# Neutron Go

Go SDK for the Neutron ecosystem — an HTTP application framework and a Nucleus
database client covering all 14 data models, in one Go module:
`github.com/neutron-build/neutron/go` (Go 1.26+).

```bash
go get github.com/neutron-build/neutron/go
```

## Packages

| Package | What it is |
|---|---|
| `nucleus` | Nucleus client — feature detection, transactions, all 14 data models |
| `orm` | Typed PostgreSQL query core over a caller-owned pgx executor, independent of `nucleus` ([README](orm/README.md)); `orm/http` and `orm/otel` add request sessions and tracing |
| `neutron` | HTTP app: router, composable middleware, OpenAPI 3.1, RFC 7807 errors |
| `neutronauth` | JWT, OAuth, WebAuthn, sessions, RBAC, API keys ([session and WebAuthn migration](neutronauth/README.md)) |
| `neutroncache` | Tiered / LRU / HTTP-response caching |
| `neutronjobs` | Background job queue and cron |
| `neutronrealtime` | WebSocket hub, SSE, Nucleus stream subscriptions |
| `neutronmcp` | MCP client/server building blocks |
| `neutrontest` | Test helpers |
| `neutroncli` | The `neutron-go` entrypoint (scaffolding) |

Commands: `cmd/neutron-go` (scaffolding) and `cmd/neutron-ormgen` (generates
typed `orm` column bundles from struct tags; needs no database).

Every package is imported separately; a binary links only what it imports.
The `nucleus` SQL path runs every query over pgx's simple protocol and decodes
through text, so it behaves the same on Nucleus and PostgreSQL; an application
that targets PostgreSQL only and wants prepared statements and native decoding
can use `orm` with its own pgx pool instead.

## Nucleus client

`nucleus.Connect` opens a pgx pool and detects Nucleus capabilities via
`SELECT VERSION()`. Every data model is a typed handle on the client:

```go
client, err := nucleus.Connect(ctx, "postgres://localhost:5432/mydb")

client.SQL()        // relational queries
client.KV()         // kv := client.KV(); kv.Set(ctx, key, val, nucleus.WithTTL(time.Hour))
client.Vector()     // Insert, Search
client.TimeSeries() // Insert, Last, RangeAvg
// also Document(), Graph(), FTS(), Geo(), Blob(), Streams(),
// Columnar(), Datalog(), CDC(), PubSub()

err = client.WithTx(ctx, nil, func(tx *nucleus.Tx) error {
    // retries serialization failures (40001/25P02) with full-jitter
    // backoff; lock timeouts (55P03) are surfaced, never retried
    return nil
})
```

`WithTx` is the contract's reference retry helper
(`FRAMEWORK_CONTRACT.md` §3.14); its test asserts a `55P03` is attempted
exactly once.

## Migration metadata namespace

The SDK migration APIs infer one persistent metadata schema from `current_schema()`
at the start of each invocation and qualify all history and claim operations,
including transaction writes, adoption, diagnostics and force-unlock. Configure
the connection search path so that its first existing schema is the intended
migration schema. Temporary shadows, a history or claim found in a later search
path schema, and metadata views or unlogged tables are refused before metadata mutation; remove the
shadow or configure the intended schema first. Quoted schema identifiers are
supported. Existing history version columns must have actual builtin
`pg_catalog.int2`, `int4` or `int8` identity; domains and custom types are refused
before claim metadata is created. Canonical CLI text-ID histories still require
`neutron migrate`.

This freezes metadata resolution across pooled connections and migration SQL
using `SET LOCAL search_path`. Supplied up/down SQL retains its own name-resolution
semantics. Connections must target the same database and authorization principal;
this does not pin a session or protect metadata from privileged concurrent DDL.
The row claim, explicit recovery, checksums and adoption rules are unchanged.

Actual persistent catalog identity is required. Published Nucleus 1.2.0 lacks the
required `pg_catalog.to_regclass` capability, so these migration, status,
lock-info and force-unlock APIs refuse that experimental provider path with an
unsupported namespace profile before mutation. PostgreSQL wire compatibility
alone does not admit a migration provider. Other client SQL/model APIs are not
certified or refused by this migration-specific check.

## HTTP framework

Generic typed handlers — input and output types flow into OpenAPI generation
automatically:

```go
app := neutron.New(neutron.WithOpenAPIInfo("My API", "1.0.0"))
r := app.Router()

neutron.Get[neutron.Empty, User](r, "/api/users/:id", func(ctx context.Context, in neutron.Empty) (User, error) {
    return User{ID: 1, Name: "Alice"}, nil
})

_ = app.Run(":8080")
```

`app.Run("")` listens on `NEUTRON_HOST`/`NEUTRON_PORT` (default all interfaces,
port 8080; an invalid port is an error). A non-empty address always wins.

`GET /health`, `GET /openapi.json`, and `GET /docs` are mounted by default;
errors render as RFC 7807 `application/problem+json`; middleware
(`Logger`, `Recover`, rate limiting, and the rest of the contract stack) is
composed with `app.Router().Group(prefix, mw...)` or `WithMiddleware`.

### Composing your own stack

`neutron.New()` applies no middleware. Nothing wraps your routes, not even
`Recover`, until you add it with `WithMiddleware`. Each `WithMiddleware` call
appends, and the first layer added is the outermost.

`neutron.DefaultStack(cfg)` returns the contract order (`FRAMEWORK_CONTRACT.md`
§5) as a plain `[]neutron.Middleware`:

```
RequestID → Logging → Recovery → CORS → Compression → RateLimit → [CrossOrigin] → Auth → Timeout → OpenTelemetry
```

You configure its layers, not their order. Because the result is just a slice,
an app-specific layer can sit outside it, and your own auth gate goes in the
`Auth` slot:

```go
stack := neutron.DefaultStack(neutron.DefaultStackConfig{
    CORS:        &neutron.CORSOptions{AllowOrigins: []string{"https://app.example.com"}},
    Compress:    true,
    RateLimit:   &neutron.RateLimitConfig{RPS: 20, Burst: 40},
    CrossOrigin: &neutron.CrossOriginOptions{},
    Auth:        requireSession, // func(http.Handler) http.Handler
    Timeout:     15 * time.Second,
})
app := neutron.New(
    neutron.WithMiddleware(maintenanceMode), // outermost, before RequestID
    neutron.WithMiddleware(stack...),
)
```

A layer outside the stack runs before RequestID, Logging and Recovery. Its
requests carry no request ID, Recover does not catch its panics, and requests it
answers are not logged, so keep it to simple gates. In the `Auth` slot, the
gate runs after CORS has answered preflights and after RateLimit and
CrossOrigin have refused what they refuse. Route-specific layers such as
`LongLived` or a per-area auth check go on a group,
`app.Router().Group(prefix, mw...)`, and run inside the whole stack.
`ExampleDefaultStack` in `neutron/stack_example_test.go` runs this
composition.

### Request-forgery protection

`neutron.CrossOrigin(neutron.CrossOriginOptions{...})` wraps Go's
`http.CrossOriginProtection`. It refuses cross-origin browser requests with
unsafe methods (`POST`, `PUT`, `PATCH`, `DELETE`) with a 403 problem+json. It
detects them from `Sec-Fetch-Site`, or else by comparing the `Origin` host with
`Host`. It needs no token, so it is the recommended defence for JSON APIs.
Token-based `neutron.CSRF` remains for apps that must also protect old browsers
that send neither header.

- `TrustedOrigins` admits other origins, such as a separate front end.
- `InsecureBypassPatterns` exempts `ServeMux` patterns, such as a webhook.
- An invalid origin or pattern panics at construction.
- `GET`, `HEAD` and `OPTIONS` always pass, so a WebSocket upgrade (a `GET`)
  needs its own `Origin` check.
- Requests with neither header (curl, server-to-server) pass.

In `DefaultStack` it is the `CrossOrigin` field, placed after RateLimit and
before Auth.

### Timeouts and long-lived routes

`Run` builds its `http.Server` from `Config.Server`:

| Field | Env (`LoadConfig`) | Default | Bounds |
|---|---|---|---|
| `ReadTimeout` | `READ_TIMEOUT` | 5s | the whole request, body included |
| `ReadHeaderTimeout` | `READ_HEADER_TIMEOUT` | 5s | the request headers |
| `WriteTimeout` | `WRITE_TIMEOUT` | 10s | the whole response |
| `IdleTimeout` | `IDLE_TIMEOUT` | 120s | a keep-alive connection between requests |
| `ShutdownTimeout` | `SHUTDOWN_TIMEOUT` | 30s | the graceful drain |

A `ReadHeaderTimeout` or `IdleTimeout` left at zero (a `WithConfig` written
before they existed) falls back to `ReadTimeout`, as in `net/http`.

The whole-request deadlines stay on for every route. A route whose response may
outlive them (a download, an upload, an SSE stream) opts out with
`neutron.LongLived()` as route or group middleware. It clears the server's read
and write deadlines for that request and stops any enclosing `Timeout`:

```go
r.Group("/live", neutron.LongLived()).HandleFunc("GET /events", events)
```

The opt-out is chosen by routing, never by request headers, so a client cannot
escape `Timeout` by sending `Accept: text/event-stream`. A handler that decides
for itself calls `neutron.StopTimeout(ctx)`. A `LongLived` handler should still
set its own rolling write deadline with `http.ResponseController`.

### Graceful shutdown

On SIGTERM or SIGINT, `Run` stops accepting connections, drains in-flight
requests for up to `ShutdownTimeout`, then runs the `OnStop` hooks in reverse
order. `net/http` does not cancel request contexts during the drain, so a
response that ends only when its client leaves would hold the drain open. When
the drain starts, `Run` closes the channel returned by
`neutron.ShutdownSignal(r.Context())`. A streaming handler selects on that
channel and returns. Ordinary requests ignore it and finish normally. If you
run your own `http.Server` around `app.Handler()`, set it up with
`neutron.ContextWithShutdownSignal` (see its doc comment).

### Building without the validator

Typed inputs are checked against their `validate:` struct tags by
`go-playground/validator`, which adds roughly 2.8 MB to a small binary. A
service that validates its own input can drop it with
`go build -tags neutron_novalidate`. That build fails closed: registering a
typed route whose input type (or any struct inside it) declares a `validate`
tag panics at startup, and so does `neutron.Validate` on such a value, so
input the types say to reject is never silently accepted. Measure the saving
for your Go version with `sh go/benchmarks/binary-size/size.sh`.

## WebSockets

`neutronrealtime.NewWebSocketHandler` upgrades a request and sends each client
message to `OnMessage`; nothing is relayed to other clients unless your code
does it. The `neutronrealtime/coderws` package supplies the `Upgrader`, built
on `github.com/coder/websocket`. It is a separate import, so `neutronrealtime`
alone links no WebSocket library.

```go
hub := neutronrealtime.NewHub()
ws := neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
    Upgrader: coderws.Upgrader(coderws.Options{}), // 64 KiB read limit by default
    Hub:      hub,
    Room:     func(r *http.Request) (string, error) { return r.PathValue("room"), nil },
    OnMessage: func(r *http.Request, c *neutronrealtime.Conn, msg []byte) error {
        c.TrySend([]byte("ack")) // reply to this client only
        return nil               // an error closes with 1008
    },
})
app.Router().Handle("GET /ws/{room}", ws)
```

- The handler checks `Origin` before upgrading: the Origin's host must equal
  the request's `Host`, or the origin must be listed in `TrustedOrigins`.
  Requests without `Origin` (non-browser clients) pass. `CrossOrigin` does not
  cover upgrades, because they are `GET` requests.
- It stops any enclosing `Timeout`. When the graceful drain starts it closes
  connections with status 1001, so clients reconnect to a live instance.
- Each connection has a `SendBuffer` (default 256). When the buffer is full,
  broadcasts and `Conn.TrySend` drop the message for that client and count
  it in `Conn.Dropped`, so a slow client never blocks the sender.
- `WebSocketHandler` and `WebSocketHandlerWithRoom` are the chat-style
  relays: they rebroadcast every client message to the hub or room, sender
  included.

## Testing

```bash
go test ./...
```

Tests live beside each package (`grep -r '^func Test' --include='*_test.go' .`
counts them; the `orm` `*_live_test.go` files need `NEUTRON_ORM_TEST_DATABASE_URL` and skip
without one). CI: `.github/workflows/go.yml` builds, vets, and tests the whole
module on every change to `go/**`.

---

*This file replaced a pre-implementation design document (2026-08-19). That
document described a multi-module layout (`nucleus-go/kv`, `nucleus-go/vector`,
...), an API that was never built (`ParseConfig`, `kv.New`, `CollectRows`), "9
data models", and ended with "Status: Planned — not yet implemented" — for an
SDK that already shipped tests and a CI workflow. Found by the S97 claims audit.
The module path is `github.com/neutron-build/neutron/go` (the `neutron-dev`
path never existed as a GitHub org; the design doc used
`github.com/neutron-build/nucleus-go`).*
