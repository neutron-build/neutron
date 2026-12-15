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
| `neutronjobs` | Durable background job queue, and recurring jobs with `Queue.Schedule` |
| `neutronjobs/scheduler` | Database-free recurring scheduler: Vixie-DST cron, per-schedule zones, `@every`, claim-before-run stores |
| `neutronrealtime` | WebSocket hub with optional history, WebSocket and SSE handlers |
| `neutronrealtime/coderws` | The WebSocket `Upgrader`, built on `github.com/coder/websocket` |
| `neutronrealtime/nucleusbridge` | Nucleus LISTEN/NOTIFY into an SSE stream or a hub room |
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
detects them from `Sec-Fetch-Site`, or else by comparing the `Origin` with the
request: its host with `Host`, and its scheme with the site's. It needs no token, so it is the recommended defence for JSON APIs.
Token-based `neutron.CSRF` remains for apps that must also protect old browsers
that send neither header.

- `TrustedOrigins` admits other origins, such as a separate front end.
- `InsecureBypassPatterns` exempts `ServeMux` patterns, such as a webhook.
- `SiteScheme` (`"https"` or `"http"`) is the scheme browsers use to reach
  the site. Without `Sec-Fetch-Site`, an `Origin` on the same host but another
  scheme (`http://example.com` posting to `https://example.com`) is refused.
  It defaults to `https` for a request received over TLS; set it behind a
  TLS-terminating proxy, where Go cannot tell, or the host alone is compared.
- An invalid origin, pattern or `SiteScheme` panics at construction.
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
channel and returns. Ordinary requests ignore it and finish normally.
`http.Server.Shutdown` does not wait for hijacked connections, so a WebSocket
handler calls `defer neutron.HoldDrain(r.Context())()` before upgrading, and
`Run` waits for every such handler, within the same `ShutdownTimeout`, before
it returns. The `neutronrealtime` WebSocket and SSE handlers do both. If you
run your own `http.Server` around `app.Handler()`, wire it with a
`neutron.Drain` (see its doc comment): `BaseContext` returns
`drain.Context(...)`, `RegisterOnShutdown(drain.Start)`, and after
`srv.Shutdown` call `drain.Wait(ctx)`.

### Building without the validator

Typed inputs are checked against their `validate:` struct tags by
`go-playground/validator`, which adds roughly 2.8 MB to a small binary. A
service that validates its own input can drop it with
`go build -tags neutron_novalidate`. That build fails closed: registering a
typed route whose input type (or any struct inside it) declares a `validate`
tag panics at startup, and so does `neutron.Validate` on such a value, so
input the types say to reject is never silently accepted. Measure the saving
for your Go version with `sh go/benchmarks/binary-size/size.sh`.

## Realtime

The WebSocket upgrader (`coderws`) and the Nucleus bridges (`nucleusbridge`)
are separate imports, so an app links `github.com/coder/websocket` or the
database driver only if it uses them. `neutronrealtime` itself does not
import `nucleus` or pgx.

### WebSockets

`neutronrealtime.NewWebSocketHandler` upgrades a request and sends each client
message to `OnMessage`; nothing is relayed to other clients unless your code
does it. The `neutronrealtime/coderws` package supplies the `Upgrader`, built
on `github.com/coder/websocket`.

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
- `Conn.SendControl(ctx, msg)` is for replies that must arrive even when
  `Send` is full: an acknowledgement, a refusal, a "you missed N messages"
  notice. It goes on a separate lane that the writer sends ahead of the
  `Send` backlog, and is never dropped. When the lane's few slots are full it
  waits for `ctx`, or returns `ErrConnClosed` once the connection ends.
- `Conn.CloseWith(code, reason)` closes the connection from any goroutine
  with a chosen status code, such as 1008 when a session is revoked or
  4000–4999 for your own codes. OnClose runs as usual.
- Before a close requested by an `OnMessage` error or `CloseWith`, the writer
  first sends what is already queued (control lane, then `Send`, within
  `WriteTimeout`), so a reply queued just before the close arrives ahead of
  the close frame.
- `WebSocketHandler` and `WebSocketHandlerWithRoom` are the chat-style
  relays: they rebroadcast every client message to the hub or room, sender
  included. Since v0.5.0 they make the same `Origin` check and take no
  options, so behind a proxy that rewrites `Host` (to the upstream's address)
  browsers get 403. Move to `NewWebSocketHandler` and list the public origin
  in `TrustedOrigins`; to keep the relay, broadcast from `OnMessage`:

  ```go
  neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
      Upgrader:       up,
      Hub:            hub,
      TrustedOrigins: []string{"https://app.example.com"},
      OnMessage: func(_ *http.Request, _ *neutronrealtime.Conn, msg []byte) error {
          hub.BroadcastAll(msg) // or hub.Broadcast(room, msg) with Room set
          return nil
      },
  })
  ```

  Or have the proxy pass the original `Host` through (nginx:
  `proxy_set_header Host $host;`).

### Server-Sent Events

`neutronrealtime.NewSSEHandler(opts, fn)` writes the stream headers and calls
`fn` with an `SSEStream`. `Send(Event{ID, Name, Data, Retry})` is safe from
several goroutines, writes each event whole and flushes it. Each line of
`Data` becomes its own `data:` field, and a line break in `ID` or `Name` is
refused, so a payload cannot inject fields. The framing is pinned by
`contracts/streaming/sse-framing.json`.

```go
app.Router().Handle("GET /events", neutronrealtime.NewSSEHandler(
    neutronrealtime.SSEOptions{}, // 15s heartbeat, 30s per-write deadline
    func(ctx context.Context, s *neutronrealtime.SSEStream) error {
        for {
            select {
            case <-ctx.Done(): // client gone, write failed, or the drain started
                return nil
            case t := <-ticks:
                if err := s.Send(neutronrealtime.Event{Name: "tick", Data: []byte(t)}); err != nil {
                    return err
                }
            }
        }
    }))
```

- An idle stream gets a `: ping` comment every `Heartbeat` (default 15s), so
  proxies keep it open.
- The stream outlives the server's `WriteTimeout` and stops any enclosing
  `Timeout`. Each write has its own rolling deadline, `SSEOptions.WriteTimeout`
  (default 30s).
- `ctx` is cancelled when the graceful drain starts, so the browser
  reconnects to a live instance.
- `SSEHandler` still works, with the same bytes as before, but is deprecated
  in favour of `NewSSEHandler`.

### Hub history and resume

`neutronrealtime.NewHub(neutronrealtime.WithHistory(n))` keeps the last `n`
messages of every room. `hub.Publish(room, encode)` gives each message the
room's next position, a `neutronrealtime.Cursor` (`Epoch`, `Seq`), and calls
`encode(pos)` to build its bytes, so your wire format stays yours. Every
subscriber receives a room's messages in sequence order.
`hub.SubscribeFrom(room, conn, after)` subscribes and returns what the client
missed since the cursor `after`, with no gap and no duplicate. `complete` is
false when that cannot be proven: the messages have left the ring, or `after`
belongs to another incarnation of the room. `Broadcast` and `BroadcastAll`
stay unsequenced and unrecorded.

Sequence numbers restart at 1 after a process restart and after `DropRoom`,
and each replica numbers its own rooms, so a bare number from elsewhere can
name different messages. The epoch is random for each incarnation of a room,
and a cursor whose epoch differs is never resumed from. `hub.Latest(room)`
returns the current cursor, for a client that loads the room's state from
your database and resumes from there.

Use `pos.String()` (`"epoch:seq"`) as the SSE event ID and a reconnecting
browser sends it back as `Last-Event-ID` (`SSEStream.LastEventID()`); parse
it with `neutronrealtime.ParseCursor`. When `complete` is false, or the ID
does not parse, send an `event: reset` so the client reloads its state.
`Example_resumableSSE` in `neutronrealtime/example_sse_test.go` is the full
pattern, and `examples/realtime-chat` runs it across several instances.
Rooms with history live until `DropRoom`.

### Nucleus notifications

`neutronrealtime/nucleusbridge` connects LISTEN/NOTIFY to the realtime
types:

```go
// Each notification on "orders" becomes one SSE event.
app.Router().Handle("GET /orders/events", neutronrealtime.NewSSEHandler(
    neutronrealtime.SSEOptions{}, nucleusbridge.SSE(client, "orders")))

// Forward a channel to a hub room until ctx ends.
go nucleusbridge.ToHub(ctx, client, "orders", hub, "orders")
```

`ToHub` uses `Broadcast`, so its messages are not sequenced. Call
`hub.Publish` from your own `client.Listen` callback if you want history.

If the listening connection fails, `ToHub` listens again on a fresh one,
backing off from 100ms to 30s (`nucleusbridge.WithBackoff`,
`nucleusbridge.WithOnError`); notifications sent in the gap are lost, as
LISTEN/NOTIFY does not buffer. `SSE` and `client.Listen` do not reconnect:
they return. A server `idle_session_timeout` counts a connection waiting on
LISTEN as idle, so it ends those streams on quiet channels; set it above your
longest quiet period, or to 0.
`nucleusbridge.SSE` and `ToHub` replace the deprecated
`neutronrealtime.NucleusStream` and `NucleusHubBridge`, which are planned for
removal in v0.6.0.

## Jobs and schedules

`neutronjobs.Queue` is a durable job queue in the database (`_neutron_jobs`).
`Queue.Schedule` enqueues a job at every occurrence of a cron spec:

```go
q := neutronjobs.NewQueue(client)
_ = q.EnsureSchema(ctx) // also creates _neutron_schedules for the SQL store
err := q.Schedule(ctx, "CRON_TZ=Europe/London 30 1 * * *", "nightly-report", nil,
    neutronjobs.WithScheduleStore(neutronjobs.NewSQLScheduleStore(client)))
```

- Daylight saving follows Vixie cron rules. A spec that names hours runs once
  when a fall-back repeats its time, and once, at the jump, when a
  spring-forward skips it. A wildcard-hour spec such as `*/15 * * * *`
  follows elapsed time.
- Each occurrence is claimed in the schedule's store before the job is
  enqueued. With `NewSQLScheduleStore`, every replica can call `Schedule` and
  each occurrence is still enqueued once, and a restart catches up once on
  the latest missed occurrence. The default store is memory private to the
  schedule, which forgets everything on restart or when the schedule is
  cancelled.
- Claims assume clocks within a minute of each other
  (`scheduler.ClockTolerance`). The SQL store refuses a claim more than that
  ahead of the database's clock, so a replica with a fast clock cannot claim
  occurrences in the future; it logs and skips them. A claim that is already
  in the future (a forward clock step, later corrected) does not stall the
  schedule: it carries on from the current time, and the future occurrence
  does not run again. See "Clock steps" in the `scheduler` package docs for
  what this costs.
- The schedule id defaults to `jobType + " " + spec`. A second `Schedule`
  with the same id is an error; set one with `WithScheduleID`.

`neutronjobs/scheduler` is the same engine without a database, for recurring
work in one process. It imports only the standard library and
`robfig/cron`:

```go
s := scheduler.New(scheduler.WithStore(store)) // NewMemoryStore() by default
_ = s.Add("cleanup", scheduler.MustCron("0 3 * * *", scheduler.InLocation(loc)),
    func(ctx context.Context, at time.Time) error { return cleanup(ctx) })
_ = s.Add("poll", scheduler.Every(5*time.Minute), poll) // aligned to the Unix epoch

app := neutron.New(neutron.WithLifecycle(neutron.LifecycleHook{
    Name: "scheduler", OnStart: s.Start, OnStop: s.Stop,
}))
```

`scheduler.NewFileStore(path)` keeps claims in one JSON file for a single
process with a disk. Missed occurrences run once (`WithCatchUp`,
`WithMaxLateness`), and an overlapping run is skipped unless the entry is
added with `AllowOverlap()`. A `Schedule` is any type with
`Next(time.Time) time.Time`, so calendar rules cron cannot express ("last
day of the month") plug in directly. The cron semantics are pinned by
`contracts/schedule/golden.json` and `FRAMEWORK_CONTRACT.md` §11.

## Testing

```bash
go test ./...
```

Tests live beside each package (`grep -r '^func Test' --include='*_test.go' .`
counts them; the `orm` `*_live_test.go` files need `NEUTRON_ORM_TEST_DATABASE_URL` and skip
without one). CI: `.github/workflows/go.yml` builds, vets, and tests the whole
module on every change to `go/**` and to the `contracts/schedule` and
`contracts/streaming` fixtures the tests read.

---

*This file replaced a pre-implementation design document (2026-08-19). That
document described a multi-module layout (`nucleus-go/kv`, `nucleus-go/vector`,
...), an API that was never built (`ParseConfig`, `kv.New`, `CollectRows`), "9
data models", and ended with "Status: Planned — not yet implemented" — for an
SDK that already shipped tests and a CI workflow. Found by the S97 claims audit.
The module path is `github.com/neutron-build/neutron/go` (the `neutron-dev`
path never existed as a GitHub org; the design doc used
`github.com/neutron-build/nucleus-go`).*
