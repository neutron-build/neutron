# Changelog

All notable changes to the Neutron ecosystem will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

Go SDK `go/v0.4.2` and `go/v0.5.0`, not yet tagged. v0.4.2 holds only the
fixes below; v0.5.0 includes it. See the [Go README](go/README.md) and
`FRAMEWORK_CONTRACT.md` §5, §8, §10–§12.

### Go v0.5.0

#### Added

- `neutron.ShutdownSignal(ctx)`: a channel `App.Run` closes when the graceful
  drain starts, so streaming handlers can end instead of holding the drain
  until `ShutdownTimeout`. `neutron.HoldDrain(ctx)` registers a handler that
  hijacks its connection, and `App.Run` waits for those handlers after
  `http.Server.Shutdown` (which does not track hijacked connections), within
  the same `ShutdownTimeout`. `neutron.Drain` (`NewDrain`, `Context`,
  `Start`, `Wait`) wires both for apps that run their own `http.Server`
  around `App.Handler()`; `neutron.ContextWithShutdownSignal` sets the signal
  alone.
- `neutron.LongLived()` route middleware clears the server's read and write
  deadlines for one route and stops any enclosing `Timeout`.
  `neutron.StopTimeout(ctx)` does the same from a handler. The opt-out is
  chosen by routing, never by request headers.
- `ServerConfig.ReadHeaderTimeout` (default 5s, `READ_HEADER_TIMEOUT`) and
  `ServerConfig.IdleTimeout` (default 120s, `IDLE_TIMEOUT`), passed to
  `http.Server`.
- `neutron.CrossOrigin(CrossOriginOptions)`: request-forgery protection with
  Go's `http.CrossOriginProtection`, refusing cross-origin browser requests
  with unsafe methods as 403 problem+json. `DefaultStackConfig.CrossOrigin`
  places it after RateLimit and before Auth. Unlike the standard library,
  it compares the `Origin` scheme too when `Sec-Fetch-Site` is absent: on a
  request received over TLS, or with `CrossOriginOptions.SiteScheme` set
  (`"https"` behind a TLS-terminating proxy), an `http://` origin on the same
  host is refused.
- The `neutron_novalidate` build tag compiles out go-playground/validator
  (about 2.8 MB). It fails closed: a typed route whose input declares
  `validate` tags panics at registration.
- `neutronjobs/scheduler`: a recurring scheduler with no database. Cron
  schedules follow Vixie DST rules with a per-schedule zone (`CRON_TZ=` or
  `InLocation`), `Every` is aligned to the Unix epoch, and every occurrence
  is claimed in a `Store` (memory or file) before it runs, so it runs at most
  once. Missed occurrences catch up once. The package imports no database
  driver.
- `neutronjobs.NewSQLScheduleStore`, a schedule store shared through the
  `_neutron_schedules` table (created by `Queue.EnsureSchema`), so replicas
  enqueue each occurrence once. `WithScheduleID` and `WithScheduleStore`
  configure `Queue.Schedule`. It refuses a claim more than
  `scheduler.ClockTolerance` (1 minute) ahead of the database's clock with
  `scheduler.ErrClockAhead`, so a replica with a fast clock cannot claim
  occurrences ahead of the others. A claim already in the future (a clock
  stepped forward and corrected) does not stall a schedule: the scheduler
  carries on from the current time under a second key
  (`scheduler.ClockStepSuffix`) and does not run the future occurrence again.
- `neutronrealtime.NewWebSocketHandler(WebSocketOptions)`: routes client
  messages to `OnMessage` instead of relaying them, with a per-request room,
  an Origin check (`TrustedOrigins`), pings, per-write deadlines, close with
  1001 on drain and 1008 on a rejected client. `Pinger` and `StatusCloser` are
  optional interfaces for `WebSocketConn`.
- `Conn.TrySend` replies to one client without blocking, counting a full
  buffer in `Dropped`.
- `Conn.SendControl(ctx, msg)`: a control lane for replies that must not be
  dropped (acknowledgements, refusals, a "messages were dropped" notice). The
  WebSocket writer sends it ahead of the `Send` backlog; it is never counted
  in `Dropped`, and when its few slots are full it waits for `ctx` or the
  connection's end (`ErrConnClosed`).
- `Conn.CloseWith(code, reason)` closes a WebSocket connection with a chosen
  status code (1008 for a revoked session, 4000–4999 for the application)
  from any goroutine, not only by returning an error from `OnMessage`.
- Before a close requested by `OnMessage` or `CloseWith`, the WebSocket
  writer first writes what is already queued (control lane, then `Send`,
  within `WriteTimeout`), so a reply queued just before the close reaches the
  client. The writer used to choose at random between the close and a queued
  reply, and lost the reply about once in 150 closes.
- `neutronrealtime/coderws`, an `Upgrader` built on `github.com/coder/websocket`
  (new module dependency, linked only by programs that import `coderws`).
- Hub history: `NewHub(WithHistory(n))`, `Hub.Publish` (each message's
  position, a `Cursor` of a random per-incarnation `Epoch` and a sequence
  number, through an encode callback), `History` and `SubscribeFrom` (replay
  and subscribe with no gap and no duplicate, from a `Cursor`), `Latest`,
  `DropRoom`, `Message.Cursor`, `Cursor.String` and `ParseCursor`
  (`"epoch:seq"`, for SSE event IDs). A cursor from another incarnation of a
  room (a restart, another replica, a dropped room) is reported incomplete,
  never resumed. `NewHub` gains a variadic options parameter
  (source-compatible).
- `neutronrealtime.NewSSEHandler(SSEOptions, fn)` with a goroutine-safe
  `SSEStream`: event IDs, `LastEventID` for resume, a `: ping` heartbeat
  (default 15s), a rolling per-write deadline (default 30s), and a context
  cancelled on disconnect, failed write or drain.
- `neutronrealtime/nucleusbridge`: `SSE(client, channel)` for
  `NewSSEHandler` and `ToHub`, the LISTEN/NOTIFY bridges outside
  `neutronrealtime`. `ToHub` listens again, with backoff (`WithBackoff`,
  `WithOnError`), when its connection fails, including when the server's
  `idle_session_timeout` ends the LISTEN session; `SSE` and
  `nucleus.Client.Listen` return instead, so set that timeout above your
  quietest channel or to 0 for long-lived streams. Notifications sent while
  no connection is listening are lost.
- Golden fixtures `contracts/schedule/golden.json` and
  `contracts/streaming/sse-framing.json`, read by the Go tests.

#### Changed

- **`Queue.Schedule` runs on `neutronjobs/scheduler`.** A spec naming hours
  now runs once on a fall-back night (it ran twice) and once at the jump on a
  spring-forward night (it was skipped). Each occurrence is claimed before it
  is enqueued, and an occurrence missed while the process was down catches up
  once when the store remembers an earlier claim. **A second `Schedule` with
  the same id, by default the same job type and spec, now returns an error**;
  use `WithScheduleID`. The id is free again as soon as the first schedule's
  `ctx` is cancelled. A spec that can never fire (30 February) is an error.
  Spec semantics that differ from robfig/cron, which parsed specs before:
  - `@every d` fires at multiples of `d` since the Unix epoch (`@every 1h` on
    the hour in UTC), not `d` after the schedule started or last ran, and a
    sub-second remainder is kept instead of being rounded down.
  - `@every` shorter than 1s is an error. robfig/cron silently ran it once a
    second; for a shorter period in process, use `scheduler.Every`.
  - A day-of-month or day-of-week field that covers its whole range without
    `*` (`1-31`, `0-6`) counts as unrestricted, as in Vixie cron: `0 0 1-31 *
    1` now fires on Mondays only, where robfig/cron fired every day.
- `neutron.New()` without `WithConfig`, and `LoadConfig`, now set
  `ReadHeaderTimeout` 5s and `IdleTimeout` 120s, so the keep-alive idle limit
  goes from 5s (the `ReadTimeout` fallback) to 120s. A `Config` built by hand
  that leaves them zero behaves as before.
- `Timeout` uses a stoppable timer instead of `context.WithTimeout`. Its
  context reports the same deadline and error until stopped.
- `WebSocketHandler` and `WebSocketHandlerWithRoom` keep their signatures and
  echo behaviour but run on `NewWebSocketHandler`: they now refuse a browser
  request whose `Origin` host differs from `Host` (403), ping connections
  that support it, stop any enclosing `Timeout`, and close with 1001 when the
  drain starts. **Behind a reverse proxy that rewrites `Host` to the
  upstream's address, every browser connection is now refused with 403**, and
  these constructors take no options. Migrate to `NewWebSocketHandler` with
  the public origin in `TrustedOrigins` and the relay in `OnMessage`
  (`hub.BroadcastAll(msg)`, or `hub.Broadcast(room, msg)` with `Room` set);
  see "Behind a proxy" in the Go realtime docs. Passing the original host
  through the proxy (nginx: `proxy_set_header Host $host;`) also works.
- `SSEHandler` runs on `NewSSEHandler` with the heartbeat off, so it writes
  the same bytes; its context is now also cancelled when the drain starts.
- `App.Run` binds with `net.Listen` before serving and releases its signal
  registration when it returns.
- `Recover` logs the request ID (quoted) with the panic, so the panic can be
  matched with the access-log line.
- `NucleusStream` and `NucleusHubBridge` (deprecated) are generic over the
  client, so `neutronrealtime` no longer imports `nucleus`, and a program
  that imports it without the database no longer links pgx. Calls with a
  `*nucleus.Client` compile unchanged; an untyped `nil` client now needs a
  conversion, and the functions cannot be used as values without
  instantiation.

#### Deprecated

- `neutronrealtime.SSEHandler`: use `NewSSEHandler`. Not removed before 1.0.
- `neutronrealtime.NucleusStream` and `NucleusHubBridge`: use
  `nucleusbridge.SSE` and `nucleusbridge.ToHub`.

#### Planned for v0.6.0

- Remove `NucleusStream` and `NucleusHubBridge`. (`neutronrealtime` already
  no longer imports `nucleus` or pgx; `TestCorePackagesStayDriverFree`
  checks the whole package.)

### Go v0.4.2

#### Fixed

- `WebSocketHandler` and `WebSocketHandlerWithRoom` return when the client
  disconnects. The writer goroutine, the socket and the hub entry leaked
  until a later broadcast failed, which in a quiet room never happened. Each
  write now has a 10s deadline. When the writer stops (a failed write or
  ping, or the request ending) it closes the socket, so an adapter whose
  `ReadMessage` ignores its context, such as one over gorilla/websocket,
  also returns.
- `SSEHandler` streams no longer end at the server's `WriteTimeout` (10s
  under `App.Run`): a rolling 30s per-write deadline replaces it.
- `SSEHandler` writes each line of multi-line data as its own `data:` field
  (CR, LF and CRLF all end a line), so a payload cannot end its event early or
  inject fields; an event name with a line break is refused.
- `SSEHandler` flushes through `http.ResponseController`, so a middleware
  wrapper needs only `Unwrap`, and `send` returns a failed flush instead of
  reporting success.
- `nucleus` scanning honours `db:"-"`, prefers an explicit `db` tag over a
  name inferred from `json` or the field name, ignores `db` tag options
  (`db:"name,nullable"`), and parses PostgreSQL's text timestamps.

#### Added

- `Conn.Dropped()` counts messages a full `Send` buffer discarded.

#### Changed

- When two untagged fields infer the same column, `nucleus` scanning fills
  the first declared one (previously the last).

## [2026-10-30]

### Fixed

- TypeScript core 0.4.1: island layout, nested-island and island import
  resolution fixes.

See [TypeScript release notes](typescript/CHANGELOG.md).

## [2026-10-26]

### Changed

- TypeScript core and CLI 0.4.0 move to zod 4 (GHSA-mrhx-c7xc-m3w5) and make
  shared caching opt-in per middleware. `@neutron-build/create` 0.1.10 generates
  projects pinned to this pair. sql 0.2.0, nucleus 0.3.0 and data 0.3.0 carry the
  data-layer audit fixes; ai, security, ops and otel get patch releases.

See [TypeScript release notes](typescript/CHANGELOG.md).

## [2026-09-30]

### Changed

- TypeScript core and CLI 0.3.0 require atomic shared-cache publication and
  revision-fenced session stores. `create-neutron` 0.1.7 and the universal CLI
  generate projects pinned to this pair.
- Go SDK 0.3.0 requires Go 1.26. Session middleware requires a versioned atomic
  store. Complete WebAuthn ceremonies use go-webauthn 0.18.2; legacy unverified
  credentials require authenticated recovery and re-enrollment.

### Fixed

- Nucleus 1.2.0 refuses failed durable engine opens, propagates columnar WAL
  failures, fences uncertain persistence outcomes and preserves other tables'
  acknowledged buffered rows during columnar replacement.
- Derived FTS/vector/zone-map images use generation coordination and conservative
  transaction fallbacks. Conditional deletes validate the visible row revision
  before publication, preventing competing stale transaction replacements.
- Migration adoption preflights every checksum and snapshots file inputs before
  waiting for ownership. Nucleus metadata DDL limitations remain explicit.

### Breaking

- Nucleus retired the insecure encrypted-index modes. Their constructor and SQL
  surfaces fail closed; legacy base rows remain readable. This does not retire
  page-level encryption at rest.

See [TypeScript release notes](typescript/CHANGELOG.md),
[authentication migration](go/neutronauth/README.md) and
[model boundaries](nucleus/docs/MODEL_SEMANTICS.md) for requirements and limits.

## [0.1.0] - 2026-02-25

### Added

#### Neutron RS (Rust Web Framework)
- HTTP/1.1, HTTP/2, and HTTP/3 support
- Convention-driven middleware and routing
- WebSocket support
- 18 crates covering core, CLI, GraphQL, gRPC, jobs, Redis, Postgres, OAuth, SMTP, storage, cache, OpenTelemetry, Stripe, and WebAuthn
- 600+ tests passing

#### Neutron TS (TypeScript UI Framework)
- SSR with file-based routing
- Preact with signals-based reactivity
- View transitions, shallow routing, control flow components
- Tag-based cache invalidation, CSP, incremental prefetch
- Server Islands, build adapters, fonts API
- 177 tests passing

#### Neutron Mojo (ML Library)
- Typed tensors with SIMD kernels
- Full inference pipeline with tokenizer, quantization, KV cache, attention, and transformer
- GGUF and SafeTensors model loading
- Speculative decoding, LoRA, mixture of experts
- Continuous batching and request scheduling
- 110+ test suites

#### Nucleus (Database Engine)
- Multi-model database with SQL, KV, Vector, Timeseries, Document, Graph, FTS, Geo, and Pub/Sub
- PostgreSQL wire protocol compatibility
- MVCC snapshot isolation and WAL crash recovery
- Columnar storage engine with filter pushdown
- Encryption at rest and LZ4 compression
- Connection pooling and embedded API
- 2161 tests passing
