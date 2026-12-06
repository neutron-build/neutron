# Neutron CLI

The universal command-line tool for the Neutron ecosystem.

One binary for every language Neutron supports. Scaffold projects, manage a local
Nucleus database, run migrations, launch Studio, generate typed clients from your
schema, build mobile and desktop apps, and expose Nucleus to AI agents over the
Model Context Protocol -- all from `neutron`.

Written in Go on top of [Cobra](https://github.com/spf13/cobra) and
[Viper](https://github.com/spf13/viper). It talks to Nucleus (or any PostgreSQL
server) over the pgwire protocol via [pgx](https://github.com/jackc/pgx). It
compiles to a single self-contained binary (~25 MB from a local `go build` on
this platform) with no runtime dependencies.

## Install

From source (Go 1.26+):

```bash
cd cli && go build -o bin/neutron . && ./bin/neutron --help
```

Platforms: Linux and macOS, amd64 and arm64, natively. Windows is supported
through WSL (install and run the Linux build inside it); a native Windows
build compiles in CI but is not released.

The signed release process publishes platform archives under `cli/v*` tags
alongside `neutron-manifest-v1.txt` and two detached signatures over its exact
bytes: Ed25519 (`neutron-manifest-v1.txt.sig`) and, from v0.5.2 on, ML-DSA-65
(`neutron-manifest-v1.txt.mldsa65.sig`, FIPS 204, pure, empty context). The
installer needs Python 3, OpenSSL with Ed25519 support, and either `sha256sum`
or `shasum`.

Dual-signature rollout: v0.5.2 is the first dual-signed release and the first
whose updater pins both keys. `neutron upgrade` from v0.5.2 on requires both
signatures for any release at or above 0.5.2, rejects a present but invalid
ML-DSA-65 signature on any release, and still accepts Ed25519-only releases
before 0.5.2. The v0.5.1 updater checks only the Ed25519 signature and ignores
the extra asset, so it upgrades to v0.5.2 unchanged. The installer always
verifies Ed25519. For releases at or above 0.5.2 it downloads the ML-DSA-65
signature and verifies it when OpenSSL supports ML-DSA-65 (3.5 or newer);
with an older OpenSSL it prints a note and relies on Ed25519, unless
`NEUTRON_REQUIRE_MLDSA=1` is set, which refuses to install without the
ML-DSA-65 check.
Once a signed CLI is installed, use `neutron upgrade`. Homebrew installations
continue to delegate to `brew upgrade neutron`.

For v0.5.0, use an independently authenticated installation path to bootstrap
the first signed CLI. For example, use an authenticated package manager or obtain
the release public key through an independent trusted channel and verify the
manifest and the installer before running it. The v0.5.0 updater cannot verify
the identity of its own replacement. With an independently obtained Ed25519
public key in PEM format, verify the downloaded manifest with:

```sh
openssl pkeyutl -verify -pubin -inkey neutron-release-public.pem -rawin \
  -in neutron-manifest-v1.txt -sigfile neutron-manifest-v1.txt.sig
```

With OpenSSL 3.5+ and the ML-DSA-65 public key in PEM format, also verify:

```sh
openssl pkeyutl -verify -pubin -inkey neutron-release-mldsa65.pem -rawin \
  -in neutron-manifest-v1.txt -sigfile neutron-manifest-v1.txt.mldsa65.sig
```

Confirm the intended version and compare the byte count and SHA-256 of the
downloaded `install.sh` with its row in the verified manifest before running it.

### Release signing

Use a dedicated Ed25519 key for each release environment. The public pin is
standard Base64 of the raw 32-byte key. Configure `NEUTRON_RELEASE_PUBLIC_KEY`
as a release repository variable and `NEUTRON_RELEASE_PRIVATE_KEY` as a
restricted release secret containing the private PEM. The ML-DSA-65 key uses
`NEUTRON_RELEASE_MLDSA_PUBLIC_KEY` (repository variable, standard Base64 of the
raw 1952-byte key) and `NEUTRON_RELEASE_MLDSA_PRIVATE_KEY` (secret in the
`cli-release` environment, limited to `cli/v*` tags, holding the Base64 of the
32-byte FIPS 204 seed; create one with `go run ./scripts/mldsa65 keygen <file>`
from `cli/`). Use separate keys for
staging. The package script embeds both public pins in the Go executable, and
`cli/scripts/render-installer.sh` bakes the same pins into the hosted installer.
Both require provisioned pins to verify releases. Rotating the pin requires
another independently authenticated installation.

For a local signing rehearsal, keep the private key outside the checkout. With
OpenSSL and a private temporary directory in the working shell:

```sh
key_dir=$(mktemp -d)
openssl genpkey -algorithm Ed25519 -out "$key_dir/release.pem"
NEUTRON_RELEASE_PUBLIC_KEY=$(
  openssl pkey -in "$key_dir/release.pem" -pubout -outform DER |
    tail -c 32 | openssl base64 -A
)
export NEUTRON_RELEASE_PUBLIC_KEY
NEUTRON_RELEASE_MLDSA_PUBLIC_KEY=$(cd cli && go run ./scripts/mldsa65 keygen "$key_dir/mldsa.seed")
export NEUTRON_RELEASE_MLDSA_PUBLIC_KEY
version=0.9.1
mkdir "$key_dir/artifacts"
sh cli/scripts/package.sh "$version" "$(go env GOOS)" "$(go env GOARCH)" "$key_dir/artifacts"
sh cli/scripts/render-installer.sh > "$key_dir/artifacts/install.sh"
python3 cli/scripts/sign-release.py "$version" "$key_dir/artifacts" "$key_dir/release.pem" \
  --mldsa-key "$key_dir/mldsa.seed"
```

The manifest is ASCII with a final LF. After `neutron-cli-release-v1`, each
line contains six single-space-separated fields in this order. Version, OS,
architecture, filename, exact bytes, and lowercase SHA-256. Lines are ordered by filename.
The installer and checksum list use `- -` for OS and architecture. The
`.sig` file holds the raw 64-byte Ed25519 signature over the complete manifest,
and the `.mldsa65.sig` file the raw 3309-byte ML-DSA-65 signature over the same
bytes.

Before publishing, verify that the release signing key matches the embedded
pin and test the signed upgrade and the independently authenticated installer
against the staged artifacts. The release workflow refuses to publish if the
signing key and pin differ.

## Commands

| Command | What it does |
|---------|--------------|
| `new <name>` | Scaffold a new project in a chosen language (python, typescript, go, rust, zig, julia) |
| `init` | Add a `neutron.toml` (and `migrations/`) to an existing project |
| `dev` | Detect the project language and start its dev server |
| `project check` / `plan` / `run` | Validate, inspect and run tasks for an experimental multi-service application |
| `db` | Manage a local Nucleus instance -- subcommands `start`, `stop`, `status`, `reset` |
| `migrate` | Apply SQL migrations to PostgreSQL (Nucleus refused) -- subcommands `status`, `create <name>`, `down [N]` |
| `seed` | Run a SQL seed file against the database |
| `generate` | Generate typed code from a table schema (go, ts, rust, python, elixir, zig) |
| `studio` | Launch the embedded Studio web UI in the browser |
| `repl` | Interactive SQL shell (delegates to `nucleus shell` when the binary is present) |
| `mcp` | Start a Model Context Protocol server that exposes Nucleus as tools |
| `native` | Build and run mobile apps (iOS & Android) -- subcommands `init`, `dev`, `run`, `build` |
| `desktop` | Build and run Tauri 2.0 desktop apps -- subcommands `dev`, `build`, `preview` |
| `doctor` | Diagnose the local environment: runtimes, database connectivity, configuration |
| `upgrade` | Self-update the CLI to the latest release |
| `version` | Print the CLI version and, if reachable, the connected Nucleus version |
| `completion` | Generate a shell completion script (bash, zsh, fish, powershell) |

### Global flags

| Flag | Purpose |
|------|---------|
| `--url` | Database URL, overrides config and `DATABASE_URL` |
| `--config` | Explicit config file (default: nearest `neutron.toml`) |
| `--verbose` | Enable debug logging |
| `--no-color` | Disable colored output |

## Quick Start

For migrations, provision a PostgreSQL database first and set `DATABASE_URL`
to its connection URL. Scaffold with `neutron new my-api --lang go`, enter the
project, then run `neutron --url "$DATABASE_URL" migrate` to apply pending
migration files. The generated Go application reads `NEUTRON_DATABASE_URL`
before `DATABASE_URL`; ensure it selects that same PostgreSQL database before
starting `neutron dev`.

For experimental local Nucleus development, `neutron db start` downloads and
starts the local engine. It does not make `neutron migrate` applicable:
the CLI file workflow refuses Nucleus. Use the experimental language SDK
migration APIs (`go/nucleus` or `@neutron-build/nucleus`) within their documented
limits; SDK startup is not a promise to apply CLI migration files.

Generate a typed client for a table, or every table in a schema:

```bash
neutron generate --table users --lang ts --out ./src/db/
neutron generate --all --lang go --out ./gen
```

For an opt-in multi-language development session, see the
[experimental application coordinator example](examples/application/README.md).
An `[application]` table lets `dev` start native commands with dependency readiness
and coordinated shutdown on macOS and Linux. Projects without that table retain
the existing language delegation.

## neutron mcp

The `mcp` command turns Neutron into an agent-native tool surface over the Model
Context Protocol. By default it offers 24 read-only tools: 17 over the SQL and
Nucleus data models, 5 inspection and planning tools, and `search_docs` and
`get_doc` for the Neutron documentation. `--allow-writes` adds one write tool,
`execute_sql`.

```bash
# stdio transport (default) -- for Claude Desktop, Cursor, Windsurf, Zed, Continue
neutron mcp --db postgres://localhost:5432/mydb

# HTTP transport -- MCP + OpenAI-compatible + plain REST surfaces on one port
neutron mcp --transport http --port 7700 --db postgres://localhost:5432/mydb

# Print tool schemas without starting a server
neutron mcp --dump-schema openai     # OpenAI function-calling JSON
neutron mcp --dump-schema mcp        # MCP tools/list JSON
neutron mcp --dump-schema markdown   # human-readable, paste into a system prompt
```

**Read-only by default.** On PostgreSQL every read tool runs inside a
`READ ONLY` transaction that is rolled back, so a data-modifying CTE,
`SELECT INTO`, `nextval()` or `EXPLAIN ANALYZE` of a write fails in the server.
The connection is then closed rather than returned to the pool (after
`pg_advisory_unlock_all()`), so a session advisory lock, dblink connection or
setting cannot outlive a read. Built-in functions whose effects escape both
the rollback and the session are refused by name (`pg_terminate_backend`,
`pg_stat_reset*`, `pg_logical_emit_message`, replication slot and origin
functions, `dblink*`, server file functions, ...).
Nucleus database reads also request a rolled-back `READ ONLY` transaction.
The measured engine refuses `NEXTVAL` through views, scalar subqueries and
`WHERE` predicates without advancing the sequence. An additional lexical
guard refuses data-modifying keywords, row locks, `EXPLAIN ANALYZE`,
every function the engine classifies as mutating (`KV_SET`, `DOC_INSERT`,
`GRAPH_ADD_NODE`, `NEXTVAL`, ...) and `GRAPH_QUERY` unless its argument is one
string literal of read-only Cypher. The guard reads names the way the servers
do (every whitespace they accept, comments, quoted and `U&"..."` identifiers,
any case) and refuses a name wherever it appears, not only before `(`.
Both engines refuse multiple statements. `cypher_query` refuses clauses that
change the graph.

Limits of the name check: it cannot see through a user-defined function, view
or operator that wraps one of the refused functions, and on Nucleus a mutating
function the engine adds outside its own lists would pass. Connect the MCP
server as a low-privilege role (most of those functions need superuser or an
explicit grant); that, not the guard, is what bounds an agent on PostgreSQL.
Protection for unverified Nucleus specialty functions and their wrappers
remains **best-effort**. Use a trusted principal; the tested `NEXTVAL` paths
do not establish complete specialty read-only enforcement.

**Writes are an explicit tool.** `execute_sql` exists only when the server is
started with `--allow-writes`; it runs one statement in its own transaction,
commits it, and reports the touched models' actual limits. `query_sql` stays
read-only either way. Over HTTP, `--allow-writes` also requires
`NEUTRON_MCP_TOKEN`, and the HTTP transport binds `127.0.0.1` unless `--host`
says otherwise; a non-loopback `--host` requires `NEUTRON_MCP_TOKEN`, which is
then checked on every request. The HTTP transport answers only requests
addressed to `localhost`, a loopback address or the `--host` name, and only
browser origins listed with `--allow-origin` (default none; DNS-rebinding
protection).
`migration_status` reads only the `--migrations` directory.

**Structured, redacted results.** Each result carries the engine, the access
class, how read-only was enforced, the touched models' transaction and
durability limits, and the names of any redacted fields, as MCP
`structuredContent` and as the JSON text content. Values under secret-looking
names (`password`, `password_hash`, `token`, `api_key`, `apiKey`, `secret`, ...)
are replaced with `[redacted]`; matching is by name, so a secret stored under
an innocuous name is not detected. `--no-redact` turns it off. Connection
passwords are masked in logs and errors. The REST surfaces answer
`{"result": <data as JSON text>, "structured": <envelope>}`.

Over the HTTP transport the server answers on several surfaces for maximum client
compatibility: `POST /mcp` (JSON-RPC 2.0), `GET /openai/tools`,
`POST /openai/tools/call`, `GET /tools`, and `POST /tools/{name}`.

### MCP flags

| Flag | Default | Purpose |
|------|---------|---------|
| `--db` | -- | Database URL (overrides `DATABASE_URL` and config) |
| `--transport` | `stdio` | Transport: `stdio` or `http` |
| `--host` | `127.0.0.1` | HTTP bind address (only used with `--transport http`) |
| `--port` | `7700` | HTTP port (only used with `--transport http`) |
| `--dump-schema` | -- | Print schema and exit: `openai`, `mcp`, or `markdown` |
| `--allow-writes` | `false` | Offer `execute_sql`; over HTTP also requires `NEUTRON_MCP_TOKEN` |
| `--no-redact` | `false` | Return values under secret-looking names |
| `--migrations` | `migrations` | Migrations directory for `migration_status` and `inspect_table` |
| `--log` | `false` | Write debug logs to stderr |

### Tools

| Tool | Model | Purpose |
|------|-------|---------|
| `list_tables` | SQL | List SQL tables with column counts and row estimates |
| `describe_table` | SQL | Describe a table's columns, types, nullability, and primary key |
| `list_nucleus_models` | All | Counts the engine exposes per Nucleus model |
| `query_sql` | SQL | Run one read-only statement |
| `kv_get` | KV | Get a single key's value |
| `kv_scan` | KV | List keys by prefix |
| `fts_search` | FTS | Full-text search with BM25 ranking and optional fuzzy matching |
| `vector_search` | Vector | Nearest-neighbor search (cosine, l2, or inner) |
| `cypher_query` | Graph | Run a read-only Cypher query |
| `doc_find` | Document | Query documents with a JSON filter |
| `ts_range` | TimeSeries | Range average or count over an epoch-millisecond window |
| `geo_distance` | Geo | Haversine distance (metres) between two lat/lon points |
| `blob_list` | Blob | List blob keys by prefix |
| `stream_range` | Streams | Read entries from a stream over a time window |
| `datalog_query` | Datalog | Evaluate a Datalog query |
| `cdc_changes` | CDC | Read change events after a sequence number |
| `pubsub_list` | PubSub | List active pub/sub channels |
| `engine_limits` | All | The engine and every model's availability, transaction, durability and hazards, with evidence |
| `inspect_table` | All | One table's schema, migrations, plan, sample rows, bound graph nodes and change events |
| `migration_status` | SQL | Applied and pending migrations with checksum status (PostgreSQL) |
| `explain_sql` | SQL | `EXPLAIN (FORMAT JSON)` of a read, never executed (PostgreSQL) |
| `plan_schema_changes` | SQL | The CLI planner's statements and risk for schema edits, not applied (PostgreSQL) |
| `execute_sql` | All | With `--allow-writes` only: run one statement and commit it |

Example Claude Desktop entry (`~/.config/Claude/claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "nucleus": {
      "command": "neutron",
      "args": ["mcp"],
      "env": { "DATABASE_URL": "postgres://localhost:5432/mydb" }
    }
  }
}
```

## Configuration

The CLI reads `neutron.toml`, walking up from the current directory, and falls
back to `~/.neutron/config.toml`. Environment variables `DATABASE_URL` /
`NUCLEUS_URL`, `NEUTRON_LANG`, and `NO_COLOR` are honored.

```toml
[database]
url = "postgres://localhost:5432/neutron"

[studio]
port = 4983

[project]
lang = "go"

[nucleus]
version = "latest"
port = 5432
data_dir = "nucleus_data"
```

## Testing

Unit tests cover the command layer and the internal packages:

```bash
go test ./...
```

Some tests exercise database-dependent paths and expect a reachable Nucleus or
PostgreSQL instance at `DATABASE_URL`.

## License

MIT

### Optional PostgreSQL scalar read models

`neutron generate --table samples --lang python --profile lossless-read-v1 --out ./gen/`
selects an additive read profile shared with Studio's **Codegen read profile**
selector. The default remains `legacy`; its numeric mappings can lose precision
(TypeScript `number`, Python `float`, Go `float64`). Existing legacy output is
unchanged. Lossless read v1 supports TS/Python/Go only and checks actual
PostgreSQL catalog type identity; unsupported columns fail generation rather
than silently becoming strings. With `--all`, all tables are validated before
any output is written for an unsupported-field failure.

This is a selected-row representation, not an insert/update model, schema
migration authority or runtime TypeScript decoder. See the exact type,
nullability and transport contract in
[GENERATED.md](../contracts/data/GENERATED.md). Temporal, array, domain, enum,
composite, JSON and floating-point types are outside this initial profile.


Studio stores local connections and saved queries under `~/.neutron` by default.
Set `NEUTRON_STUDIO_DATA_DIR` to an absolute private directory (mode 0700) to
isolate an instance or disposable test profile. Connection and saved-query files
stay in that directory; changing the setting does not copy or delete other
profiles. Malformed saved-query state causes startup to fail rather than silently
resetting it. Studio remains a local operator tool; use a database role with the
permissions appropriate to that instance.
