//! Postgres wire protocol handler — bridges pgwire to the Nucleus executor.
//!
//! Supports both the simple query protocol (text queries) and the extended
//! query protocol (prepared statements with bind parameters).
//!
//! Additional features:
//!   - LISTEN/NOTIFY async notification delivery via pgwire NotificationResponse
//!   - Extended query pipeline mode with per-Sync error isolation
//!   - Large Objects API (lo_creat, lo_open, lo_read, lo_write, lo_close, lo_unlink)

pub mod compression;
pub mod error_codec;
pub mod kv_fast_path;
pub mod overload;

#[cfg(test)]
mod tests_malformed_frames;
#[cfg(test)]
mod tests_row_description;

use std::collections::HashMap;
use std::fmt::Debug;
use std::net::IpAddr;
use std::sync::Arc;

use async_trait::async_trait;
use dashmap::DashMap;
use futures::sink::{Sink, SinkExt};
use futures::{FutureExt, StreamExt, stream};
use tokio::sync::broadcast;

use pgwire::api::auth::sasl::{
    SASLState,
    scram::{SCRAM_ITERATIONS, ScramAuth, gen_salted_password},
};
use pgwire::api::auth::{
    AuthSource, DefaultServerParameterProvider, LoginInfo, Password as AuthPassword,
    StartupHandler, finish_authentication, protocol_negotiation,
    save_startup_parameters_to_metadata,
};
use pgwire::api::cancel::CancelHandler;
use pgwire::api::copy::CopyHandler;
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    CopyResponse, DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldFormat,
    FieldInfo, QueryResponse, Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::PortalStore;
use pgwire::api::{
    ClientInfo, ClientPortalStore, PgWireConnectionState, PgWireServerHandlers, Type,
};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::cancel::CancelRequest;
use pgwire::messages::copy::{CopyData, CopyDone};
use pgwire::messages::extendedquery::{
    Bind, BindComplete, Close, CloseComplete, Parse, ParseComplete, TARGET_TYPE_BYTE_PORTAL,
    TARGET_TYPE_BYTE_STATEMENT,
};
use pgwire::messages::response::{CommandComplete, NotificationResponse};
use pgwire::messages::startup::{Authentication, PasswordMessageFamily, SecretKey};
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};

use compression::WireCompressor;
use error_codec::{ErrorCodec, PgWireErrorCodec};

use crate::executor::{ExecError, ExecResult, Executor};
use crate::types::{DataType, Value};

// ============================================================================
// Error Codec Management
// ============================================================================

/// Build a `PgWireError::UserError` from an `ExecError` with proper SQLSTATE.
/// Uses the PgWireErrorCodec to map errors consistently.
fn exec_error_to_pgwire(e: ExecError) -> PgWireError {
    let codec = PgWireErrorCodec;
    let details = codec.encode(&e);
    let sqlstate = codec.code_to_string(details.code);
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        sqlstate,
        details.message,
    )))
}

// ============================================================================
// Authentication
// ============================================================================

/// Length in bytes of the random salt generated for SCRAM-SHA-256 auth.
/// Matches PostgreSQL's default (16 bytes).
const SCRAM_SALT_LEN: usize = 16;

/// Stores credentials for password-based authentication.
///
/// When the server is configured with a `UserAuthenticator`, clients must
/// provide the correct username and password via the configured auth method
/// (SCRAM-SHA-256 by default, optional cleartext for legacy clients).
///
/// The shape of the credential returned to pgwire depends on `auth_method`:
///   - `Cleartext`: the raw password with no salt (the startup handler compares
///     it directly against the client-supplied password).
///   - `ScramSha256`: an RFC 5802 salted password `Hi(password, salt, iters)`
///     together with the `salt` it was derived from. pgwire's SCRAM flow
///     requires both — returning a salt-less password panics it at
///     `salt.expect("Salt required for SCRAM auth source")`.
#[derive(Debug, Clone)]
pub struct UserAuthenticator {
    username: String,
    password: String,
    /// Negotiated auth method; decides whether `get_password` returns cleartext
    /// or a SCRAM salted password + salt.
    auth_method: AuthMethod,
    /// Random salt used to derive the SCRAM salted password. Generated once at
    /// construction so it stays constant across the multi-round SCRAM exchange
    /// (the client is told this salt in server-first and must derive the same
    /// salted password). Unused for cleartext auth.
    salt: Vec<u8>,
}

impl UserAuthenticator {
    /// Create a new authenticator with the given credentials, defaulting to the
    /// default auth method (SCRAM-SHA-256).
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self::with_method(username, password, AuthMethod::default())
    }

    /// Create a new authenticator with an explicit auth method.
    pub fn with_method(
        username: impl Into<String>,
        password: impl Into<String>,
        auth_method: AuthMethod,
    ) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
            auth_method,
            salt: rand::random::<[u8; SCRAM_SALT_LEN]>().to_vec(),
        }
    }

    /// The expected username.
    pub fn username(&self) -> &str {
        &self.username
    }

    /// The expected password.
    pub fn password(&self) -> &str {
        &self.password
    }

    /// The auth method this authenticator produces credentials for.
    pub fn auth_method(&self) -> AuthMethod {
        self.auth_method
    }

    /// Override the auth method (keeps username/password/salt). Used by the
    /// handler to align a caller-supplied authenticator with the negotiated
    /// method so the returned credential is in the shape that flow expects.
    fn set_auth_method(&mut self, auth_method: AuthMethod) {
        self.auth_method = auth_method;
    }
}

#[async_trait]
impl AuthSource for UserAuthenticator {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<AuthPassword> {
        // Verify username first — reject unknown users with a clear error.
        let incoming_user = login.user().unwrap_or("");
        if incoming_user != self.username {
            return Err(PgWireError::InvalidPassword(incoming_user.to_owned()));
        }
        match self.auth_method {
            // Cleartext: the startup handler compares these bytes against the
            // client-supplied password directly, so hand back the raw password
            // with no salt.
            AuthMethod::Cleartext => Ok(AuthPassword::new(None, self.password.as_bytes().to_vec())),
            // SCRAM-SHA-256: pgwire needs the salted password + salt. Derive
            // Hi(password, salt, iterations) per RFC 5802 using pgwire's own
            // helper (SASLprep-normalizes then PBKDF2-HMAC-SHA256), with the
            // same iteration count pgwire advertises to the client.
            AuthMethod::ScramSha256 => {
                let salted = gen_salted_password(&self.password, &self.salt, SCRAM_ITERATIONS);
                Ok(AuthPassword::new(Some(self.salt.clone()), salted))
            }
        }
    }
}

/// Catalog-backed authentication source. It exposes only stored SCRAM salted
/// material and therefore never retains or recovers raw role passwords.
#[derive(Clone)]
struct CatalogAuthenticator {
    executor: Arc<Executor>,
}

impl std::fmt::Debug for CatalogAuthenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogAuthenticator")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl AuthSource for CatalogAuthenticator {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<AuthPassword> {
        let user = login.user().unwrap_or("");
        let (salt, salted) = self
            .executor
            .scram_credentials(user)
            .await
            .ok_or_else(|| PgWireError::InvalidPassword(user.to_owned()))?;
        Ok(AuthPassword::new(Some(salt), salted))
    }
}

/// Password authentication method for the wire protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuthMethod {
    /// PostgreSQL cleartext password exchange (only safe with TLS).
    Cleartext,
    /// SCRAM-SHA-256 challenge/response (recommended).
    #[default]
    ScramSha256,
}

// ============================================================================
// Login Rate Limiter
// ============================================================================

/// Tracks failed authentication attempts per source IP to prevent brute-force
/// attacks.  After [`MAX_FAILED_ATTEMPTS`] failures from the same IP within
/// [`LOCKOUT_SECS`] seconds, subsequent attempts are rejected immediately.
///
/// The table itself is bounded: entries are only removed on successful auth
/// from the same IP, so an internet scanner cycling source addresses (easy
/// over IPv6) would otherwise grow one entry per address forever. At
/// capacity, expired entries are pruned; if none are expired, the oldest is
/// dropped — a brand-new attacker IP displacing a stale one never weakens a
/// live lockout, because a lockout that matters is by definition recent.
struct LoginRateLimiter {
    /// Map from source IP → (failure_count, last_failure_instant).
    attempts: parking_lot::Mutex<std::collections::HashMap<IpAddr, (u32, std::time::Instant)>>,
    /// Maximum number of tracked IPs.
    capacity: usize,
}

/// Default bound on the auth-failure table. ~40 bytes an entry makes the
/// default table well under half a megabyte at full occupancy.
const DEFAULT_MAX_AUTH_FAILURE_ENTRIES: usize = 10_000;

impl LoginRateLimiter {
    /// Maximum consecutive failures before lockout.
    const MAX_FAILED_ATTEMPTS: u32 = 5;
    /// Lockout duration in seconds after exceeding the failure threshold.
    const LOCKOUT_SECS: u64 = 30;

    fn new() -> Self {
        Self {
            attempts: parking_lot::Mutex::new(std::collections::HashMap::new()),
            capacity: DEFAULT_MAX_AUTH_FAILURE_ENTRIES,
        }
    }

    fn with_capacity(capacity: usize) -> Self {
        Self {
            attempts: parking_lot::Mutex::new(std::collections::HashMap::new()),
            capacity: capacity.max(1),
        }
    }

    /// Returns `true` if the given IP is currently locked out due to too many
    /// recent failures.
    fn is_locked_out(&self, ip: IpAddr) -> bool {
        let attempts = self.attempts.lock();
        if let Some(&(count, last)) = attempts.get(&ip)
            && count >= Self::MAX_FAILED_ATTEMPTS
        {
            return last.elapsed().as_secs() < Self::LOCKOUT_SECS;
        }
        false
    }

    /// Record a failed authentication attempt from `ip`.
    fn record_failure(&self, ip: IpAddr) {
        let mut attempts = self.attempts.lock();
        if attempts.len() >= self.capacity && !attempts.contains_key(&ip) {
            // Prune expired records first — entries outside the lockout
            // window no longer represent anything the limiter would act on.
            attempts.retain(|_, (_, last)| last.elapsed().as_secs() < Self::LOCKOUT_SECS);
            // Still full: drop the least-recently-failing IP. Lockouts are
            // time-boxed, so the entry with the OLDEST last-failure instant is
            // the least useful one held.
            if attempts.len() >= self.capacity
                && let Some(oldest) = attempts
                    .iter()
                    .min_by_key(|(_, (_, last))| *last)
                    .map(|(k, _)| *k)
            {
                attempts.remove(&oldest);
            }
        }
        let entry = attempts.entry(ip).or_insert((0, std::time::Instant::now()));
        // Reset the counter if the lockout window has elapsed.
        if entry.1.elapsed().as_secs() >= Self::LOCKOUT_SECS {
            *entry = (1, std::time::Instant::now());
        } else {
            entry.0 += 1;
            entry.1 = std::time::Instant::now();
        }
    }

    /// Clear the failure record for `ip` (called on successful auth).
    fn clear(&self, ip: IpAddr) {
        self.attempts.lock().remove(&ip);
    }

    /// Current entry count (test/observability).
    #[cfg(test)]
    fn len(&self) -> usize {
        self.attempts.lock().len()
    }
}

// ============================================================================
// LISTEN/NOTIFY — Notification Registry
// ============================================================================

/// A pending notification to be delivered to a listening connection.
#[derive(Debug, Clone)]
pub struct PendingNotification {
    pub pid: i32,
    pub channel: String,
    pub payload: String,
}

/// Per-connection notification state: tracks which channels this connection
/// listens on and receives pending notifications from those channels.
///
/// `broadcast::Receiver`s cannot be merged, so there is one per LISTENed
/// channel and `flush_pending_notifications` drains them all. The receiver must
/// be the one created at LISTEN time: `subscribe()` positions a receiver at the
/// channel tail, so a receiver made at flush time can never observe a
/// notification sent before it — which is exactly why this used to store a
/// single receiver it never read and deliver nothing (S31-02).
struct ConnectionNotifyState {
    /// Channels this connection has subscribed to via LISTEN, each with the
    /// receiver subscribed at the moment the LISTEN was issued.
    receivers: HashMap<String, broadcast::Receiver<PendingNotification>>,
}

/// Shared notification registry — routes NOTIFY messages to all connections
/// that have called LISTEN on the corresponding channel.
///
/// Thread-safe via DashMap. Each channel maps to a broadcast sender; every
/// connection that LISTENs on a channel receives a clone of that sender's
/// receiver.
pub struct NotificationRegistry {
    /// channel_name → broadcast sender.
    channels: DashMap<String, broadcast::Sender<PendingNotification>>,
    /// Default broadcast capacity per channel.
    capacity: usize,
}

impl NotificationRegistry {
    fn new(capacity: usize) -> Self {
        Self {
            channels: DashMap::new(),
            capacity,
        }
    }

    /// Subscribe to a channel. Returns a receiver for notifications on that channel.
    fn listen(&self, channel: &str) -> broadcast::Receiver<PendingNotification> {
        let entry = self
            .channels
            .entry(channel.to_string())
            .or_insert_with(|| broadcast::channel(self.capacity).0);
        entry.subscribe()
    }

    /// Unsubscribe from a specific channel (no-op if not subscribed — the
    /// receiver is dropped by the caller's ConnectionNotifyState).
    fn unlisten(&self, _channel: &str) {
        // The receiver is dropped by the caller; the sender stays alive as
        // long as there are other subscribers. We could GC empty channels
        // here but it's not necessary for correctness.
    }

    /// Send a notification to all connections listening on `channel`.
    /// Returns the number of receivers that got the message.
    fn notify(&self, pid: i32, channel: &str, payload: &str) -> usize {
        if let Some(tx) = self.channels.get(channel) {
            tx.send(PendingNotification {
                pid,
                channel: channel.to_string(),
                payload: payload.to_string(),
            })
            .unwrap_or(0)
        } else {
            0
        }
    }

    /// Remove a channel entirely (used during cleanup when no subscribers remain).
    fn remove_channel_if_empty(&self, channel: &str) {
        if let Some(entry) = self.channels.get(channel)
            && entry.receiver_count() == 0
        {
            drop(entry);
            self.channels.remove(channel);
        }
    }
}

// ============================================================================
// Large Objects API
// ============================================================================

/// Modes for lo_open (matches PostgreSQL's INV_READ/INV_WRITE).
const INV_READ: i32 = 0x00040000;
const INV_WRITE: i32 = 0x00020000;

/// State for an open large object descriptor.
#[allow(dead_code)]
struct LargeObjectDescriptor {
    /// The blob key in the BlobStore (format: `lo/{oid}`).
    key: String,
    /// Object ID.
    oid: u32,
    /// Current read/write offset.
    offset: u64,
    /// Open mode flags.
    mode: i32,
}

/// Per-connection large object state: tracks open descriptors.
struct LargeObjectState {
    /// fd → descriptor.
    descriptors: std::collections::HashMap<i32, LargeObjectDescriptor>,
    /// Next file descriptor to allocate.
    next_fd: i32,
}

impl LargeObjectState {
    fn new() -> Self {
        Self {
            descriptors: std::collections::HashMap::new(),
            next_fd: 1,
        }
    }

    fn allocate_fd(&mut self) -> i32 {
        let fd = self.next_fd;
        self.next_fd += 1;
        fd
    }
}

/// First OID handed out for a large object, matching PostgreSQL's practice of
/// keeping user objects clear of the system range.
const FIRST_LO_OID: u32 = 100_000;

/// Format a large object OID into its BlobStore key.
fn lo_blob_key(oid: u32) -> String {
    format!("_lo/{oid}")
}

/// Does this statement call the large-object API?
///
/// Only used to give a legible refusal inside a transaction. The large-object
/// path auto-commits, so both protocols decline it in a transaction block —
/// and declining meant falling through to the SQL executor, which has no such
/// functions and answered `unknown function: LO_OPEN`. That reads as "large
/// objects are not implemented", sends the reader to the wrong place, and
/// aborts their transaction on the way. Say what is actually true instead.
fn is_large_object_call(sql: &str) -> bool {
    // Byte-wise prefix match: a `&str[..10]` slice panics when byte 10 falls
    // inside a multibyte character (e.g. `SELECT 'aé'`), which a remote peer
    // can send inside a transaction block — killing the connection task by
    // panic. Compare the ASCII prefix on bytes instead.
    sql.trim()
        .as_bytes()
        .get(..10)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"select lo_"))
}

// ============================================================================
// Query Parser (Extended Query Protocol)
// ============================================================================

/// Parses SQL strings for the extended query protocol.
///
/// Parsed statement: caches both the raw SQL and the parsed AST from the Parse
/// message. On Execute, the cached AST is cloned and parameter-substituted,
/// skipping the SQL parser entirely.
#[derive(Debug, Clone)]
pub struct ParsedStatement {
    pub sql: String,
    /// Cached AST from `sql::parse()`. `None` if parsing failed (fallback to string path).
    pub ast: Option<Vec<sqlparser::ast::Statement>>,
    /// Normalized SQL key for plan cache lookups (computed during Parse phase).
    /// Avoids the expensive `query.to_string()` + `normalize_sql_for_cache()` on Execute.
    pub plan_cache_key: Option<String>,
}

pub struct NucleusQueryParser {
    executor: Arc<Executor>,
}

impl NucleusQueryParser {
    fn new(executor: Arc<Executor>) -> Self {
        Self { executor }
    }
}

impl std::fmt::Debug for NucleusQueryParser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NucleusQueryParser").finish()
    }
}

impl Clone for NucleusQueryParser {
    fn clone(&self) -> Self {
        Self {
            executor: self.executor.clone(),
        }
    }
}

#[async_trait]
impl QueryParser for NucleusQueryParser {
    type Statement = ParsedStatement;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Self::Statement>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        // A Bind carries at most u16::MAX parameters, so a higher `$N` can
        // never be bound. Refused here, before anything is sized by it:
        // `SELECT $8000000000000000000` used to size the parameter-type
        // vectors at Describe/Bind and abort the whole process on the
        // allocation failure.
        let max_param = count_placeholders(sql);
        if max_param > MAX_BIND_PARAMS {
            return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_owned(),
                "42P02".to_owned(), // undefined_parameter
                format!(
                    "there is no parameter ${max_param} (at most {MAX_BIND_PARAMS} parameters can be bound)"
                ),
            ))));
        }
        // Use the executor's AST cache for ~5-10x faster repeated parses.
        // On cache hit, clones the cached AST and substitutes literals via
        // DFS walk instead of re-parsing the SQL string.
        let plan_cache_key;
        // Keyed variant: the key comes back as a value and rides in the
        // `ParsedStatement` to the Execute phase. It must NOT be routed through
        // a slot on the executor — Parse runs outside any session scope, so a
        // stashed key lands in the shared default session where a concurrently
        // parsing connection can consume it and execute the wrong statement's
        // plan.
        let ast = match self.executor.parse_with_ast_cache_keyed(sql) {
            Ok((stmts, key)) => {
                plan_cache_key = key;
                Some(stmts)
            }
            Err(_) => {
                plan_cache_key = None;
                // Fall back to raw parse (may still fail, but we store None).
                crate::sql::parse(sql).ok()
            }
        };
        Ok(ParsedStatement {
            sql: sql.to_owned(),
            ast,
            plan_cache_key,
        })
    }
}

// ============================================================================
// COPY FROM STDIN state
// ============================================================================

struct CopyInfo {
    table: String,
    columns: Option<Vec<String>>,
    delimiter: u8,
    is_csv: bool,
    is_binary: bool,
    has_header: bool,
}

struct CopyInProgress {
    table: String,
    columns: Option<Vec<String>>,
    delimiter: u8,
    is_csv: bool,
    is_binary: bool,
    has_header: bool,
    data: Vec<u8>,
    session_id: u64,
}

// ============================================================================
// Handler
// ============================================================================

/// Per-connection resource limits for the wire layer.
///
/// Every structure these bound is per-session state a client grows through
/// explicit protocol actions (Parse/Bind, LISTEN, lo_open) and that lives
/// until the matching release action or disconnect — so a bound is what
/// separates "a session has state" from "a session has unbounded state".
/// Overruns are REJECTIONS (SQLSTATE 54000), not evictions: these are
/// client-addressable handles, and silently dropping one turns the client's
/// next use into a confusing "not found" instead of an actionable refusal.
#[derive(Debug, Clone, Copy)]
pub struct WireLimits {
    /// Named prepared statements (extended-query Parse) per connection,
    /// counting also the SQL-level PREPARE map enforced by the executor.
    pub max_prepared_statements_per_session: usize,
    /// Named portals (extended-query Bind) per connection.
    pub max_portals_per_session: usize,
    /// Channels one connection may LISTEN on. Each channel holds a broadcast
    /// buffer with capacity 256, so this bounds real memory, not just counters.
    pub max_listen_channels_per_session: usize,
    /// Large-object descriptors one connection may hold open via lo_open.
    pub max_large_objects_per_session: usize,
    /// Tracked IPs in the failed-auth table (see [`LoginRateLimiter`]).
    pub max_auth_failure_entries: usize,
}

impl Default for WireLimits {
    fn default() -> Self {
        Self {
            max_prepared_statements_per_session: DEFAULT_MAX_PREPARED_STATEMENTS,
            max_portals_per_session: DEFAULT_MAX_PREPARED_STATEMENTS,
            max_listen_channels_per_session: DEFAULT_MAX_LISTEN_CHANNELS,
            max_large_objects_per_session: DEFAULT_MAX_LARGE_OBJECTS,
            max_auth_failure_entries: DEFAULT_MAX_AUTH_FAILURE_ENTRIES,
        }
    }
}

/// Default per-connection named-statement/portal cap. Named statements are
/// client-addressable protocol state; real pools hold single digits.
pub const DEFAULT_MAX_PREPARED_STATEMENTS: usize = 1024;
/// Default per-connection LISTEN-channel cap.
pub const DEFAULT_MAX_LISTEN_CHANNELS: usize = 1024;
/// Default per-connection open large-object descriptor cap.
pub const DEFAULT_MAX_LARGE_OBJECTS: usize = 1024;

/// Extended-query (named statement/portal) usage for one connection. The
/// pgwire crate's per-connection `MemPortalStore` is an unbounded BTreeMap
/// with no `len()` surface, so the handler keeps its own count at the
/// override points (`on_parse`/`on_bind`/`on_close`).
#[derive(Debug, Default, Clone, Copy)]
struct ExtendedQueryCounts {
    statements: usize,
    portals: usize,
}

/// The startup `server_version` a client sees in ParameterStatus. It is the same
/// identity `SHOW server_version` and `version()` report, so a driver that
/// admits an endpoint from the startup message and one that asks over SQL see
/// one engine identity (pgwire's own default would advertise `16.6-pgwire-*`).
fn startup_parameter_provider() -> DefaultServerParameterProvider {
    // The pgwire struct is non-exhaustive, so it cannot be built with a struct expression.
    #[allow(clippy::field_reassign_with_default)]
    {
        let mut provider = DefaultServerParameterProvider::default();
        provider.server_version = "16.0 (Nucleus)".to_string();
        provider
    }
}

/// The Nucleus query handler. Implements startup authentication, simple query,
/// and extended query (prepared statement) processing.
///
/// Also provides:
///   - LISTEN/NOTIFY notification delivery (piggy-backed on query responses)
///   - Extended query pipeline mode (error isolation per Sync boundary)
///   - Large Objects API (lo_creat / lo_open / lo_read / lo_write / lo_close / lo_unlink)
pub struct NucleusHandler {
    executor: Arc<Executor>,
    authenticator: Option<UserAuthenticator>,
    catalog_authenticator: Option<CatalogAuthenticator>,
    auth_method: AuthMethod,
    scram_auth: Option<ScramAuth>,
    parameter_provider: DefaultServerParameterProvider,
    query_parser: Arc<NucleusQueryParser>,
    compressor: WireCompressor,
    /// Tracks session IDs created by connections (for cleanup on disconnect).
    /// Maps peer socket address string → session_id.
    session_registry: parking_lot::RwLock<std::collections::HashMap<String, u64>>,
    /// Per-connection SASL state, keyed by peer socket address.
    sasl_registry: parking_lot::RwLock<std::collections::HashMap<String, SASLState>>,
    /// Per-connection COPY FROM STDIN in-flight state.
    copy_state: parking_lot::Mutex<std::collections::HashMap<std::net::SocketAddr, CopyInProgress>>,
    /// Maximum time in seconds a single query may run before cancellation.
    /// Default: 30 seconds. 0 = no timeout.
    statement_timeout_secs: u64,
    /// Maximum query string size in bytes. Default: 16 MB.
    max_query_size: usize,
    /// Rate limiter for failed authentication attempts (brute-force protection).
    login_rate_limiter: LoginRateLimiter,
    /// Per-connection resource limits (statements/portals/LISTEN/large objects).
    limits: WireLimits,
    /// Named statement/portal counts per peer, enforcing
    /// `limits.max_prepared_statements_per_session` /
    /// `limits.max_portals_per_session` against the otherwise-unbounded
    /// per-connection pgwire portal store. Removed in `cleanup_session`.
    extended_query_counts: parking_lot::Mutex<HashMap<String, ExtendedQueryCounts>>,

    // ── LISTEN/NOTIFY ────────────────────────────────────────────────────
    /// Shared notification registry: channel → broadcast sender.
    notification_registry: Arc<NotificationRegistry>,
    /// Per-connection notification state: peer addr → (pid, subscribed channels, receivers).
    notify_state: parking_lot::Mutex<std::collections::HashMap<String, ConnectionNotifyState>>,
    /// Per-connection assigned process IDs: peer addr → pid (for NotificationResponse).
    connection_pids: parking_lot::RwLock<std::collections::HashMap<String, i32>>,

    // ── Large Objects ────────────────────────────────────────────────────
    /// Per-connection large object descriptors: peer addr → LargeObjectState.
    lo_state: parking_lot::Mutex<std::collections::HashMap<String, LargeObjectState>>,
    /// Next large-object OID to try, and the lock that makes "is this OID free?"
    /// followed by "claim it" one step.
    ///
    /// This was a process-global `static AtomicU32` seeded at 100_000, which
    /// meant every restart started handing out OIDs that already existed on
    /// disk — and `lo_creat` wrote an empty blob at the OID it picked without
    /// checking. Measured on a real server: create OID 100000, write
    /// "PAYLOAD", restart, read it back fine, then `lo_creat` returns 100000
    /// again and the payload is gone. The first large-object creation after
    /// any restart destroyed the oldest large object, deterministically.
    /// A hint rather than a source of truth: the store is authoritative, and
    /// `lo_creat` skips any OID already present, so a stale or shared hint
    /// costs a few probes and can never overwrite. (NU-102)
    lo_next_oid: parking_lot::Mutex<u32>,

    // ── Query cancellation (wire CancelRequest) ──────────────────────────
    /// Cancel keys handed out in BackendKeyData: pid → (secret, session_id).
    cancel_keys: parking_lot::RwLock<std::collections::HashMap<i32, (SecretKey, u64)>>,
    /// Per-session cancel signal, raced against query execution.
    cancel_notifies: parking_lot::RwLock<std::collections::HashMap<u64, Arc<tokio::sync::Notify>>>,

    // ── Describe/Execute reconciliation ──────────────────────────────────
    /// The row description most recently sent to each session, with the SQL it
    /// was derived from. Read back at Execute so a description that does not
    /// describe the DataRows about to follow it can never reach a client.
    /// See `reconcile_described_schema`.
    described_fields: parking_lot::RwLock<std::collections::HashMap<u64, DescribedFields>>,
}

/// The row description most recently sent on a session, the statement text it
/// was derived from, and whether its column NAMES were provisional.
///
/// The text is the guard: a client that describes one statement and executes
/// another must be left alone, not failed on a record that never belonged to
/// the statement being run.
///
/// Names are provisional for a statement-level Describe, which happens before
/// Bind. An unaliased expression is named after its own text, so
/// `SELECT EXISTS(… WHERE nspname = $1)` is necessarily named with a NULL in
/// it at Describe and with the bound value at Execute. That difference is the
/// protocol working, not a defect, and it is what Prisma's connection probe
/// does on every startup.
struct DescribedFields {
    sql: String,
    names_provisional: bool,
    columns: Vec<(String, Type)>,
}

impl NucleusHandler {
    /// Default statement timeout in seconds (30s). Use 0 to disable.
    const DEFAULT_STATEMENT_TIMEOUT_SECS: u64 = 30;
    /// Default maximum query string size (16 MiB).
    const DEFAULT_MAX_QUERY_SIZE: usize = 16 * 1024 * 1024;

    /// Create a handler with no authentication (accepts all connections).
    pub fn new(executor: Arc<Executor>) -> Self {
        let query_parser = Arc::new(NucleusQueryParser::new(executor.clone()));
        Self {
            executor,
            authenticator: None,
            catalog_authenticator: None,
            auth_method: AuthMethod::default(),
            scram_auth: None,
            parameter_provider: startup_parameter_provider(),
            query_parser,
            compressor: WireCompressor::new(1024),
            session_registry: parking_lot::RwLock::new(std::collections::HashMap::new()),
            sasl_registry: parking_lot::RwLock::new(std::collections::HashMap::new()),
            copy_state: parking_lot::Mutex::new(std::collections::HashMap::new()),
            statement_timeout_secs: Self::DEFAULT_STATEMENT_TIMEOUT_SECS,
            max_query_size: Self::DEFAULT_MAX_QUERY_SIZE,
            login_rate_limiter: LoginRateLimiter::new(),
            limits: WireLimits::default(),
            extended_query_counts: parking_lot::Mutex::new(HashMap::new()),
            notification_registry: Arc::new(NotificationRegistry::new(256)),
            notify_state: parking_lot::Mutex::new(std::collections::HashMap::new()),
            connection_pids: parking_lot::RwLock::new(std::collections::HashMap::new()),
            lo_state: parking_lot::Mutex::new(std::collections::HashMap::new()),
            lo_next_oid: parking_lot::Mutex::new(FIRST_LO_OID),
            cancel_keys: parking_lot::RwLock::new(std::collections::HashMap::new()),
            cancel_notifies: parking_lot::RwLock::new(std::collections::HashMap::new()),
            described_fields: parking_lot::RwLock::new(std::collections::HashMap::new()),
        }
    }

    /// Create a handler with password-based authentication.
    ///
    /// If `password` is `Some`, auth is required with the default username
    /// "nucleus" using SCRAM-SHA-256 by default. If `None`, all connections
    /// are accepted.
    pub fn with_password(executor: Arc<Executor>, password: Option<String>) -> Self {
        Self::with_password_and_method(executor, password, AuthMethod::default())
    }

    /// Create a handler with password auth and explicit auth method.
    pub fn with_password_and_method(
        executor: Arc<Executor>,
        password: Option<String>,
        auth_method: AuthMethod,
    ) -> Self {
        let authenticator = password.map(|pw| UserAuthenticator::new("nucleus", pw));
        Self::with_auth_and_method(executor, authenticator, auth_method)
    }

    /// Create a handler with full credential configuration.
    pub fn with_auth(executor: Arc<Executor>, authenticator: Option<UserAuthenticator>) -> Self {
        Self::with_auth_and_method(executor, authenticator, AuthMethod::default())
    }

    /// Create a handler with full credential configuration and explicit auth method.
    pub fn with_auth_and_method(
        executor: Arc<Executor>,
        authenticator: Option<UserAuthenticator>,
        auth_method: AuthMethod,
    ) -> Self {
        // Keep the authenticator's credential shape in lock-step with the
        // negotiated auth method: the AuthSource must return cleartext for
        // Cleartext and a salted password + salt for SCRAM.
        let authenticator = authenticator.map(|mut auth| {
            auth.set_auth_method(auth_method);
            auth
        });
        let scram_auth = if auth_method == AuthMethod::ScramSha256 {
            authenticator
                .as_ref()
                .map(|auth| ScramAuth::new(Arc::new(auth.clone())))
        } else {
            None
        };
        let query_parser = Arc::new(NucleusQueryParser::new(executor.clone()));
        Self {
            executor,
            authenticator,
            catalog_authenticator: None,
            auth_method,
            scram_auth,
            parameter_provider: startup_parameter_provider(),
            query_parser,
            compressor: WireCompressor::new(1024),
            session_registry: parking_lot::RwLock::new(std::collections::HashMap::new()),
            sasl_registry: parking_lot::RwLock::new(std::collections::HashMap::new()),
            copy_state: parking_lot::Mutex::new(std::collections::HashMap::new()),
            statement_timeout_secs: Self::DEFAULT_STATEMENT_TIMEOUT_SECS,
            max_query_size: Self::DEFAULT_MAX_QUERY_SIZE,
            login_rate_limiter: LoginRateLimiter::new(),
            limits: WireLimits::default(),
            extended_query_counts: parking_lot::Mutex::new(HashMap::new()),
            notification_registry: Arc::new(NotificationRegistry::new(256)),
            notify_state: parking_lot::Mutex::new(std::collections::HashMap::new()),
            connection_pids: parking_lot::RwLock::new(std::collections::HashMap::new()),
            lo_state: parking_lot::Mutex::new(std::collections::HashMap::new()),
            lo_next_oid: parking_lot::Mutex::new(FIRST_LO_OID),
            cancel_keys: parking_lot::RwLock::new(std::collections::HashMap::new()),
            cancel_notifies: parking_lot::RwLock::new(std::collections::HashMap::new()),
            described_fields: parking_lot::RwLock::new(std::collections::HashMap::new()),
        }
    }

    /// Create a multi-user handler backed by the persisted role catalog.
    /// Catalog authentication intentionally supports SCRAM-SHA-256 only.
    pub fn with_catalog_auth(executor: Arc<Executor>) -> Self {
        let catalog_authenticator = CatalogAuthenticator {
            executor: executor.clone(),
        };
        let scram_auth = Some(ScramAuth::new(Arc::new(catalog_authenticator.clone())));
        let mut handler = Self::new(executor);
        handler.auth_method = AuthMethod::ScramSha256;
        handler.catalog_authenticator = Some(catalog_authenticator);
        handler.scram_auth = scram_auth;
        handler
    }

    /// Active authentication method for this handler.
    pub fn auth_method(&self) -> AuthMethod {
        self.auth_method
    }

    /// Override the per-connection wire resource limits (builder form, applied
    /// by the server bootstrap from `limits.*` config).
    pub fn with_wire_limits(mut self, limits: WireLimits) -> Self {
        self.limits = limits;
        self.login_rate_limiter = LoginRateLimiter::with_capacity(limits.max_auth_failure_entries);
        self
    }

    /// The 54000 refusal for a per-connection statement/portal cap.
    fn too_many_extended_query_objects(kind: &str, held: usize, limit: usize) -> PgWireError {
        let mut info = ErrorInfo::new(
            "ERROR".to_owned(),
            "54000".to_owned(),
            format!(
                "too_many_{kind}: this connection already holds {held} {kind} (limit {limit}); \
                 close one before opening another, or raise \
                 limits.max_prepared_statements_per_session"
            ),
        );
        info.hint = Some(format!(
            "Close with the Close message (or DEALLOCATE for SQL-level PREPARE) \
             before preparing more; {held}/{limit} in use."
        ));
        PgWireError::UserError(Box::new(info))
    }

    async fn handle_scram_password_message<C>(
        &self,
        client: &mut C,
        mut msg: PasswordMessageFamily,
    ) -> PgWireResult<bool>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        const SCRAM_SHA_256: &str = "SCRAM-SHA-256";
        const SCRAM_SHA_256_PLUS: &str = "SCRAM-SHA-256-PLUS";
        let peer_addr = client.socket_addr().to_string();

        let mut state = self
            .sasl_registry
            .write()
            .remove(&peer_addr)
            .unwrap_or(SASLState::Initial);

        if matches!(state, SASLState::Initial) {
            let initial = msg.into_sasl_initial_response()?;
            let selected = initial.auth_method.as_str();
            if selected != SCRAM_SHA_256 && selected != SCRAM_SHA_256_PLUS {
                return Err(PgWireError::UnsupportedSASLAuthMethod(selected.to_string()));
            }
            state = SASLState::ScramClientFirstReceived;
            msg = PasswordMessageFamily::SASLInitialResponse(initial);
        } else {
            let response = msg.into_sasl_response()?;
            msg = PasswordMessageFamily::SASLResponse(response);
        }

        let scram = self
            .scram_auth
            .as_ref()
            .ok_or_else(|| PgWireError::UnsupportedSASLAuthMethod("SCRAM".to_owned()))?;
        let (resp, new_state) = scram.process_scram_message(client, msg, &state).await?;
        client
            .send(PgWireBackendMessage::Authentication(resp))
            .await?;

        let finished = matches!(new_state, SASLState::Finished);
        if finished {
            finish_authentication(client, &self.parameter_provider).await?;
        } else {
            self.sasl_registry.write().insert(peer_addr, new_state);
        }
        Ok(finished)
    }

    /// Build a query response from executor results for a single ExecResult.
    ///
    /// When `text_only` is true (SimpleQuery protocol), all columns use text
    /// format as required by the PostgreSQL wire protocol spec.  When false
    /// (ExtendedQuery protocol), numeric types use binary encoding for
    /// performance.
    /// `formats`: the client-requested result formats from Bind (extended
    /// protocol), or `None` for the simple protocol (always text). The
    /// server must never choose binary unilaterally — a text-mode client
    /// decodes the raw bytes as a number string and reads garbage.
    fn build_response(result: ExecResult, formats: Option<&Format>) -> PgWireResult<Response> {
        Self::build_response_tz(result, formats, chrono_tz::Tz::UTC)
    }

    /// The session's TimeZone, which timestamptz text output renders in.
    fn session_time_zone(&self, session_id: u64) -> chrono_tz::Tz {
        self.executor
            .get_session_setting(session_id, "timezone")
            .and_then(|name| name.trim().trim_matches(['\'', '"']).parse().ok())
            .unwrap_or(chrono_tz::Tz::UTC)
    }

    /// [`Self::build_response`] with the session TimeZone for timestamptz text.
    fn build_response_tz(
        result: ExecResult,
        formats: Option<&Format>,
        tz: chrono_tz::Tz,
    ) -> PgWireResult<Response> {
        match result {
            ExecResult::Select { columns, rows } => {
                let schema: Vec<FieldInfo> = columns
                    .iter()
                    .enumerate()
                    .map(|(i, (name, dt))| {
                        FieldInfo::new(
                            name.clone(),
                            None,
                            None,
                            data_type_to_pg(dt),
                            formats.map_or(FieldFormat::Text, |f| requested_format(f, i)),
                        )
                    })
                    .collect();
                let schema = Arc::new(schema);
                // Declared column types, so binary encoding matches the advertised
                // RowDescription width (see encode_value_typed).
                let col_types: Arc<Vec<DataType>> =
                    Arc::new(columns.iter().map(|(_, dt)| dt.clone()).collect());

                // Fast path for small result sets (≤10 rows): pre-encode all
                // rows into a Vec, avoiding per-row Arc::clone and lazy stream
                // overhead. This is the common case for point queries.
                if rows.len() <= 10 {
                    let mut encoded = Vec::with_capacity(rows.len());
                    for row in &rows {
                        let mut encoder = DataRowEncoder::new(Arc::clone(&schema));
                        for (i, value) in row.iter().enumerate() {
                            let fmt = schema.get(i).map_or(FieldFormat::Text, |f| f.format());
                            match col_types.get(i) {
                                Some(dt) => encode_value_typed(&mut encoder, value, dt, fmt, tz)?,
                                None => encode_value(&mut encoder, value, fmt, tz)?,
                            }
                        }
                        encoded.push(encoder.finish()?);
                    }
                    let data_row_stream = stream::iter(encoded.into_iter().map(Ok));
                    Ok(Response::Query(QueryResponse::new(schema, data_row_stream)))
                } else {
                    let schema_ref = Arc::clone(&schema);
                    let col_types_ref = Arc::clone(&col_types);
                    let data_row_stream = stream::iter(rows).map(move |row| {
                        let mut encoder = DataRowEncoder::new(Arc::clone(&schema_ref));
                        for (i, value) in row.iter().enumerate() {
                            let fmt = schema_ref.get(i).map_or(FieldFormat::Text, |f| f.format());
                            match col_types_ref.get(i) {
                                Some(dt) => encode_value_typed(&mut encoder, value, dt, fmt, tz)?,
                                None => encode_value(&mut encoder, value, fmt, tz)?,
                            }
                        }
                        encoder.finish()
                    });
                    Ok(Response::Query(QueryResponse::new(schema, data_row_stream)))
                }
            }
            ExecResult::Command { tag, rows_affected } => {
                // Postgres command tags for INSERT are "INSERT 0 <rows>".
                // Tag::with_rows appends the row count, so normalize the base tag.
                let wire_tag = if tag.eq_ignore_ascii_case("INSERT") {
                    "INSERT 0"
                } else {
                    tag.as_str()
                };
                // Transaction boundaries must use the dedicated Response
                // variants: pgwire derives the ReadyForQuery status byte
                // ('I'/'T') from them. A plain Execution response left the
                // status at Idle after BEGIN, so clients that track
                // transaction state (psycopg, Prisma's quaint) believed no
                // transaction was open, re-issued BEGIN, and their COMMIT
                // never fired — buffered transactional writes were lost.
                if tag.eq_ignore_ascii_case("BEGIN") {
                    return Ok(Response::TransactionStart(Tag::new("BEGIN")));
                }
                if tag.eq_ignore_ascii_case("COMMIT") || tag.eq_ignore_ascii_case("ROLLBACK") {
                    return Ok(Response::TransactionEnd(Tag::new(wire_tag)));
                }
                // PostgreSQL appends a row count only to row-affecting tags
                // ("INSERT 0 2", "UPDATE 3"); DDL/utility tags are bare
                // ("CREATE TABLE", "DISCARD ALL" — never "CREATE TABLE 0").
                let counted = matches!(
                    tag.split_whitespace()
                        .next()
                        .unwrap_or("")
                        .to_ascii_uppercase()
                        .as_str(),
                    "INSERT" | "UPDATE" | "DELETE" | "SELECT" | "COPY" | "FETCH" | "MOVE" | "MERGE"
                );
                if counted {
                    Ok(Response::Execution(
                        Tag::new(wire_tag).with_rows(rows_affected),
                    ))
                } else {
                    Ok(Response::Execution(Tag::new(wire_tag)))
                }
            }
            ExecResult::CopyOut { row_count, .. } => {
                Ok(Response::Execution(Tag::new("COPY").with_rows(row_count)))
            }
            // Binary COPY TO is sent inline by the simple-query loop; the
            // extended protocol has no inline path (same constraint as the
            // streaming variant below).
            ExecResult::CopyOutBinary { .. } => Err(PgWireError::ApiError(
                "binary COPY TO STDOUT requires the simple query protocol".into(),
            )),
            // Streaming SELECT: pull batches lazily from the producer and encode
            // rows as they arrive, so peak memory is O(batch) and the first row
            // reaches the client without materializing the whole result. Reaches
            // the wire only when the session opted in (SET stream_results = on);
            // otherwise the dispatch boundary materialized it into `Select` above.
            // The per-row encoding is identical to the `Select` arm.
            ExecResult::SelectStream { columns, source } => {
                let schema: Vec<FieldInfo> = columns
                    .iter()
                    .enumerate()
                    .map(|(i, (name, dt))| {
                        FieldInfo::new(
                            name.clone(),
                            None,
                            None,
                            data_type_to_pg(dt),
                            formats.map_or(FieldFormat::Text, |f| requested_format(f, i)),
                        )
                    })
                    .collect();
                let schema = Arc::new(schema);
                let col_types: Arc<Vec<DataType>> =
                    Arc::new(columns.iter().map(|(_, dt)| dt.clone()).collect());

                struct StreamState {
                    source: Box<dyn crate::executor::row_batch::RowBatchIter>,
                    buf: std::vec::IntoIter<crate::types::Row>,
                    done: bool,
                }
                let init = StreamState {
                    source,
                    buf: Vec::new().into_iter(),
                    done: false,
                };
                let schema_ref = Arc::clone(&schema);
                let data_row_stream = stream::unfold(init, move |mut st| {
                    let schema = Arc::clone(&schema_ref);
                    let col_types = Arc::clone(&col_types);
                    async move {
                        if st.done {
                            return None;
                        }
                        loop {
                            if let Some(row) = st.buf.next() {
                                let mut encoder = DataRowEncoder::new(Arc::clone(&schema));
                                let encoded = (|| {
                                    for (i, value) in row.iter().enumerate() {
                                        let fmt =
                                            schema.get(i).map_or(FieldFormat::Text, |f| f.format());
                                        match col_types.get(i) {
                                            Some(dt) => encode_value_typed(
                                                &mut encoder,
                                                value,
                                                dt,
                                                fmt,
                                                tz,
                                            )?,
                                            None => encode_value(&mut encoder, value, fmt, tz)?,
                                        }
                                    }
                                    encoder.finish()
                                })();
                                return Some((encoded, st));
                            }
                            // Buffer drained — pull the next batch.
                            match st.source.next_batch().await {
                                Ok(Some(batch)) => {
                                    st.buf = batch.into_iter();
                                    continue;
                                }
                                Ok(None) => {
                                    // End of stream — unfold stops on None, so no
                                    // need to flip `done` (st is dropped here).
                                    return None;
                                }
                                Err(e) => {
                                    // Surface the producer error as one stream error,
                                    // then stop.
                                    st.done = true;
                                    return Some((Err(exec_error_to_pgwire(e)), st));
                                }
                            }
                        }
                    }
                });
                Ok(Response::Query(QueryResponse::new(schema, data_row_stream)))
            }
            // Streaming COPY is intercepted and sent inline in the simple-query
            // loop (it needs the client sink); a non-wire caller materializes it
            // to CopyOut first, so build_response never legitimately sees it.
            ExecResult::CopyOutStream { .. } => Err(PgWireError::ApiError(
                "streaming COPY must be sent inline, not via build_response".into(),
            )),
        }
    }

    /// Get the session ID for a client connection from the session registry.
    ///
    /// This used to end in `.unwrap_or(0)`. Session ids are allocated from 1,
    /// so 0 names no session — and `Executor::get_session` answers an unknown
    /// id with `default_session`, which is the bootstrap superuser. A peer
    /// address missing from the registry therefore ran every statement on that
    /// connection as the superuser, with RLS and column masking keyed off that
    /// identity, and nothing in the path said so. Failing closed turns a silent
    /// privilege substitution into an error the client sees.
    fn session_id_from_client(&self, client: &impl ClientInfo) -> Result<u64, PgWireError> {
        let addr = client.socket_addr().to_string();
        self.session_registry
            .read()
            .get(&addr)
            .copied()
            .ok_or_else(|| {
                tracing::error!(
                    peer = %addr,
                    "no session registered for this connection; refusing the command \
                     rather than running it as the default (superuser) session"
                );
                PgWireError::UserError(Box::new(ErrorInfo::new(
                    "FATAL".to_owned(),
                    "08P01".to_owned(),
                    "connection has no established session".to_owned(),
                )))
            })
    }

    /// Mirror the executor's per-session transaction state into the wire
    /// client so ReadyForQuery reports 'T' inside BEGIN..COMMIT. Clients that
    /// verify transaction state (Prisma's quaint) refuse to proceed when a
    /// BEGIN is acknowledged with an idle status.
    fn sync_transaction_status(&self, client: &mut impl ClientInfo, session_id: u64) {
        use pgwire::messages::response::TransactionStatus;
        let status = if self.executor.session_in_transaction(session_id) {
            TransactionStatus::Transaction
        } else {
            TransactionStatus::Idle
        };
        client.set_transaction_status(status);
    }

    /// Execute a SQL query through the executor within the given session,
    /// returning an error suitable for the wire protocol on failure.
    /// Enforces the statement timeout and max query size limits.
    async fn execute_sql_session(
        &self,
        session_id: u64,
        sql: &str,
    ) -> PgWireResult<Vec<ExecResult>> {
        // Enforce max query size
        if sql.len() > self.max_query_size {
            return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_owned(),
                "54000".to_owned(), // program_limit_exceeded
                format!(
                    "query too large: {} bytes exceeds limit of {} bytes",
                    sql.len(),
                    self.max_query_size
                ),
            ))));
        }

        self.run_with_session_limits(
            session_id,
            self.executor.execute_with_session(session_id, sql),
        )
        .await
    }

    /// Execute PRE-PARSED statements within a session, under the same cancel
    /// and statement-timeout envelope as [`Self::execute_sql_session`].
    ///
    /// Used by the Describe schema probe, which builds its statement by capping
    /// a parsed AST rather than by rewriting SQL text, and so has no string to
    /// hand to the text entry point (and no reason to pay a second parse).
    async fn execute_statements_session(
        &self,
        session_id: u64,
        statements: Vec<sqlparser::ast::Statement>,
    ) -> PgWireResult<Vec<ExecResult>> {
        self.run_with_session_limits(
            session_id,
            self.executor
                .execute_statements_with_session(session_id, statements, None),
        )
        .await
    }

    /// Run an executor future under this session's cancel signal and
    /// statement timeout.
    async fn run_with_session_limits<F>(
        &self,
        session_id: u64,
        fut: F,
    ) -> PgWireResult<Vec<ExecResult>>
    where
        F: std::future::Future<Output = Result<Vec<ExecResult>, ExecError>> + Send,
    {
        // Race execution against a wire CancelRequest for this session.
        // `biased` checks the cancel signal first so a cancel that arrived
        // while execution was inside a blocking (non-yielding) region still
        // wins at the next poll. Granularity matches statement_timeout: the
        // cancel takes effect at the executor's next await point.
        let cancel = self.cancel_notifies.read().get(&session_id).cloned();
        let fut = async move {
            match cancel {
                Some(notify) => {
                    tokio::select! {
                        biased;
                        _ = notify.notified() => Err(PgWireError::UserError(Box::new(
                            ErrorInfo::new(
                                "ERROR".to_owned(),
                                "57014".to_owned(), // query_canceled
                                "canceling statement due to user request".to_owned(),
                            ),
                        ))),
                        result = fut => {
                            // A synchronous executor poll may itself signal
                            // cancellation (including SQL self-cancellation).
                            // Recheck the shared permit before returning rows.
                            if self.executor.session_cancel_pending(session_id)
                                || notify.notified().now_or_never().is_some() {
                                Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                                    "ERROR".to_owned(), "57014".to_owned(),
                                    "canceling statement due to user request".to_owned(),
                                ))))
                            } else {
                                result.map_err(exec_error_to_pgwire)
                            }
                        },
                    }
                }
                None => fut.await.map_err(exec_error_to_pgwire),
            }
        };

        // Per-session statement_timeout overrides the global default.
        // Units follow PostgreSQL: a bare number is MILLISECONDS; "Ns"/"Nms"
        // suffixes are accepted. The server-config default stays in seconds.
        let timeout_ms = self
            .executor
            .get_session_setting(session_id, "statement_timeout")
            .and_then(|v| parse_timeout_ms(&v))
            .unwrap_or(self.statement_timeout_secs.saturating_mul(1000));

        if timeout_ms > 0 {
            match tokio::time::timeout(std::time::Duration::from_millis(timeout_ms), fut).await {
                Ok(result) => result,
                Err(_elapsed) => Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    "ERROR".to_owned(),
                    "57014".to_owned(), // query_canceled
                    format!("canceling statement due to statement timeout ({timeout_ms}ms)",),
                )))),
            }
        } else {
            fut.await
        }
    }

    /// Execute a SQL query using the default session (for internal/test use).
    /// No production caller remains: the Describe probe now runs on the
    /// describing client's session (see `describe_select_columns`).
    #[allow(dead_code)] // kept as a thin wrapper used by unit tests
    async fn execute_sql(&self, sql: &str) -> PgWireResult<Vec<ExecResult>> {
        self.execute_sql_session(0, sql).await
    }

    /// Infer parameter types from SQL placeholders.
    ///
    /// Counts `$N` placeholders, then for each one tries to resolve a Postgres
    /// wire `Type` in this priority order:
    ///   1. The type explicitly declared by the client in the Parse message.
    ///   2. A type inferred from the AST context (e.g. the column on the
    ///      other side of a comparison, or an explicit `CAST($N AS …)`).
    ///   3. `Type::TEXT` as a safe last resort.
    ///
    /// Step 2 is what unblocks pgx clients: without it, every undeclared `$N`
    /// is advertised as TEXT, so pgx refuses to bind a Go `int64` to a
    /// `WHERE bigint_col >= $1` parameter ("cannot find encode plan").
    #[allow(dead_code)] // kept as a thin wrapper used by unit tests
    fn infer_parameter_types(sql: &str, declared: &[Option<Type>]) -> Vec<Type> {
        Self::infer_parameter_types_with_ast(sql, declared, None, None)
    }

    /// AST-aware variant of `infer_parameter_types`.  When the parsed AST and
    /// executor are available, walks the AST to derive each `$N` parameter\'s
    /// type from sibling expressions (column references resolved through the
    /// catalog, or explicit `CAST` targets).
    fn infer_parameter_types_with_ast(
        sql: &str,
        declared: &[Option<Type>],
        ast: Option<&[sqlparser::ast::Statement]>,
        executor: Option<&Arc<Executor>>,
    ) -> Vec<Type> {
        // Clamped: the count sizes the vectors below, and a `$N` past what a
        // Bind can carry (parse_sql refuses those) must never become an
        // allocation of N slots.
        let param_count = count_placeholders(sql).min(MAX_BIND_PARAMS);
        let count = param_count.max(declared.len()).min(MAX_BIND_PARAMS);

        let inferred: Vec<Option<Type>> = match (ast, executor) {
            (Some(stmts), Some(exec)) => infer_param_types_from_ast(stmts, exec, count),
            _ => vec![None; count],
        };

        (0..count)
            .map(|i| {
                declared
                    .get(i)
                    .and_then(|t| t.clone())
                    .or_else(|| inferred.get(i).cloned().flatten())
                    .unwrap_or(Type::TEXT)
            })
            .collect()
    }

    /// Substitute `$1`, `$2`, ... placeholders with parameter values.
    ///
    /// Parameters are provided as raw bytes from the portal. We decode them
    /// as UTF-8 text (since we use text format) and substitute into the SQL.
    ///
    /// Security: replacements are escaped (single quotes doubled, backslashes
    /// doubled, NUL bytes stripped). Substitution is done in a single pass over
    /// the original SQL text so repeated placeholders are handled correctly and
    /// replacement values cannot trigger recursive substitution.
    fn substitute_parameters(sql: &str, portal: &Portal<ParsedStatement>) -> PgWireResult<String> {
        Self::substitute_parameters_with_executor(sql, portal, None)
    }

    /// Same as [`substitute_parameters`] but accepts an optional executor so
    /// we can run the AST-driven parameter type inference (column lookups via
    /// the catalog).  When the client did not declare a type for `$N`, the
    /// inferred type is used; when even inference fails, we fall back to TEXT.
    fn substitute_parameters_with_executor(
        sql: &str,
        portal: &Portal<ParsedStatement>,
        executor: Option<&Arc<Executor>>,
    ) -> PgWireResult<String> {
        let param_count = portal.parameter_len();
        let mut replacements = Vec::with_capacity(param_count);

        let inferred = Self::infer_parameter_types_with_ast(
            sql,
            &portal.statement.parameter_types,
            portal.statement.statement.ast.as_deref(),
            executor,
        );

        for i in 0..param_count {
            let type_hint = inferred.get(i).cloned().unwrap_or(Type::TEXT);

            let replacement = match decode_pg_param(portal, i, &type_hint) {
                Some(DecodedParam::Null) | None => "NULL".to_owned(),
                Some(DecodedParam::Numeric(s)) | Some(DecodedParam::Bool(s)) => s,
                Some(DecodedParam::Text(s)) => {
                    format!("\'{}\'", sanitize_sql_text_literal(&s))
                }
            };
            replacements.push(replacement);
        }

        Ok(substitute_positional_placeholders(sql, &replacements))
    }

    /// Substitute `$1`, `$2`, ... placeholders in a raw SQL string with the
    /// provided parameter values. This is the non-portal version used for
    /// testing and internal callers.
    ///
    /// Same escaping rules as `substitute_parameters`.
    #[cfg(test)]
    fn substitute_parameters_raw(sql: &str, params: &[&str]) -> String {
        let replacements: Vec<String> = params
            .iter()
            .map(|value| {
                if *value == "NULL" {
                    "NULL".to_owned()
                } else {
                    format!("'{}'", sanitize_sql_text_literal(value))
                }
            })
            .collect();
        substitute_positional_placeholders(sql, &replacements)
    }

    /// Clone the cached AST and substitute this portal's bound parameters into
    /// it, with no round trip through SQL text.
    ///
    /// Shared by Execute and by the Describe schema probe so both derive their
    /// schema from the same AST — the description a client is handed and the
    /// rows that follow it should not come from two different derivations of
    /// the statement if that can be avoided.
    fn substituted_statements(
        executor: &Arc<Executor>,
        cached_ast: &[sqlparser::ast::Statement],
        portal: &Portal<ParsedStatement>,
    ) -> Vec<sqlparser::ast::Statement> {
        let param_count = portal.parameter_len();
        let mut param_values = Vec::with_capacity(param_count);
        let mut param_casts = Vec::with_capacity(param_count);

        // Re-derive inferred parameter types from the cached AST so binary
        // numeric/bool params get decoded with the right type even when the
        // client did not declare one in Parse.  We pass the executor through
        // so column references in the AST can be resolved against the catalog.
        let inferred = Self::infer_parameter_types_with_ast(
            &portal.statement.statement.sql,
            &portal.statement.parameter_types,
            Some(cached_ast),
            Some(executor),
        );

        for i in 0..param_count {
            let type_hint = inferred.get(i).cloned().unwrap_or(Type::TEXT);

            let value = match decode_pg_param(portal, i, &type_hint) {
                Some(DecodedParam::Null) | None => Value::Null,
                Some(DecodedParam::Numeric(s))
                | Some(DecodedParam::Bool(s))
                | Some(DecodedParam::Text(s)) => Self::pg_string_to_value(&s, &type_hint),
            };
            param_values.push(value);
            param_casts.push(array_parameter_cast(&type_hint));
        }

        // Clone the AST and substitute parameters
        let mut statements = cached_ast.to_vec();
        for stmt in &mut statements {
            crate::executor::param_subst::substitute_params_with_types(
                stmt,
                &param_values,
                &param_casts,
            );
        }
        statements
    }

    /// Execute using the cached AST with parameter substitution.
    #[allow(clippy::type_complexity)]
    fn try_ast_execute<'a>(
        executor: &'a Arc<Executor>,
        session_id: u64,
        cached_ast: &[sqlparser::ast::Statement],
        portal: &Portal<ParsedStatement>,
    ) -> Result<
        std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<ExecResult>, ExecError>> + Send + 'a>,
        >,
        (),
    > {
        let statements = Self::substituted_statements(executor, cached_ast, portal);
        Ok(executor.execute_statements_with_session(
            session_id,
            statements,
            portal.statement.statement.plan_cache_key.clone(),
        ))
    }

    /// Convert a postgres text parameter to a Nucleus Value based on the type hint.
    fn pg_string_to_value(s: &str, type_hint: &Type) -> Value {
        match *type_hint {
            Type::INT2 | Type::INT4 => s
                .parse::<i32>()
                .map(Value::Int32)
                .unwrap_or(Value::Text(s.to_owned())),
            Type::INT8 => s
                .parse::<i64>()
                .map(Value::Int64)
                .unwrap_or(Value::Text(s.to_owned())),
            Type::FLOAT4 | Type::FLOAT8 => s
                .parse::<f64>()
                .map(Value::Float64)
                .unwrap_or(Value::Text(s.to_owned())),
            Type::BOOL => match s {
                "t" | "true" | "TRUE" | "1" => Value::Bool(true),
                "f" | "false" | "FALSE" | "0" => Value::Bool(false),
                _ => Value::Text(s.to_owned()),
            },
            // Arrays retain literal text until a session-aware executor cast.
            _ => Value::Text(s.to_owned()),
        }
    }
}

fn array_parameter_cast(hint: &Type) -> Option<sqlparser::ast::DataType> {
    use sqlparser::ast::{ArrayElemTypeDef, DataType as AstType, TimezoneInfo};
    let element = match *hint {
        Type::BOOL_ARRAY => AstType::Boolean,
        Type::INT2_ARRAY => AstType::SmallInt(None),
        Type::INT4_ARRAY => AstType::Int(None),
        Type::INT8_ARRAY => AstType::BigInt(None),
        Type::FLOAT4_ARRAY => AstType::Real,
        Type::FLOAT8_ARRAY => AstType::DoublePrecision,
        Type::TEXT_ARRAY | Type::VARCHAR_ARRAY => AstType::Text,
        Type::NUMERIC_ARRAY => AstType::Numeric(sqlparser::ast::ExactNumberInfo::None),
        Type::DATE_ARRAY => AstType::Date,
        Type::TIMESTAMP_ARRAY => AstType::Timestamp(None, TimezoneInfo::None),
        Type::TIMESTAMPTZ_ARRAY => AstType::Timestamp(None, TimezoneInfo::Tz),
        Type::UUID_ARRAY => AstType::Uuid,
        Type::BYTEA_ARRAY => AstType::Bytea,
        Type::JSON_ARRAY => AstType::JSON,
        Type::JSONB_ARRAY => AstType::JSONB,
        Type::INTERVAL_ARRAY => AstType::Interval {
            fields: None,
            precision: None,
        },
        _ => return None,
    };
    Some(AstType::Array(ArrayElemTypeDef::SquareBracket(
        Box::new(element),
        None,
    )))
}

fn sanitize_sql_text_literal(value: &str) -> String {
    // Nucleus parses with PostgreSqlDialect, which is standard-conforming:
    // backslashes inside '...' are LITERAL characters, so they must NOT be
    // doubled here (doubling corrupted any text parameter containing '\',
    // e.g. Windows paths). Only quote-doubling and NUL-stripping apply.
    value.replace('\0', "").replace('\'', "''")
}

fn substitute_positional_placeholders(sql: &str, replacements: &[String]) -> String {
    // Byte accumulation + one UTF-8 decode at the end: copying SQL bytes
    // through `out.push(bytes[i] as char)` mojibakes every multi-byte
    // sequence into Latin-1 (the WIR-4 family). All edits here touch ASCII
    // delimiters only, so the input's UTF-8 validity carries through.
    let mut out = Vec::with_capacity(sql.len() + 32);
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;

    while i < bytes.len() {
        if in_line_comment {
            out.push(bytes[i]);
            if bytes[i] == b'\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if in_block_comment {
            if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                out.push(b'*');
                out.push(b'/');
                in_block_comment = false;
                i += 2;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
            continue;
        }
        if in_single {
            out.push(bytes[i]);
            if bytes[i] == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    out.push(b'\'');
                    i += 2;
                } else {
                    in_single = false;
                    i += 1;
                }
            } else {
                i += 1;
            }
            continue;
        }
        if in_double {
            out.push(bytes[i]);
            if bytes[i] == b'"' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    out.push(b'"');
                    i += 2;
                } else {
                    in_double = false;
                    i += 1;
                }
            } else {
                i += 1;
            }
            continue;
        }

        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            out.push(b'-');
            out.push(b'-');
            in_line_comment = true;
            i += 2;
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            out.push(b'/');
            out.push(b'*');
            in_block_comment = true;
            i += 2;
            continue;
        }
        if bytes[i] == b'\'' {
            out.push(b'\'');
            in_single = true;
            i += 1;
            continue;
        }
        if bytes[i] == b'"' {
            out.push(b'"');
            in_double = true;
            i += 1;
            continue;
        }

        if bytes[i] == b'$' {
            let start = i;
            i += 1;
            let mut idx = 0usize;
            let mut found_digit = false;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                found_digit = true;
                // Saturating, as in count_placeholders: a wrapped index
                // would substitute a bound value for an out-of-range `$N`.
                idx = idx
                    .saturating_mul(10)
                    .saturating_add((bytes[i] - b'0') as usize);
                i += 1;
            }
            if found_digit {
                if idx > 0 && idx <= replacements.len() {
                    out.extend_from_slice(replacements[idx - 1].as_bytes());
                } else {
                    out.extend_from_slice(&sql.as_bytes()[start..i]);
                }
                continue;
            }
            out.push(b'$');
            continue;
        }

        out.push(bytes[i]);
        i += 1;
    }

    String::from_utf8(out).unwrap_or_else(|_| sql.to_string())
}

// ============================================================================
// Startup Handler
// ============================================================================

#[async_trait]
impl StartupHandler for NucleusHandler {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        match message {
            // ── Startup message: negotiate protocol + auth flow ──────────
            PgWireFrontendMessage::Startup(ref startup) => {
                protocol_negotiation(client, startup).await?;
                save_startup_parameters_to_metadata(client, startup);
                // Create a per-connection session for state isolation.
                let auth_required =
                    self.authenticator.is_some() || self.catalog_authenticator.is_some();
                let session_id = if auth_required {
                    self.executor.create_unauthenticated_session()
                } else {
                    self.executor.create_session()
                };
                // The simple-query loop drains a streaming COPY inline (CopyData
                // per batch), so this consumer can handle a lazy stream — let COPY
                // TO STDOUT stream by default for it (bounded-memory export).
                self.executor.mark_session_stream_capable(session_id);
                let addr = client.socket_addr().to_string();
                self.session_registry
                    .write()
                    .insert(addr.clone(), session_id);

                // Issue the cancellation key sent in BackendKeyData (during
                // finish_authentication) and register it so a later
                // CancelRequest on a fresh connection can interrupt this
                // session's running query.
                let (pid, cancel_notify) = self
                    .executor
                    .register_session_backend(session_id)
                    .map_err(exec_error_to_pgwire)?;
                self.connection_pids.write().insert(addr.clone(), pid);
                let secret = SecretKey::I32(rand::random::<i32>());
                client.set_pid_and_secret_key(pid, secret.clone());
                self.cancel_keys.write().insert(pid, (secret, session_id));
                self.cancel_notifies
                    .write()
                    .insert(session_id, cancel_notify);

                if !auth_required {
                    finish_authentication(client, &self.parameter_provider).await?;
                } else {
                    client.set_state(PgWireConnectionState::AuthenticationInProgress);
                    match self.auth_method {
                        AuthMethod::Cleartext => {
                            // Reject cleartext password auth over unencrypted connections
                            // to prevent credential sniffing.
                            if !client.is_secure() {
                                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                                    "FATAL".to_owned(),
                                    "28000".to_owned(),
                                    "cleartext password authentication requires a TLS connection"
                                        .to_owned(),
                                ))));
                            }
                            client
                                .send(PgWireBackendMessage::Authentication(
                                    Authentication::CleartextPassword,
                                ))
                                .await?;
                        }
                        AuthMethod::ScramSha256 => {
                            self.sasl_registry
                                .write()
                                .insert(client.socket_addr().to_string(), SASLState::Initial);
                            client
                                .send(PgWireBackendMessage::Authentication(Authentication::SASL(
                                    vec!["SCRAM-SHA-256".to_string()],
                                )))
                                .await?;
                        }
                    }
                }
            }

            // ── Password response: verify against configured auth mode ───
            PgWireFrontendMessage::PasswordMessageFamily(pwd) => {
                if self.authenticator.is_some() || self.catalog_authenticator.is_some() {
                    // ── Rate-limit check: reject if too many recent failures ──
                    let source_ip = client.socket_addr().ip();
                    if self.login_rate_limiter.is_locked_out(source_ip) {
                        let user = LoginInfo::from_client_info(client)
                            .user()
                            .map(|u| u.to_owned())
                            .unwrap_or_default();
                        self.executor.audit(
                            crate::audit::AuditKind::LoginRefused,
                            &user,
                            "source locked out after repeated failures",
                            Some(&source_ip.to_string()),
                        );
                        self.cleanup_session(&client.socket_addr().to_string());
                        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                            "FATAL".to_owned(),
                            "28P01".to_owned(), // invalid_password
                            "too many failed login attempts, try again later".to_owned(),
                        ))));
                    }

                    let (result, authentication_complete) = match self.auth_method {
                        AuthMethod::Cleartext => {
                            let auth = self.authenticator.as_ref().ok_or_else(|| {
                                PgWireError::UserError(Box::new(ErrorInfo::new(
                                    "FATAL".to_owned(),
                                    "0A000".to_owned(),
                                    "catalog authentication supports SCRAM-SHA-256 only".to_owned(),
                                )))
                            })?;
                            let pwd = pwd.into_password()?;
                            let login_info = LoginInfo::from_client_info(client);
                            let expected = auth.get_password(&login_info).await?;
                            if constant_time_eq(expected.password(), pwd.password.as_bytes()) {
                                (
                                    finish_authentication(client, &self.parameter_provider).await,
                                    true,
                                )
                            } else {
                                let user =
                                    login_info.user().map(|u| u.to_owned()).unwrap_or_default();
                                (Err(PgWireError::InvalidPassword(user)), false)
                            }
                        }
                        AuthMethod::ScramSha256 => {
                            match self.handle_scram_password_message(client, pwd).await {
                                Ok(done) => (Ok(()), done),
                                Err(e) => (Err(e), false),
                            }
                        }
                    };

                    if let Err(e) = result {
                        let user = LoginInfo::from_client_info(client)
                            .user()
                            .map(|u| u.to_owned())
                            .unwrap_or_default();
                        // Recorded here rather than only in the executor: this
                        // is the arm where a credential was PRESENTED and
                        // rejected, and it is the only place the source
                        // address is known.
                        self.executor.audit(
                            crate::audit::AuditKind::LoginFailed,
                            &user,
                            "credential rejected",
                            Some(&source_ip.to_string()),
                        );
                        self.login_rate_limiter.record_failure(source_ip);
                        self.cleanup_session(&client.socket_addr().to_string());
                        return Err(e);
                    }
                    if authentication_complete {
                        let login_info = LoginInfo::from_client_info(client);
                        let user = login_info.user().unwrap_or("");
                        let session_id = self.session_id_from_client(client)?;
                        self.executor
                            .bind_authenticated_session(session_id, user)
                            .await
                            .map_err(exec_error_to_pgwire)?;
                        // Successful auth: clear any prior failure record.
                        self.login_rate_limiter.clear(source_ip);
                    }
                } else {
                    tracing::warn!("Received password message but authentication is disabled");
                }
            }

            // ── Anything else: ignore ────────────────────────────────────
            _ => {
                tracing::warn!("Unexpected startup message, ignoring");
            }
        }

        Ok(())
    }
}

// ============================================================================
// Simple Query Handler
// ============================================================================

#[async_trait]
impl SimpleQueryHandler for NucleusHandler {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let peer_addr_str = client.socket_addr().to_string();
        let session_id = self.session_id_from_client(client)?;
        // New client command: a cancel for a previous command must not leak
        // into this one.
        self.executor.clear_session_cancel(session_id);

        // Inside an active transaction, all autocommit fast paths are disabled:
        // they bypass the session's MVCC snapshot and write straight to storage,
        // which would auto-commit writes the transaction must be able to
        // ROLLBACK and break read-your-own-writes. Route everything through the
        // session-scoped executor until COMMIT/ROLLBACK.
        let in_txn = self.executor.session_in_transaction(session_id);
        let rls_active = self.executor.session_has_active_rls(session_id);

        // ── Large Objects fast path: intercept lo_* function calls ───────
        if in_txn && is_large_object_call(query) {
            return Err(exec_error_to_pgwire(ExecError::Unsupported(
                "large objects are not transactional: call lo_* outside a \
                 transaction block (they auto-commit and would survive ROLLBACK)"
                    .into(),
            )));
        }
        if !in_txn
            && !rls_active
            && let Some(lo_result) = self.try_handle_large_object(&peer_addr_str, query)
        {
            let lo_result = lo_result.map_err(exec_error_to_pgwire)?;
            let resp = Self::build_response(lo_result, None)?;
            self.flush_pending_notifications(client).await?;
            return Ok(vec![resp]);
        }

        // ── LISTEN/NOTIFY wire-level interception ───────────────────────
        // We intercept LISTEN/NOTIFY/UNLISTEN here to register the
        // connection in the notification registry, in addition to the
        // executor's pubsub hub. The executor still runs the statement
        // (for distributed NOTIFY), but we also track it at the wire level
        // for NotificationResponse delivery.
        {
            let trimmed_upper = query.trim().to_uppercase();
            if trimmed_upper.starts_with("LISTEN ") {
                let channel = query.trim()[7..].trim().trim_end_matches(';').trim();
                self.handle_listen(&peer_addr_str, channel)
                    .map_err(exec_error_to_pgwire)?;
            } else if trimmed_upper.starts_with("UNLISTEN ") {
                let channel = query.trim()[9..].trim().trim_end_matches(';').trim();
                self.handle_unlisten(&peer_addr_str, channel);
            } else if trimmed_upper.starts_with("NOTIFY ") {
                // Parse: NOTIFY channel [, 'payload']
                let rest = query.trim()[7..].trim().trim_end_matches(';').trim();
                let (channel, payload) = if let Some(comma) = rest.find(',') {
                    let ch = rest[..comma].trim();
                    let pl = rest[comma + 1..].trim().trim_matches('\'');
                    (ch, pl)
                } else {
                    (rest, "")
                };
                self.handle_notify(&peer_addr_str, channel, payload);
            }
        }

        // ── KV fast path: intercept common KV queries before SQL parsing ──
        if !in_txn
            && !rls_active
            && let Some(kv_cmd) = kv_fast_path::try_parse_kv(query)
        {
            // This path executes against the KV store directly, so it must
            // consult the degraded-mode gate itself — otherwise a read-only
            // server would still accept `SELECT kv_set(...)`.
            if kv_cmd.is_write()
                && let Err(e) = self.executor.service().admit_write("KV write")
            {
                return Err(exec_error_to_pgwire(e));
            }
            // Snapshot-lease writer gate (Consumer-2): same reason — this
            // path bypasses the executor's dispatch, so a KV write during
            // another session's lease window must wait here.
            if kv_cmd.is_write()
                && let Err(e) = self.executor.gate_snapshot_lease_write().await
            {
                return Err(exec_error_to_pgwire(e));
            }
            let result = kv_fast_path::execute_kv_command(&kv_cmd, self.executor.kv_store());
            // A KV write must be durable before it is acked — this path bypasses
            // execute()'s commit-time force, so force here (no-op under
            // synchronous_commit=off, matching the SQL fast path).
            if kv_cmd.is_write() {
                self.executor
                    .kv_fast_path_durability()
                    .map_err(exec_error_to_pgwire)?;
            }
            self.flush_pending_notifications(client).await?;
            return Ok(vec![Self::build_response(result, None)?]);
        }

        // ── SQL OLTP fast path: intercept simple point queries/mutations ──
        // `rls_active` alone was the whole gate, so masking and GRANTs were
        // enforced nowhere on this route. The session-keyed predicate keeps
        // unprivileged traffic off the bypass entirely; the enforcement itself
        // lives inside the scoped call.
        if !in_txn
            && !rls_active
            && self.executor.session_read_fast_paths_permitted(session_id)
            && let Some(sql_cmd) = kv_fast_path::try_parse_sql_fast_path(query)
            && let Some(result) = self
                .executor
                .execute_sql_fast_path(session_id, &sql_cmd)
                .await
        {
            self.flush_pending_notifications(client).await?;
            return Ok(vec![Self::build_response_tz(
                result.map_err(exec_error_to_pgwire)?,
                None,
                self.session_time_zone(session_id),
            )?]);
        }
        // Fall through to normal path if fast-path couldn't handle it
        // (e.g. table not found in cache, column mismatch, etc.)

        // Detect COPY ... FROM STDIN and enter copy-in mode.
        if let Some(copy_info) = detect_copy_from_stdin(query) {
            let peer_addr = client.socket_addr();
            let is_binary = copy_info.is_binary;
            // Binary CopyInResponse advertises per-column binary format codes.
            let ncols = if is_binary {
                match &copy_info.columns {
                    Some(cols) => cols.len(),
                    None => self
                        .executor
                        .table_column_types(&copy_info.table)
                        .map_or(0, |c| c.len()),
                }
            } else {
                0
            };
            self.copy_state.lock().insert(
                peer_addr,
                CopyInProgress {
                    table: copy_info.table,
                    columns: copy_info.columns,
                    delimiter: copy_info.delimiter,
                    is_csv: copy_info.is_csv,
                    is_binary,
                    has_header: copy_info.has_header,
                    data: Vec::new(),
                    session_id,
                },
            );
            let response = if is_binary {
                CopyResponse::new(1, ncols, vec![1; ncols])
            } else {
                CopyResponse::new(0, 0, vec![])
            };
            return Ok(vec![Response::CopyIn(response)]);
        }

        let results = self.execute_sql_session(session_id, query).await?;

        let mut responses = Vec::new();
        let mut bytes_estimate: u64 = 0;
        for result in results {
            // COPY TO STDOUT (FORMAT binary): one binary payload under a
            // format=1 CopyOutResponse with per-column binary format codes.
            if let crate::executor::ExecResult::CopyOutBinary {
                data,
                row_count,
                columns,
            } = result
            {
                use pgwire::api::copy::send_copy_out_response;
                bytes_estimate += data.len() as u64;
                send_copy_out_response(client, CopyResponse::new(1, columns, vec![1; columns]))
                    .await?;
                const CHUNK_SIZE: usize = 65_536;
                for chunk in data.chunks(CHUNK_SIZE) {
                    client
                        .send(PgWireBackendMessage::CopyData(CopyData::new(
                            bytes::Bytes::copy_from_slice(chunk),
                        )))
                        .await?;
                }
                client
                    .send(PgWireBackendMessage::CopyDone(CopyDone::new()))
                    .await?;
                client
                    .send(PgWireBackendMessage::CommandComplete(CommandComplete::new(
                        format!("COPY {row_count}"),
                    )))
                    .await?;
                continue;
            }
            // COPY TO STDOUT: stream rows directly rather than returning a Response.
            if let crate::executor::ExecResult::CopyOut { data, row_count } = result {
                use pgwire::api::copy::send_copy_out_response;
                bytes_estimate += data.len() as u64;
                send_copy_out_response(client, CopyResponse::new(0, 0, vec![])).await?;
                if !data.is_empty() {
                    // Send data in 64KB chunks to avoid a single massive allocation
                    // for large COPY TO results. Each chunk is a separate CopyData message.
                    const CHUNK_SIZE: usize = 65_536;
                    let bytes = data.into_bytes();
                    for chunk in bytes.chunks(CHUNK_SIZE) {
                        client
                            .send(PgWireBackendMessage::CopyData(CopyData::new(
                                bytes::Bytes::copy_from_slice(chunk),
                            )))
                            .await?;
                    }
                }
                client
                    .send(PgWireBackendMessage::CopyDone(CopyDone::new()))
                    .await?;
                client
                    .send(PgWireBackendMessage::CommandComplete(CommandComplete::new(
                        format!("COPY {row_count}"),
                    )))
                    .await?;
                // Return empty — pgwire's on_query will send ReadyForQuery.
                self.executor.metrics().bytes_sent.inc_by(bytes_estimate);
                self.flush_pending_notifications(client).await?;
                return Ok(vec![]);
            }
            // Streaming COPY TO STDOUT: pull row batches and format+send each as
            // CopyData, so a full-table export never buffers the whole table.
            // Byte-identical to the materialized CopyOut path (shared formatters).
            if let crate::executor::ExecResult::CopyOutStream {
                mut source,
                columns,
                is_csv,
                delimiter,
                include_header,
            } = result
            {
                use crate::executor::copy::{format_copy_body, format_copy_header};
                use pgwire::api::copy::send_copy_out_response;
                const CHUNK_SIZE: usize = 65_536;
                send_copy_out_response(client, CopyResponse::new(0, 0, vec![])).await?;

                // Emit the CSV header (if any) as the first CopyData payload.
                if include_header {
                    let header = format_copy_header(&columns, is_csv, delimiter);
                    if !header.is_empty() {
                        bytes_estimate += header.len() as u64;
                        for chunk in header.into_bytes().chunks(CHUNK_SIZE) {
                            client
                                .send(PgWireBackendMessage::CopyData(CopyData::new(
                                    bytes::Bytes::copy_from_slice(chunk),
                                )))
                                .await?;
                        }
                    }
                }
                let mut row_count = 0usize;
                loop {
                    match source.next_batch().await {
                        Ok(Some(batch)) => {
                            row_count += batch.len();
                            let payload = format_copy_body(&batch, is_csv, delimiter);
                            bytes_estimate += payload.len() as u64;
                            for chunk in payload.into_bytes().chunks(CHUNK_SIZE) {
                                client
                                    .send(PgWireBackendMessage::CopyData(CopyData::new(
                                        bytes::Bytes::copy_from_slice(chunk),
                                    )))
                                    .await?;
                            }
                        }
                        Ok(None) => break,
                        Err(e) => return Err(exec_error_to_pgwire(e)),
                    }
                }
                client
                    .send(PgWireBackendMessage::CopyDone(CopyDone::new()))
                    .await?;
                client
                    .send(PgWireBackendMessage::CommandComplete(CommandComplete::new(
                        format!("COPY {row_count}"),
                    )))
                    .await?;
                self.executor.metrics().bytes_sent.inc_by(bytes_estimate);
                self.flush_pending_notifications(client).await?;
                return Ok(vec![]);
            }
            // Approximate wire bytes: count rows * avg 64 bytes per row + header
            bytes_estimate += Self::estimate_result_bytes(&result);
            responses.push(Self::build_response_tz(
                result,
                None,
                self.session_time_zone(session_id),
            )?);
        }
        if bytes_estimate > 0 {
            self.executor.metrics().bytes_sent.inc_by(bytes_estimate);
        }

        // ── Flush pending notifications before ReadyForQuery ────────────
        self.flush_pending_notifications(client).await?;

        // ReadyForQuery must report 'T' inside an open transaction — clients
        // that verify BEGIN took effect (Prisma's quaint) abort otherwise.
        self.sync_transaction_status(client, session_id);

        Ok(responses)
    }
}

// ============================================================================
// Extended Query Handler (Prepared Statements)
// ============================================================================

#[async_trait]
impl ExtendedQueryHandler for NucleusHandler {
    type Statement = ParsedStatement;
    type QueryParser = NucleusQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.query_parser.clone()
    }

    /// Bound the per-connection named-statement count.
    ///
    /// The default `on_parse` inserts into the connection's portal store —
    /// pgwire's `MemPortalStore`, an unbounded BTreeMap with no `len()` — so
    /// a client that Parses N distinct names without Close grows it for the
    /// life of the connection. This override counts NEW names (a re-Parse of
    /// an existing name replaces in place and is always allowed) and refuses
    /// with 54000 past `limits.max_prepared_statements_per_session`. The
    /// unnamed statement is not counted: it is self-replacing.
    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        use pgwire::api::DEFAULT_NAME;
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        if name != DEFAULT_NAME {
            let peer = client.socket_addr().to_string();
            let store = client.portal_store();
            let is_new = store.get_statement(name).is_none();
            let mut counts = self.extended_query_counts.lock();
            let entry = counts.entry(peer).or_default();
            if is_new && entry.statements >= self.limits.max_prepared_statements_per_session {
                let (held, limit) = (
                    entry.statements,
                    self.limits.max_prepared_statements_per_session,
                );
                drop(counts);
                return Err(Self::too_many_extended_query_objects(
                    "prepared_statements",
                    held,
                    limit,
                ));
            }
            if is_new {
                entry.statements += 1;
            }
        }
        // The trait default body, inlined: pgwire's StoredStatement::parse is
        // pub(crate), so this reproduces it via the public `new` constructor.
        let parser = self.query_parser();
        let types = message
            .type_oids
            .iter()
            .map(|oid| Type::from_oid(*oid))
            .collect::<Vec<_>>();
        let statement = parser.parse_sql(client, &message.query, &types).await?;
        let stmt = StoredStatement::new(name.to_owned(), statement, types);
        client.portal_store().put_statement(Arc::new(stmt));
        client
            .send(PgWireBackendMessage::ParseComplete(ParseComplete::new()))
            .await?;
        Ok(())
    }

    /// Bound the per-connection named-portal count. Same shape as
    /// [`Self::on_parse`]: pgwire removes the unnamed portal itself after
    /// Execute, so only named portals are counted.
    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        use pgwire::api::DEFAULT_NAME;
        let portal_name = message.portal_name.as_deref().unwrap_or(DEFAULT_NAME);
        if portal_name != DEFAULT_NAME {
            let peer = client.socket_addr().to_string();
            let store = client.portal_store();
            let is_new = store.get_portal(portal_name).is_none();
            let mut counts = self.extended_query_counts.lock();
            let entry = counts.entry(peer).or_default();
            if is_new && entry.portals >= self.limits.max_portals_per_session {
                let (held, limit) = (entry.portals, self.limits.max_portals_per_session);
                drop(counts);
                return Err(Self::too_many_extended_query_objects(
                    "portals", held, limit,
                ));
            }
            if is_new {
                entry.portals += 1;
            }
        }
        // The trait default body, inlined (no `_on_bind` to delegate to).
        let statement_name = message.statement_name.as_deref().unwrap_or(DEFAULT_NAME);
        if let Some(statement) = client.portal_store().get_statement(statement_name) {
            let portal = Portal::try_new(&message, statement)?;
            client.portal_store().put_portal(Arc::new(portal));
            client
                .send(PgWireBackendMessage::BindComplete(BindComplete::new()))
                .await?;
            Ok(())
        } else {
            Err(PgWireError::StatementNotFound(statement_name.to_owned()))
        }
    }

    /// Keep the per-connection counts honest when the client closes a named
    /// statement or portal. The trait default body is inlined with the
    /// decrement added; a Close for a name that never existed decrements
    /// nothing.
    async fn on_close<C>(&self, client: &mut C, message: Close) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        use pgwire::api::DEFAULT_NAME;
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        if name != DEFAULT_NAME {
            let peer = client.socket_addr().to_string();
            let existed = match message.target_type {
                TARGET_TYPE_BYTE_STATEMENT => client.portal_store().get_statement(name).is_some(),
                TARGET_TYPE_BYTE_PORTAL => client.portal_store().get_portal(name).is_some(),
                _ => false,
            };
            if existed {
                let mut counts = self.extended_query_counts.lock();
                if let Some(entry) = counts.get_mut(&peer) {
                    match message.target_type {
                        TARGET_TYPE_BYTE_STATEMENT => {
                            entry.statements = entry.statements.saturating_sub(1)
                        }
                        TARGET_TYPE_BYTE_PORTAL => entry.portals = entry.portals.saturating_sub(1),
                        _ => {}
                    }
                }
            }
        }
        match message.target_type {
            TARGET_TYPE_BYTE_STATEMENT => {
                client.portal_store().rm_statement(name);
            }
            TARGET_TYPE_BYTE_PORTAL => {
                client.portal_store().rm_portal(name);
            }
            _ => {}
        }
        client
            .send(PgWireBackendMessage::CloseComplete(CloseComplete::new()))
            .await?;
        Ok(())
    }

    async fn do_describe_statement<C>(
        &self,
        client: &mut C,
        stmt: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let sql = &stmt.statement.sql;
        let param_types = Self::infer_parameter_types_with_ast(
            sql,
            &stmt.parameter_types,
            stmt.statement.ast.as_deref(),
            Some(&self.executor),
        );

        // Try to determine result columns by examining the query.
        // For SELECT statements, we can execute with dummy values to get the
        // schema. For non-SELECT statements, return no data.
        let fields = if statement_returns_rows(stmt.statement.ast.as_deref(), sql) {
            // Statement-level Describe happens BEFORE Bind, so placeholders
            // are unbound. Probe with NULL in their place — NULL comparisons
            // yield no rows but the result SCHEMA is identical, which is all
            // Describe needs. (Prisma describes statements, not portals; the
            // old probe executed `$1` literally, errored, and advertised zero
            // fields — its query engine then panicked on the arity mismatch.)
            let probe_sql = replace_placeholders_with_null(sql);
            // The probe must run as the DESCRIBING client, not session 0
            // (the bootstrap superuser).
            let session_id = self.session_id_from_client(client)?;
            match self
                .describe_select_columns(session_id, &probe_sql, None)
                .await
            {
                Ok(cols) => cols,
                Err(e) => {
                    tracing::warn!("Failed to describe SELECT columns: {e}");
                    Vec::new()
                }
            }
        } else {
            describe_returning_fields(stmt.statement.ast.as_deref(), &self.executor, None)
        };

        // Statement-level Describe: parameters are not bound yet, so any column
        // named after an expression containing one is provisionally named.
        self.record_described_fields(client, &stmt.statement.sql, &fields, true)?;
        Ok(DescribeStatementResponse::new(param_types, fields))
    }

    async fn do_describe_portal<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let sql = &portal.statement.statement.sql;

        let fields = if statement_returns_rows(portal.statement.statement.ast.as_deref(), sql) {
            let session_id = self.session_id_from_client(client)?;
            let formats = Some(&portal.result_column_format);
            // Prefer the AST Execute will use: clone the cached statement and
            // substitute the bound parameters into it, exactly as
            // `try_ast_execute` does. Describing off a re-rendered SQL STRING
            // meant the description and the rows came from two different
            // renderings of one statement — and cost a second parse on the
            // hottest path a driver has.
            //
            // Statements naming a side-effecting function are described
            // statically instead, and that analysis reads text, so those keep
            // the string path. `mentions_side_effecting_fn` runs on the
            // unsubstituted SQL: a parameter VALUE that happens to spell a
            // function call is data, not a call.
            let cached_ast = portal.statement.statement.ast.as_deref();
            let cols = match cached_ast {
                Some(ast) if !mentions_side_effecting_fn(sql) => {
                    let stmts = Self::substituted_statements(&self.executor, ast, portal);
                    // Second gate, on the tree rather than the text. The scan
                    // above cannot see through a comment placed between a
                    // function name and its arguments; this can, and a probe
                    // that executes a side effect is the one failure this whole
                    // path must not have.
                    if ast_mentions_side_effecting_fn(&stmts) {
                        let substituted = Self::substitute_parameters_with_executor(
                            sql,
                            portal,
                            Some(&self.executor),
                        )?;
                        self.describe_select_columns(session_id, &substituted, formats)
                            .await
                    } else {
                        self.describe_probe_columns(session_id, stmts, formats)
                            .await
                    }
                }
                _ => {
                    let substituted = Self::substitute_parameters_with_executor(
                        sql,
                        portal,
                        Some(&self.executor),
                    )?;
                    self.describe_select_columns(session_id, &substituted, formats)
                        .await
                }
            };
            match cols {
                Ok(cols) => cols,
                Err(e) => {
                    tracing::warn!("Failed to describe SELECT columns: {e}");
                    Vec::new()
                }
            }
        } else {
            describe_returning_fields(
                portal.statement.statement.ast.as_deref(),
                &self.executor,
                Some(&portal.result_column_format),
            )
        };

        // Portal Describe binds parameters, so the TYPES are final — but a
        // column LABEL derived from an expression containing a parameter is
        // not, for the same reason the statement-level path says so above.
        // Found in production on the first 1.0.0 rollout: Ship polls
        // `SELECT STREAM_XRANGE($1, 0, …)`, whose column this path described as
        // `stream_xrange` while execution labelled it with the substituted
        // expression, `STREAM_XRANGE('ship:run-…', 0, …)`. Same count, same
        // type, different label — and declaring the label final turned a
        // cosmetic disagreement into a refused read every four seconds.
        //
        // Provisional only downgrades a NAME mismatch to a warning; a count or
        // type disagreement is still refused, and that is the property that
        // decides whether a client decodes rows against the wrong columns.
        // parameter_len() is the count of BOUND parameters, not
        // `statement.parameter_types`, which holds the types a client DECLARED
        // in Parse. Drivers routinely declare none and let the server infer —
        // Ship's does, and so does the raw client in
        // tests/portal_describe_label.rs, which is how the first version of
        // this fix was caught reading the wrong field and changing nothing.
        let names_provisional = portal.parameter_len() > 0;
        self.record_described_fields(
            client,
            &portal.statement.statement.sql,
            &fields,
            names_provisional,
        )?;
        Ok(DescribePortalResponse::new(fields))
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let parsed_stmt = &portal.statement.statement;
        let session_id = self.session_id_from_client(client)?;
        // NOTE: no cancel-flag clear at entry. Extended-protocol clients
        // pipeline Parse+Describe+Bind+Execute in one batch; a cancel that
        // lands while the Describe probe runs targets this same client
        // operation, and clearing at Execute entry would drop it. Instead the
        // flag clears when this Execute finishes (drop guard), so a cancel
        // that arrived too late to stop this command can't leak into the
        // next one.
        struct ClearCancelOnDrop {
            executor: Arc<Executor>,
            session_id: u64,
        }
        impl Drop for ClearCancelOnDrop {
            fn drop(&mut self) {
                self.executor.clear_session_cancel(self.session_id);
            }
        }
        let _clear_cancel = ClearCancelOnDrop {
            executor: self.executor.clone(),
            session_id,
        };
        let peer_addr_str = client.socket_addr().to_string();
        let rls_active = self.executor.session_has_active_rls(session_id);
        // The simple-query path has always excluded this fast path inside a
        // transaction, because it auto-commits and so survives ROLLBACK. This
        // path did not test it, which made large-object atomicity depend on
        // which pgwire protocol the driver happened to use: Parse/Bind/Execute
        // could BEGIN, lo_write, ROLLBACK, and keep the write. (NU-104)
        let in_txn = self.executor.session_in_transaction(session_id);

        // ── Large Objects fast path (extended query) ────────────────────
        if in_txn && is_large_object_call(&parsed_stmt.sql) {
            return Err(exec_error_to_pgwire(ExecError::Unsupported(
                "large objects are not transactional: call lo_* outside a \
                 transaction block (they auto-commit and would survive ROLLBACK)"
                    .into(),
            )));
        }
        if !in_txn
            && !rls_active
            && let Some(lo_result) = self.try_handle_large_object(&peer_addr_str, &parsed_stmt.sql)
        {
            let lo_result = lo_result.map_err(exec_error_to_pgwire)?;
            self.flush_pending_notifications(client).await?;
            return Self::build_response(lo_result, Some(&portal.result_column_format));
        }

        // ── LISTEN/NOTIFY wire-level registration (extended query) ──────
        {
            let trimmed_upper = parsed_stmt.sql.trim().to_uppercase();
            if trimmed_upper.starts_with("LISTEN ") {
                let channel = parsed_stmt.sql.trim()[7..]
                    .trim()
                    .trim_end_matches(';')
                    .trim();
                self.handle_listen(&peer_addr_str, channel)
                    .map_err(exec_error_to_pgwire)?;
            } else if trimmed_upper.starts_with("UNLISTEN ") {
                let channel = parsed_stmt.sql.trim()[9..]
                    .trim()
                    .trim_end_matches(';')
                    .trim();
                self.handle_unlisten(&peer_addr_str, channel);
            } else if trimmed_upper.starts_with("NOTIFY ") {
                let rest = parsed_stmt.sql.trim()[7..]
                    .trim()
                    .trim_end_matches(';')
                    .trim();
                let (channel, payload) = if let Some(comma) = rest.find(',') {
                    let ch = rest[..comma].trim();
                    let pl = rest[comma + 1..].trim().trim_matches('\'');
                    (ch, pl)
                } else {
                    (rest, "")
                };
                self.handle_notify(&peer_addr_str, channel, payload);
            }
        }

        // AST fast path: if we have a cached AST, substitute parameters directly
        // in the AST and execute without re-parsing.
        let results = if let Some(ref cached_ast) = parsed_stmt.ast {
            // The plan-cache key from the Parse phase rides INTO the executor
            // as an argument (see `try_ast_execute`), so `execute_query()` can
            // skip the expensive query.to_string() + normalize_sql_for_cache()
            // round-trip. It used to be dropped in the session's hint slot here
            // and picked up later; anything else that reached the executor in
            // between picked it up instead.
            match Self::try_ast_execute(&self.executor, session_id, cached_ast, portal) {
                Ok(fut) => fut.await.map_err(exec_error_to_pgwire),
                Err(_) => {
                    // Fall back to string-based substitution + re-parse
                    let resolved_sql = Self::substitute_parameters(&parsed_stmt.sql, portal)?;
                    self.execute_sql_session(session_id, &resolved_sql).await
                }
            }
        } else {
            // No cached AST — use string path
            let resolved_sql = Self::substitute_parameters_with_executor(
                &parsed_stmt.sql,
                portal,
                Some(&self.executor),
            )?;
            self.execute_sql_session(session_id, &resolved_sql).await
        }?;

        // The extended protocol returns a single Response per Execute.
        // If there are multiple statements, take the last result.
        if let Some(mut result) = results.into_iter().last() {
            // The extended protocol returns a single Response via build_response,
            // which has no inline COPY path and cannot serialize a streaming COPY
            // (that is sent as CopyData in the simple-query loop). Collapse a
            // streaming COPY to its materialized CopyOut here so extended-protocol
            // COPY TO STDOUT keeps working when the session is stream-capable.
            if matches!(result, ExecResult::CopyOutStream { .. }) {
                result = result.materialize().await.map_err(exec_error_to_pgwire)?;
            }
            // `max_rows` from the Execute message is deliberately NOT applied
            // here.
            //
            // It used to truncate the row vector, and the comment claimed
            // pgwire did not expose PortalSuspended. It does: `_on_execute`
            // calls `send_partial_query_response`, which emits `max_rows` rows,
            // sends PortalSuspended, and parks the REMAINDER in
            // `PortalExecutionState::Suspended`. Truncating first meant the
            // parked stream was already empty, so the next Execute on that
            // portal drained nothing and the client got `SELECT 0` — silently
            // losing every row past the first batch.
            //
            // That is the JDBC `setFetchSize(n)` path with autocommit off, plus
            // node-postgres `pg-cursor` and Npgsql: the client concludes the
            // result set has exactly n rows. Handing pgwire the full set lets it
            // do the suspension it already implements correctly.
            let _ = max_rows;
            self.reconcile_described_fields(session_id, &parsed_stmt.sql, &result)?;
            let bytes_est = Self::estimate_result_bytes(&result);
            if bytes_est > 0 {
                self.executor.metrics().bytes_sent.inc_by(bytes_est);
            }
            // Flush pending notifications before the response (before ReadyForQuery).
            self.flush_pending_notifications(client).await?;
            self.sync_transaction_status(client, session_id);
            Self::build_response_tz(
                result,
                Some(&portal.result_column_format),
                self.session_time_zone(session_id),
            )
        } else {
            self.flush_pending_notifications(client).await?;
            self.sync_transaction_status(client, session_id);
            Ok(Response::EmptyQuery)
        }
    }
}

// ============================================================================
// Pipeline Mode Support
// ============================================================================

/// Pipeline mode documentation and semantics.
///
/// The PostgreSQL extended query protocol inherently supports pipelining:
/// clients can send multiple Parse/Bind/Describe/Execute messages without
/// waiting for responses, followed by a Sync message that marks a
/// synchronization point.
///
/// pgwire's `process_socket` loop already handles this correctly — it reads
/// frontend messages in a loop and dispatches them to the appropriate handler
/// methods. Each Sync triggers a ReadyForQuery response.
///
/// Error isolation between pipeline segments is provided by the pgwire
/// framework: when an error occurs during a pipeline segment (between two
/// Sync messages), the framework sends an ErrorResponse and skips all
/// remaining messages in that segment until the next Sync, at which point
/// it sends ReadyForQuery and resumes normal processing.
///
/// Our handler supports pipeline mode by:
/// 1. Each Parse/Bind/Execute is handled independently via the pgwire traits
/// 2. Errors from one Execute do not corrupt state for subsequent pipeline segments
/// 3. The executor uses per-session state that is safe across pipeline segments
/// 4. Notification delivery happens at each Sync boundary (via flush_pending_notifications)
///
/// No additional code is needed to enable pipeline mode — the pgwire framework
/// and our stateless handler design already provide correct behavior.

// ============================================================================
// COPY Handler
// ============================================================================

#[async_trait]
impl CopyHandler for NucleusHandler {
    async fn on_copy_data<C>(&self, client: &mut C, copy_data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // Cap the accumulated COPY buffer so a client streaming CopyData forever
        // can't drive unbounded memory growth (DoS).
        const MAX_COPY_BUFFER: usize = 512 * 1024 * 1024; // 512 MB
        let peer_addr = client.socket_addr();
        if let Some(state) = self.copy_state.lock().get_mut(&peer_addr) {
            if state.data.len().saturating_add(copy_data.data.len()) > MAX_COPY_BUFFER {
                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    "ERROR".to_owned(),
                    "54000".to_owned(), // program_limit_exceeded
                    format!("COPY data exceeds the {MAX_COPY_BUFFER}-byte buffer limit"),
                ))));
            }
            state.data.extend_from_slice(&copy_data.data);
        }
        Ok(())
    }

    async fn on_copy_done<C>(&self, client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let peer_addr = client.socket_addr();
        let state = self.copy_state.lock().remove(&peer_addr);
        let Some(state) = state else {
            return Ok(());
        };

        let rows = if state.is_binary {
            // Resolve the target column types so each binary field can be
            // decoded into the text-literal form the INSERT path expects.
            let all = self
                .executor
                .table_column_types(&state.table)
                .ok_or_else(|| {
                    PgWireError::UserError(Box::new(ErrorInfo::new(
                        "ERROR".to_owned(),
                        "42P01".to_owned(),
                        format!("relation \"{}\" does not exist", state.table),
                    )))
                })?;
            let types: Vec<DataType> = match &state.columns {
                Some(cols) => cols
                    .iter()
                    .map(|c| {
                        all.iter()
                            .find(|(n, _)| n.eq_ignore_ascii_case(c))
                            .map(|(_, t)| t.clone())
                            .ok_or_else(|| {
                                PgWireError::UserError(Box::new(ErrorInfo::new(
                                    "ERROR".to_owned(),
                                    "42703".to_owned(),
                                    format!("column \"{c}\" does not exist"),
                                )))
                            })
                    })
                    .collect::<PgWireResult<_>>()?,
                None => all.into_iter().map(|(_, t)| t).collect(),
            };
            parse_copy_binary_rows(&state.data, &types).map_err(|msg| {
                PgWireError::UserError(Box::new(ErrorInfo::new(
                    "ERROR".to_owned(),
                    "22P04".to_owned(), // bad_copy_file_format
                    msg,
                )))
            })?
        } else {
            parse_copy_rows(&state.data, state.delimiter, state.is_csv, state.has_header).map_err(
                |msg| {
                    PgWireError::UserError(Box::new(ErrorInfo::new(
                        "ERROR".to_owned(),
                        "22021".to_owned(), // character_not_in_repertoire
                        msg,
                    )))
                },
            )?
        };
        let row_count = rows.len();

        // Run the whole payload as ONE INSERT statement.
        //
        // COPY is a bulk INSERT and PostgreSQL's is all-or-nothing within the
        // statement. Splitting it into 500-row chunks made COPY the one write
        // that could be half-applied: a constraint violation in chunk 2 left
        // chunk 1 committed. Handing the executor a pre-built AST also drops
        // the round-trip through SQL *text*, so no field has to survive literal
        // escaping on its way into the table.
        if row_count > 0 {
            let statement = self
                .executor
                .copy_insert_statement(&state.table, state.columns.as_deref(), rows)
                .map_err(exec_error_to_pgwire)?;
            self.executor
                .execute_statements_with_session(state.session_id, vec![statement], None)
                .await
                .map_err(exec_error_to_pgwire)?;
        }

        client
            .send(PgWireBackendMessage::CommandComplete(CommandComplete::new(
                format!("COPY {row_count}"),
            )))
            .await?;

        Ok(())
    }
}

impl NucleusHandler {
    /// Cheap approximate byte count of a result for the bytes_sent metric.
    fn estimate_result_bytes(result: &ExecResult) -> u64 {
        match result {
            ExecResult::Select { columns, rows } => {
                // ~32 bytes per column header + ~64 bytes per cell on average
                (columns.len() as u64 * 32) + (rows.len() as u64 * columns.len().max(1) as u64 * 64)
            }
            ExecResult::Command { tag, .. } => tag.len() as u64 + 16,
            ExecResult::CopyOut { data, .. } => data.len() as u64,
            ExecResult::CopyOutBinary { data, .. } => data.len() as u64,
            // Row count unknown until drained; estimate from the header only.
            ExecResult::SelectStream { columns, .. } => columns.len() as u64 * 32,
            ExecResult::CopyOutStream { columns, .. } => columns.len() as u64 * 32,
        }
    }

    /// Get the executor reference.
    pub fn executor(&self) -> &Arc<Executor> {
        &self.executor
    }

    /// Clean up the session for a disconnected client.
    /// Called from main.rs after `process_socket` returns.
    pub fn cleanup_session(&self, peer_addr: &str) {
        if let Some(session_id) = self.session_registry.write().remove(peer_addr) {
            self.executor.drop_session(session_id);
            self.described_fields.write().remove(&session_id);
        }
        self.sasl_registry.write().remove(peer_addr);
        // Clean up any dangling COPY state from abrupt disconnects.
        // Parse the string back to SocketAddr to look up in copy_state.
        if let Ok(addr) = peer_addr.parse::<std::net::SocketAddr>() {
            self.copy_state.lock().remove(&addr);
        }
        // Clean up notification state (channels are GC'd lazily).
        if let Some(state) = self.notify_state.lock().remove(peer_addr) {
            // Drop every receiver first, so `receiver_count()` reflects this
            // connection's departure before the channels are GC'd.
            let channels: Vec<String> = state.receivers.into_keys().collect();
            for ch in &channels {
                self.notification_registry.remove_channel_if_empty(ch);
            }
        }
        if let Some(pid) = self.connection_pids.write().remove(peer_addr)
            && let Some((_, session_id)) = self.cancel_keys.write().remove(&pid)
        {
            self.cancel_notifies.write().remove(&session_id);
        }
        // Clean up large object descriptors.
        self.lo_state.lock().remove(peer_addr);
        // And the named statement/portal counters: the connection's pgwire
        // portal store dies with the socket, so the counts must not outlive it.
        self.extended_query_counts.lock().remove(peer_addr);
    }

    // ====================================================================
    // LISTEN/NOTIFY helpers
    // ====================================================================

    /// Get (or allocate) the process ID assigned to this connection.
    fn connection_pid(&self, peer_addr: &str) -> i32 {
        let mut pids = self.connection_pids.write();
        if let Some(&pid) = pids.get(peer_addr) {
            return pid;
        }
        let pid = self.executor.allocate_backend_pid().unwrap_or(0);
        pids.insert(peer_addr.to_string(), pid);
        pid
    }

    /// Register a LISTEN on `channel` for the connection identified by
    /// `peer_addr`. Refused once the connection listens on
    /// `limits.max_listen_channels_per_session` channels — each LISTEN holds a
    /// receiver AND a registry broadcast sender (a 256-slot buffer), so the
    /// cap bounds real memory per connection, not just a counter.
    fn handle_listen(&self, peer_addr: &str, channel: &str) -> Result<(), ExecError> {
        let mut map = self.notify_state.lock();
        let state = map
            .entry(peer_addr.to_string())
            .or_insert_with(|| ConnectionNotifyState {
                receivers: HashMap::new(),
            });
        if !state.receivers.contains_key(channel)
            && state.receivers.len() >= self.limits.max_listen_channels_per_session
        {
            return Err(ExecError::Unsupported(format!(
                "too_many_listen_channels: this connection already listens on {} channels \
                 (limit {}); UNLISTEN one before listening to more, or raise \
                 limits.max_listen_channels_per_session",
                state.receivers.len(),
                self.limits.max_listen_channels_per_session
            )));
        }
        // Subscribe once, at LISTEN time, and keep that receiver: it is the
        // only one that will observe notifications sent from now on. A repeated
        // LISTEN on the same channel must NOT re-subscribe — that would discard
        // anything already queued for this connection.
        state
            .receivers
            .entry(channel.to_string())
            .or_insert_with(|| self.notification_registry.listen(channel));
        Ok(())
    }

    /// Unregister a LISTEN on `channel` (or all channels with `*`).
    fn handle_unlisten(&self, peer_addr: &str, channel: &str) {
        let mut map = self.notify_state.lock();
        if let Some(state) = map.get_mut(peer_addr) {
            if channel == "*" {
                for (ch, rx) in state.receivers.drain() {
                    drop(rx);
                    self.notification_registry.unlisten(&ch);
                    self.notification_registry.remove_channel_if_empty(&ch);
                }
            } else {
                drop(state.receivers.remove(channel));
                self.notification_registry.unlisten(channel);
                self.notification_registry.remove_channel_if_empty(channel);
            }
        }
    }

    /// Send a NOTIFY on `channel` with `payload`. Delivers to all connections
    /// that have called LISTEN on that channel.
    fn handle_notify(&self, peer_addr: &str, channel: &str, payload: &str) -> usize {
        let pid = self.connection_pid(peer_addr);
        self.notification_registry.notify(pid, channel, payload)
    }

    /// Flush pending notifications for a connection by sending
    /// NotificationResponse messages. Called before ReadyForQuery in both
    /// simple and extended query paths.
    ///
    /// In PostgreSQL, notifications are delivered between command responses
    /// (just before ReadyForQuery). We replicate that behavior here.
    async fn flush_pending_notifications<C>(&self, client: &mut C) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let peer_addr = client.socket_addr().to_string();

        // Drain the receivers subscribed at LISTEN time — those are the only
        // ones holding this connection's queued notifications. Collect under
        // the lock (it is a sync `parking_lot::Mutex`, never held across the
        // `.await` below), then send.
        let pending: Vec<PendingNotification> = {
            let mut map = self.notify_state.lock();
            let Some(state) = map.get_mut(&peer_addr) else {
                return Ok(());
            };
            if state.receivers.is_empty() {
                return Ok(());
            }
            let mut pending = Vec::new();
            for (channel, rx) in state.receivers.iter_mut() {
                loop {
                    match rx.try_recv() {
                        Ok(notif) => pending.push(notif),
                        Err(broadcast::error::TryRecvError::Empty)
                        | Err(broadcast::error::TryRecvError::Closed) => break,
                        Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                            // The connection fell behind the per-channel
                            // broadcast buffer and those notifications are
                            // gone for good. PostgreSQL never drops silently,
                            // so at minimum say so — and keep draining: the
                            // receiver has been repositioned at the oldest
                            // message still held, so the rest are recoverable
                            // and the connection stays usable.
                            tracing::warn!(
                                channel = %channel,
                                peer = %peer_addr,
                                skipped,
                                "LISTEN/NOTIFY: listener fell behind; {skipped} \
                                 notification(s) on channel '{channel}' were dropped"
                            );
                            continue;
                        }
                    }
                }
            }
            pending
        };

        for notif in pending {
            let msg = NotificationResponse::new(notif.pid, notif.channel, notif.payload);
            client
                .send(PgWireBackendMessage::NotificationResponse(msg))
                .await?;
        }

        Ok(())
    }

    // ====================================================================
    // Large Objects API helpers
    // ====================================================================

    /// Try to intercept a large object function call from a SQL query.
    /// Returns `Some(ExecResult)` if the query was handled, `None` otherwise.
    ///
    /// Public for `probe_blob`'s large-object phase, which drives this exact
    /// string-parsing surface (argument decoding included) rather than the
    /// private per-function methods.
    pub fn try_handle_large_object(
        &self,
        peer_addr: &str,
        sql: &str,
    ) -> Option<Result<ExecResult, ExecError>> {
        let trimmed = sql.trim();
        // Fast rejection: must start with "SELECT lo_" (case-insensitive).
        if trimmed.len() < 12 {
            return None;
        }
        let upper = trimmed.to_uppercase();
        if !upper.starts_with("SELECT LO_") {
            return None;
        }

        // Parse function call: SELECT lo_xxx(args...)
        let after_select = trimmed[7..].trim(); // after "SELECT "
        if let Some(paren_start) = after_select.find('(') {
            let func_name = after_select[..paren_start].trim().to_lowercase();
            let args_str = after_select[paren_start + 1..]
                .trim_end_matches(|c: char| c == ')' || c == ';' || c.is_whitespace());
            let args: Vec<&str> = if args_str.is_empty() {
                vec![]
            } else {
                args_str
                    .split(',')
                    .map(|a| a.trim().trim_matches('\''))
                    .collect()
            };
            match func_name.as_str() {
                "lo_creat" | "lo_create" => {
                    return Some(Ok(self.lo_creat(peer_addr)));
                }
                "lo_open" => {
                    if args.len() >= 2
                        && let (Ok(oid), Ok(mode)) =
                            (args[0].parse::<u32>(), args[1].parse::<i32>())
                    {
                        return Some(self.lo_open(peer_addr, oid, mode));
                    }
                }
                "lo_close" => {
                    if let Some(fd) = args.first().and_then(|a| a.parse::<i32>().ok()) {
                        return Some(Ok(self.lo_close(peer_addr, fd)));
                    }
                }
                "lo_read" => {
                    if args.len() >= 2
                        && let (Ok(fd), Ok(len)) =
                            (args[0].parse::<i32>(), args[1].parse::<usize>())
                    {
                        return Some(Ok(self.lo_read(peer_addr, fd, len)));
                    }
                }
                "lo_write" => {
                    if args.len() >= 2
                        && let Ok(fd) = args[0].parse::<i32>()
                    {
                        let data = args[1];
                        return Some(Ok(self.lo_write(peer_addr, fd, data.as_bytes())));
                    }
                }
                "lo_unlink" => {
                    if let Some(oid) = args.first().and_then(|a| a.parse::<u32>().ok()) {
                        return Some(Ok(self.lo_unlink(oid)));
                    }
                }
                _ => {}
            }
        }
        None
    }

    /// lo_creat — create a new large object, return its OID.
    fn lo_creat(&self, _peer_addr: &str) -> ExecResult {
        // Claim the first OID the store does not already hold. The lock spans
        // the probe AND the write, so two concurrent creators cannot agree on
        // the same free OID; the probe means a restarted (or shared) hint can
        // never overwrite a durable object, which is what NU-102 was.
        let mut next = self.lo_next_oid.lock();
        let mut oid = (*next).max(FIRST_LO_OID);
        while self.executor.blob_store_exists(&lo_blob_key(oid)) {
            match oid.checked_add(1) {
                Some(n) => oid = n,
                // Refusing is the right answer here: wrapping would hand back
                // an OID whose object belongs to someone else.
                None => {
                    return ExecResult::Select {
                        columns: vec![("lo_creat".to_string(), DataType::Int32)],
                        rows: vec![vec![Value::Int32(-1)]],
                    };
                }
            }
        }
        let key = lo_blob_key(oid);
        // Create an empty blob in the store.
        self.executor.blob_store_put(&key, b"", None);
        *next = oid.saturating_add(1);
        drop(next);
        ExecResult::Select {
            columns: vec![("lo_creat".to_string(), DataType::Int32)],
            rows: vec![vec![Value::Int32(oid as i32)]],
        }
    }

    /// lo_open — open an existing large object, return a file descriptor.
    /// Refused with 54000 once the connection holds
    /// `limits.max_large_objects_per_session` descriptors: they live until
    /// lo_close or disconnect, and a client looping lo_open without close
    /// grows the per-connection map without bound otherwise.
    fn lo_open(&self, peer_addr: &str, oid: u32, mode: i32) -> Result<ExecResult, ExecError> {
        let key = lo_blob_key(oid);
        // Verify the object exists.
        if !self.executor.blob_store_exists(&key) {
            return Ok(ExecResult::Select {
                columns: vec![("lo_open".to_string(), DataType::Int32)],
                rows: vec![vec![Value::Int32(-1)]],
            });
        }
        let mut map = self.lo_state.lock();
        let state = map
            .entry(peer_addr.to_string())
            .or_insert_with(LargeObjectState::new);
        if state.descriptors.len() >= self.limits.max_large_objects_per_session {
            return Err(ExecError::Unsupported(format!(
                "too_many_large_objects: this connection already has {} large objects open \
                 (limit {}); lo_close one before opening another, or raise \
                 limits.max_large_objects_per_session",
                state.descriptors.len(),
                self.limits.max_large_objects_per_session
            )));
        }
        let fd = state.allocate_fd();
        state.descriptors.insert(
            fd,
            LargeObjectDescriptor {
                key,
                oid,
                offset: 0,
                mode,
            },
        );
        Ok(ExecResult::Select {
            columns: vec![("lo_open".to_string(), DataType::Int32)],
            rows: vec![vec![Value::Int32(fd)]],
        })
    }

    /// lo_close — close a large object descriptor.
    fn lo_close(&self, peer_addr: &str, fd: i32) -> ExecResult {
        let mut map = self.lo_state.lock();
        let closed = if let Some(state) = map.get_mut(peer_addr) {
            state.descriptors.remove(&fd).is_some()
        } else {
            false
        };
        ExecResult::Select {
            columns: vec![("lo_close".to_string(), DataType::Int32)],
            rows: vec![vec![Value::Int32(if closed { 0 } else { -1 })]],
        }
    }

    /// lo_read — read `len` bytes from the current offset of the descriptor.
    fn lo_read(&self, peer_addr: &str, fd: i32, len: usize) -> ExecResult {
        let mut map = self.lo_state.lock();
        let state = match map.get_mut(peer_addr) {
            Some(s) => s,
            None => {
                return ExecResult::Select {
                    columns: vec![("lo_read".to_string(), DataType::Bytea)],
                    rows: vec![vec![Value::Null]],
                };
            }
        };
        let desc = match state.descriptors.get_mut(&fd) {
            Some(d) => d,
            None => {
                return ExecResult::Select {
                    columns: vec![("lo_read".to_string(), DataType::Bytea)],
                    rows: vec![vec![Value::Null]],
                };
            }
        };
        // Check read permission.
        if desc.mode & INV_READ == 0 {
            return ExecResult::Select {
                columns: vec![("lo_read".to_string(), DataType::Bytea)],
                rows: vec![vec![Value::Null]],
            };
        }
        // `None` here means the object is gone or unreadable — NOT that it is
        // empty. Returning an empty bytea for it told the client "read
        // succeeded, zero bytes", which is indistinguishable from reaching the
        // end of the object and is how a storage failure became silent
        // truncation. Report NULL and leave the offset alone so the read stays
        // retryable. (NU-103)
        let data = match self
            .executor
            .blob_store_get_range(&desc.key, desc.offset, len as u64)
        {
            Some(d) => d,
            None => {
                return ExecResult::Select {
                    columns: vec![("lo_read".to_string(), DataType::Bytea)],
                    rows: vec![vec![Value::Null]],
                };
            }
        };
        desc.offset += data.len() as u64;
        ExecResult::Select {
            columns: vec![("lo_read".to_string(), DataType::Bytea)],
            rows: vec![vec![Value::Bytea(data)]],
        }
    }

    /// lo_write — write bytes at the current offset of the descriptor.
    fn lo_write(&self, peer_addr: &str, fd: i32, data: &[u8]) -> ExecResult {
        let mut map = self.lo_state.lock();
        let state = match map.get_mut(peer_addr) {
            Some(s) => s,
            None => {
                return ExecResult::Select {
                    columns: vec![("lo_write".to_string(), DataType::Int32)],
                    rows: vec![vec![Value::Int32(-1)]],
                };
            }
        };
        let desc = match state.descriptors.get_mut(&fd) {
            Some(d) => d,
            None => {
                return ExecResult::Select {
                    columns: vec![("lo_write".to_string(), DataType::Int32)],
                    rows: vec![vec![Value::Int32(-1)]],
                };
            }
        };
        // Check write permission.
        if desc.mode & INV_WRITE == 0 {
            return ExecResult::Select {
                columns: vec![("lo_write".to_string(), DataType::Int32)],
                rows: vec![vec![Value::Int32(-1)]],
            };
        }
        // Read existing data, splice in the write, put back.
        //
        // `unwrap_or_default()` here was the data-loss half of NU-103: if the
        // read failed, the write was spliced into an EMPTY vector and stored,
        // replacing however many megabytes the object held with just the newly
        // written range — and the client was told the write succeeded. An
        // object that cannot be read cannot be safely rewritten, so refuse.
        let mut existing = match self.executor.blob_store_get(&desc.key) {
            Some(d) => d,
            None => {
                return ExecResult::Select {
                    columns: vec![("lo_write".to_string(), DataType::Int32)],
                    rows: vec![vec![Value::Int32(-1)]],
                };
            }
        };
        let offset = desc.offset as usize;
        if offset > existing.len() {
            existing.resize(offset, 0);
        }
        let end = offset + data.len();
        if end > existing.len() {
            existing.resize(end, 0);
        }
        existing[offset..end].copy_from_slice(data);
        self.executor.blob_store_put(&desc.key, &existing, None);
        let written = data.len() as i32;
        desc.offset += data.len() as u64;
        ExecResult::Select {
            columns: vec![("lo_write".to_string(), DataType::Int32)],
            rows: vec![vec![Value::Int32(written)]],
        }
    }

    /// lo_unlink — delete a large object by OID.
    fn lo_unlink(&self, oid: u32) -> ExecResult {
        let key = lo_blob_key(oid);
        let deleted = self.executor.blob_store_delete(&key);
        ExecResult::Select {
            columns: vec![("lo_unlink".to_string(), DataType::Int32)],
            rows: vec![vec![Value::Int32(if deleted { 0 } else { -1 })]],
        }
    }

    /// Compress a payload for wire transmission.
    ///
    /// Returns `(data, was_compressed)`. Small payloads below the threshold
    /// are returned unchanged.
    pub fn compress_payload(&self, data: &[u8]) -> (Vec<u8>, bool) {
        self.compressor.compress_if_beneficial(data)
    }

    /// Decompress a payload received over the wire.
    ///
    /// If `is_compressed` is false, the data is returned as-is.
    pub fn decompress_payload(
        &self,
        data: &[u8],
        is_compressed: bool,
    ) -> Result<Vec<u8>, compression::CompressionError> {
        self.compressor.decompress_if_needed(data, is_compressed)
    }

    /// Remember the row description just handed to this session, with the SQL
    /// it describes.
    fn record_described_fields<C>(
        &self,
        client: &C,
        sql: &str,
        fields: &[FieldInfo],
        names_provisional: bool,
    ) -> PgWireResult<()>
    where
        C: ClientInfo,
    {
        let session_id = self.session_id_from_client(client)?;
        let record = DescribedFields {
            sql: sql.to_owned(),
            names_provisional,
            columns: fields
                .iter()
                .map(|f| (f.name().to_string(), f.datatype().clone()))
                .collect(),
        };
        self.described_fields.write().insert(session_id, record);
        Ok(())
    }

    /// Refuse to stream DataRows that the description already sent does not
    /// describe.
    ///
    /// In the extended protocol the RowDescription comes from Describe and the
    /// DataRows come from Execute — two separate derivations of one statement's
    /// schema. When they disagree the client cannot tell: a description that is
    /// too narrow makes a positional reader index past the end of its field
    /// list, and one that is too wide, or merely misnamed, decodes a valid row
    /// into a row with fields missing and NOTHING is reported anywhere. That
    /// silent half is the dangerous one — it has already turned a live work
    /// queue into one that reported nothing was due.
    ///
    /// `zero_row_probe` removes the known ways the two derivations can diverge.
    /// This check makes the whole CLASS non-silent: any future divergence,
    /// whatever produces it, becomes an error the client sees instead of rows
    /// it will decode wrongly. It compares only what the client decodes with —
    /// column names, order, count and advertised type — and only when the
    /// recorded description belongs to the statement now executing, so a client
    /// that describes one statement and executes another is left alone rather
    /// than failed on a stale record.
    fn reconcile_described_fields(
        &self,
        session_id: u64,
        sql: &str,
        result: &ExecResult,
    ) -> PgWireResult<()> {
        let columns: &[(String, DataType)] = match result {
            ExecResult::Select { columns, .. } => columns,
            ExecResult::SelectStream { columns, .. } => columns,
            // Nothing row-shaped follows, so there is nothing to decode wrongly.
            _ => return Ok(()),
        };
        let guard = self.described_fields.read();
        let Some(record) = guard.get(&session_id) else {
            return Ok(());
        };
        if record.sql != sql {
            return Ok(());
        }
        let described = &record.columns;
        // COUNT is the only thing whose disagreement guarantees the client
        // decodes wrongly: too few fields and a positional reader runs off the
        // end of its list, too many and it silently drops the columns it was
        // never told about. That is a hard refusal.
        //
        // A same-count difference in NAME or advertised TYPE still puts every
        // value in the right slot, so it is reported and let through rather
        // than turned into a failed statement — except for a name difference
        // under a description whose names were not provisional, which is the
        // silent-relabel case and has no benign reading.
        let count_matches = described.len() == columns.len();
        let names_match = count_matches
            && described
                .iter()
                .zip(columns.iter())
                .all(|((dn, _), (cn, _))| dn == cn);
        let types_match = count_matches
            && described
                .iter()
                .zip(columns.iter())
                .all(|((_, dt), (_, ct))| *dt == data_type_to_pg(ct));
        if names_match && types_match {
            return Ok(());
        }
        let names_provisional = record.names_provisional;
        let described_cols: Vec<String> = described
            .iter()
            .map(|(n, t)| format!("{n}:{}", t.oid()))
            .collect();
        drop(guard);
        let actual_cols: Vec<String> = columns
            .iter()
            .map(|(n, t)| format!("{n}:{}", data_type_to_pg(t).oid()))
            .collect();
        if count_matches && (names_match || names_provisional) {
            tracing::warn!(
                sql,
                described = ?described_cols,
                actual = ?actual_cols,
                "row description disagrees with the rows it precedes on column                  name or type"
            );
            return Ok(());
        }
        tracing::error!(
            sql,
            described = ?described_cols,
            actual = ?actual_cols,
            "row description does not describe the rows it precedes"
        );
        Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_owned(),
            "XX000".to_owned(), // internal_error
            format!(
                "row description mismatch: this statement was described as \
                 {described_cols:?} but produced {actual_cols:?}; refusing to \
                 send rows a client would decode against the wrong columns"
            ),
        ))))
    }

    /// Try to determine the result columns for a row-returning statement.
    ///
    /// Executes a ZERO-ROW version of the statement to retrieve schema
    /// information without fetching data. Falls back to an empty column list
    /// on any error.
    ///
    /// Statements that invoke side-effecting scalar functions are described
    /// STATICALLY instead: a zero-row cap does not stop projection evaluation,
    /// so probe-executing `SELECT KV_SETNX(...)` here fired the write at
    /// Describe time and again at Execute — the client's Execute then saw
    /// the second evaluation (KV_SETNX false with the key actually set).
    ///
    /// The probe runs on the describing CLIENT's session. And on ANY probe
    /// failure no fields are returned and nothing else executes: the former
    /// fallback executed the ORIGINAL statement here, running side effects at
    /// Describe time under session 0, the bootstrap superuser, outside the
    /// client's identity and RLS.
    ///
    /// The cap is applied to the parsed statement, never to its text — see
    /// [`zero_row_probe`] for why that distinction is the whole bug.
    async fn describe_select_columns(
        &self,
        session_id: u64,
        sql: &str,
        formats: Option<&Format>,
    ) -> Result<Vec<FieldInfo>, PgWireError> {
        let trimmed = sql.trim().trim_end_matches(';').trim();

        if let Some(fields) = describe_static_fields(trimmed, formats) {
            return Ok(fields);
        }

        // Parse through the AST cache — the Describe path runs on every
        // parameterized query a driver sends, so it must not pay a full parse.
        let Ok((stmts, _)) = self.executor.parse_with_ast_cache_keyed(trimmed) else {
            return Ok(Vec::new());
        };
        self.describe_probe_columns(session_id, stmts, formats)
            .await
    }

    /// Derive the row description for an already-parsed statement by executing
    /// it capped at zero rows. See [`zero_row_probe`].
    async fn describe_probe_columns(
        &self,
        session_id: u64,
        stmts: Vec<sqlparser::ast::Statement>,
        formats: Option<&Format>,
    ) -> Result<Vec<FieldInfo>, PgWireError> {
        let Some(probe) = zero_row_probe(stmts) else {
            return Ok(Vec::new());
        };
        let result = match self.execute_statements_session(session_id, probe).await {
            Ok(r) => r,
            Err(_) => return Ok(Vec::new()),
        };

        for r in result {
            if let ExecResult::Select { columns, .. } = r {
                return Ok(columns
                    .iter()
                    .enumerate()
                    .map(|(i, (name, dt))| {
                        FieldInfo::new(
                            name.clone(),
                            None,
                            None,
                            data_type_to_pg(dt),
                            formats.map_or(FieldFormat::Text, |f| requested_format(f, i)),
                        )
                    })
                    .collect());
            }
        }
        Ok(Vec::new())
    }
}

// ============================================================================
// Server Handlers
// ============================================================================

/// Server factory that hands out handler references to pgwire.
pub struct NucleusServer {
    handler: Arc<NucleusHandler>,
}

impl NucleusServer {
    pub fn new(handler: Arc<NucleusHandler>) -> Self {
        Self { handler }
    }
}

impl PgWireServerHandlers for NucleusServer {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.handler.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.handler.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.handler.clone()
    }

    fn copy_handler(&self) -> Arc<impl CopyHandler> {
        self.handler.clone()
    }

    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        self.handler.clone()
    }
}

#[async_trait]
impl CancelHandler for NucleusHandler {
    /// Handle a wire CancelRequest (arrives on its own short-lived
    /// connection). The (pid, secret) pair must match what BackendKeyData
    /// advertised; on mismatch the request is silently ignored, per protocol.
    async fn on_cancel_request(&self, request: CancelRequest) {
        // Protocol 3.0 carries the secret as i32, 3.2 as bytes — a client may
        // echo the key in either form, so compare canonical byte values.
        fn secret_matches(a: &SecretKey, b: &SecretKey) -> bool {
            let as_bytes = |k: &SecretKey| -> Vec<u8> {
                match k {
                    SecretKey::I32(v) => v.to_be_bytes().to_vec(),
                    SecretKey::Bytes(b) => b.to_vec(),
                }
            };
            constant_time_eq(&as_bytes(a), &as_bytes(b))
        }
        let session = {
            let keys = self.cancel_keys.read();
            match keys.get(&request.pid) {
                Some((secret, session_id)) if secret_matches(secret, &request.secret_key) => {
                    Some(*session_id)
                }
                _ => None,
            }
        };
        match session {
            Some(session_id) => {
                tracing::info!(
                    pid = request.pid,
                    session_id,
                    "query cancel request accepted"
                );
                // Cooperative flag: long compute loops poll it (rayon filters,
                // cartesian products) — this is what interrupts CPU-bound work.
                self.executor.request_session_cancel(session_id);
                // The shared executor signal also wakes the wire race at await
                // points. A second notify would leave an extra stale permit.
            }
            None => {
                tracing::debug!(
                    pid = request.pid,
                    "query cancel request ignored (key mismatch)"
                );
            }
        }
    }
}

/// Parse a statement_timeout setting into milliseconds, following
/// PostgreSQL's convention: bare integers are milliseconds; "s"/"ms"/"min"
/// suffixes are honoured. Returns None for unparseable or out-of-range
/// values (see `executor::parse_statement_timeout`).
fn parse_timeout_ms(v: &str) -> Option<u64> {
    crate::executor::parse_statement_timeout(v).ok()
}

// ============================================================================
// Helpers
// ============================================================================

fn constant_time_eq(lhs: &[u8], rhs: &[u8]) -> bool {
    let max_len = lhs.len().max(rhs.len());
    let mut diff = lhs.len() ^ rhs.len();
    for i in 0..max_len {
        let l = lhs.get(i).copied().unwrap_or(0);
        let r = rhs.get(i).copied().unwrap_or(0);
        diff |= (l ^ r) as usize;
    }
    diff == 0
}

/// Count the number of `$N` parameter placeholders in a SQL string.
///
/// Returns the highest `N` found (e.g., `$1, $3` returns 3).
/// Most parameters a Bind message can carry (its count field is a u16).
const MAX_BIND_PARAMS: usize = u16::MAX as usize;

fn count_placeholders(sql: &str) -> usize {
    let mut max_idx = 0usize;
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;

    while i < len {
        if in_line_comment {
            if bytes[i] == b'\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if in_block_comment {
            if i + 1 < len && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                in_block_comment = false;
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if in_single {
            if bytes[i] == b'\'' {
                if i + 1 < len && bytes[i + 1] == b'\'' {
                    i += 2;
                } else {
                    in_single = false;
                    i += 1;
                }
            } else {
                i += 1;
            }
            continue;
        }
        if in_double {
            if bytes[i] == b'"' {
                if i + 1 < len && bytes[i + 1] == b'"' {
                    i += 2;
                } else {
                    in_double = false;
                    i += 1;
                }
            } else {
                i += 1;
            }
            continue;
        }

        if i + 1 < len && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            in_line_comment = true;
            i += 2;
            continue;
        }
        if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            in_block_comment = true;
            i += 2;
            continue;
        }
        if bytes[i] == b'\'' {
            in_single = true;
            i += 1;
            continue;
        }
        if bytes[i] == b'"' {
            in_double = true;
            i += 1;
            continue;
        }

        if bytes[i] == b'$' {
            i += 1;
            let mut num = 0usize;
            let mut found_digit = false;
            while i < len && bytes[i].is_ascii_digit() {
                // Saturating: `$99999999999999999999` must not wrap to a
                // small (or valid-looking) index.
                num = num
                    .saturating_mul(10)
                    .saturating_add((bytes[i] - b'0') as usize);
                found_digit = true;
                i += 1;
            }
            if found_digit && num > max_idx {
                max_idx = num;
            }
            continue;
        }

        i += 1;
    }

    max_idx
}

/// Result of decoding a single bound parameter from a Portal.
#[derive(Debug)]
enum DecodedParam {
    Null,
    Numeric(String),
    Bool(String),
    Text(String),
}

/// Decode a portal parameter into a `DecodedParam` regardless of whether the
/// client sent it in text or binary format.  Returns `None` only when the
/// portal index is out of bounds.
/// Decode a BINARY-format parameter for the typed OIDs whose wire encoding is
/// NOT a fixed-width integer: temporal, uuid, bytea, numeric, interval. Returns
/// the text-literal form the SQL substitution path expects (the same form a
/// text-mode driver would send), so both formats flow through one path.
///
/// Pure so unit tests can hit it with raw byte patterns. Returns `None` when
/// the OID isn't one of these types (caller falls through to its other arms)
/// and a loud `Some(Err)`-style corrupt-length rejection is expressed by the
/// caller mapping `None` from a matched-but-malformed payload — here malformed
/// lengths return `None` too, which the caller treats as NULL (matching the
/// pre-existing convention for undecodable params).
fn decode_binary_param_typed(oid: u32, bytes: &[u8]) -> Option<DecodedParam> {
    match oid {
        // timestamp / timestamptz: i64 BE microseconds since 2000-01-01.
        // A timestamp is wall-clock text; a timestamptz is a UTC instant, so it
        // carries an explicit `+00` (a bare literal would be read in the
        // session TimeZone).
        1114 | 1184 => {
            if bytes.len() != 8 {
                return None;
            }
            let us = i64::from_be_bytes(bytes.try_into().ok()?);
            let text = if oid == 1184 {
                Value::TimestampTz(us).to_string()
            } else {
                Value::Timestamp(us).to_string()
            };
            Some(DecodedParam::Text(text))
        }
        // date: i32 BE days since 2000-01-01 → "YYYY-MM-DD".
        1082 => {
            if bytes.len() != 4 {
                return None;
            }
            let days = i32::from_be_bytes(bytes.try_into().ok()?);
            Some(DecodedParam::Text(Value::Date(days).to_string()))
        }
        // uuid: 16 raw bytes → canonical hyphenated lowercase hex.
        2950 => {
            if bytes.len() != 16 {
                return None;
            }
            let h: Vec<String> = bytes.iter().map(|b| format!("{b:02x}")).collect();
            let s = format!(
                "{}{}{}{}-{}{}-{}{}-{}{}-{}{}{}{}{}{}",
                h[0],
                h[1],
                h[2],
                h[3],
                h[4],
                h[5],
                h[6],
                h[7],
                h[8],
                h[9],
                h[10],
                h[11],
                h[12],
                h[13],
                h[14],
                h[15]
            );
            Some(DecodedParam::Text(s))
        }
        // bytea: raw bytes → Postgres hex text form. The '\' is literal under
        // the standard-conforming dialect; Value's Text→Bytea cast hex-decodes
        // the "\x" prefix, so this round-trips exactly.
        17 => {
            let mut s = String::with_capacity(2 + bytes.len() * 2);
            s.push_str("\\x");
            for b in bytes {
                s.push_str(&format!("{b:02x}"));
            }
            Some(DecodedParam::Text(s))
        }
        // numeric: NBASE-10000 (ndigits, weight, sign, dscale, digit words).
        // Decoded exactly to a decimal string — no float round-trip.
        1700 => Some(decode_binary_numeric_param(bytes)),
        // interval: i64 μs, i32 days, i32 months → unit literal the interval
        // parser accepts.
        1186 => {
            if bytes.len() != 16 {
                return None;
            }
            let us = i64::from_be_bytes(bytes[0..8].try_into().ok()?);
            let days = i32::from_be_bytes(bytes[8..12].try_into().ok()?);
            let months = i32::from_be_bytes(bytes[12..16].try_into().ok()?);
            let secs = us / 1_000_000;
            let frac = (us % 1_000_000).unsigned_abs();
            let mut s = format!("{months} months {days} days {secs}");
            if frac != 0 {
                s.push_str(&format!(".{frac:06}"));
            }
            s.push_str(" seconds");
            Some(DecodedParam::Text(s))
        }
        // Arrays of the common element types (text[]/varchar[], int2/4/8[],
        // bool[], uuid[], float4/8[]) — decoded to the Postgres array-literal
        // text form ('{a,b}') that the executor's ANY/ALL and array casts
        // accept. Layout: i32 ndim, i32 dataoffset, u32 elemtype, then per
        // dim (i32 len, i32 lower bound), then per element i32 len + payload.
        1009 | 1015 | 1005 | 1007 | 1016 | 1000 | 2951 | 1021 | 1022 | 1115 | 1185 | 1182
        | 1231 | 1001 | 1187 => decode_binary_array(bytes).map(DecodedParam::Text),
        _ => None,
    }
}

/// Decode a binary one-dimensional array parameter into `{...}` literal text.
/// Elements are rendered by element OID; embedded quotes/backslashes in text
/// elements are escaped per the array-literal grammar. NULL elements render
/// as unquoted NULL. Multi-dimensional arrays are refused (None → fail-loud).
fn decode_binary_array(bytes: &[u8]) -> Option<String> {
    if bytes.len() < 12 {
        return None;
    }
    let ndim = i32::from_be_bytes(bytes[0..4].try_into().ok()?);
    let elem_oid = u32::from_be_bytes(bytes[8..12].try_into().ok()?);
    if ndim == 0 {
        return (bytes.len() == 12).then(|| "{}".into());
    }
    if ndim != 1 || bytes.len() < 20 {
        return None;
    }
    let count = usize::try_from(i32::from_be_bytes(bytes[12..16].try_into().ok()?)).ok()?;
    if i32::from_be_bytes(bytes[16..20].try_into().ok()?) != 1 {
        return None;
    }
    let mut off = 20;
    // `count` is client-supplied over pgwire. `max(0)` only stops negatives: a
    // positive ~2.1e9 asks `with_capacity` for ~51 GB of `String`, and a Rust
    // allocation failure ABORTS the process (SIGABRT, no unwind, no `Err`) on
    // Linux while succeeding on an overcommitting macOS. Every element carries
    // at least a 4-byte length prefix, so a count larger than the bytes present
    // is a lie — reject it instead of reserving for it.
    if count > (bytes.len() - off) / 4 {
        return None;
    }
    let mut parts: Vec<String> = Vec::with_capacity(count);
    for _ in 0..count {
        if bytes.len() < off + 4 {
            return None;
        }
        let len = i32::from_be_bytes(bytes[off..off + 4].try_into().ok()?);
        off += 4;
        if len == -1 {
            parts.push("NULL".into());
            continue;
        }
        let len = usize::try_from(len).ok()?;
        if bytes.len() < off + len {
            return None;
        }
        let payload = &bytes[off..off + len];
        off += len;
        let rendered = match elem_oid {
            16 => {
                if payload.len() != 1 {
                    return None;
                }
                if payload[0] != 0 { "t" } else { "f" }.to_string()
            }
            21 => i16::from_be_bytes(payload.try_into().ok()?).to_string(),
            23 => i32::from_be_bytes(payload.try_into().ok()?).to_string(),
            20 => i64::from_be_bytes(payload.try_into().ok()?).to_string(),
            700 => f32::from_be_bytes(payload.try_into().ok()?).to_string(),
            701 => f64::from_be_bytes(payload.try_into().ok()?).to_string(),
            2950 => {
                if payload.len() != 16 {
                    return None;
                }
                let h: Vec<String> = payload.iter().map(|b| format!("{b:02x}")).collect();
                format!(
                    "{}{}{}{}-{}{}-{}{}-{}{}-{}{}{}{}{}{}",
                    h[0],
                    h[1],
                    h[2],
                    h[3],
                    h[4],
                    h[5],
                    h[6],
                    h[7],
                    h[8],
                    h[9],
                    h[10],
                    h[11],
                    h[12],
                    h[13],
                    h[14],
                    h[15]
                )
            }
            // text / varchar
            25 | 1043 => {
                let s = std::str::from_utf8(payload).ok()?;
                let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
                format!("\"{escaped}\"")
            }
            // Every other element type has a typed binary decoder of its own
            // (dates, timestamps, numeric, bytea, interval): render the text
            // form it produces, quoted as an array element.
            other => match decode_binary_param_typed(other, payload)? {
                DecodedParam::Text(t) | DecodedParam::Numeric(t) | DecodedParam::Bool(t) => {
                    let escaped = t.replace('\\', "\\\\").replace('"', "\\\"");
                    format!("\"{escaped}\"")
                }
                DecodedParam::Null => "NULL".to_string(),
            },
        };
        parts.push(rendered);
    }
    (off == bytes.len()).then(|| format!("{{{}}}", parts.join(",")))
}

/// Largest scale PostgreSQL's NUMERIC wire format can carry (`dscale` is 14
/// bits).
const NUMERIC_WIRE_MAX_DSCALE: usize = 0x3FFF;

/// Decode PostgreSQL's binary NUMERIC wire format into an exact decimal
/// string. Layout: u16 ndigits, i16 weight (in NBASE-10000 words), u16 sign
/// (0x0000 +, 0x4000 -, 0xC000 NaN, 0xD000 +Infinity, 0xF000 -Infinity), u16
/// dscale, then ndigits u16 words.
///
/// Exact-or-`None`. Refused rather than guessed at: any sign other than
/// positive or negative (the specials have no decimal text), a digit word of
/// 10000 or more (it would render as five digits and silently change the
/// value), a `dscale` past the format's 14 bits, a length that does not match
/// `ndigits`, and digits present beyond `dscale` that are not zero (cutting
/// them would round the value). A negative zero decodes as zero.
fn decode_binary_numeric(bytes: &[u8]) -> Option<String> {
    if bytes.len() < 8 {
        return None;
    }
    let ndigits = u16::from_be_bytes(bytes[0..2].try_into().ok()?) as usize;
    let weight = i16::from_be_bytes(bytes[2..4].try_into().ok()?) as i32;
    let sign = u16::from_be_bytes(bytes[4..6].try_into().ok()?);
    let dscale = u16::from_be_bytes(bytes[6..8].try_into().ok()?) as usize;
    if bytes.len() != 8 + ndigits * 2 {
        return None;
    }
    if (sign != 0x0000 && sign != 0x4000) || dscale > NUMERIC_WIRE_MAX_DSCALE {
        return None;
    }
    let digits: Vec<u16> = (0..ndigits)
        .map(|i| u16::from_be_bytes([bytes[8 + i * 2], bytes[9 + i * 2]]))
        .collect();
    if digits.iter().any(|word| *word >= 10_000) {
        return None;
    }

    // Integer part: words with index <= weight (each word = 4 decimal digits).
    let mut int_part = String::new();
    for w in 0..=weight.max(-1) {
        let d = digits.get(w as usize).copied().unwrap_or(0);
        if int_part.is_empty() {
            int_part.push_str(&d.to_string());
        } else {
            int_part.push_str(&format!("{d:04}"));
        }
    }
    if int_part.is_empty() {
        int_part.push('0');
    }
    // Fraction part: words after the weight position, 4 digits each.
    let mut frac_part = String::new();
    let mut idx = (weight + 1).max(0) as usize;
    // Leading zero-words for numbers like 0.0001 (weight < -1).
    let mut lead = -1 - weight;
    while lead > 0 {
        frac_part.push_str("0000");
        lead -= 1;
    }
    while idx < ndigits {
        frac_part.push_str(&format!("{:04}", digits[idx]));
        idx += 1;
    }
    // Scale the fraction to dscale exactly: pad with zeros, or trim digits
    // that are all zero. A nonzero digit past dscale cannot be trimmed without
    // rounding the value, so the encoding is refused.
    if frac_part.len() < dscale {
        frac_part.push_str(&"0".repeat(dscale - frac_part.len()));
    } else {
        if frac_part[dscale..].bytes().any(|b| b != b'0') {
            return None;
        }
        frac_part.truncate(dscale);
    }
    let is_zero = digits.iter().all(|word| *word == 0);
    let sign_str = if sign == 0x4000 && !is_zero { "-" } else { "" };
    Some(if frac_part.is_empty() {
        format!("{sign_str}{int_part}")
    } else {
        format!("{sign_str}{int_part}.{frac_part}")
    })
}

/// A binary NUMERIC parameter as the statement will see it. Always produces a
/// value, because the generic fallback for an undecodable binary parameter
/// guesses an integer from its length, and an eight-byte NaN header would
/// become the integer 3221225472.
///
/// An exact value is a number. NaN and the infinities become the text PostgreSQL
/// spells them with, which the NUMERIC cast refuses by name. Any other encoding
/// becomes a diagnostic string the NUMERIC cast refuses as invalid input, so a
/// write fails loudly instead of storing a guess.
fn decode_binary_numeric_param(bytes: &[u8]) -> DecodedParam {
    if let Some(text) = decode_binary_numeric(bytes) {
        return DecodedParam::Numeric(text);
    }
    let well_formed = bytes.len() >= 8
        && bytes.len() == 8 + 2 * usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
    let text = match well_formed.then(|| u16::from_be_bytes([bytes[4], bytes[5]])) {
        Some(0xC000) => "NaN",
        Some(0xD000) => "Infinity",
        Some(0xF000) => "-Infinity",
        _ => "invalid or unsupported binary numeric encoding",
    };
    DecodedParam::Text(text.to_string())
}

fn decode_pg_param(
    portal: &Portal<ParsedStatement>,
    idx: usize,
    type_hint: &Type,
) -> Option<DecodedParam> {
    let raw = portal.parameters.get(idx)?;
    decode_param_bytes(
        raw.as_deref(),
        portal.parameter_format.is_binary(idx),
        type_hint,
    )
}

/// The portal-free body of [`decode_pg_param`]: one bound value as the client
/// sent it (`None` = SQL NULL), its format code, and the resolved type.
fn decode_param_bytes(
    raw: Option<&[u8]>,
    is_binary: bool,
    type_hint: &Type,
) -> Option<DecodedParam> {
    let Some(bytes) = raw else {
        return Some(DecodedParam::Null);
    };

    // A malformed or unrepresentable declared binary array must never fall
    // through to the unknown-OID integer/UTF-8 guesses. Its array cast refuses
    // this diagnostic text before any write or result can succeed.
    if is_binary && array_parameter_cast(type_hint).is_some() {
        let valid_element = bytes
            .get(8..12)
            .and_then(|raw| <[u8; 4]>::try_from(raw).ok())
            .is_some_and(|raw| u32::from_be_bytes(raw) == array_element_oid(type_hint));
        return Some(
            valid_element
                .then(|| decode_binary_array(bytes))
                .flatten()
                .map(DecodedParam::Text)
                .unwrap_or_else(|| {
                    DecodedParam::Text("invalid or unsupported binary array encoding".into())
                }),
        );
    }

    // Typed non-integer binary encodings (temporal/uuid/bytea/numeric/interval)
    // — previously these fell through to the fixed-width-integer catch-all and
    // were silently reinterpreted as integers (data corruption for binary-mode
    // drivers: tokio-postgres, pgx default, JDBC).
    if is_binary && let Some(decoded) = decode_binary_param_typed(type_hint.oid(), bytes) {
        return Some(decoded);
    }
    // Text-format bytea arrives as the '\x...' literal already; other text
    // formats for these OIDs are likewise the literal forms — the existing
    // text handling below passes them through correctly.

    match type_hint.oid() {
        23 => {
            if is_binary && bytes.len() == 4 {
                let n = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                Some(DecodedParam::Numeric(n.to_string()))
            } else {
                let s = String::from_utf8_lossy(bytes);
                if let Ok(n) = s.parse::<i32>() {
                    Some(DecodedParam::Numeric(n.to_string()))
                } else {
                    Some(DecodedParam::Text(s.into_owned()))
                }
            }
        }
        20 => {
            if is_binary && bytes.len() == 8 {
                let n = i64::from_be_bytes([
                    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
                ]);
                Some(DecodedParam::Numeric(n.to_string()))
            } else {
                let s = String::from_utf8_lossy(bytes);
                if let Ok(n) = s.parse::<i64>() {
                    Some(DecodedParam::Numeric(n.to_string()))
                } else {
                    Some(DecodedParam::Text(s.into_owned()))
                }
            }
        }
        21 => {
            if is_binary && bytes.len() == 2 {
                let n = i16::from_be_bytes([bytes[0], bytes[1]]);
                Some(DecodedParam::Numeric(n.to_string()))
            } else {
                let s = String::from_utf8_lossy(bytes);
                if let Ok(n) = s.parse::<i16>() {
                    Some(DecodedParam::Numeric(n.to_string()))
                } else {
                    Some(DecodedParam::Text(s.into_owned()))
                }
            }
        }
        701 => {
            if is_binary && bytes.len() == 8 {
                let n = f64::from_be_bytes([
                    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
                ]);
                Some(DecodedParam::Numeric(n.to_string()))
            } else {
                let s = String::from_utf8_lossy(bytes);
                if let Ok(n) = s.parse::<f64>() {
                    Some(DecodedParam::Numeric(n.to_string()))
                } else {
                    Some(DecodedParam::Text(s.into_owned()))
                }
            }
        }
        700 => {
            if is_binary && bytes.len() == 4 {
                let n = f32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                Some(DecodedParam::Numeric(n.to_string()))
            } else {
                let s = String::from_utf8_lossy(bytes);
                if let Ok(n) = s.parse::<f32>() {
                    Some(DecodedParam::Numeric(n.to_string()))
                } else {
                    Some(DecodedParam::Text(s.into_owned()))
                }
            }
        }
        16 => {
            if is_binary {
                let b = matches!(bytes.first(), Some(&n) if n != 0);
                Some(DecodedParam::Bool(if b {
                    "true".into()
                } else {
                    "false".into()
                }))
            } else {
                let s = String::from_utf8_lossy(bytes);
                let b = matches!(
                    s.trim().to_ascii_lowercase().as_str(),
                    "t" | "true" | "1" | "y" | "yes"
                );
                Some(DecodedParam::Bool(if b {
                    "true".into()
                } else {
                    "false".into()
                }))
            }
        }
        // Textual types. Their BINARY encoding is simply the raw UTF-8 bytes,
        // with no header and no length prefix.
        //
        // These have to be listed explicitly, ahead of the catch-all below,
        // because that catch-all guesses an integer from the payload LENGTH —
        // and a string of 2, 4 or 8 bytes is indistinguishable from an int2,
        // int4 or int8 by that rule. It silently stored `'abcd'` as
        // `1633837924` and `'abcdefgh'` as `7017280452245743464`, then answered
        // `WHERE s = $1` against the mangled value, and rewrote the column that
        // way on UPDATE. No error at any point.
        //
        // This is not an exotic path: Nucleus advertises VARCHAR (1043) for
        // every TEXT column and TEXT (25) as the inference default, and asyncpg
        // — which the Python SDK depends on — binds parameters in binary by
        // default, as do tokio-postgres, sqlx and Postgrex.
        //
        // char, name, text, unknown, bpchar, varchar.
        18 | 19 | 25 | 114 | 1042 | 1043 => Some(DecodedParam::Text(match str::from_utf8(bytes) {
            Ok(s) => s.to_owned(),
            Err(_) => String::from_utf8_lossy(bytes).into_owned(),
        })),
        // JSONB's binary encoding is a one-byte version header (always 1)
        // followed by the JSON text. Passing the header through produced
        // "unexpected JSONB format: 49" for `{"a":1}` and an outright parse
        // failure for longer documents, so binary JSONB never worked at all.
        3802 if is_binary => {
            let body = match bytes.split_first() {
                Some((1, rest)) => rest,
                // Unknown version: hand the bytes on rather than silently
                // dropping a byte that turned out not to be a header.
                _ => bytes,
            };
            Some(DecodedParam::Text(
                String::from_utf8_lossy(body).into_owned(),
            ))
        }
        _ => {
            // Unknown OID. A text-format value is UTF-8 and decodes losslessly.
            // A binary-format value is NOT UTF-8 — from_utf8_lossy would mangle
            // it. Undeclared binary params are overwhelmingly fixed-width
            // integers (drivers send float/date/timestamp with their OID), so
            // decode the standard int widths; fall back to text otherwise.
            //
            // Only genuinely unknown OIDs reach here now. Every textual type is
            // handled above, which is what keeps this length guess from eating
            // strings.
            if is_binary {
                match bytes.len() {
                    2 => Some(DecodedParam::Numeric(
                        (i16::from_be_bytes([bytes[0], bytes[1]]) as i64).to_string(),
                    )),
                    4 => Some(DecodedParam::Numeric(
                        (i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as i64)
                            .to_string(),
                    )),
                    8 => Some(DecodedParam::Numeric(
                        i64::from_be_bytes([
                            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6],
                            bytes[7],
                        ])
                        .to_string(),
                    )),
                    _ => Some(DecodedParam::Text(
                        String::from_utf8_lossy(bytes).into_owned(),
                    )),
                }
            } else {
                Some(DecodedParam::Text(
                    String::from_utf8_lossy(bytes).into_owned(),
                ))
            }
        }
    }
}

/// Walk a parsed SQL statement looking for `$N` placeholders and infer each
/// one\'s pgwire `Type` from its surrounding context.
///
/// Two shapes are handled today (they cover the long tail of pgx-driven
/// queries in Observe and other consumers):
///
///   1. `Expr::Cast { expr: $N, data_type: T }`         → infer from T
///   2. `Expr::BinaryOp { left: <typed>, op: cmp/arith, right: $N }`
///      and the symmetric form                         → infer from the other side
///
/// "Typed" means an `Identifier` / `CompoundIdentifier` we can resolve via
/// the catalog (looking at every table referenced in the statement\'s `FROM`
/// clauses), or another `Cast`.  Anything we cannot resolve stays `None`,
/// which the caller turns into `Type::TEXT` — preserving the pre-fix
/// behavior so we do not regress queries we could not infer before.
/// FieldInfos for the RETURNING list of an INSERT/UPDATE/DELETE statement —
/// Describe used to advertise ZERO fields for these, which crashes clients
/// that build their row decoder from the describe response (Prisma's query
/// engine panics with "index out of bounds: the len is 0").
/// Replace `$N` placeholders with NULL for schema-probe execution. Skips
/// dollar signs inside single-quoted literals and dollar-quoted strings are
/// not handled (a describe probe of such SQL degrades to the error path, the
/// same behavior as before).
fn replace_placeholders_with_null(sql: &str) -> String {
    let mut out = Vec::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut in_str = false;
    while i < bytes.len() {
        let c = bytes[i];
        if in_str {
            out.push(c);
            if c == b'\'' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        match c {
            b'\'' => {
                in_str = true;
                out.push(c);
                i += 1;
            }
            b'$' if i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() => {
                let mut j = i + 1;
                while j < bytes.len() && bytes[j].is_ascii_digit() {
                    j += 1;
                }
                out.extend_from_slice(b"NULL");
                i = j;
            }
            _ => {
                out.push(c);
                i += 1;
            }
        }
    }
    // Byte-level edits only touched ASCII, so this cannot fail for valid input.
    String::from_utf8(out).unwrap_or_else(|_| sql.to_string())
}

fn describe_returning_fields(
    ast: Option<&[sqlparser::ast::Statement]>,
    executor: &Arc<Executor>,
    formats: Option<&Format>,
) -> Vec<FieldInfo> {
    use sqlparser::ast::{Expr, FromTable, SelectItem, Statement, TableFactor, TableObject};
    let Some(stmt) = ast.and_then(|stmts| stmts.first()) else {
        return Vec::new();
    };
    let (table_name, returning): (String, &Vec<SelectItem>) = match stmt {
        Statement::Insert(i) => {
            let Some(r) = &i.returning else {
                return Vec::new();
            };
            let TableObject::TableName(n) = &i.table else {
                return Vec::new();
            };
            (crate::sql::object_name_key(n), r)
        }
        Statement::Update(u) => {
            let Some(r) = &u.returning else {
                return Vec::new();
            };
            let TableFactor::Table { name, .. } = &u.table.relation else {
                return Vec::new();
            };
            (crate::sql::object_name_key(name), r)
        }
        Statement::Delete(d) => {
            let Some(r) = &d.returning else {
                return Vec::new();
            };
            let (FromTable::WithFromKeyword(twjs) | FromTable::WithoutKeyword(twjs)) = &d.from;
            let Some(TableFactor::Table { name, .. }) = twjs.first().map(|t| &t.relation) else {
                return Vec::new();
            };
            (crate::sql::object_name_key(name), r)
        }
        _ => return Vec::new(),
    };
    let Some(def) = executor.catalog().get_table_cached(&table_name) else {
        return Vec::new();
    };
    let col_type = |col: &str| {
        def.columns
            .iter()
            .find(|c| c.name == col)
            .map(|c| data_type_to_pg(&c.data_type))
            .unwrap_or(Type::TEXT)
    };
    let mut out = Vec::new();
    for item in returning {
        match item {
            SelectItem::Wildcard(_) => {
                for c in &def.columns {
                    out.push((c.name.clone(), data_type_to_pg(&c.data_type)));
                }
            }
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                let alias = if let SelectItem::ExprWithAlias { alias, .. } = item {
                    Some(alias.value.clone())
                } else {
                    None
                };
                let (name, ty) = match expr {
                    Expr::Identifier(id) => (id.value.clone(), col_type(&id.value)),
                    Expr::CompoundIdentifier(parts) => {
                        let col = parts.last().map(|p| p.value.clone()).unwrap_or_default();
                        let ty = col_type(&col);
                        (col, ty)
                    }
                    other => (other.to_string(), Type::TEXT),
                };
                out.push((alias.unwrap_or(name), ty));
            }
            _ => {}
        }
    }
    out.into_iter()
        .enumerate()
        .map(|(i, (name, ty))| {
            FieldInfo::new(
                name,
                None,
                None,
                ty,
                formats.map_or(FieldFormat::Text, |f| requested_format(f, i)),
            )
        })
        .collect()
}

fn infer_param_types_from_ast(
    stmts: &[sqlparser::ast::Statement],
    executor: &Arc<Executor>,
    param_count: usize,
) -> Vec<Option<Type>> {
    use sqlparser::ast::{SetExpr, Statement};
    let mut result: Vec<Option<Type>> = vec![None; param_count];

    for stmt in stmts {
        let mut tables: Vec<Arc<crate::catalog::TableDef>> = Vec::new();
        collect_referenced_tables(stmt, executor, &mut tables);

        match stmt {
            Statement::Query(q) => {
                walk_query_for_params(q, &tables, &mut result);
            }
            Statement::Insert(insert) => {
                if let Some(source) = &insert.source
                    && let SetExpr::Values(values) = source.body.as_ref()
                {
                    for row in &values.rows {
                        for (col_pos, expr) in row.iter().enumerate() {
                            let target_type = insert
                                .columns
                                .get(col_pos)
                                .and_then(|name| column_type_in_tables(&tables, &name.value))
                                .or_else(|| {
                                    tables
                                        .first()
                                        .and_then(|t| t.columns.get(col_pos))
                                        .map(|c| c.data_type.clone())
                                })
                                .map(|dt| data_type_to_pg(&dt));
                            if let Some(t) = target_type {
                                mark_param(expr, t, &mut result);
                            }
                        }
                    }
                }
            }
            Statement::Update(update) => {
                if let Some(w) = &update.selection {
                    walk_expr_for_params(w, &tables, &mut result);
                }
                for assign in &update.assignments {
                    use sqlparser::ast::AssignmentTarget;
                    if let AssignmentTarget::ColumnName(name) = &assign.target
                        && let Some(part) = name.0.last()
                        && let Some(ident) = part.as_ident()
                        && let Some(dt) = column_type_in_tables(&tables, &ident.value)
                    {
                        mark_param(&assign.value, data_type_to_pg(&dt), &mut result);
                    }
                    walk_expr_for_params(&assign.value, &tables, &mut result);
                }
            }
            Statement::Delete(d) => {
                if let Some(w) = &d.selection {
                    walk_expr_for_params(w, &tables, &mut result);
                }
            }
            _ => {}
        }
    }

    result
}

/// Collect every TableDef referenced by `stmt` into `out`.  Best-effort —
/// missing tables are simply skipped.  Uses the synchronous catalog cache so
/// we never block on a tokio lock.
fn collect_referenced_tables(
    stmt: &sqlparser::ast::Statement,
    executor: &Arc<Executor>,
    out: &mut Vec<Arc<crate::catalog::TableDef>>,
) {
    use sqlparser::ast::{SetExpr, Statement, TableFactor};
    let catalog = executor.catalog();
    let push = |name: &str, out: &mut Vec<Arc<crate::catalog::TableDef>>| {
        if let Some(t) = catalog.get_table_cached(name) {
            out.push(t);
        }
    };

    match stmt {
        Statement::Query(q) => {
            if let SetExpr::Select(select) = q.body.as_ref() {
                for tbl in &select.from {
                    if let TableFactor::Table { name, .. } = &tbl.relation {
                        push(&crate::sql::object_name_key(name), out);
                    }
                    for join in &tbl.joins {
                        if let TableFactor::Table { name, .. } = &join.relation {
                            push(&crate::sql::object_name_key(name), out);
                        }
                    }
                }
            }
        }
        Statement::Insert(insert) => {
            if let sqlparser::ast::TableObject::TableName(name) = &insert.table {
                push(&crate::sql::object_name_key(name), out);
            }
        }
        Statement::Update(update) => {
            if let TableFactor::Table { name, .. } = &update.table.relation {
                push(&crate::sql::object_name_key(name), out);
            }
        }
        Statement::Delete(d) => {
            for tbl in &d.tables {
                push(&crate::sql::object_name_key(tbl), out);
            }
            let from = match &d.from {
                sqlparser::ast::FromTable::WithFromKeyword(f)
                | sqlparser::ast::FromTable::WithoutKeyword(f) => f,
            };
            {
                for t in from {
                    if let TableFactor::Table { name, .. } = &t.relation {
                        push(&crate::sql::object_name_key(name), out);
                    }
                }
            }
        }
        _ => {}
    }
}

/// Find a column\'s nucleus DataType across a slice of TableDefs (case-insensitive).
fn column_type_in_tables(
    tables: &[Arc<crate::catalog::TableDef>],
    col_name: &str,
) -> Option<DataType> {
    for t in tables {
        for c in &t.columns {
            if c.name.eq_ignore_ascii_case(col_name) {
                return Some(c.data_type.clone());
            }
        }
    }
    None
}

/// Recursively walk an expression looking for `$N` placeholders and infer
/// each one\'s pgwire `Type` from the surrounding AST.
/// Recursive Query walker: projection/WHERE/HAVING exprs, LIMIT/OFFSET, and —
/// crucially for ORM introspection SQL — derived tables in FROM and join ON
/// constraints, which the old top-level-only walk never reached (Prisma binds
/// `= ANY($1)` inside a FROM (SELECT ...) subquery).
fn walk_query_for_params(
    q: &sqlparser::ast::Query,
    tables: &[Arc<crate::catalog::TableDef>],
    result: &mut [Option<Type>],
) {
    use sqlparser::ast::{JoinConstraint, JoinOperator, SetExpr, TableFactor};
    fn walk_factor(
        f: &TableFactor,
        tables: &[Arc<crate::catalog::TableDef>],
        result: &mut [Option<Type>],
    ) {
        if let TableFactor::Derived { subquery, .. } = f {
            walk_query_for_params(subquery, tables, result);
        }
    }
    if let SetExpr::Select(select) = q.body.as_ref() {
        for item in &select.projection {
            if let sqlparser::ast::SelectItem::UnnamedExpr(e)
            | sqlparser::ast::SelectItem::ExprWithAlias { expr: e, .. } = item
            {
                walk_expr_for_params(e, tables, result);
            }
        }
        if let Some(ref w) = select.selection {
            walk_expr_for_params(w, tables, result);
        }
        if let Some(ref h) = select.having {
            walk_expr_for_params(h, tables, result);
        }
        for twj in &select.from {
            walk_factor(&twj.relation, tables, result);
            for j in &twj.joins {
                walk_factor(&j.relation, tables, result);
                let constraint = match &j.join_operator {
                    JoinOperator::Inner(c)
                    | JoinOperator::Join(c)
                    | JoinOperator::Left(c)
                    | JoinOperator::LeftOuter(c)
                    | JoinOperator::Right(c)
                    | JoinOperator::RightOuter(c)
                    | JoinOperator::FullOuter(c) => Some(c),
                    _ => None,
                };
                if let Some(JoinConstraint::On(e)) = constraint {
                    walk_expr_for_params(e, tables, result);
                }
            }
        }
    }
    if let Some(ref limit_clause) = q.limit_clause {
        use sqlparser::ast::LimitClause;
        if let LimitClause::LimitOffset { limit, offset, .. } = limit_clause {
            if let Some(e) = limit {
                mark_param(e, Type::INT8, result);
            }
            if let Some(off) = offset {
                mark_param(&off.value, Type::INT8, result);
            }
        }
    }
}

fn walk_expr_for_params(
    expr: &sqlparser::ast::Expr,
    tables: &[Arc<crate::catalog::TableDef>],
    out: &mut [Option<Type>],
) {
    use sqlparser::ast::{BinaryOperator, Expr};

    match expr {
        Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            if let Ok(dt) = crate::sql::convert_data_type(data_type) {
                mark_param(inner, data_type_to_pg(&dt), out);
            }
            walk_expr_for_params(inner, tables, out);
        }
        Expr::BinaryOp { left, op, right } => {
            if matches!(
                op,
                BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
                    | BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo
                    // `body @@ $1` — both sides of a full-text match are text,
                    // so the column's type describes the placeholder exactly.
                    | BinaryOperator::AtAt
            ) {
                if let Some(t) = expr_pg_type(left, tables) {
                    mark_param(right, t, out);
                }
                if let Some(t) = expr_pg_type(right, tables) {
                    mark_param(left, t, out);
                }
            }
            walk_expr_for_params(left, tables, out);
            walk_expr_for_params(right, tables, out);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr) => walk_expr_for_params(expr, tables, out),
        Expr::Between {
            expr, low, high, ..
        } => {
            if let Some(t) = expr_pg_type(expr, tables) {
                mark_param(low, t.clone(), out);
                mark_param(high, t, out);
            }
            walk_expr_for_params(expr, tables, out);
            walk_expr_for_params(low, tables, out);
            walk_expr_for_params(high, tables, out);
        }
        Expr::InList { expr, list, .. } => {
            if let Some(t) = expr_pg_type(expr, tables) {
                for item in list {
                    mark_param(item, t.clone(), out);
                }
            }
            walk_expr_for_params(expr, tables, out);
            for item in list {
                walk_expr_for_params(item, tables, out);
            }
        }
        // `x = ANY($1)` / `x = ALL($1)` — the parameter is an ARRAY of x's
        // element type. Without this, ParameterDescription said TEXT and
        // array-binding drivers (Prisma's quaint) refused to serialize.
        Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
            // The right side of ANY/ALL is definitionally an array, so even
            // when the element type can't be resolved (virtual catalogs are
            // not in the TableDef list) default to text[] rather than text.
            let elem = expr_pg_type(left, tables).unwrap_or(Type::TEXT);
            mark_param(right, scalar_to_array_type(&elem), out);
            walk_expr_for_params(left, tables, out);
            walk_expr_for_params(right, tables, out);
        }
        // Scalar subqueries — `IN (SELECT ... LIMIT $n)` above all: the job
        // queue claim shape. The walker used to stop at the subquery border,
        // so a LIMIT-position parameter had no column to borrow a type from,
        // defaulted to TEXT, and the driver's integer bind arrived as `'5'`.
        // Walking the inner query marks LIMIT/OFFSET parameters INT8 (see
        // `walk_query_for_params`), so they decode as the integers they are.
        Expr::InSubquery { subquery, .. } => {
            walk_query_for_params(subquery, tables, out);
        }
        Expr::Subquery(subquery) => {
            walk_query_for_params(subquery, tables, out);
        }
        Expr::Exists { subquery, .. } => {
            walk_query_for_params(subquery, tables, out);
        }
        Expr::Function(func) => {
            // Known Nucleus scalar extensions: advertise proper types for
            // their placeholder args instead of the blanket TEXT default.
            // Without this, `SELECT FTS_SEARCH($1, $2)` described both params
            // as TEXT and pgx refused to bind an int64 limit ("cannot find
            // encode plan") — teploy-observe dogfood finding #22. The list
            // mirrors the executor's scalar_fns signatures.
            let fname = func.name.to_string().to_uppercase();
            let sig: &[Type] = match fname.as_str() {
                "PG_CANCEL_BACKEND" => &[Type::INT4],
                "FTS_SEARCH" => &[Type::TEXT, Type::INT8],
                "FTS_FUZZY_SEARCH" => &[Type::TEXT, Type::INT8, Type::INT8],
                "FTS_SEARCH_FILTER" => &[Type::TEXT, Type::INT8, Type::TEXT, Type::TEXT],
                "FTS_INDEX" => &[Type::INT8, Type::TEXT],
                "FTS_INDEX_FACETED" => &[Type::INT8, Type::TEXT, Type::TEXT, Type::TEXT],
                // BM25's first argument must be a column reference, so only the
                // query placeholder is bindable; typing both is still correct.
                "BM25" => &[Type::TEXT, Type::TEXT],
                "KV_INCR" => &[Type::TEXT, Type::INT8],

                // Everything below added 2026-08-11 (N24, uncontested half).
                // Integer positions taken from the `val_to_u64(&args[N])` calls
                // in executor/scalar_fns.rs, which is what decides whether an
                // argument is an id, a count or a timestamp rather than text.
                //
                // Safe to type because Go, Python and Rust ALL pass native
                // integers into these positions already — `fromID int64`,
                // `int(node_id)`, `&after_sequence` — so today every one of
                // these calls fails over pgwire against a TEXT description.
                // Typing them makes those calls start working; it cannot break
                // a caller, because no SDK sends text here.
                //
                // The DOC_* family is deliberately NOT in this table. Those
                // four SDKs DO send their ids as text, on purpose, as a
                // documented workaround for this very gap — so typing them is
                // a coordinated breaking change rather than a fix, and it
                // waits for a release that is already breaking something.
                "GRAPH_ADD_EDGE" | "GRAPH_SHORTEST_PATH" => &[Type::INT8, Type::INT8],
                "GRAPH_DELETE_NODE" | "GRAPH_DELETE_EDGE" | "GRAPH_NEIGHBORS" => &[Type::INT8],
                "FTS_REMOVE" | "FTS_MATCH" => &[Type::INT8],
                // ts_insert(series, timestamp_ms, value) — the value is a float.
                "TS_INSERT" => &[Type::TEXT, Type::INT8, Type::FLOAT8],
                "TS_RANGE_COUNT" | "TS_RANGE_AVG" | "TS_RANGE" => {
                    &[Type::TEXT, Type::INT8, Type::INT8]
                }
                "TS_RETENTION" => &[Type::INT8],
                "CDC_READ" => &[Type::INT8, Type::INT8],
                "CDC_TABLE_READ" => &[Type::TEXT, Type::INT8, Type::INT8],
                "STREAM_XRANGE" => &[Type::TEXT, Type::INT8, Type::INT8, Type::INT8],
                "STREAM_XREAD" => &[Type::TEXT, Type::INT8, Type::INT8],
                // The fourth argument is the optional `recreate` opt-in added
                // with S31-11; a 3-argument call simply stops at INT8.
                "STREAM_XGROUP_CREATE" => &[Type::TEXT, Type::TEXT, Type::INT8, Type::BOOL],
                "STREAM_XREADGROUP" => &[Type::TEXT, Type::TEXT, Type::TEXT, Type::INT8],
                "STREAM_XACK" => &[Type::TEXT, Type::TEXT, Type::INT8, Type::INT8],
                "SPARSE_INSERT" | "SPARSE_REMOVE" => &[Type::INT8],
                "SPARSE_SEARCH" | "SPARSE_WAND" => &[Type::TEXT, Type::INT8],
                "KV_EXPIRE" => &[Type::TEXT, Type::INT8],
                "KV_CEXPIRE" => &[Type::TEXT, Type::TEXT, Type::INT8],
                "UNSUBSCRIBE" => &[Type::INT8],

                // Numeric arguments that are NOT parsed through `val_to_u64`
                // but coerced inline (`match &args[N] { Value::Int64(..) => ..`),
                // so deriving this table from `val_to_u64` alone missed them.
                // Each was found by the live Python SDK suite, which is the
                // point of having one: `kv.lrange(key, 0, -1)` and
                // `ts.write(m, points)` failed at bind with "expected str, got
                // int" / "got float" while their mocked tests passed.
                //
                // Signatures are from each function's own doc comment:
                // kv_lrange(key,start,stop), kv_lindex(key,index),
                // kv_zrange(key,start,stop), kv_zrangebyscore(key,min,max),
                // kv_zadd(key,score,member), ts_insert(series,ts_ms,value).
                "KV_LRANGE" | "KV_ZRANGE" => &[Type::TEXT, Type::INT8, Type::INT8],
                "KV_LINDEX" => &[Type::TEXT, Type::INT8],
                "KV_ZRANGEBYSCORE" => &[Type::TEXT, Type::FLOAT8, Type::FLOAT8],
                "KV_ZADD" => &[Type::TEXT, Type::FLOAT8, Type::TEXT],
                // time_bucket(bucket_millis, ts)
                "TIME_BUCKET" => &[Type::INT8, Type::INT8],
                _ => &[],
            };
            // Arity-dependent signature. STREAM_XACK takes either
            // (stream, group, id_ms, id_seq) or (stream, group, '<ms>-<seq>'),
            // and the third parameter is INT8 in the first and TEXT in the
            // second. This table is keyed by name alone, so without the check
            // the composable three-argument form would have its id typed INT8
            // and fail to bind — the table being position-keyed but not
            // arity-keyed is invisible until one function has two shapes.
            let sig: &[Type] = if fname.as_str() == "STREAM_XACK" {
                let argc = match &func.args {
                    sqlparser::ast::FunctionArguments::List(l) => l.args.len(),
                    _ => 0,
                };
                if argc == 3 {
                    &[Type::TEXT, Type::TEXT, Type::TEXT]
                } else {
                    sig
                }
            } else {
                sig
            };
            if let sqlparser::ast::FunctionArguments::List(list) = &func.args {
                for (pos, arg) in list.args.iter().enumerate() {
                    if let sqlparser::ast::FunctionArg::Unnamed(
                        sqlparser::ast::FunctionArgExpr::Expr(e),
                    ) = arg
                    {
                        if let Some(ty) = sig.get(pos) {
                            mark_param(e, ty.clone(), out);
                        }
                        walk_expr_for_params(e, tables, out);
                    }
                }
            }
        }
        _ => {}
    }
}

/// Return the pgwire `Type` of a non-placeholder expression, if known.
fn expr_pg_type(
    expr: &sqlparser::ast::Expr,
    tables: &[Arc<crate::catalog::TableDef>],
) -> Option<Type> {
    use sqlparser::ast::Expr;
    match expr {
        Expr::Identifier(ident) => {
            column_type_in_tables(tables, &ident.value).map(|dt| data_type_to_pg(&dt))
        }
        // table.column or schema.table.column (Prisma qualifies all columns
        // three-part) — the column is always the last segment.
        Expr::CompoundIdentifier(parts) if !parts.is_empty() => {
            column_type_in_tables(tables, &parts.last().unwrap().value)
                .map(|dt| data_type_to_pg(&dt))
        }
        Expr::Cast { data_type, .. } => crate::sql::convert_data_type(data_type)
            .ok()
            .map(|dt| data_type_to_pg(&dt)),
        Expr::Nested(inner) => expr_pg_type(inner, tables),
        _ => None,
    }
}

/// If `expr` is a `$N` placeholder, record `ty` at index N-1 (unless we have
/// already recorded a more specific type).
fn mark_param(expr: &sqlparser::ast::Expr, ty: Type, out: &mut [Option<Type>]) {
    use sqlparser::ast::Expr;
    if let Expr::Value(vws) = expr
        && let sqlparser::ast::Value::Placeholder(p) = &vws.value
        && let Some(idx_str) = p.strip_prefix('$')
        && let Ok(idx) = idx_str.parse::<usize>()
        && idx >= 1
        && idx <= out.len()
        && out[idx - 1].is_none()
    {
        out[idx - 1] = Some(ty);
    }
}

/// Check if a SQL string is a SELECT query (or similar data-returning query).
/// Cap a parsed statement at zero rows so it can be executed as a schema probe.
///
/// Returns `None` when this statement has no row description to derive.
///
/// The cap is applied to the PARSED statement; the probe is never produced by
/// appending text, and that distinction is the entire point of this function.
///
/// Appending `" LIMIT 0"` is what this replaces, and it desynchronized the
/// RowDescription from the DataRows for a large, ordinary class of SQL. Three
/// families, all reproduced against a running server:
///
/// - The probe stopped parsing. `… LIMIT 5 LIMIT 0`, `… FOR UPDATE LIMIT 0`
///   and `… FETCH FIRST 2 ROWS ONLY LIMIT 0` are not SQL, so the probe failed
///   and Describe answered with ZERO fields while Execute streamed full-width
///   DataRows underneath it. A client indexing its field list positionally
///   (node-postgres, `result.js`) throws on the first column; one that reads by
///   name sees an object with nothing in it.
/// - The probe parsed as a DIFFERENT statement. `SHOW transaction_isolation`
///   became `SHOW transaction_isolation LIMIT 0`, a variable named
///   `transaction_isolation.LIMIT`, and the client was handed that as the
///   column name for a correctly-valued row — a silent relabel, no error
///   anywhere.
/// - The cap was swallowed. A statement ending in a `--` comment absorbed the
///   appended text, so the "zero-row" probe executed the whole query.
///
/// Structural capping removes all three at once: whatever the statement's
/// spelling, the probe is the same statement with its row cap set to zero.
fn zero_row_probe(
    mut stmts: Vec<sqlparser::ast::Statement>,
) -> Option<Vec<sqlparser::ast::Statement>> {
    use sqlparser::ast::{Expr, LimitClause, Statement, Value};

    if stmts.len() != 1 {
        // A multi-statement text has no single row description. Describing the
        // first statement's columns over the last statement's rows is exactly
        // the desync this function exists to prevent.
        return None;
    }
    match stmts.remove(0) {
        Statement::Query(mut q) => {
            q.limit_clause = Some(LimitClause::LimitOffset {
                limit: Some(Expr::Value(Value::Number("0".into(), false).into())),
                offset: None,
                limit_by: Vec::new(),
            });
            // FETCH and FOR UPDATE would both fight the cap: FETCH is a second
            // row limit, and a lock has no business being taken by a schema
            // probe that returns no rows.
            q.fetch = None;
            q.locks.clear();
            Some(vec![Statement::Query(q)])
        }
        // Row-returning statements whose grammar has nowhere to put a cap. They
        // are read-only and return at most a handful of rows, so the probe runs
        // them unchanged — which is strictly what the text-append path could
        // not do.
        stmt @ Statement::ShowVariable { .. } => Some(vec![stmt]),
        _ => None,
    }
}

/// Whether this statement is described by probing for its row schema.
///
/// Decided on the PARSED statement when one is available. The text-prefix test
/// below is a fallback for statements that never parsed, and on its own it was
/// wrong in both directions: `(SELECT …)` and `/* comment */ SELECT …` are
/// row-returning and did not start with `SELECT`, so both were routed to the
/// RETURNING-clause describer and answered with zero fields while Execute sent
/// their rows.
fn statement_returns_rows(ast: Option<&[sqlparser::ast::Statement]>, sql: &str) -> bool {
    match ast {
        Some([stmt]) => matches!(
            stmt,
            sqlparser::ast::Statement::Query(_) | sqlparser::ast::Statement::ShowVariable { .. }
        ),
        _ => is_select_query(sql),
    }
}

fn is_select_query(sql: &str) -> bool {
    let trimmed = sql.trim().to_uppercase();
    trimmed.starts_with("SELECT")
        || trimmed.starts_with("WITH")
        || trimmed.starts_with("VALUES")
        || trimmed.starts_with("TABLE")
        || trimmed.starts_with("SHOW")
}

/// Map Nucleus DataType to Postgres wire type.
/// Array pg type whose element type is `t` — for `= ANY($n)` parameter
/// inference. Unknown element types degrade to text[].
fn scalar_to_array_type(t: &Type) -> Type {
    match *t {
        Type::BOOL => Type::BOOL_ARRAY,
        Type::INT2 => Type::INT2_ARRAY,
        Type::INT4 => Type::INT4_ARRAY,
        Type::INT8 => Type::INT8_ARRAY,
        Type::FLOAT4 => Type::FLOAT4_ARRAY,
        Type::FLOAT8 => Type::FLOAT8_ARRAY,
        Type::NUMERIC => Type::NUMERIC_ARRAY,
        Type::VARCHAR => Type::VARCHAR_ARRAY,
        Type::UUID => Type::UUID_ARRAY,
        Type::DATE => Type::DATE_ARRAY,
        Type::TIMESTAMP => Type::TIMESTAMP_ARRAY,
        Type::TIMESTAMPTZ => Type::TIMESTAMPTZ_ARRAY,
        Type::BYTEA => Type::BYTEA_ARRAY,
        _ => Type::TEXT_ARRAY,
    }
}

/// The array type a column of `Array(element)` advertises. PostgreSQL has one
/// array type per element type whatever the nesting, so nested arrays report
/// their leaf's. Elements with no wire type of their own travel as text[].
fn array_pg_type(element: &DataType) -> Type {
    match array_leaf(element) {
        DataType::Bool => Type::BOOL_ARRAY,
        DataType::Int32 => Type::INT4_ARRAY,
        DataType::Int64 => Type::INT8_ARRAY,
        DataType::Float64 => Type::FLOAT8_ARRAY,
        DataType::Jsonb => Type::JSONB_ARRAY,
        DataType::Date => Type::DATE_ARRAY,
        DataType::Timestamp => Type::TIMESTAMP_ARRAY,
        DataType::TimestampTz => Type::TIMESTAMPTZ_ARRAY,
        DataType::Numeric => Type::NUMERIC_ARRAY,
        DataType::Uuid => Type::UUID_ARRAY,
        DataType::Bytea => Type::BYTEA_ARRAY,
        DataType::Interval => Type::INTERVAL_ARRAY,
        _ => Type::TEXT_ARRAY,
    }
}

fn array_leaf(dt: &DataType) -> &DataType {
    match dt {
        DataType::Array(inner) => array_leaf(inner),
        other => other,
    }
}

/// Element OID of an array type produced by [`array_pg_type`].
fn array_element_oid(array: &Type) -> u32 {
    match *array {
        Type::BOOL_ARRAY => Type::BOOL.oid(),
        Type::INT4_ARRAY => Type::INT4.oid(),
        Type::INT8_ARRAY => Type::INT8.oid(),
        Type::FLOAT8_ARRAY => Type::FLOAT8.oid(),
        Type::JSONB_ARRAY => Type::JSONB.oid(),
        Type::DATE_ARRAY => Type::DATE.oid(),
        Type::TIMESTAMP_ARRAY => Type::TIMESTAMP.oid(),
        Type::TIMESTAMPTZ_ARRAY => Type::TIMESTAMPTZ.oid(),
        Type::NUMERIC_ARRAY => Type::NUMERIC.oid(),
        Type::UUID_ARRAY => Type::UUID.oid(),
        Type::BYTEA_ARRAY => Type::BYTEA.oid(),
        Type::INTERVAL_ARRAY => Type::INTERVAL.oid(),
        _ => Type::TEXT.oid(),
    }
}

/// Shape of a (possibly nested) array: the length at each depth. Ragged
/// nesting has no PostgreSQL representation.
fn array_dims(vals: &[Value]) -> Result<Vec<i32>, String> {
    let len = i32::try_from(vals.len()).map_err(|_| "array too large".to_string())?;
    let mut dims = vec![len];
    let mut inner: Option<Vec<i32>> = None;
    for v in vals {
        let these = match v {
            Value::Array(items) => array_dims(items)?,
            _ => Vec::new(),
        };
        match &inner {
            None => inner = Some(these),
            Some(seen) if *seen == these => {}
            Some(_) => {
                return Err(
                    "multidimensional arrays must have array expressions with matching dimensions"
                        .into(),
                );
            }
        }
    }
    dims.extend(inner.unwrap_or_default());
    Ok(dims)
}

fn flatten_array<'a>(vals: &'a [Value], out: &mut Vec<&'a Value>) {
    for v in vals {
        match v {
            Value::Array(inner) => flatten_array(inner, out),
            other => out.push(other),
        }
    }
}

/// NUMERIC binary form (NBASE 10000 words) of a decimal string, keeping the
/// written scale.
fn numeric_binary(text: &str) -> Result<Vec<u8>, String> {
    let bad = || format!("numeric value not binary-encodable: {text}");
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (int_part, frac_part) = digits.split_once('.').unwrap_or((digits, ""));
    if int_part.is_empty() && frac_part.is_empty()
        || !int_part
            .chars()
            .chain(frac_part.chars())
            .all(|c| c.is_ascii_digit())
    {
        return Err(bad());
    }
    let dscale = frac_part.len();
    let int_padded = format!("{}{}", "0".repeat((4 - int_part.len() % 4) % 4), int_part);
    let frac_padded = format!("{}{}", frac_part, "0".repeat((4 - frac_part.len() % 4) % 4));
    let mut words: Vec<u16> = Vec::new();
    for chunk in int_padded
        .as_bytes()
        .chunks(4)
        .chain(frac_padded.as_bytes().chunks(4))
    {
        words.push(
            std::str::from_utf8(chunk)
                .map_err(|_| bad())?
                .parse()
                .map_err(|_| bad())?,
        );
    }
    let mut weight = (int_padded.len() / 4) as i32 - 1;
    while words.first() == Some(&0) {
        words.remove(0);
        weight -= 1;
    }
    while words.last() == Some(&0) {
        words.pop();
    }
    if words.is_empty() {
        weight = 0;
    }
    let mut out = Vec::with_capacity(8 + words.len() * 2);
    out.extend_from_slice(&(words.len() as u16).to_be_bytes());
    out.extend_from_slice(&(weight as i16).to_be_bytes());
    out.extend_from_slice(
        &(if negative && !words.is_empty() {
            0x4000u16
        } else {
            0
        })
        .to_be_bytes(),
    );
    out.extend_from_slice(&(dscale as u16).to_be_bytes());
    for w in words {
        out.extend_from_slice(&w.to_be_bytes());
    }
    Ok(out)
}

/// One array element's binary payload in the element type's own format.
fn array_element_binary(value: &Value, leaf: &DataType) -> Result<Vec<u8>, String> {
    let target = match leaf {
        DataType::Bool
        | DataType::Int32
        | DataType::Int64
        | DataType::Float64
        | DataType::Jsonb
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampTz
        | DataType::Numeric
        | DataType::Uuid
        | DataType::Bytea
        | DataType::Interval => Some(leaf),
        _ => None,
    };
    let Some(target) = target else {
        return Ok(value.to_string().into_bytes());
    };
    let v = value.cast(target)?;
    Ok(match v {
        Value::Bool(b) => vec![u8::from(b)],
        Value::Int32(n) => n.to_be_bytes().to_vec(),
        Value::Int64(n) => n.to_be_bytes().to_vec(),
        Value::Float64(n) => n.to_be_bytes().to_vec(),
        Value::Jsonb(j) => {
            let mut buf = vec![1u8];
            buf.extend_from_slice(j.to_string().as_bytes());
            buf
        }
        // Nucleus dates and timestamps count from 2000-01-01, PostgreSQL's epoch.
        Value::Date(d) => d.to_be_bytes().to_vec(),
        Value::Timestamp(us) | Value::TimestampTz(us) => us.to_be_bytes().to_vec(),
        Value::Numeric(s) => numeric_binary(&s)?,
        Value::Uuid(b) => b.to_vec(),
        Value::Bytea(b) => b,
        Value::Interval {
            months,
            days,
            microseconds,
        } => {
            let mut buf = microseconds.to_be_bytes().to_vec();
            buf.extend_from_slice(&days.to_be_bytes());
            buf.extend_from_slice(&months.to_be_bytes());
            buf
        }
        other => other.to_string().into_bytes(),
    })
}

/// Binary array wire form: ndim, has-null flag, element OID, then a
/// length/lower-bound pair per dimension and each element length-prefixed
/// (-1 for NULL), row-major.
fn array_binary(vals: &[Value], element: &DataType) -> Result<Vec<u8>, String> {
    let leaf = array_leaf(element);
    let elem_oid = array_element_oid(&array_pg_type(element));
    let mut out = Vec::new();
    if vals.is_empty() {
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&elem_oid.to_be_bytes());
        return Ok(out);
    }
    let dims = array_dims(vals)?;
    let mut flat = Vec::new();
    flatten_array(vals, &mut flat);
    let has_null = flat.iter().any(|v| matches!(v, Value::Null));
    out.extend_from_slice(&(dims.len() as i32).to_be_bytes());
    out.extend_from_slice(&i32::from(has_null).to_be_bytes());
    out.extend_from_slice(&elem_oid.to_be_bytes());
    for d in &dims {
        out.extend_from_slice(&d.to_be_bytes());
        out.extend_from_slice(&1i32.to_be_bytes());
    }
    for v in flat {
        if matches!(v, Value::Null) {
            out.extend_from_slice(&(-1i32).to_be_bytes());
        } else {
            let payload = array_element_binary(v, leaf)?;
            out.extend_from_slice(&(payload.len() as i32).to_be_bytes());
            out.extend_from_slice(&payload);
        }
    }
    Ok(out)
}

fn data_type_to_pg(dt: &DataType) -> Type {
    match dt {
        DataType::Bool => Type::BOOL,
        DataType::Int32 => Type::INT4,
        DataType::Int64 => Type::INT8,
        DataType::Float64 => Type::FLOAT8,
        DataType::Text => Type::TEXT,
        DataType::Jsonb => Type::JSONB,
        DataType::Date => Type::DATE,
        DataType::Timestamp => Type::TIMESTAMP,
        DataType::TimestampTz => Type::TIMESTAMPTZ,
        DataType::Numeric => Type::NUMERIC,
        DataType::Uuid => Type::UUID,
        DataType::Bytea => Type::BYTEA,
        DataType::Array(element) => array_pg_type(element),
        DataType::Vector(_) => Type::TEXT, // Vectors sent as text for now
        DataType::Interval => Type::VARCHAR, // Intervals sent as text for now
        DataType::UserDefined(_) => Type::VARCHAR, // Enum values sent as text
    }
}

/// The client-requested result format for column `idx` (from Bind).
///
/// The Postgres protocol puts result formats under CLIENT control; the old
/// server-side per-type choice (binary for ints/floats "to avoid text
/// conversion overhead") silently fed binary bytes to text-mode clients,
/// which decode them as garbage numbers. `Individual` with too few codes
/// falls back to text — never invent binary the client didn't ask for.
fn requested_format(fmt: &Format, idx: usize) -> FieldFormat {
    match fmt {
        Format::UnifiedText => FieldFormat::Text,
        Format::UnifiedBinary => FieldFormat::Binary,
        Format::Individual(codes) => codes
            .get(idx)
            .map_or(FieldFormat::Text, |c| FieldFormat::from(*c)),
    }
}

/// Encode a value to match the column's *declared* type width. Nucleus stores
/// small integers as `Int32` even in `BIGINT` columns (and a literal can be
/// `Int64` in an `INT` column), but the RowDescription advertises the declared
/// type. With binary result format the client decodes by that advertised type,
/// so a width mismatch (e.g. a 4-byte int4 payload under an int8 column) makes
/// pgx/any binary consumer fail with "error deserializing column". Coerce the
/// integer/float to the declared width before encoding.
fn encode_value_typed(
    encoder: &mut DataRowEncoder,
    value: &Value,
    target: &DataType,
    fmt: FieldFormat,
    tz: chrono_tz::Tz,
) -> PgWireResult<()> {
    match (value, target) {
        (Value::Int32(n), DataType::Int64) => return encoder.encode_field(&Some(*n as i64)),
        (Value::Int64(n), DataType::Int32) => {
            if let Ok(n32) = i32::try_from(*n) {
                return encoder.encode_field(&Some(n32));
            }
        }
        (Value::Int32(n), DataType::Float64) => return encoder.encode_field(&Some(*n as f64)),
        (Value::Int64(n), DataType::Float64) => return encoder.encode_field(&Some(*n as f64)),
        // A statically inferred float8 or NUMERIC description that disagrees
        // with the value's own type (a CASE with a decimal literal on one
        // branch and a NUMERIC column on the other). A binary column is decoded
        // by the advertised type, so NUMERIC words under a float8 description,
        // or eight float bytes under a NUMERIC one, would be read as garbage.
        // Text needs no repair: both spellings are valid text for either type.
        (Value::Numeric(s), DataType::Float64) if matches!(fmt, FieldFormat::Binary) => {
            return match s.parse::<f64>() {
                Ok(n) => encoder.encode_field(&Some(n)),
                Err(error) => Err(PgWireError::ApiError(error.to_string().into())),
            };
        }
        (Value::Float64(n), DataType::Numeric) if matches!(fmt, FieldFormat::Binary) => {
            return match Value::Float64(*n).cast(&DataType::Numeric) {
                Ok(Value::Numeric(text)) => encode_numeric_binary(encoder, &text),
                Ok(_) => Err(PgWireError::ApiError(
                    "float8 to numeric conversion lost the numeric type".into(),
                )),
                Err(error) => Err(PgWireError::ApiError(error.into())),
            };
        }
        // Arrays carry the element type's own text/binary form under the
        // advertised array type OID.
        (Value::Array(vals), DataType::Array(element)) => {
            return match fmt {
                FieldFormat::Text => {
                    let text = crate::types::format_array(vals, &|v| match v {
                        Value::TimestampTz(us) => crate::types::format_timestamptz(*us, tz),
                        other => crate::types::array_element_text(other),
                    });
                    encoder.encode_field_with_type_and_format(
                        &Some(text.as_str()),
                        &Type::TEXT,
                        FieldFormat::Text,
                        &pgwire::types::format::FormatOptions::default(),
                    )
                }
                FieldFormat::Binary => {
                    let bytes =
                        array_binary(vals, element).map_err(|e| PgWireError::ApiError(e.into()))?;
                    encoder.encode_field_with_type_and_format(
                        &Some(bytes.as_slice()),
                        &Type::BYTEA,
                        FieldFormat::Binary,
                        &pgwire::types::format::FormatOptions::default(),
                    )
                }
            };
        }
        _ => {}
    }
    encode_value(encoder, value, fmt, tz)
}

/// Encode a Nucleus Value into a pgwire DataRowEncoder field. `fmt` is the
/// column's wire format (Text/Binary) — temporal values render differently in
/// text (see below).
fn encode_value(
    encoder: &mut DataRowEncoder,
    value: &Value,
    fmt: FieldFormat,
    tz: chrono_tz::Tz,
) -> PgWireResult<()> {
    match value {
        Value::Null => encoder.encode_field(&None::<&str>),
        Value::Bool(b) => encoder.encode_field(&Some(*b)),
        Value::Int32(n) => encoder.encode_field(&Some(*n)),
        Value::Int64(n) => encoder.encode_field(&Some(*n)),
        // Non-finite floats: PostgreSQL's text wire form is
        // "Infinity"/"-Infinity"/"NaN"; f64's ToSqlText emits "inf"/"NaN".
        // Encode the PG spelling as text so clients (and psql) display it
        // correctly under the float8 RowDescription.
        Value::Float64(n) if !n.is_finite() => {
            let s = if n.is_nan() {
                "NaN"
            } else if *n < 0.0 {
                "-Infinity"
            } else {
                "Infinity"
            };
            encoder.encode_field(&Some(s))
        }
        // TEXT-format floats render via Value's Display, which spells the
        // exponent PostgreSQL-style ("1e+100", not Rust's "1e100").
        Value::Float64(_) if matches!(fmt, FieldFormat::Text) => {
            encoder.encode_field(&Some(value.to_string().as_str()))
        }
        Value::Float64(n) => encoder.encode_field(&Some(*n)),
        Value::Text(s) => encoder.encode_field(&Some(s.as_str())),
        // BINARY jsonb is a one-byte version header (always 1) followed by the
        // JSON text; TEXT format is the JSON alone. Sending the text under a
        // binary field made asyncpg read `{` as the version and raise
        // "unexpected JSONB format: 123", so a JSONB column could not be read
        // at all by any client that asks for binary results — asyncpg, which
        // the Python SDK depends on, does by default.
        //
        // Written as raw bytes rather than a string with a leading U+0001:
        // that would encode to the same byte, but silently, and only because
        // UTF-8 happens to agree.
        Value::Jsonb(v) if matches!(fmt, FieldFormat::Binary) => {
            let json = v.to_string();
            let mut buf = Vec::with_capacity(json.len() + 1);
            buf.push(1u8);
            buf.extend_from_slice(json.as_bytes());
            encoder.encode_field(&Some(buf.as_slice()))
        }
        Value::Jsonb(v) => encoder.encode_field(&Some(crate::types::jsonb_text(v).as_str())),
        // In TEXT format, temporal values render via Nucleus's Display, which
        // matches PostgreSQL's text form — most importantly it OMITS a
        // `.000000` fractional part when microseconds are zero (chrono's
        // ToSqlText always writes it). Binary format still uses the native
        // chrono impls below so binary clients decode correctly.
        //
        // A timestamptz renders in the session TimeZone with its offset
        // (PostgreSQL's `DateStyle ISO` text form); binary carries the UTC
        // instant and the client formats it.
        Value::TimestampTz(us) if matches!(fmt, FieldFormat::Text) => {
            encoder.encode_field(&Some(crate::types::format_timestamptz(*us, tz).as_str()))
        }
        Value::Timestamp(_) | Value::Date(_) if matches!(fmt, FieldFormat::Text) => {
            encoder.encode_field(&Some(value.to_string().as_str()))
        }
        // Temporal/decimal/bytea values encode through their native
        // postgres-types impls so BINARY-format result columns carry real
        // binary payloads (a text string under a binary RowDescription made
        // Prisma/pgx misdecode timestamps). Text-format columns still render
        // through ToSqlText, so text clients are unchanged.
        Value::Timestamp(us) => {
            let ts = pg_epoch_naive() + chrono::Duration::microseconds(*us);
            encoder.encode_field(&Some(ts))
        }
        Value::TimestampTz(us) => {
            let ts = chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(
                pg_epoch_naive() + chrono::Duration::microseconds(*us),
                chrono::Utc,
            );
            encoder.encode_field(&Some(ts))
        }
        Value::Date(days) => {
            let d = chrono::NaiveDate::from_ymd_opt(2000, 1, 1).unwrap()
                + chrono::Duration::days(i64::from(*days));
            encoder.encode_field(&Some(d))
        }
        Value::Bytea(b) => encoder.encode_field(&Some(b.as_slice())),
        // BINARY-format NUMERIC must carry the NBASE-10000 wire encoding —
        // pgjdbc switches result transfer to binary once a statement is
        // server-prepared and rejects text bytes under a binary column.
        //
        // Built by `numeric_binary`, the same encoder arrays and COPY use. The
        // `rust_decimal` encoding this replaced dropped the display scale of a
        // zero (`0.00` was sent with dscale 0) and sent a one-word zero.
        Value::Numeric(s) if matches!(fmt, FieldFormat::Binary) => {
            encode_numeric_binary(encoder, s)
        }
        // BINARY-format UUID is the 16 raw bytes (the &[u8] impl writes raw).
        Value::Uuid(b) if matches!(fmt, FieldFormat::Binary) => {
            encoder.encode_field(&Some(b.as_slice()))
        }
        // Text-rendered forms are exact for the remaining types; array/vector/
        // interval have no enabled native binary impl.
        Value::Numeric(_)
        | Value::Uuid(_)
        | Value::Array(_)
        | Value::Vector(_)
        | Value::Interval { .. } => encoder.encode_field(&Some(value.to_string().as_str())),
    }
}

/// A NUMERIC in its binary wire form (NBASE-10000 words), keeping the written
/// scale. The payload is raw bytes, so it goes out as a binary field.
fn encode_numeric_binary(encoder: &mut DataRowEncoder, text: &str) -> PgWireResult<()> {
    let bytes = numeric_binary(text).map_err(|error| PgWireError::ApiError(error.into()))?;
    encoder.encode_field_with_type_and_format(
        &Some(bytes.as_slice()),
        &Type::BYTEA,
        FieldFormat::Binary,
        &pgwire::types::format::FormatOptions::default(),
    )
}

/// 2000-01-01T00:00:00 — the PostgreSQL timestamp epoch Nucleus stores
/// microsecond offsets against.
fn pg_epoch_naive() -> chrono::NaiveDateTime {
    chrono::NaiveDate::from_ymd_opt(2000, 1, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
}

/// Map a Postgres wire type OID to Nucleus DataType (best effort).
#[allow(dead_code)]
fn pg_type_to_data_type(pg_type: &Type) -> DataType {
    match *pg_type {
        Type::BOOL => DataType::Bool,
        Type::INT4 => DataType::Int32,
        Type::INT8 => DataType::Int64,
        Type::FLOAT8 | Type::FLOAT4 => DataType::Float64,
        Type::VARCHAR | Type::TEXT | Type::BPCHAR | Type::NAME => DataType::Text,
        Type::JSONB | Type::JSON => DataType::Jsonb,
        Type::DATE => DataType::Date,
        Type::TIMESTAMP => DataType::Timestamp,
        Type::TIMESTAMPTZ => DataType::TimestampTz,
        Type::NUMERIC => DataType::Numeric,
        Type::UUID => DataType::Uuid,
        Type::BYTEA => DataType::Bytea,
        _ => DataType::Text, // Default to text for unknown types
    }
}

// ============================================================================
// COPY helpers
// ============================================================================

/// True when `sql` appears to invoke a side-effecting scalar function
/// (an identifier from the executor's registry immediately followed by
/// `(`). A cheap textual scan: false positives (e.g. the name inside a
/// string literal) merely route Describe to the static path below, which
/// degrades type precision but never fires effects.
/// Return type for functions the wire layer describes statically instead of
/// probe-executing: side-effecting extensions (a Describe must never run
/// them) and read-only extensions whose probe would error on unbound
/// placeholders (finding #22 tail).
fn statically_described_fn_type(name: &str) -> Option<DataType> {
    crate::executor::side_effecting_return_type(name)
        .or_else(|| crate::executor::extension_scalar_return_type(name))
}

/// The AST twin of [`mentions_side_effecting_fn`], and the one that decides.
///
/// The textual scan below looks for an identifier followed by optional
/// WHITESPACE and then `(`. A comment sits in exactly that gap and is not
/// whitespace, so `kv_incr /* */ ('k')` reads as a bare identifier and the
/// statement is judged side-effect free. That hole was harmless only for as
/// long as the probe could not parse such statements anyway: the zero-row cap
/// used to be appended to the SQL text, `… LIMIT 1 LIMIT 0` did not parse, and
/// the probe never ran. Applying the cap to the parsed statement fixed that
/// desync and, in doing so, removed the accident that was standing in for this
/// check — so Describe began EXECUTING the call, firing the side effect before
/// the client's Execute and running it as the session that prepared it.
///
/// Lexical tricks are endless and the parser has already done the work, so ask
/// the tree: a call is a call whatever sits between the name and its arguments.
fn ast_mentions_side_effecting_fn(stmts: &[sqlparser::ast::Statement]) -> bool {
    use sqlparser::ast::Expr;
    use std::ops::ControlFlow;

    stmts.iter().any(|stmt| {
        sqlparser::ast::visit_expressions(stmt, |e| {
            if let Expr::Function(f) = e {
                // The last part is the bare name: `pg_catalog.kv_incr` and
                // `kv_incr` are the same function to the registry.
                if let Some(name) = f.name.0.last() {
                    let ident = name
                        .as_ident()
                        .map(|i| i.value.as_str())
                        .unwrap_or_default();
                    if statically_described_fn_type(&ident.to_ascii_uppercase()).is_some() {
                        return ControlFlow::Break(());
                    }
                }
            }
            ControlFlow::Continue(())
        })
        .is_break()
    })
}

fn mentions_side_effecting_fn(sql: &str) -> bool {
    let upper = sql.to_ascii_uppercase();
    let bytes = upper.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let mut j = i;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j < bytes.len()
                && bytes[j] == b'('
                && statically_described_fn_type(&upper[start..i]).is_some()
            {
                return true;
            }
        } else {
            i += 1;
        }
    }
    false
}

/// Describe a SELECT that invokes side-effecting scalar functions WITHOUT
/// executing anything. Returns `None` for statements with no such calls
/// (callers fall through to the probe-execution path); for the rest,
/// derives one field per projection item — registry type for known
/// mutating functions, VARCHAR otherwise — and falls back to a single
/// VARCHAR field when the statement shape defies static analysis.
/// Execution is never a fallback here.
fn describe_static_fields(sql: &str, formats: Option<&Format>) -> Option<Vec<FieldInfo>> {
    use sqlparser::ast::{Expr, ObjectNamePart, SelectItem, SetExpr, Statement};
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;

    let fallback = || {
        Some(vec![FieldInfo::new(
            "result".into(),
            None,
            None,
            Type::VARCHAR,
            FieldFormat::Text,
        )])
    };

    // Parse BEFORE deciding. The textual scan cannot see a call whose name is
    // separated from its arguments by a comment, and this function is the only
    // thing standing between Describe and executing that call — every caller
    // that gets `None` here falls through to the probe, which executes. So the
    // decision is made on the tree when there is one, and on the text only when
    // the statement does not parse at all (where there is nothing else to ask,
    // and the probe would fail on it anyway).
    let parsed = Parser::parse_sql(&PostgreSqlDialect {}, sql).ok();
    let side_effecting = mentions_side_effecting_fn(sql)
        || parsed
            .as_deref()
            .is_some_and(ast_mentions_side_effecting_fn);
    if !side_effecting {
        return None;
    }

    let Some(stmts) = parsed else {
        return fallback();
    };
    let Some(Statement::Query(query)) = stmts.into_iter().next() else {
        return fallback();
    };
    let SetExpr::Select(select) = *query.body else {
        return fallback();
    };
    if select.projection.is_empty() {
        return fallback();
    }

    let mut fields = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        let (alias, expr) = match item {
            SelectItem::UnnamedExpr(expr) => (None, expr),
            SelectItem::ExprWithAlias { expr, alias } => (Some(alias.value.clone()), expr),
            _ => return fallback(),
        };
        let fn_name = if let Expr::Function(func) = expr {
            func.name.0.last().and_then(|part| match part {
                ObjectNamePart::Identifier(ident) => Some(ident.value.to_ascii_uppercase()),
                _ => None,
            })
        } else {
            None
        };
        let dt = fn_name.as_deref().and_then(statically_described_fn_type);
        let name = alias.unwrap_or_else(|| {
            fn_name
                .map(|n| n.to_ascii_lowercase())
                .unwrap_or_else(|| "?column?".into())
        });
        let idx = fields.len();
        let fmt = formats.map_or(FieldFormat::Text, |f| requested_format(f, idx));
        let field = match dt {
            Some(dt) => FieldInfo::new(name, None, None, data_type_to_pg(&dt), fmt),
            None => FieldInfo::new(name, None, None, Type::VARCHAR, fmt),
        };
        fields.push(field);
    }
    Some(fields)
}

/// Parse a `COPY table [(cols)] FROM STDIN [WITH (...)]` statement and return
/// a `CopyInfo` if it is a valid COPY FROM STDIN.  Returns `None` for all
/// other SQL (errors, COPY TO, …).
fn detect_copy_from_stdin(sql: &str) -> Option<CopyInfo> {
    use sqlparser::ast::{CopyOption, CopySource, CopyTarget, ObjectNamePart, Statement};
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;

    // sqlparser requires a trailing semicolon for COPY statements.
    let sql_with_semi: std::borrow::Cow<str> = if sql.trim_end().ends_with(';') {
        sql.into()
    } else {
        format!("{};", sql.trim_end()).into()
    };
    let stmts = Parser::parse_sql(&PostgreSqlDialect {}, &sql_with_semi).ok()?;
    let stmt = stmts.into_iter().next()?;

    let Statement::Copy {
        source,
        to: false,
        target: CopyTarget::Stdin,
        options,
        ..
    } = stmt
    else {
        return None;
    };
    let CopySource::Table {
        table_name,
        columns,
    } = source
    else {
        return None;
    };

    // Reconstruct the (possibly qualified) table name from parts.
    let table = table_name
        .0
        .iter()
        .filter_map(|p| match p {
            ObjectNamePart::Identifier(i) => Some(i.value.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(".");

    let col_names: Option<Vec<String>> = if columns.is_empty() {
        None
    } else {
        Some(columns.iter().map(|c| c.value.clone()).collect())
    };

    let mut delimiter = b'\t';
    let mut is_csv = false;
    let mut is_binary = false;
    let mut has_header = false;

    for opt in options {
        match opt {
            CopyOption::Format(f) if f.value.to_uppercase() == "CSV" => {
                is_csv = true;
                delimiter = b',';
            }
            CopyOption::Format(f) if f.value.to_uppercase() == "BINARY" => {
                is_binary = true;
            }
            CopyOption::Delimiter(d) => delimiter = d as u8,
            CopyOption::Header(h) => has_header = h,
            _ => {}
        }
    }

    Some(CopyInfo {
        table,
        columns: col_names,
        delimiter,
        is_csv,
        is_binary,
        has_header,
    })
}

/// Parse a PostgreSQL binary-COPY payload into rows of optional text-literal
/// fields (the same form the text path produces, so both feed one INSERT
/// builder). Fails loudly on a malformed stream or an undecodable type.
fn parse_copy_binary_rows(
    data: &[u8],
    types: &[DataType],
) -> Result<Vec<Vec<Option<String>>>, String> {
    const SIG: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";
    if data.len() < 19 || &data[..11] != SIG {
        return Err("invalid binary COPY signature".into());
    }
    let ext_len = u32::from_be_bytes(data[15..19].try_into().unwrap()) as usize;
    let mut pos = 19 + ext_len;
    let mut rows = Vec::new();
    loop {
        if pos + 2 > data.len() {
            return Err("unexpected end of binary COPY data".into());
        }
        let nfields = i16::from_be_bytes(data[pos..pos + 2].try_into().unwrap());
        pos += 2;
        // Only -1 is the trailer. Any other negative count sign-extended to a
        // near-usize::MAX capacity request below and aborted the connection
        // task with "capacity overflow" — the one malformed-stream case here
        // that panicked instead of failing with 22P04.
        if nfields < -1 {
            return Err(format!(
                "invalid field count in binary COPY tuple ({nfields})"
            ));
        }
        if nfields == -1 {
            break; // trailer
        }
        let mut row = Vec::with_capacity(nfields as usize);
        for i in 0..nfields as usize {
            if pos + 4 > data.len() {
                return Err("unexpected end of binary COPY tuple".into());
            }
            let len = i32::from_be_bytes(data[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if len == -1 {
                row.push(None);
                continue;
            }
            // Only -1 is NULL. Any other negative length cast to a near-
            // usize::MAX `len`, and `pos + len` then overflowed (debug panic)
            // or wrapped below `pos` and panicked in the slice (release).
            let Ok(len) = usize::try_from(len) else {
                return Err(format!("invalid field length in binary COPY tuple ({len})"));
            };
            if len > data.len() - pos {
                return Err("binary COPY field extends past end of data".into());
            }
            let ty = types.get(i).ok_or_else(|| {
                format!("binary COPY row has more fields than target columns ({nfields})")
            })?;
            let oid = data_type_to_pg(ty).oid();
            let text = decode_copy_binary_field(oid, &data[pos..pos + len])
                .ok_or_else(|| format!("cannot decode binary COPY field of type {ty}"))?;
            row.push(Some(text));
            pos += len;
        }
        rows.push(row);
    }
    Ok(rows)
}

/// Decode one binary COPY field into its text-literal form.
fn decode_copy_binary_field(oid: u32, b: &[u8]) -> Option<String> {
    match oid {
        16 if b.len() == 1 => Some(if b[0] != 0 { "true" } else { "false" }.into()),
        21 if b.len() == 2 => Some(i16::from_be_bytes(b.try_into().ok()?).to_string()),
        23 if b.len() == 4 => Some(i32::from_be_bytes(b.try_into().ok()?).to_string()),
        20 if b.len() == 8 => Some(i64::from_be_bytes(b.try_into().ok()?).to_string()),
        700 if b.len() == 4 => Some(float_literal(f32::from_be_bytes(b.try_into().ok()?) as f64)),
        701 if b.len() == 8 => Some(float_literal(f64::from_be_bytes(b.try_into().ok()?))),
        // Text family: the binary encoding IS the UTF-8 text.
        18 | 19 | 25 | 114 | 1042 | 1043 => Some(String::from_utf8(b.to_vec()).ok()?),
        // jsonb: version byte then JSON text.
        3802 if !b.is_empty() && b[0] == 1 => Some(String::from_utf8(b[1..].to_vec()).ok()?),
        _ => match decode_binary_param_typed(oid, b)? {
            DecodedParam::Null => None,
            DecodedParam::Numeric(s) | DecodedParam::Bool(s) | DecodedParam::Text(s) => Some(s),
        },
    }
}

/// Float text form the SQL parser accepts (PostgreSQL spellings for the
/// non-finite values).
fn float_literal(f: f64) -> String {
    if f.is_nan() {
        "NaN".into()
    } else if f.is_infinite() {
        if f < 0.0 {
            "-Infinity".into()
        } else {
            "Infinity".into()
        }
    } else {
        f.to_string()
    }
}

/// Parse accumulated COPY data bytes into rows of optional string fields.
fn parse_copy_rows(
    data: &[u8],
    delimiter: u8,
    is_csv: bool,
    has_header: bool,
) -> Result<Vec<Vec<Option<String>>>, String> {
    let text = match std::str::from_utf8(data) {
        Ok(s) => s,
        // Returning no rows here made `on_copy_done` skip the INSERT and report
        // `COPY 0` — a clean success for a payload that was never stored, and
        // valid rows later in the same stream vanished with it. PostgreSQL
        // fails with 22021; the caller now surfaces an error too.
        Err(e) => return Err(format!("invalid byte sequence for encoding \"UTF8\": {e}")),
    };

    // Split into RECORDS, not physical lines. A CSV field may legally contain a
    // newline inside quotes — PostgreSQL round-trips those, and Nucleus's own
    // `csv_quote` deliberately quotes any field containing \n or \r on COPY TO,
    // so splitting on lines first meant `COPY TO` then `COPY FROM` corrupted
    // data: one row became two and the newline was destroyed.
    let mut records: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut in_quotes = false;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if is_csv && c == '"' {
            // A doubled quote inside a quoted field is an escaped quote, not a
            // terminator; consume both so the state stays correct.
            if in_quotes && chars.peek() == Some(&'"') {
                cur.push(c);
                cur.push(chars.next().unwrap());
                continue;
            }
            in_quotes = !in_quotes;
            cur.push(c);
            continue;
        }
        if c == '\n' && !in_quotes {
            records.push(std::mem::take(&mut cur));
            continue;
        }
        cur.push(c);
    }
    if !cur.is_empty() {
        records.push(cur);
    }

    let mut rows = Vec::new();
    let mut iter = records.into_iter();
    if has_header {
        iter.next();
    }
    for record in iter {
        let trimmed = record.trim_end_matches('\r');
        // `\.` terminates the data in text format. It was previously parsed as
        // an ordinary line and stored as a row, so anything streaming raw
        // pg_dump COPY blocks got one garbage row per block.
        if !is_csv && trimmed == "\\." {
            break;
        }
        if trimmed.is_empty() {
            continue;
        }
        rows.push(split_copy_line(trimmed, delimiter, is_csv));
    }
    Ok(rows)
}

/// Split one data line into fields, respecting the chosen format.
fn split_copy_line(line: &str, delimiter: u8, is_csv: bool) -> Vec<Option<String>> {
    let delim = delimiter as char;
    if is_csv {
        // An *unquoted* empty field is NULL (PostgreSQL's default CSV NULL
        // string is the empty string); a *quoted* empty field (`""`) is the
        // empty string. Tracking `was_quoted` is what keeps the two apart.
        let mut result = Vec::new();
        let mut chars = line.chars().peekable();
        let mut current = String::new();
        let mut was_quoted = false;
        let finish = |current: &mut String, was_quoted: bool| -> Option<String> {
            let text = std::mem::take(current);
            (was_quoted || !text.is_empty()).then_some(text)
        };
        while let Some(ch) = chars.next() {
            match ch {
                '"' => {
                    was_quoted = true;
                    // Quoted section.
                    loop {
                        match chars.next() {
                            None => break,
                            Some('"') => {
                                if chars.peek() == Some(&'"') {
                                    chars.next();
                                    current.push('"');
                                } else {
                                    break; // end of quoted section
                                }
                            }
                            Some(ch) => current.push(ch),
                        }
                    }
                }
                c if c == delim => {
                    result.push(finish(&mut current, was_quoted));
                    was_quoted = false;
                }
                c => current.push(c),
            }
        }
        result.push(finish(&mut current, was_quoted));
        result
    } else {
        // PostgreSQL text format: tab (or custom) delimiter, `\N` = NULL.
        line.split(delim)
            .map(|f| {
                if f == "\\N" {
                    None
                } else {
                    Some(unescape_copy_text(f))
                }
            })
            .collect()
    }
}

/// Unescape PostgreSQL text-format escape sequences.
fn unescape_copy_text(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('t') => result.push('\t'),
                Some('n') => result.push('\n'),
                Some('r') => result.push('\r'),
                Some('\\') => result.push('\\'),
                Some(ch) => {
                    result.push('\\');
                    result.push(ch);
                }
                None => result.push('\\'),
            }
        } else {
            result.push(c);
        }
    }
    result
}

// ============================================================================
// Connection loop
// ============================================================================

/// `pgwire::tokio::process_socket`, plus closing the socket when the client
/// says it is leaving.
///
/// **Delete this and go back to `pgwire::tokio::process_socket` when the pgwire
/// dependency reaches 0.40.1 or later**, which fixes this upstream
/// (pgwire #438, "Close socket when client sends Termination", released
/// 2026-06-06, naming asyncpg as the reporter).
///
/// The bug: in pgwire 0.36 `process_message` dispatches frontend messages and
/// ends in a `_ => {}` catch-all that silently swallows `Terminate`, and the
/// connection loop only exits when the stream yields `None` — that is, on EOF.
/// So a client that sends Terminate and waits for the close, which is exactly
/// what a well-behaved client does, waits forever: PostgreSQL replies to
/// Terminate with nothing at all and simply closes the socket.
///
/// Measured against a virgin connection that ran no queries: PostgreSQL 17
/// closes in 0.001 s, Nucleus never closes. `asyncpg.Connection.close()` hangs
/// until the caller's own timeout fires, which is why `NucleusClient.close()`
/// in the Python SDK hangs; `terminate()` returns instantly because it is a
/// unilateral socket close.
///
/// The cost is not only the client-side hang. `process_socket` never returning
/// means the per-connection cleanup after it in `main.rs` never runs, so the
/// `max_connections` slot, the `active_connections` metric, the core-router
/// count and the drain coordinator's in-flight guard are all pinned for as
/// long as the abandoned socket stays open — and a shutdown with such
/// connections parked waits out the whole drain deadline.
///
/// This is otherwise a faithful copy of the upstream loop (0.36.3,
/// `src/tokio/server.rs:522-596`). Keep it that way: the only intended
/// differences are the `Terminate` arm, containing a decoder panic (see
/// the loop), and the optional idle-session timeout of
/// [`process_socket_with_idle_timeout`].
#[cfg(feature = "server")]
pub async fn process_socket_closing_on_terminate<H>(
    tcp_socket: tokio::net::TcpStream,
    tls_acceptor: Option<pgwire::tokio::TlsAcceptor>,
    handlers: H,
) -> Result<(), std::io::Error>
where
    H: pgwire::api::PgWireServerHandlers,
{
    process_socket_with_idle_timeout(tcp_socket, tls_acceptor, handlers, None).await
}

/// [`process_socket_closing_on_terminate`] with an idle-session timeout
/// (`server.idle_timeout_secs`): once startup is done, a client that sends no
/// message for `idle_timeout` gets `FATAL 57P05` and the socket is closed,
/// as PostgreSQL does for `idle_session_timeout`. The clock runs only while
/// the loop waits for the next message, so a long-running statement is never
/// idle, and not while a `COPY FROM STDIN` waits for its `CopyData`, which
/// PostgreSQL does not time out either. `None` disables it.
#[cfg(feature = "server")]
pub async fn process_socket_with_idle_timeout<H>(
    tcp_socket: tokio::net::TcpStream,
    tls_acceptor: Option<pgwire::tokio::TlsAcceptor>,
    handlers: H,
    idle_timeout: Option<std::time::Duration>,
) -> Result<(), std::io::Error>
where
    H: pgwire::api::PgWireServerHandlers,
{
    use futures::{FutureExt, SinkExt};
    use pgwire::api::{ErrorHandler, PgWireConnectionState};
    use pgwire::messages::PgWireFrontendMessage;
    use pgwire::tokio::server::{negotiate_tls, process_error, process_message};

    // Upstream's STARTUP_TIMEOUT_MILLIS is private; same value.
    const STARTUP_TIMEOUT_MILLIS: u64 = 60_000;

    let startup_timeout =
        tokio::time::sleep(std::time::Duration::from_millis(STARTUP_TIMEOUT_MILLIS));
    tokio::pin!(startup_timeout);

    let socket = tokio::select! {
        _ = &mut startup_timeout => return Ok(()),
        socket = negotiate_tls(tcp_socket, tls_acceptor) => socket?,
    };
    // No TLS acceptor configured but the client attempted direct TLS.
    let Some(mut socket) = socket else {
        return Ok(());
    };

    let startup_handler = handlers.startup_handler();
    let simple_query_handler = handlers.simple_query_handler();
    let extended_query_handler = handlers.extended_query_handler();
    let copy_handler = handlers.copy_handler();
    let cancel_handler = handlers.cancel_handler();
    let error_handler = handlers.error_handler();

    let socket = &mut socket;
    loop {
        // pgwire 0.36's message body decoders read with unchecked
        // `Buf::get_*` / `split_to` over the whole read buffer rather than the
        // frame its length header announced, so a short frame such as a Bind
        // whose parameter length points past the bytes received panics inside
        // `socket.next()`. The codec decodes every message type from startup
        // onward, so this is reachable during authentication. Unwinding out
        // of here used to skip the caller's per-connection cleanup; it is now
        // a protocol violation that closes the connection, as PostgreSQL
        // treats a malformed message.
        let in_startup = matches!(
            socket.state(),
            PgWireConnectionState::AwaitingStartup
                | PgWireConnectionState::AuthenticationInProgress
        );
        // A COPY FROM STDIN waiting for the client's data is not idle.
        let in_copy_in = matches!(socket.state(), PgWireConnectionState::CopyInProgress(_));
        let next = std::panic::AssertUnwindSafe(socket.next()).catch_unwind();
        let next = if in_startup {
            tokio::select! {
                _ = &mut startup_timeout => Ok(None),
                msg = next => msg,
            }
        } else if let Some(idle) = idle_timeout.filter(|_| !in_copy_in) {
            match tokio::time::timeout(idle, next).await {
                Ok(msg) => msg,
                Err(_) => {
                    send_fatal_and_close(
                        socket,
                        "57P05",
                        "terminating connection due to idle-session timeout",
                        FATAL_SEND_TIMEOUT,
                    )
                    .await;
                    return Ok(());
                }
            }
        } else {
            next.await
        };
        let msg = match next {
            Ok(msg) => msg,
            Err(_) => {
                send_fatal_and_close(
                    socket,
                    "08P01",
                    "invalid frontend message format",
                    FATAL_SEND_TIMEOUT,
                )
                .await;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "malformed frontend message (pgwire decoder panicked)",
                ));
            }
        };

        if let Some(Ok(msg)) = msg {
            // ── The one line that differs from upstream ──────────────────
            // Close rather than merely break: flush anything still buffered
            // for this client before the FIN, then leave the loop so the
            // caller's cleanup runs.
            if matches!(msg, PgWireFrontendMessage::Terminate(_)) {
                let _ = socket.close().await;
                break;
            }

            let is_extended_query = match socket.state() {
                PgWireConnectionState::CopyInProgress(is_extended_query) => is_extended_query,
                _ => msg.is_extended_query(),
            };
            if let Err(mut e) = process_message(
                msg,
                socket,
                startup_handler.clone(),
                simple_query_handler.clone(),
                extended_query_handler.clone(),
                copy_handler.clone(),
                cancel_handler.clone(),
            )
            .await
            {
                error_handler.on_error(socket, &mut e);
                process_error(socket, e, is_extended_query).await?;
            }
        } else {
            break;
        }
    }
    Ok(())
}

/// How long the connection loop waits to deliver a FATAL error and close the
/// socket before it drops the connection anyway. A client that has stopped
/// reading (a full send buffer) would otherwise hold the task, and its
/// connection slot, for as long as the idle-session timeout meant to free it.
#[cfg(feature = "server")]
const FATAL_SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Send `FATAL <code> <message>` and close, giving up after `limit`. The
/// caller drops the socket either way.
#[cfg(feature = "server")]
async fn send_fatal_and_close<S>(
    socket: &mut S,
    code: &str,
    message: &str,
    limit: std::time::Duration,
) where
    S: futures::Sink<pgwire::messages::PgWireBackendMessage> + Unpin,
{
    use futures::SinkExt;
    let err = ErrorInfo::new("FATAL".to_owned(), code.to_owned(), message.to_owned());
    let _ = tokio::time::timeout(limit, async {
        let _ = socket
            .send(pgwire::messages::PgWireBackendMessage::ErrorResponse(
                err.into(),
            ))
            .await;
        let _ = socket.close().await;
    })
    .await;
}

/// Entry points for the cargo-fuzz crate (`fuzz/`): Nucleus's own handling of
/// client-supplied pgwire content, reachable without a socket or executor.
/// Not a stable API.
#[cfg(feature = "fuzz-api")]
#[doc(hidden)]
pub mod fuzz_api {
    use super::*;

    /// A Bind parameter as `substitute_parameters` renders it into SQL text,
    /// or `None` when the decoder yields nothing. `oid` is the Parse-declared
    /// (or inferred) parameter type; an unknown OID is treated as UNKNOWN.
    pub fn bind_param_sql(raw: Option<&[u8]>, is_binary: bool, oid: u32) -> Option<String> {
        let ty = Type::from_oid(oid).unwrap_or(Type::UNKNOWN);
        Some(match decode_param_bytes(raw, is_binary, &ty)? {
            DecodedParam::Null => "NULL".to_owned(),
            DecodedParam::Numeric(s) | DecodedParam::Bool(s) => s,
            DecodedParam::Text(s) => format!("'{}'", sanitize_sql_text_literal(&s)),
        })
    }

    /// A Bind parameter as the cached-AST path turns it into a `Value`.
    pub fn bind_param_value(raw: Option<&[u8]>, is_binary: bool, oid: u32) -> Value {
        let ty = Type::from_oid(oid).unwrap_or(Type::UNKNOWN);
        match decode_param_bytes(raw, is_binary, &ty) {
            Some(DecodedParam::Null) | None => Value::Null,
            Some(DecodedParam::Numeric(s))
            | Some(DecodedParam::Bool(s))
            | Some(DecodedParam::Text(s)) => NucleusHandler::pg_string_to_value(&s, &ty),
        }
    }

    pub fn sanitize_text_literal(value: &str) -> String {
        sanitize_sql_text_literal(value)
    }

    pub fn substitute_placeholders(sql: &str, replacements: &[String]) -> String {
        substitute_positional_placeholders(sql, replacements)
    }

    pub fn count_placeholders(sql: &str) -> usize {
        super::count_placeholders(sql)
    }

    pub fn replace_placeholders_with_null(sql: &str) -> String {
        super::replace_placeholders_with_null(sql)
    }

    /// Parameter-type inference for a Parse message (no catalog).
    pub fn infer_parameter_oids(sql: &str, declared: &[u32]) -> Vec<u32> {
        let declared: Vec<Option<Type>> = declared.iter().map(|o| Type::from_oid(*o)).collect();
        NucleusHandler::infer_parameter_types_with_ast(sql, &declared, None, None)
            .iter()
            .map(Type::oid)
            .collect()
    }

    pub fn parse_timeout_ms(v: &str) -> Option<u64> {
        super::parse_timeout_ms(v)
    }

    /// `Some((delimiter, is_csv, is_binary, has_header))` for COPY ... FROM STDIN.
    pub fn detect_copy_from_stdin(sql: &str) -> Option<(u8, bool, bool, bool)> {
        super::detect_copy_from_stdin(sql)
            .map(|c| (c.delimiter, c.is_csv, c.is_binary, c.has_header))
    }

    pub fn parse_copy_rows(
        data: &[u8],
        delimiter: u8,
        is_csv: bool,
        has_header: bool,
    ) -> Result<Vec<Vec<Option<String>>>, String> {
        super::parse_copy_rows(data, delimiter, is_csv, has_header)
    }

    pub fn parse_copy_binary_rows(
        data: &[u8],
        types: &[DataType],
    ) -> Result<Vec<Vec<Option<String>>>, String> {
        super::parse_copy_binary_rows(data, types)
    }

    /// The cancel-key comparison `on_cancel_request` runs on a decoded
    /// CancelRequest.
    pub fn constant_time_eq(lhs: &[u8], rhs: &[u8]) -> bool {
        super::constant_time_eq(lhs, rhs)
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    // 3.14/3.14159 here are arbitrary test fixtures, not PI approximations.
    #![allow(clippy::approx_constant)]
    use super::*;

    /// A client that never reads: the sink is never ready to take a message.
    #[cfg(feature = "server")]
    struct StalledSink;

    #[cfg(feature = "server")]
    impl futures::Sink<pgwire::messages::PgWireBackendMessage> for StalledSink {
        type Error = std::io::Error;
        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }
        fn start_send(
            self: std::pin::Pin<&mut Self>,
            _: pgwire::messages::PgWireBackendMessage,
        ) -> Result<(), Self::Error> {
            Ok(())
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }
        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }
    }

    /// Sending the idle-session FATAL to a client that has stopped reading
    /// gives up after the limit, so the connection task ends and frees its
    /// slot. The send used to be awaited without a bound.
    #[cfg(feature = "server")]
    #[tokio::test]
    async fn fatal_send_to_a_stalled_client_is_bounded() {
        let start = std::time::Instant::now();
        let done = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            send_fatal_and_close(
                &mut StalledSink,
                "57P05",
                "terminating connection due to idle-session timeout",
                std::time::Duration::from_millis(100),
            ),
        )
        .await;
        assert!(done.is_ok(), "send_fatal_and_close did not give up");
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
    }

    #[test]
    fn large_object_detector_is_byte_safe_for_unicode() {
        // NE-09: `SELECT 'aé'` places a multibyte character across byte 10;
        // the old `trimmed[..10]` string slice panicked there, killing the
        // connection task mid-transaction. Detection must be byte-wise.
        assert!(!is_large_object_call("SELECT 'aé'"));
        assert!(!is_large_object_call("SELECT 'é' FROM t"));
        assert!(!is_large_object_call("select 'aaaaaaaaaa'"));
        // Positive controls.
        assert!(is_large_object_call("SELECT lo_open(1, 1)"));
        assert!(is_large_object_call("  select lo_creat(400)"));
        assert!(is_large_object_call("SELECT LO_UNLINK(100000)"));
        // Too short to be the prefix at all.
        assert!(!is_large_object_call("SELECT"));
        assert!(!is_large_object_call(""));
    }

    /// PostgreSQL binary NUMERIC bytes: ndigits, weight, sign, dscale, words.
    fn numeric_wire(weight: i16, sign: u16, dscale: u16, words: &[u16]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&(words.len() as u16).to_be_bytes());
        out.extend_from_slice(&weight.to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&dscale.to_be_bytes());
        for word in words {
            out.extend_from_slice(&word.to_be_bytes());
        }
        out
    }

    /// NaN and the infinities have no decimal text. They must neither decode
    /// as a number nor fall through to the integer-by-length guess (an
    /// eight-byte NaN header is the integer 3221225472); they become the text
    /// PostgreSQL spells them with, which the NUMERIC cast refuses by name.
    #[test]
    fn binary_numeric_specials_are_refused_not_guessed() {
        for (sign, spelled) in [
            (0xC000u16, "NaN"),
            (0xD000, "Infinity"),
            (0xF000, "-Infinity"),
        ] {
            let bytes = numeric_wire(0, sign, 0, &[]);
            assert_eq!(decode_binary_numeric(&bytes), None, "sign {sign:#x}");
            match decode_binary_param_typed(1700, &bytes) {
                Some(DecodedParam::Text(text)) => assert_eq!(text, spelled),
                other => panic!("sign {sign:#x}: expected the special's text, got {other:?}"),
            }
            let refused = Value::Text(spelled.into())
                .cast(&crate::types::DataType::Numeric)
                .unwrap_err();
            assert!(
                refused.contains("numeric NaN and Infinity are not supported"),
                "{refused}"
            );
        }
    }

    /// Malformed binary NUMERIC is refused as invalid input, never stored as
    /// a different number: an unknown sign (decoded as positive before), a
    /// digit word that does not fit base 10000 (rendered as five digits), a
    /// length that disagrees with ndigits, and digits past dscale that cutting
    /// would round.
    #[test]
    fn malformed_binary_numeric_is_refused() {
        let malformed = [
            numeric_wire(0, 0x1234, 0, &[1]),
            numeric_wire(0, 0, 0, &[10_000]),
            numeric_wire(0, 0, 0x4000, &[1]),
            numeric_wire(0, 0, 2, &[1, 2345]),
            {
                let mut short = numeric_wire(0, 0, 0, &[1, 2]);
                short.pop();
                short
            },
            vec![0, 1, 2],
        ];
        for bytes in &malformed {
            assert_eq!(decode_binary_numeric(bytes), None, "{bytes:?}");
            match decode_binary_param_typed(1700, bytes) {
                Some(DecodedParam::Text(text)) => {
                    let refused = Value::Text(text)
                        .cast(&crate::types::DataType::Numeric)
                        .unwrap_err();
                    assert!(
                        refused.contains("invalid input syntax for type numeric"),
                        "{refused}"
                    );
                }
                other => panic!("{bytes:?}: expected a refusal text, got {other:?}"),
            }
        }
        // Controls: the same shapes that are well formed decode exactly, and
        // digits past dscale that are all zero are not a rounding.
        assert_eq!(
            decode_binary_numeric(&numeric_wire(0, 0, 2, &[1, 2300])).as_deref(),
            Some("1.23")
        );
        assert_eq!(
            decode_binary_numeric(&numeric_wire(0, 0x4000, 4, &[1, 2345])).as_deref(),
            Some("-1.2345")
        );
        // A negative zero has no sign.
        assert_eq!(
            decode_binary_numeric(&numeric_wire(0, 0x4000, 3, &[])).as_deref(),
            Some("0.000")
        );
    }

    #[test]
    fn numeric_binary_cast_roundtrip_preserves_display_scale() {
        for written in [
            "1.500",
            "0.000",
            "-12.3400",
            "0.1234567890123456789012345678",
        ] {
            let encoded = numeric_binary(written).unwrap();
            let decoded = decode_binary_numeric(&encoded).unwrap();
            let stored = Value::Text(decoded)
                .cast(&crate::types::DataType::Numeric)
                .unwrap();
            let Value::Numeric(stored) = stored else {
                panic!("lost numeric physical type")
            };
            assert_eq!(stored, written);
            assert_eq!(numeric_binary(&stored).unwrap(), encoded);
        }
    }

    /// A zero keeps its display scale on the wire: PostgreSQL sends ndigits 0
    /// with dscale 2 for `0.00`. The `rust_decimal` encoding that binary
    /// result columns used sent a one-word zero with dscale 0. A value with a
    /// declared NUMERIC(p, s) applied round-trips through the same encoder
    /// unchanged.
    #[test]
    fn numeric_binary_zero_keeps_its_display_scale() {
        let encoded = numeric_binary("0.00").unwrap();
        assert_eq!(encoded, numeric_wire(0, 0, 2, &[]));
        assert_eq!(decode_binary_numeric(&encoded).as_deref(), Some("0.00"));
        let typmod = crate::types::NumericTypmod::new(10, 2).unwrap();
        for written in ["1.5", "-1.005", "0.004", "99999999.99"] {
            let stored = typmod.apply(written).unwrap();
            let decoded = decode_binary_numeric(&numeric_binary(&stored).unwrap()).unwrap();
            assert_eq!(decoded, stored, "{written}");
        }
    }

    // ── Binary-parameter typed decoding (corruption-class regression) ──

    // ── statement_timeout parsing (M11: query-time limit) ──
    //
    // The enforcement wrapper reads the session's `statement_timeout` through
    // this parser before it can cancel anything, so the PostgreSQL unit
    // conventions it promises (bare = ms; s/ms/min/h suffixes; garbage =
    // ignore, which falls back to the server default) are pinned here.

    #[test]
    fn statement_timeout_parsing_follows_postgres_units() {
        assert_eq!(parse_timeout_ms("250"), Some(250));
        assert_eq!(parse_timeout_ms("'250'"), Some(250));
        assert_eq!(parse_timeout_ms("10s"), Some(10_000));
        assert_eq!(parse_timeout_ms("10 s"), Some(10_000));
        assert_eq!(parse_timeout_ms("5ms"), Some(5));
        assert_eq!(parse_timeout_ms("2min"), Some(120_000));
        assert_eq!(parse_timeout_ms("1h"), Some(3_600_000));
        assert_eq!(parse_timeout_ms("0"), Some(0), "0 disables the timeout");
    }

    #[test]
    fn statement_timeout_parsing_refuses_garbage_rather_than_guessing() {
        for bad in ["soon", "10parsecs", "-5", "1.5s", ""] {
            assert_eq!(parse_timeout_ms(bad), None, "{bad:?} must not parse");
        }
    }

    #[test]
    fn statement_timeout_parsing_refuses_overflow_and_out_of_range() {
        // The unit multiplication used to be unchecked: a huge value panicked
        // a debug build and wrapped to a short timeout in release.
        assert_eq!(parse_timeout_ms("2147483647"), Some(2_147_483_647));
        assert_eq!(parse_timeout_ms("2147483s"), Some(2_147_483_000));
        for bad in [
            "2147483648",
            "2147484s",
            "35792min",
            "597h",
            "18446744073709551615",
            "18446744073709552s",
            "18446744073709551616",
            "99999999999999999999h",
        ] {
            assert_eq!(parse_timeout_ms(bad), None, "{bad:?} must be out of range");
        }
    }

    // ── Unbounded-preallocation class (NU-385) ──
    //
    // A count read out of a message and handed to `Vec::with_capacity` reserves
    // that much; a Rust allocation failure ABORTS the process (SIGABRT, no
    // unwind, no `Err`, no log) on Linux, and silently succeeds on this
    // overcommitting macOS. So a round-trip of honest data proves nothing here:
    // these tests hand the decoder a count that the bytes cannot back and
    // require a refusal.

    /// Build a one-dimensional binary array header with a DECLARED element
    /// count and no elements behind it.
    fn binary_array_header(ndim: i32, elem_oid: u32, declared_count: i32) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&ndim.to_be_bytes());
        b.extend_from_slice(&0i32.to_be_bytes()); // dataoffset
        b.extend_from_slice(&elem_oid.to_be_bytes());
        b.extend_from_slice(&declared_count.to_be_bytes());
        b.extend_from_slice(&1i32.to_be_bytes()); // lower bound
        b
    }

    #[test]
    fn binary_array_absurd_element_count_is_refused() {
        // ~2.1e9 elements of `String` is ~51 GB of reservation, and this param
        // is client-supplied over pgwire — remotely reachable by any client.
        let bytes = binary_array_header(1, 23, 2_100_000_000);
        assert_eq!(bytes.len(), 20, "header only, zero elements behind it");
        assert!(
            decode_binary_array(&bytes).is_none(),
            "a declared count the bytes cannot back must be refused, not reserved"
        );
    }

    #[test]
    fn binary_array_count_just_past_the_bytes_is_refused() {
        // Exactly one element present (4-byte len + 4-byte payload) but two
        // declared: the off-by-one boundary of the bound.
        let mut bytes = binary_array_header(1, 23, 2);
        bytes.extend_from_slice(&4i32.to_be_bytes());
        bytes.extend_from_slice(&7i32.to_be_bytes());
        assert!(
            decode_binary_array(&bytes).is_none(),
            "two declared elements with one present must fail"
        );
    }

    #[test]
    fn x09_binary_array_lower_bounds_and_junk_are_refused() {
        let mut bytes = binary_array_header(1, 23, 1);
        bytes.extend_from_slice(&4i32.to_be_bytes());
        bytes.extend_from_slice(&7i32.to_be_bytes());
        assert_eq!(decode_binary_array(&bytes), Some("{7}".into()));
        bytes[16..20].copy_from_slice(&0i32.to_be_bytes());
        assert!(decode_binary_array(&bytes).is_none());
        bytes[16..20].copy_from_slice(&1i32.to_be_bytes());
        bytes.push(0);
        assert!(decode_binary_array(&bytes).is_none());
        let mut boolean = binary_array_header(1, 16, 1);
        boolean.extend_from_slice(&1i32.to_be_bytes());
        boolean.push(2);
        assert_eq!(decode_binary_array(&boolean), Some("{t}".into()));
        boolean[20..24].copy_from_slice(&0i32.to_be_bytes());
        boolean.pop();
        assert!(decode_binary_array(&boolean).is_none());
    }

    #[test]
    fn binary_array_honest_payload_still_decodes() {
        // Positive control: the bound must not reject well-formed input.
        let mut bytes = binary_array_header(1, 23, 2);
        bytes.extend_from_slice(&4i32.to_be_bytes());
        bytes.extend_from_slice(&7i32.to_be_bytes());
        bytes.extend_from_slice(&4i32.to_be_bytes());
        bytes.extend_from_slice(&9i32.to_be_bytes());
        assert_eq!(decode_binary_array(&bytes), Some("{7,9}".to_string()));
        // NULL elements (len = -1) carry no payload and must still pass.
        let mut with_null = binary_array_header(1, 23, 2);
        with_null.extend_from_slice(&(-1i32).to_be_bytes());
        with_null.extend_from_slice(&4i32.to_be_bytes());
        with_null.extend_from_slice(&5i32.to_be_bytes());
        assert_eq!(
            decode_binary_array(&with_null),
            Some("{NULL,5}".to_string())
        );
    }

    #[test]
    fn binary_param_timestamp_decodes_to_literal() {
        // day 8851 after 2000-01-01 = 2024-03-26, 12:34:56.789012
        let us: i64 = 8851 * 86_400_000_000 + 45_296_789_012;
        let got = decode_binary_param_typed(1114, &us.to_be_bytes()).unwrap();
        match got {
            DecodedParam::Text(s) => {
                assert_eq!(s, Value::Timestamp(us).to_string());
                assert_eq!(s, "2024-03-26 12:34:56.789012");
            }
            other => panic!("expected Text, got {other:?}"),
        }
        // timestamptz shares the encoding
        assert!(decode_binary_param_typed(1184, &us.to_be_bytes()).is_some());
        // wrong length → undecodable, NOT reinterpreted
        assert!(decode_binary_param_typed(1114, &[0u8; 4]).is_none());
    }

    #[test]
    fn binary_param_date_decodes_to_literal() {
        let days: i32 = 8845; // 2024-03-19
        match decode_binary_param_typed(1082, &days.to_be_bytes()).unwrap() {
            DecodedParam::Text(s) => assert_eq!(s, Value::Date(days).to_string()),
            other => panic!("expected Text, got {other:?}"),
        }
    }

    #[test]
    fn binary_param_uuid_decodes_canonical() {
        let bytes: [u8; 16] = [
            0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
            0x00, 0x00,
        ];
        match decode_binary_param_typed(2950, &bytes).unwrap() {
            DecodedParam::Text(s) => {
                assert_eq!(s, "550e8400-e29b-41d4-a716-446655440000");
            }
            other => panic!("expected Text, got {other:?}"),
        }
    }

    #[test]
    fn binary_param_bytea_decodes_hex_form() {
        match decode_binary_param_typed(17, &[0x00, 0xde, 0xad, 0xbe, 0xef]).unwrap() {
            DecodedParam::Text(s) => assert_eq!(s, "\\x00deadbeef"),
            other => panic!("expected Text, got {other:?}"),
        }
    }

    #[test]
    fn binary_param_numeric_decodes_exact() {
        // 12345.6789: ndigits=3 weight=1 sign=0 dscale=4 digits=[1,2345,6789]
        let mut b = Vec::new();
        b.extend_from_slice(&3u16.to_be_bytes());
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&0u16.to_be_bytes());
        b.extend_from_slice(&4u16.to_be_bytes());
        for d in [1u16, 2345, 6789] {
            b.extend_from_slice(&d.to_be_bytes());
        }
        match decode_binary_param_typed(1700, &b).unwrap() {
            DecodedParam::Numeric(s) => assert_eq!(s, "12345.6789"),
            other => panic!("expected Numeric, got {other:?}"),
        }

        // -0.0001: ndigits=1 weight=-1 sign=0x4000 dscale=4 digits=[1]
        // (NBASE word at weight -1 covers the first 4 fraction digits)
        let mut b = Vec::new();
        b.extend_from_slice(&1u16.to_be_bytes());
        b.extend_from_slice(&(-1i16).to_be_bytes());
        b.extend_from_slice(&0x4000u16.to_be_bytes());
        b.extend_from_slice(&4u16.to_be_bytes());
        b.extend_from_slice(&1u16.to_be_bytes());
        match decode_binary_param_typed(1700, &b).unwrap() {
            DecodedParam::Numeric(s) => assert_eq!(s, "-0.0001"),
            other => panic!("expected Numeric, got {other:?}"),
        }

        // 0.00001: weight=-2 (one leading zero word), digits=[1000], dscale=5
        let mut b = Vec::new();
        b.extend_from_slice(&1u16.to_be_bytes());
        b.extend_from_slice(&(-2i16).to_be_bytes());
        b.extend_from_slice(&0u16.to_be_bytes());
        b.extend_from_slice(&5u16.to_be_bytes());
        b.extend_from_slice(&1000u16.to_be_bytes());
        match decode_binary_param_typed(1700, &b).unwrap() {
            DecodedParam::Numeric(s) => assert_eq!(s, "0.00001"),
            other => panic!("expected Numeric, got {other:?}"),
        }

        // 42 integer: ndigits=1 weight=0 sign=0 dscale=0
        let mut b = Vec::new();
        b.extend_from_slice(&1u16.to_be_bytes());
        b.extend_from_slice(&0i16.to_be_bytes());
        b.extend_from_slice(&0u16.to_be_bytes());
        b.extend_from_slice(&0u16.to_be_bytes());
        b.extend_from_slice(&42u16.to_be_bytes());
        match decode_binary_param_typed(1700, &b).unwrap() {
            DecodedParam::Numeric(s) => assert_eq!(s, "42"),
            other => panic!("expected Numeric, got {other:?}"),
        }
    }

    #[test]
    fn binary_param_interval_decodes_to_unit_literal() {
        // 1 month, 2 days, 3.5 seconds
        let mut b = Vec::new();
        b.extend_from_slice(&3_500_000i64.to_be_bytes());
        b.extend_from_slice(&2i32.to_be_bytes());
        b.extend_from_slice(&1i32.to_be_bytes());
        match decode_binary_param_typed(1186, &b).unwrap() {
            DecodedParam::Text(s) => assert_eq!(s, "1 months 2 days 3.500000 seconds"),
            other => panic!("expected Text, got {other:?}"),
        }
    }

    #[test]
    fn sanitize_preserves_backslashes_literally() {
        // Standard-conforming dialect: '\' is literal inside '...'. Doubling
        // it (the old behavior) corrupted any text param containing '\'.
        assert_eq!(sanitize_sql_text_literal(r"C:\temp\x"), r"C:\temp\x");
        assert_eq!(sanitize_sql_text_literal("it's"), "it''s");
        assert_eq!(sanitize_sql_text_literal("nul\0byte"), "nulbyte");
    }

    // ── UserAuthenticator unit tests ───────────────────────────────────

    #[test]
    fn authenticator_stores_credentials() {
        let auth = UserAuthenticator::new("alice", "s3cret");
        assert_eq!(auth.username(), "alice");
        assert_eq!(auth.password(), "s3cret");
    }

    #[test]
    fn authenticator_default_credentials() {
        let auth = UserAuthenticator::new("nucleus", "nucleus");
        assert_eq!(auth.username(), "nucleus");
        assert_eq!(auth.password(), "nucleus");
    }

    // ── AuthSource trait tests ─────────────────────────────────────────

    #[tokio::test]
    async fn auth_source_cleartext_returns_raw_password_no_salt() {
        // Cleartext auth: the startup handler compares these bytes directly,
        // so the AuthSource must return the raw password with no salt.
        let auth = UserAuthenticator::with_method("nucleus", "mypass", AuthMethod::Cleartext);
        let login = LoginInfo::new(Some("nucleus"), None, "127.0.0.1".into());
        let result = auth.get_password(&login).await;
        assert!(result.is_ok());
        let pw = result.unwrap();
        assert_eq!(pw.password(), b"mypass");
        assert!(pw.salt().is_none());
    }

    #[tokio::test]
    async fn auth_source_scram_returns_salted_password_with_salt() {
        // SCRAM auth: the AuthSource must return a salt AND the RFC 5802 salted
        // password Hi(password, salt, iters). Returning a salt-less password is
        // what panicked pgwire ("Salt required for SCRAM auth source").
        let auth = UserAuthenticator::with_method("nucleus", "mypass", AuthMethod::ScramSha256);
        let login = LoginInfo::new(Some("nucleus"), None, "127.0.0.1".into());
        let pw = auth.get_password(&login).await.expect("scram get_password");

        // A salt must be present.
        let salt = pw.salt().expect("SCRAM password must carry a salt");
        assert_eq!(salt.len(), SCRAM_SALT_LEN);

        // The returned "password" is the salted password, not the cleartext.
        assert_ne!(pw.password(), b"mypass");
        // SHA-256 output width.
        assert_eq!(pw.password().len(), 32);

        // Derivation is deterministic given the same salt + iteration count:
        // recomputing Hi(password, salt, iters) must reproduce it exactly.
        let expected = gen_salted_password("mypass", salt, SCRAM_ITERATIONS);
        assert_eq!(pw.password(), expected.as_slice());
    }

    #[tokio::test]
    async fn auth_source_scram_salt_is_stable_across_calls() {
        // The salt must be constant across the multi-round SCRAM exchange (the
        // client is told the salt and must derive the same salted password).
        let auth = UserAuthenticator::with_method("nucleus", "mypass", AuthMethod::ScramSha256);
        let login = LoginInfo::new(Some("nucleus"), None, "127.0.0.1".into());
        let a = auth.get_password(&login).await.unwrap();
        let b = auth.get_password(&login).await.unwrap();
        assert_eq!(a.salt(), b.salt());
        assert_eq!(a.password(), b.password());
    }

    #[tokio::test]
    async fn catalog_auth_uses_each_login_roles_persistable_scram_verifier() {
        let executor = make_executor();
        executor
            .execute("CREATE ROLE alice LOGIN PASSWORD 'alice-secret'")
            .await
            .unwrap();
        let auth = CatalogAuthenticator {
            executor: executor.clone(),
        };
        let login = LoginInfo::new(Some("alice"), None, "127.0.0.1".into());
        let password = auth.get_password(&login).await.unwrap();
        let salt = password.salt().expect("catalog SCRAM verifier has a salt");
        assert_eq!(
            password.password(),
            gen_salted_password("alice-secret", salt, SCRAM_ITERATIONS)
        );

        let no_login = LoginInfo::new(Some("missing"), None, "127.0.0.1".into());
        assert!(auth.get_password(&no_login).await.is_err());
        let handler = NucleusHandler::with_catalog_auth(executor);
        assert_eq!(handler.auth_method(), AuthMethod::ScramSha256);
        assert!(handler.catalog_authenticator.is_some());
        assert!(handler.scram_auth.is_some());
    }

    #[tokio::test]
    async fn auth_source_rejects_wrong_user() {
        let auth = UserAuthenticator::new("nucleus", "mypass");
        let login = LoginInfo::new(Some("intruder"), None, "127.0.0.1".into());
        let result = auth.get_password(&login).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn auth_source_rejects_empty_user() {
        let auth = UserAuthenticator::new("nucleus", "mypass");
        let login = LoginInfo::new(None, None, "127.0.0.1".into());
        let result = auth.get_password(&login).await;
        assert!(result.is_err());
    }

    // ── NucleusHandler constructor tests ───────────────────────────────

    fn make_executor() -> Arc<Executor> {
        let catalog = Arc::new(crate::catalog::Catalog::new());
        let storage: Arc<dyn crate::storage::StorageEngine> =
            Arc::new(crate::storage::MemoryEngine::new());
        let ex = Arc::new(Executor::new(catalog, storage));
        ex.install_self_ref();
        ex
    }

    #[test]
    fn handler_new_has_no_auth() {
        let handler = NucleusHandler::new(make_executor());
        assert!(handler.authenticator.is_none());
    }

    #[test]
    fn handler_with_password_some() {
        let handler = NucleusHandler::with_password(make_executor(), Some("secret".into()));
        let auth = handler.authenticator.as_ref().unwrap();
        assert_eq!(auth.username(), "nucleus");
        assert_eq!(auth.password(), "secret");
        assert_eq!(handler.auth_method(), AuthMethod::ScramSha256);
        assert!(handler.scram_auth.is_some());
    }

    #[test]
    fn handler_with_password_none_has_no_auth() {
        let handler = NucleusHandler::with_password(make_executor(), None);
        assert!(handler.authenticator.is_none());
        assert!(handler.scram_auth.is_none());
    }

    #[test]
    fn handler_with_auth_custom_credentials() {
        let auth = UserAuthenticator::new("admin", "hunter2");
        let handler = NucleusHandler::with_auth(make_executor(), Some(auth));
        let a = handler.authenticator.as_ref().unwrap();
        assert_eq!(a.username(), "admin");
        assert_eq!(a.password(), "hunter2");
    }

    #[test]
    fn handler_with_auth_none() {
        let handler = NucleusHandler::with_auth(make_executor(), None);
        assert!(handler.authenticator.is_none());
        assert!(handler.scram_auth.is_none());
    }

    #[test]
    fn handler_aligns_authenticator_method_with_negotiated_cleartext() {
        // An authenticator built with the default method (SCRAM) must be
        // realigned to Cleartext when the handler negotiates cleartext, so the
        // AuthSource hands back the raw password the cleartext path compares.
        let auth = UserAuthenticator::new("nucleus", "mypass");
        assert_eq!(auth.auth_method(), AuthMethod::ScramSha256);
        let handler = NucleusHandler::with_auth_and_method(
            make_executor(),
            Some(auth),
            AuthMethod::Cleartext,
        );
        assert_eq!(handler.auth_method(), AuthMethod::Cleartext);
        assert_eq!(
            handler.authenticator.as_ref().unwrap().auth_method(),
            AuthMethod::Cleartext
        );
        // No SCRAM state should be built for the cleartext handler.
        assert!(handler.scram_auth.is_none());
    }

    #[test]
    fn handler_with_password_cleartext_mode() {
        let handler = NucleusHandler::with_password_and_method(
            make_executor(),
            Some("secret".into()),
            AuthMethod::Cleartext,
        );
        assert_eq!(handler.auth_method(), AuthMethod::Cleartext);
        assert!(handler.authenticator.is_some());
        assert!(handler.scram_auth.is_none());
    }

    // ── Password comparison tests ──────────────────────────────────────

    #[tokio::test]
    async fn password_bytes_match_correctly() {
        // Exercises the cleartext comparison path: the AuthSource returns raw
        // password bytes that the wire handler compares against the incoming ones.
        let auth = UserAuthenticator::with_method("nucleus", "nucleus", AuthMethod::Cleartext);
        let login = LoginInfo::new(Some("nucleus"), None, "127.0.0.1".into());
        let expected = auth.get_password(&login).await.unwrap();
        // Simulate what the wire handler does: compare expected vs incoming bytes
        assert_eq!(expected.password(), b"nucleus");
        assert_eq!(expected.password(), "nucleus".as_bytes());
    }

    #[tokio::test]
    async fn password_bytes_mismatch_detected() {
        let auth = UserAuthenticator::with_method("nucleus", "correct", AuthMethod::Cleartext);
        let login = LoginInfo::new(Some("nucleus"), None, "127.0.0.1".into());
        let expected = auth.get_password(&login).await.unwrap();
        assert_ne!(expected.password(), b"wrong");
    }

    // ── Placeholder counting tests ─────────────────────────────────────

    #[test]
    fn count_placeholders_none() {
        assert_eq!(count_placeholders("SELECT 1"), 0);
    }

    #[test]
    fn count_placeholders_single() {
        assert_eq!(count_placeholders("SELECT $1"), 1);
    }

    #[test]
    fn count_placeholders_multiple() {
        assert_eq!(
            count_placeholders("SELECT * FROM t WHERE a = $1 AND b = $2"),
            2
        );
    }

    #[test]
    fn count_placeholders_out_of_order() {
        assert_eq!(count_placeholders("SELECT $3, $1"), 3);
    }

    #[test]
    fn count_placeholders_repeated() {
        assert_eq!(count_placeholders("SELECT $1, $1, $2"), 2);
    }

    #[test]
    fn huge_placeholder_number_saturates_and_inference_is_clamped() {
        // fuzz_wire_protocol crash-9da97719: `$00000008000000000000000`
        // sized the parameter-type vector and aborted on allocation failure.
        assert_eq!(
            count_placeholders("SELECT $99999999999999999999999"),
            usize::MAX
        );
        assert_eq!(
            count_placeholders("SELECT $00000008000000000000000"),
            8_000_000_000_000_000
        );
        let types = NucleusHandler::infer_parameter_types_with_ast(
            "SELECT $8000000000000000000",
            &[],
            None,
            None,
        );
        assert_eq!(types.len(), MAX_BIND_PARAMS);
        let types =
            NucleusHandler::infer_parameter_types_with_ast("SELECT $65535", &[], None, None);
        assert_eq!(types.len(), 65_535);
    }

    #[test]
    fn substitution_does_not_wrap_huge_placeholder_numbers() {
        // fuzz_wire_protocol: `idx * 10` overflowed (debug panic); in release
        // 2^64 + 1 wrapped to 1 and substituted $1's value.
        let reps = vec!["'x'".to_owned()];
        let sql = "SELECT $18446744073709551617";
        assert_eq!(substitute_positional_placeholders(sql, &reps), sql);
        assert_eq!(
            crate::sql::substitute_sql_placeholders(sql, &reps, &Default::default()),
            sql
        );
        assert_eq!(
            substitute_positional_placeholders("SELECT $1", &reps),
            "SELECT 'x'"
        );
    }

    #[test]
    fn count_placeholders_in_string_literal() {
        assert_eq!(count_placeholders("SELECT '$1'"), 0);
    }

    #[test]
    fn count_placeholders_ignores_comments() {
        assert_eq!(count_placeholders("SELECT 1 -- $9\nWHERE id = $2"), 2);
        assert_eq!(count_placeholders("SELECT /* $7 */ $3"), 3);
    }

    // ── is_select_query tests ──────────────────────────────────────────

    #[test]
    fn is_select_detects_select() {
        assert!(is_select_query("SELECT * FROM t"));
        assert!(is_select_query("  select 1"));
        assert!(is_select_query("WITH cte AS (SELECT 1) SELECT * FROM cte"));
    }

    #[test]
    fn is_select_rejects_non_select() {
        assert!(!is_select_query("INSERT INTO t VALUES (1)"));
        assert!(!is_select_query("UPDATE t SET a = 1"));
        assert!(!is_select_query("DELETE FROM t"));
        assert!(!is_select_query("CREATE TABLE t (a INT)"));
    }

    // ── Parameter type inference tests ──────────────────────────────────

    #[test]
    fn infer_types_no_params() {
        let types = NucleusHandler::infer_parameter_types("SELECT 1", &[]);
        assert!(types.is_empty());
    }

    #[test]
    fn infer_types_uses_declared_types() {
        let declared = vec![Some(Type::INT4), Some(Type::BOOL)];
        let types = NucleusHandler::infer_parameter_types("SELECT $1, $2", &declared);
        assert_eq!(types.len(), 2);
        assert_eq!(types[0], Type::INT4);
        assert_eq!(types[1], Type::BOOL);
    }

    #[test]
    fn infer_types_defaults_to_text() {
        let declared = vec![None, None, None];
        let types = NucleusHandler::infer_parameter_types("SELECT $1, $2, $3", &declared);
        assert_eq!(types.len(), 3);
        for t in &types {
            assert_eq!(*t, Type::TEXT);
        }
    }

    #[test]
    fn infer_types_partial_declared() {
        let declared = vec![Some(Type::INT8), None];
        let types = NucleusHandler::infer_parameter_types("SELECT $1, $2", &declared);
        assert_eq!(types.len(), 2);
        assert_eq!(types[0], Type::INT8);
        assert_eq!(types[1], Type::TEXT);
    }

    #[test]
    fn infer_types_more_placeholders_than_declared() {
        let declared = vec![Some(Type::INT4)];
        let types = NucleusHandler::infer_parameter_types("SELECT $1, $2, $3", &declared);
        assert_eq!(types.len(), 3);
        assert_eq!(types[0], Type::INT4);
        assert_eq!(types[1], Type::TEXT);
        assert_eq!(types[2], Type::TEXT);
    }

    #[test]
    fn startup_server_version_is_the_sql_reported_identity() {
        assert_eq!(
            startup_parameter_provider().server_version,
            "16.0 (Nucleus)"
        );
    }

    #[tokio::test]
    async fn infer_types_resolve_schema_qualified_tables() {
        // A table in a user schema is keyed `schema.table`; looking it up by its
        // bare name left every parameter untyped (TEXT), which a typed client
        // cannot encode a jsonb or timestamptz value against.
        let executor = make_executor();
        executor.execute("CREATE SCHEMA s1").await.unwrap();
        executor
            .execute(
                "CREATE TABLE s1.docs (id BIGINT PRIMARY KEY, active BOOLEAN NOT NULL, \
                 title TEXT NOT NULL, data JSONB, n INTEGER)",
            )
            .await
            .unwrap();
        let sql =
            r#"INSERT INTO "s1"."docs" (id, active, title, data, n) VALUES ($1, $2, $3, $4, $5)"#;
        let stmts =
            sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, sql)
                .unwrap();
        let types =
            NucleusHandler::infer_parameter_types_with_ast(sql, &[], Some(&stmts), Some(&executor));
        assert_eq!(
            types,
            vec![Type::INT8, Type::BOOL, Type::TEXT, Type::JSONB, Type::INT4]
        );
        let update = r#"UPDATE "s1"."docs" SET data = $1 WHERE id = $2"#;
        let stmts =
            sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, update)
                .unwrap();
        let types = NucleusHandler::infer_parameter_types_with_ast(
            update,
            &[],
            Some(&stmts),
            Some(&executor),
        );
        assert_eq!(types, vec![Type::JSONB, Type::INT8]);
    }

    // ── NucleusQueryParser tests ───────────────────────────────────────

    #[test]
    fn query_parser_is_clone_and_debug() {
        let parser = NucleusQueryParser::new(make_executor());
        let _cloned = parser.clone();
        let _debug = format!("{:?}", parser);
    }

    // ── Compression integration tests ───────────────────────────────────

    #[test]
    fn handler_has_compressor() {
        let handler = NucleusHandler::new(make_executor());
        // Small payload: not compressed
        let (out, compressed) = handler.compress_payload(b"tiny");
        assert!(!compressed);
        assert_eq!(out, b"tiny");
    }

    #[test]
    fn compress_large_payload_roundtrip() {
        let handler = NucleusHandler::new(make_executor());
        let large = "SELECT * FROM big_table WHERE id = 42; ".repeat(100);
        let (compressed, was_compressed) = handler.compress_payload(large.as_bytes());
        assert!(was_compressed);
        assert!(compressed.len() < large.len());

        let recovered = handler
            .decompress_payload(&compressed, true)
            .expect("decompression should succeed");
        assert_eq!(recovered, large.as_bytes());
    }

    #[test]
    fn decompress_uncompressed_passthrough() {
        let handler = NucleusHandler::new(make_executor());
        let data = b"just plain text";
        let recovered = handler
            .decompress_payload(data, false)
            .expect("passthrough should succeed");
        assert_eq!(recovered, data);
    }

    #[test]
    fn with_password_handler_has_compressor() {
        let handler = NucleusHandler::with_password(make_executor(), Some("pw".into()));
        let large = "INSERT INTO t VALUES (1, 'hello'); ".repeat(100);
        let (compressed, was_compressed) = handler.compress_payload(large.as_bytes());
        assert!(was_compressed);
        let recovered = handler.decompress_payload(&compressed, true).unwrap();
        assert_eq!(recovered, large.as_bytes());
    }

    #[test]
    fn with_auth_handler_has_compressor() {
        let auth = UserAuthenticator::new("admin", "pass");
        let handler = NucleusHandler::with_auth(make_executor(), Some(auth));
        let (_, compressed) = handler.compress_payload(b"small");
        assert!(!compressed);
    }

    // ── pg_type_to_data_type mapping tests ─────────────────────────────

    #[test]
    fn pg_type_roundtrip_bool() {
        let dt = DataType::Bool;
        let pg = data_type_to_pg(&dt);
        assert_eq!(pg, Type::BOOL);
        assert_eq!(pg_type_to_data_type(&pg), DataType::Bool);
    }

    #[test]
    fn pg_type_roundtrip_int32() {
        let dt = DataType::Int32;
        let pg = data_type_to_pg(&dt);
        assert_eq!(pg, Type::INT4);
        assert_eq!(pg_type_to_data_type(&pg), DataType::Int32);
    }

    #[test]
    fn pg_type_roundtrip_int64() {
        let dt = DataType::Int64;
        let pg = data_type_to_pg(&dt);
        assert_eq!(pg, Type::INT8);
        assert_eq!(pg_type_to_data_type(&pg), DataType::Int64);
    }

    #[test]
    fn pg_type_roundtrip_float64() {
        let dt = DataType::Float64;
        let pg = data_type_to_pg(&dt);
        assert_eq!(pg, Type::FLOAT8);
        assert_eq!(pg_type_to_data_type(&pg), DataType::Float64);
    }

    #[test]
    fn pg_type_roundtrip_text() {
        let dt = DataType::Text;
        let pg = data_type_to_pg(&dt);
        assert_eq!(pg, Type::TEXT);
        assert_eq!(pg_type_to_data_type(&pg), DataType::Text);
    }

    #[test]
    fn pg_type_unknown_defaults_to_text() {
        // OID types, etc. should default to Text
        assert_eq!(pg_type_to_data_type(&Type::OID), DataType::Text);
    }

    // ── NucleusServer wiring tests ─────────────────────────────────────

    #[test]
    fn server_provides_all_handlers() {
        let handler = Arc::new(NucleusHandler::new(make_executor()));
        let server = NucleusServer::new(handler);

        // Verify that all handler accessors return valid Arc references.
        let _simple = server.simple_query_handler();
        let _extended = server.extended_query_handler();
        let _startup = server.startup_handler();
    }

    // ── Extended query integration tests ───────────────────────────────

    #[tokio::test]
    async fn extended_query_execute_simple_select() {
        let handler = NucleusHandler::new(make_executor());

        // Execute a simple query without parameters through the executor
        let results = handler.execute_sql("SELECT 1 AS num").await;
        assert!(results.is_ok());
        let results = results.unwrap();
        assert_eq!(results.len(), 1);
        match &results[0] {
            ExecResult::Select { columns, rows } => {
                assert_eq!(columns.len(), 1);
                assert_eq!(rows.len(), 1);
            }
            _ => panic!("Expected Select result"),
        }
    }

    #[tokio::test]
    async fn extended_query_execute_ddl() {
        let handler = NucleusHandler::new(make_executor());

        let results = handler
            .execute_sql("CREATE TABLE test_ext (id INTEGER, name TEXT)")
            .await;
        assert!(results.is_ok());
        let results = results.unwrap();
        assert_eq!(results.len(), 1);
        match &results[0] {
            ExecResult::Command { tag, .. } => {
                assert!(tag.contains("CREATE"));
            }
            _ => panic!("Expected Command result"),
        }
    }

    #[tokio::test]
    async fn extended_query_build_response_select() {
        let result = ExecResult::Select {
            columns: vec![
                ("id".to_string(), DataType::Int32),
                ("name".to_string(), DataType::Text),
            ],
            rows: vec![
                vec![Value::Int32(1), Value::Text("alice".into())],
                vec![Value::Int32(2), Value::Text("bob".into())],
            ],
        };
        let response = NucleusHandler::build_response(result, None);
        assert!(response.is_ok());
        match response.unwrap() {
            Response::Query(_) => {} // Expected
            _ => panic!("Expected Query response"),
        }
    }

    /// Phase 1.1: a SelectStream must build a streaming Query response (the arm
    /// that previously `unreachable!`d). Rows/columns correctness is covered by
    /// the executor-level streaming-vs-materialized equivalence tests; the
    /// encoder here is byte-identical to the Select arm.
    #[tokio::test]
    async fn build_response_streams_select_stream() {
        let columns = vec![
            ("id".to_string(), DataType::Int32),
            ("name".to_string(), DataType::Text),
        ];
        let rows = vec![
            vec![Value::Int32(1), Value::Text("alice".into())],
            vec![Value::Int32(2), Value::Text("bob".into())],
        ];
        let source =
            Box::new(crate::executor::row_batch::MaterializedBatchIter::with_batch_size(rows, 1));
        let result = ExecResult::SelectStream { columns, source };
        let response = NucleusHandler::build_response(result, None);
        assert!(response.is_ok());
        match response.unwrap() {
            Response::Query(_) => {}
            _ => panic!("Expected streaming Query response"),
        }
    }

    /// Result formats belong to the CLIENT (Bind): text-mode clients must
    /// get text even for numeric columns — the server unilaterally sending
    /// binary made node-postgres read Float64(1.0) back as ~0.992 garbage.
    #[tokio::test]
    async fn build_response_honors_client_result_formats() {
        let make = || ExecResult::Select {
            columns: vec![
                ("d".to_string(), DataType::Float64),
                ("n".to_string(), DataType::Int64),
                ("s".to_string(), DataType::Text),
            ],
            rows: vec![vec![
                Value::Float64(1.0),
                Value::Int64(7),
                Value::Text("x".into()),
            ]],
        };
        let field_formats = |response: Response| match response {
            Response::Query(q) => q
                .row_schema()
                .iter()
                .map(|f| f.format())
                .collect::<Vec<_>>(),
            _ => panic!("Expected Query response"),
        };

        // Simple protocol (None) and an explicit text request: all text.
        for formats in [None, Some(Format::UnifiedText)] {
            let response =
                NucleusHandler::build_response(make(), formats.as_ref()).expect("response");
            assert!(
                field_formats(response)
                    .iter()
                    .all(|f| *f == FieldFormat::Text),
                "text-mode clients must never receive binary columns"
            );
        }

        // A client that ASKS for binary still gets it.
        let response =
            NucleusHandler::build_response(make(), Some(&Format::UnifiedBinary)).expect("response");
        assert!(
            field_formats(response)
                .iter()
                .all(|f| *f == FieldFormat::Binary)
        );

        // Per-column codes are honored; missing codes fall back to text.
        let response =
            NucleusHandler::build_response(make(), Some(&Format::Individual(vec![1, 0])))
                .expect("response");
        assert_eq!(
            field_formats(response),
            vec![FieldFormat::Binary, FieldFormat::Text, FieldFormat::Text]
        );
    }

    #[tokio::test]
    async fn extended_query_build_response_command() {
        let result = ExecResult::Command {
            tag: "INSERT".to_string(),
            rows_affected: 3,
        };
        let response = NucleusHandler::build_response(result, None);
        assert!(response.is_ok());
        match response.unwrap() {
            Response::Execution(tag) => {
                assert_eq!(tag, Tag::new("INSERT 0").with_rows(3));
            }
            _ => panic!("Expected Execution response"),
        }
    }

    // -- Wire protocol integration tests (6.3) --

    #[test]
    fn test_pg_type_to_data_type_integers() {
        assert_eq!(pg_type_to_data_type(&Type::INT4), DataType::Int32);
        assert_eq!(pg_type_to_data_type(&Type::INT8), DataType::Int64);
    }

    #[test]
    fn test_pg_type_to_data_type_floats() {
        assert_eq!(pg_type_to_data_type(&Type::FLOAT4), DataType::Float64);
        assert_eq!(pg_type_to_data_type(&Type::FLOAT8), DataType::Float64);
    }

    #[test]
    fn test_pg_type_to_data_type_text() {
        assert_eq!(pg_type_to_data_type(&Type::TEXT), DataType::Text);
        assert_eq!(pg_type_to_data_type(&Type::VARCHAR), DataType::Text);
    }

    #[test]
    fn test_pg_type_to_data_type_bool() {
        assert_eq!(pg_type_to_data_type(&Type::BOOL), DataType::Bool);
    }

    #[test]
    fn test_pg_type_to_data_type_bytea() {
        assert_eq!(pg_type_to_data_type(&Type::BYTEA), DataType::Bytea);
    }

    #[test]
    fn test_data_type_to_pg_roundtrip() {
        // Verify that core types map correctly
        assert_eq!(data_type_to_pg(&DataType::Int32), Type::INT4);
        assert_eq!(data_type_to_pg(&DataType::Int64), Type::INT8);
        assert_eq!(data_type_to_pg(&DataType::Text), Type::TEXT);
        assert_eq!(data_type_to_pg(&DataType::Bool), Type::BOOL);
        assert_eq!(data_type_to_pg(&DataType::Float64), Type::FLOAT8);
    }

    #[tokio::test]
    async fn build_response_select_empty_rows() {
        let result = ExecResult::Select {
            columns: vec![
                ("id".to_string(), DataType::Int32),
                ("name".to_string(), DataType::Text),
            ],
            rows: vec![],
        };
        let response = NucleusHandler::build_response(result, None);
        assert!(response.is_ok());
    }

    #[tokio::test]
    async fn build_response_command_zero_rows() {
        let result = ExecResult::Command {
            tag: "DELETE".to_string(),
            rows_affected: 0,
        };
        let response = NucleusHandler::build_response(result, None);
        assert!(response.is_ok());
        match response.unwrap() {
            Response::Execution(tag) => {
                assert_eq!(tag, Tag::new("DELETE").with_rows(0));
            }
            _ => panic!("Expected Execution response"),
        }
    }

    #[tokio::test]
    async fn build_response_select_with_null_values() {
        let result = ExecResult::Select {
            columns: vec![
                ("id".to_string(), DataType::Int32),
                ("val".to_string(), DataType::Text),
            ],
            rows: vec![
                vec![Value::Int32(1), Value::Null],
                vec![Value::Int32(2), Value::Text("hello".into())],
            ],
        };
        let response = NucleusHandler::build_response(result, None);
        assert!(response.is_ok());
    }

    #[tokio::test]
    async fn build_response_select_with_varied_types() {
        let result = ExecResult::Select {
            columns: vec![
                ("int_col".to_string(), DataType::Int32),
                ("float_col".to_string(), DataType::Float64),
                ("text_col".to_string(), DataType::Text),
                ("bool_col".to_string(), DataType::Bool),
            ],
            rows: vec![vec![
                Value::Int32(42),
                Value::Float64(3.14),
                Value::Text("hello".into()),
                Value::Bool(true),
            ]],
        };
        let response = NucleusHandler::build_response(result, None);
        assert!(response.is_ok());
    }

    #[test]
    fn wire_compressor_compress_roundtrip() {
        let compressor = WireCompressor::new(64);
        let data = vec![0xAB; 128]; // above threshold
        let (compressed, was_compressed) = compressor.compress_if_beneficial(&data);
        if was_compressed {
            let decompressed = compressor.decompress_if_needed(&compressed, true).unwrap();
            assert_eq!(decompressed, data);
        }
    }

    #[test]
    fn wire_compressor_below_threshold_skips() {
        let compressor = WireCompressor::new(256);
        let data = vec![0xCD; 100]; // below threshold
        let (output, was_compressed) = compressor.compress_if_beneficial(&data);
        assert!(!was_compressed);
        assert_eq!(output, data);
    }
}

#[cfg(test)]
mod security_tests {
    use super::*;

    fn make_executor() -> Arc<Executor> {
        let catalog = Arc::new(crate::catalog::Catalog::new());
        let storage: Arc<dyn crate::storage::StorageEngine> =
            Arc::new(crate::storage::MemoryEngine::new());
        let ex = Arc::new(Executor::new(catalog, storage));
        ex.install_self_ref();
        ex
    }

    #[test]
    fn parameter_substitution_escapes_single_quotes() {
        // A value containing a single quote must be escaped to ''
        let result = NucleusHandler::substitute_parameters_raw(
            "SELECT * FROM users WHERE name = $1",
            &["O'Reilly"],
        );
        assert_eq!(
            result, "SELECT * FROM users WHERE name = 'O''Reilly'",
            "Single quotes in parameter values must be doubled"
        );
    }

    #[test]
    fn parameter_substitution_strips_nul_bytes() {
        // NUL bytes in parameter values must be stripped
        let result = NucleusHandler::substitute_parameters_raw(
            "SELECT * FROM t WHERE col = $1",
            &["hello\0world"],
        );
        assert_eq!(
            result, "SELECT * FROM t WHERE col = 'helloworld'",
            "NUL bytes must be removed from parameter values"
        );
    }

    #[test]
    fn parameter_substitution_no_double_substitution() {
        // A parameter value containing $2 must NOT cause the $2 placeholder
        // to be replaced with the first parameter's value (double-substitution attack).
        let result =
            NucleusHandler::substitute_parameters_raw("SELECT $1, $2", &["$2", "real_value"]);
        // $1 should become '$2' (literal) and $2 should become 'real_value'.
        assert_eq!(
            result, "SELECT '$2', 'real_value'",
            "Parameter value containing $2 must not cause double-substitution"
        );
    }

    #[test]
    fn parameter_substitution_replaces_repeated_placeholder() {
        let result = NucleusHandler::substitute_parameters_raw("SELECT $1, $1", &["abc"]);
        assert_eq!(result, "SELECT 'abc', 'abc'");
    }

    #[test]
    fn parameter_substitution_skips_string_literal_placeholder() {
        let result = NucleusHandler::substitute_parameters_raw("SELECT '$1', $1", &["abc"]);
        assert_eq!(result, "SELECT '$1', 'abc'");
    }

    #[test]
    fn parameter_substitution_preserves_backslashes() {
        // PostgreSqlDialect is standard-conforming: '\' is a LITERAL character
        // inside '...', so doubling it (the old behavior this test used to
        // assert) corrupted stored values. Injection safety comes from
        // quote-doubling — a param ending in '\' followed by a quote still
        // cannot escape the literal because the quote itself is doubled.
        let result = NucleusHandler::substitute_parameters_raw("SELECT $1", &["back\\slash"]);
        assert_eq!(
            result, "SELECT 'back\\slash'",
            "Backslashes in parameter values must be preserved literally"
        );
        // Attempted escape-out: backslash + quote → quote is doubled, string
        // stays closed exactly where the substitution closes it.
        let tricky = NucleusHandler::substitute_parameters_raw("SELECT $1", &["a\\', 1); --"]);
        assert_eq!(tricky, "SELECT 'a\\'', 1); --'");
    }

    #[test]
    fn parameter_substitution_preserves_utf8() {
        // The scanner copies SQL bytes through `out.push(bytes[i] as char)`,
        // mojibaking every multi-byte sequence into Latin-1 (the WIR-4 bug
        // family, pg-wire copy). A non-ASCII literal elsewhere in the same
        // statement as a placeholder must survive byte-exact.
        let result = NucleusHandler::substitute_parameters_raw(
            "SELECT 'Zoë' AS a FROM \"Täble\" WHERE note = 'café' AND n = $1 -- héllo",
            &["7"],
        );
        assert_eq!(
            result,
            "SELECT 'Zoë' AS a FROM \"Täble\" WHERE note = 'café' AND n = '7' -- héllo"
        );
        // Multi-byte inside a comment (block-comment copy path).
        let result = NucleusHandler::substitute_parameters_raw("SELECT /* Zoë */ $1", &["x"]);
        assert_eq!(result, "SELECT /* Zoë */ 'x'");
    }

    // ── COPY helper tests ──────────────────────────────────────────────

    #[test]
    fn detect_copy_from_stdin_text_format() {
        let info = detect_copy_from_stdin("COPY my_table FROM STDIN").unwrap();
        assert_eq!(info.table, "my_table");
        assert!(info.columns.is_none());
        assert_eq!(info.delimiter, b'\t');
        assert!(!info.is_csv);
        assert!(!info.has_header);
    }

    #[test]
    fn detect_copy_from_stdin_csv_format() {
        let info = detect_copy_from_stdin(
            "COPY orders (id, amount) FROM STDIN WITH (FORMAT CSV, DELIMITER ',')",
        )
        .unwrap();
        assert_eq!(info.table, "orders");
        assert_eq!(
            info.columns.as_deref(),
            Some(&["id".to_owned(), "amount".to_owned()][..])
        );
        assert_eq!(info.delimiter, b',');
        assert!(info.is_csv);
    }

    #[test]
    fn detect_copy_to_stdout_returns_none() {
        assert!(detect_copy_from_stdin("COPY my_table TO STDOUT").is_none());
    }

    #[test]
    fn detect_copy_select_returns_none() {
        assert!(detect_copy_from_stdin("SELECT 1").is_none());
    }

    #[test]
    fn parse_copy_rows_tab_delimited() {
        let data = b"1\thello\t3.14\n2\tworld\t2.71\n";
        let rows = parse_copy_rows(data, b'\t', false, false).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0].as_deref(), Some("1"));
        assert_eq!(rows[0][1].as_deref(), Some("hello"));
        assert_eq!(rows[1][1].as_deref(), Some("world"));
    }

    #[test]
    fn parse_copy_rows_tab_null_value() {
        let data = b"1\t\\N\t3.14\n";
        let rows = parse_copy_rows(data, b'\t', false, false).unwrap();
        assert_eq!(rows[0][1], None);
        assert_eq!(rows[0][0].as_deref(), Some("1"));
    }

    #[test]
    fn parse_copy_rows_csv() {
        let data = b"1,hello,3.14\n2,world,2.71\n";
        let rows = parse_copy_rows(data, b',', true, false).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0].as_deref(), Some("1"));
        assert_eq!(rows[0][1].as_deref(), Some("hello"));
    }

    #[test]
    fn parse_copy_rows_csv_with_header() {
        let data = b"id,name,val\n1,alice,10\n2,bob,20\n";
        let rows = parse_copy_rows(data, b',', true, true).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][1].as_deref(), Some("alice"));
    }

    #[test]
    fn parse_copy_rows_csv_quoted() {
        let data = b"1,\"hello, world\",3.14\n";
        let rows = parse_copy_rows(data, b',', true, false).unwrap();
        assert_eq!(rows[0][1].as_deref(), Some("hello, world"));
    }

    /// A CSV field may contain a newline inside quotes. Splitting on physical
    /// lines first tore one row into two and destroyed the newline — which also
    /// broke Nucleus's own round trip, since `csv_quote` quotes any field
    /// containing \n on COPY TO.
    #[test]
    fn parse_copy_rows_csv_field_may_contain_a_newline() {
        let data = b"\"line1\nline2\"\n\"ok\"\n";
        let rows = parse_copy_rows(data, b',', true, false).unwrap();
        assert_eq!(rows.len(), 2, "quoted newline split the record");
        assert_eq!(rows[0][0].as_deref(), Some("line1\nline2"));
        assert_eq!(rows[1][0].as_deref(), Some("ok"));
    }

    /// A doubled quote inside a quoted field is an escaped quote, not a
    /// terminator; getting that wrong flips the in-quotes state and the next
    /// newline splits mid-record.
    #[test]
    fn parse_copy_rows_csv_escaped_quote_keeps_record_intact() {
        let data = b"\"say \"\"hi\"\"\nthere\"\n";
        let rows = parse_copy_rows(data, b',', true, false).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_deref(), Some("say \"hi\"\nthere"));
    }

    /// `\.` ends the data in text format. It used to be stored as a row, so
    /// anything streaming raw pg_dump COPY blocks got a garbage row per block.
    #[test]
    fn parse_copy_rows_text_stops_at_end_of_data_marker() {
        let data = b"a\nb\n\\.\n";
        let rows = parse_copy_rows(data, b'\t', false, false).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0].as_deref(), Some("a"));
        assert_eq!(rows[1][0].as_deref(), Some("b"));
    }

    /// Non-UTF-8 input reported `COPY 0` — a clean success for a payload that
    /// was never stored, taking the valid rows around it with it.
    #[test]
    fn parse_copy_rows_rejects_non_utf8_instead_of_reporting_success() {
        let data = b"1\tcaf\xe9\n2\tok\n";
        let err = parse_copy_rows(data, b'\t', false, false).unwrap_err();
        assert!(
            err.contains("UTF8"),
            "expected an encoding error, got: {err}"
        );
    }

    /// Only -1 is the trailer; any other negative count sign-extended into a
    /// near-usize::MAX capacity request and aborted the connection task.
    #[test]
    fn parse_copy_binary_rows_rejects_negative_field_count() {
        let mut data = Vec::new();
        data.extend_from_slice(b"PGCOPY\n\xff\r\n\0"); // 11-byte signature
        data.extend_from_slice(&0i32.to_be_bytes()); // flags
        data.extend_from_slice(&0i32.to_be_bytes()); // header extension length
        data.extend_from_slice(&(-2i16).to_be_bytes()); // invalid field count
        let err = parse_copy_binary_rows(&data, &[crate::types::DataType::Int32]).unwrap_err();
        assert!(
            err.contains("field count"),
            "expected a clean field-count error, got: {err}"
        );
    }

    /// fuzz_wire_protocol: a field length below -1 overflowed `pos + len`
    /// (debug) or wrapped and panicked in the slice (release).
    #[test]
    fn parse_copy_binary_rows_rejects_negative_field_length() {
        for bad_len in [-2i32, i32::MIN] {
            let mut data = Vec::new();
            data.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
            data.extend_from_slice(&0i32.to_be_bytes());
            data.extend_from_slice(&0i32.to_be_bytes());
            data.extend_from_slice(&1i16.to_be_bytes());
            data.extend_from_slice(&bad_len.to_be_bytes());
            data.extend_from_slice(&[0u8; 8]);
            let err = parse_copy_binary_rows(&data, &[crate::types::DataType::Int32]).unwrap_err();
            assert!(err.contains("field length"), "{bad_len}: {err}");
        }
    }

    #[test]
    fn unescape_copy_text_basic() {
        assert_eq!(unescape_copy_text("hello\\tworld"), "hello\tworld");
        assert_eq!(unescape_copy_text("line1\\nline2"), "line1\nline2");
        assert_eq!(unescape_copy_text("back\\\\slash"), "back\\slash");
        assert_eq!(unescape_copy_text("no_escape"), "no_escape");
    }

    // ── Login rate limiter tests ────────────────────────────────────

    #[test]
    fn rate_limiter_allows_initial_attempts() {
        let limiter = LoginRateLimiter::new();
        let ip: IpAddr = "192.168.1.1".parse().unwrap();
        assert!(!limiter.is_locked_out(ip));
    }

    #[test]
    fn rate_limiter_locks_out_after_max_failures() {
        let limiter = LoginRateLimiter::new();
        let ip: IpAddr = "10.0.0.1".parse().unwrap();
        for _ in 0..LoginRateLimiter::MAX_FAILED_ATTEMPTS {
            limiter.record_failure(ip);
        }
        assert!(
            limiter.is_locked_out(ip),
            "should be locked out after max failures"
        );
    }

    #[test]
    fn rate_limiter_does_not_lock_below_threshold() {
        let limiter = LoginRateLimiter::new();
        let ip: IpAddr = "10.0.0.2".parse().unwrap();
        for _ in 0..(LoginRateLimiter::MAX_FAILED_ATTEMPTS - 1) {
            limiter.record_failure(ip);
        }
        assert!(
            !limiter.is_locked_out(ip),
            "should not lock out below threshold"
        );
    }

    #[test]
    fn rate_limiter_clear_resets() {
        let limiter = LoginRateLimiter::new();
        let ip: IpAddr = "10.0.0.3".parse().unwrap();
        for _ in 0..LoginRateLimiter::MAX_FAILED_ATTEMPTS {
            limiter.record_failure(ip);
        }
        assert!(limiter.is_locked_out(ip));
        limiter.clear(ip);
        assert!(
            !limiter.is_locked_out(ip),
            "should not be locked out after clear"
        );
    }

    #[test]
    fn rate_limiter_different_ips_independent() {
        let limiter = LoginRateLimiter::new();
        let ip_a: IpAddr = "10.0.0.4".parse().unwrap();
        let ip_b: IpAddr = "10.0.0.5".parse().unwrap();
        for _ in 0..LoginRateLimiter::MAX_FAILED_ATTEMPTS {
            limiter.record_failure(ip_a);
        }
        assert!(limiter.is_locked_out(ip_a));
        assert!(
            !limiter.is_locked_out(ip_b),
            "unrelated IP should not be locked out"
        );
    }

    // ── Notification Registry tests ─────────────────────────────────

    #[test]
    fn notification_registry_listen_and_notify() {
        let registry = NotificationRegistry::new(16);
        let mut rx = registry.listen("test_channel");
        let count = registry.notify(1, "test_channel", "hello");
        assert_eq!(count, 1);
        let notif = rx.try_recv().unwrap();
        assert_eq!(notif.channel, "test_channel");
        assert_eq!(notif.payload, "hello");
        assert_eq!(notif.pid, 1);
    }

    #[test]
    fn notification_registry_multiple_listeners() {
        let registry = NotificationRegistry::new(16);
        let mut rx1 = registry.listen("events");
        let mut rx2 = registry.listen("events");
        let count = registry.notify(1, "events", "data");
        assert_eq!(count, 2);
        assert_eq!(rx1.try_recv().unwrap().payload, "data");
        assert_eq!(rx2.try_recv().unwrap().payload, "data");
    }

    #[test]
    fn notification_registry_no_listeners() {
        let registry = NotificationRegistry::new(16);
        let count = registry.notify(1, "nobody_listens", "hello");
        assert_eq!(count, 0);
    }

    #[test]
    fn notification_registry_remove_empty_channel() {
        let registry = NotificationRegistry::new(16);
        let rx = registry.listen("temp");
        assert!(registry.channels.contains_key("temp"));
        drop(rx);
        registry.remove_channel_if_empty("temp");
        assert!(!registry.channels.contains_key("temp"));
    }

    #[test]
    fn notification_registry_channel_isolation() {
        let registry = NotificationRegistry::new(16);
        let mut rx_a = registry.listen("chan_a");
        let _rx_b = registry.listen("chan_b");
        registry.notify(1, "chan_a", "only_a");
        assert_eq!(rx_a.try_recv().unwrap().payload, "only_a");
    }

    // ── LISTEN/NOTIFY handler integration tests ─────────────────────

    #[test]
    fn handler_listen_registers_channel() {
        let handler = NucleusHandler::new(make_executor());
        handler.handle_listen("peer1", "my_channel").unwrap();
        let state = handler.notify_state.lock();
        let conn = state.get("peer1").unwrap();
        assert!(conn.receivers.contains_key("my_channel"));
    }

    #[test]
    fn handler_unlisten_removes_channel() {
        let handler = NucleusHandler::new(make_executor());
        handler.handle_listen("peer1", "ch1").unwrap();
        handler.handle_listen("peer1", "ch2").unwrap();
        handler.handle_unlisten("peer1", "ch1");
        let state = handler.notify_state.lock();
        let conn = state.get("peer1").unwrap();
        assert!(!conn.receivers.contains_key("ch1"));
        assert!(conn.receivers.contains_key("ch2"));
    }

    #[test]
    fn handler_unlisten_star_removes_all() {
        let handler = NucleusHandler::new(make_executor());
        handler.handle_listen("peer1", "ch1").unwrap();
        handler.handle_listen("peer1", "ch2").unwrap();
        handler.handle_listen("peer1", "ch3").unwrap();
        handler.handle_unlisten("peer1", "*");
        let state = handler.notify_state.lock();
        let conn = state.get("peer1").unwrap();
        assert!(conn.receivers.is_empty());
    }

    #[test]
    fn handler_notify_returns_listener_count() {
        let handler = NucleusHandler::new(make_executor());
        handler.handle_listen("peer1", "events").unwrap();
        handler.handle_listen("peer2", "events").unwrap();
        let count = handler.handle_notify("peer1", "events", "test");
        // At least 2 listeners registered (our 2 handle_listen calls).
        assert!(count >= 2);
    }

    /// S31-02: the receiver stored at LISTEN time is the one that must carry
    /// the notification. The old code stored a receiver it never read and made
    /// a *fresh* one at flush time — `subscribe()` starts at the channel tail,
    /// so that receiver was always Empty and nothing was ever delivered.
    #[test]
    fn handler_stored_receiver_sees_notification_sent_after_listen() {
        let handler = NucleusHandler::new(make_executor());
        handler.handle_listen("peer1", "events").unwrap();
        // Sent by a different connection, after the LISTEN.
        assert!(handler.handle_notify("peer2", "events", "hello") >= 1);

        let mut state = handler.notify_state.lock();
        let conn = state.get_mut("peer1").unwrap();
        let rx = conn.receivers.get_mut("events").unwrap();
        let notif = rx
            .try_recv()
            .expect("the LISTEN-time receiver must hold the notification");
        assert_eq!(notif.channel, "events");
        assert_eq!(notif.payload, "hello");
        // Exactly one, and no duplicate delivery.
        assert!(rx.try_recv().is_err());
    }

    /// A repeated LISTEN on an already-listened channel must not re-subscribe:
    /// that would drop everything already queued for the connection.
    #[test]
    fn handler_repeat_listen_does_not_discard_queued_notifications() {
        let handler = NucleusHandler::new(make_executor());
        handler.handle_listen("peer1", "events").unwrap();
        handler.handle_notify("peer2", "events", "first");
        handler.handle_listen("peer1", "events").unwrap();

        let mut state = handler.notify_state.lock();
        let conn = state.get_mut("peer1").unwrap();
        let rx = conn.receivers.get_mut("events").unwrap();
        assert_eq!(rx.try_recv().unwrap().payload, "first");
    }

    /// A notification sent before LISTEN must not be delivered — the receiver
    /// starts at the tail, matching PostgreSQL, which only delivers what is
    /// sent after the LISTEN commits.
    #[test]
    fn handler_notification_sent_before_listen_is_not_delivered() {
        let handler = NucleusHandler::new(make_executor());
        handler.handle_listen("other", "events").unwrap();
        handler.handle_notify("peer2", "events", "too_early");
        handler.handle_listen("peer1", "events").unwrap();

        let mut state = handler.notify_state.lock();
        let conn = state.get_mut("peer1").unwrap();
        let rx = conn.receivers.get_mut("events").unwrap();
        assert!(rx.try_recv().is_err());
    }

    /// A listener that overruns the per-channel broadcast buffer must resume
    /// from the oldest message still held rather than losing the channel.
    #[test]
    fn handler_lagged_listener_keeps_draining() {
        let registry = NotificationRegistry::new(4);
        let mut rx = registry.listen("events");
        for i in 0..8 {
            registry.notify(1, "events", &format!("m{i}"));
        }
        // First try_recv reports the overrun...
        let skipped = match rx.try_recv() {
            Err(broadcast::error::TryRecvError::Lagged(n)) => n,
            other => panic!("expected Lagged, got {other:?}"),
        };
        assert_eq!(skipped, 4);
        // ...and the receiver still yields the messages that survived.
        let mut got = Vec::new();
        while let Ok(n) = rx.try_recv() {
            got.push(n.payload);
        }
        assert_eq!(got, vec!["m4", "m5", "m6", "m7"]);
    }

    #[tokio::test]
    async fn backend_cancel_wakes_wait_and_fences_single_poll_completion() {
        let executor = make_executor();
        let handler = NucleusHandler::new(executor.clone());
        let id = executor.create_session();
        let (_, notify) = executor.register_session_backend(id).unwrap();
        handler.cancel_notifies.write().insert(id, notify);
        executor.request_session_cancel(id);
        let blocked = handler
            .run_with_session_limits(id, std::future::pending())
            .await;
        assert!(
            blocked.is_err(),
            "shared signal must interrupt a pending executor future"
        );
        executor.clear_session_cancel(id);
        let completed = handler
            .run_with_session_limits(id, async {
                executor.request_session_cancel(id);
                Ok(Vec::new())
            })
            .await;
        assert!(
            completed.is_err(),
            "cancel during the winning execution poll must fence rows"
        );
        executor.clear_session_cancel(id);
        assert!(
            handler
                .run_with_session_limits(id, async { Ok(Vec::new()) })
                .await
                .is_ok()
        );
    }

    #[test]
    fn handler_connection_pid_is_stable() {
        let handler = NucleusHandler::new(make_executor());
        let pid1 = handler.connection_pid("peer_x");
        let pid2 = handler.connection_pid("peer_x");
        assert_eq!(pid1, pid2, "same peer should get same pid");
    }

    #[test]
    fn handler_connection_pid_differs_per_peer() {
        let handler = NucleusHandler::new(make_executor());
        let pid1 = handler.connection_pid("peer_a");
        let pid2 = handler.connection_pid("peer_b");
        assert_ne!(pid1, pid2, "different peers should get different pids");
    }

    #[test]
    fn handler_cleanup_removes_notify_state() {
        let handler = NucleusHandler::new(make_executor());
        handler.handle_listen("peer1", "ch").unwrap();
        handler.cleanup_session("peer1");
        assert!(!handler.notify_state.lock().contains_key("peer1"));
        assert!(!handler.connection_pids.read().contains_key("peer1"));
    }

    // ── Large Objects API tests ─────────────────────────────────────

    /// Extract the single Int32 out of an `lo_*` result.
    fn lo_int(result: ExecResult) -> i32 {
        match result {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(v) => v,
                ref other => panic!("expected Int32, got {other:?}"),
            },
            _ => panic!("expected Select result"),
        }
    }

    /// NU-102: `lo_creat` must never hand back an OID that already has an
    /// object, and must never write over one.
    ///
    /// The allocator was a process-global `static AtomicU32` seeded at
    /// 100_000, so every restart began re-issuing OIDs that existed on disk —
    /// and creation wrote an empty blob at the OID it chose without looking.
    /// Measured on a real server before the fix: create 100000, write
    /// "PAYLOAD", restart, read it back fine, `lo_creat` returns 100000
    /// again, payload gone. Deterministic, not a race, and it destroyed the
    /// OLDEST object every time.
    ///
    /// A fresh handler over a store that already holds `_lo/100000` is
    /// exactly the state a restart produces.
    #[test]
    fn lo_creat_never_overwrites_an_existing_object() {
        let executor = make_executor();
        executor.blob_store_put(&lo_blob_key(FIRST_LO_OID), b"PAYLOAD", None);
        executor.blob_store_put(&lo_blob_key(FIRST_LO_OID + 1), b"SECOND", None);

        let handler = NucleusHandler::new(executor.clone());
        let oid = lo_int(handler.lo_creat("peer1")) as u32;

        assert!(
            oid > FIRST_LO_OID + 1,
            "lo_creat returned {oid}, which already holds an object"
        );
        assert_eq!(
            executor
                .blob_store_get(&lo_blob_key(FIRST_LO_OID))
                .as_deref(),
            Some(&b"PAYLOAD"[..]),
            "creation destroyed an existing large object"
        );
        assert_eq!(
            executor
                .blob_store_get(&lo_blob_key(FIRST_LO_OID + 1))
                .as_deref(),
            Some(&b"SECOND"[..]),
        );
    }

    /// Two handlers over one store — the shape a second connection or a
    /// second server instance produces — must not collide either. The old
    /// counter was global, so this passed for the wrong reason; now the store
    /// is the authority and the counter is only a hint.
    #[test]
    fn lo_creat_across_handlers_allocates_distinct_oids() {
        let executor = make_executor();
        let a = NucleusHandler::new(executor.clone());
        let b = NucleusHandler::new(executor.clone());
        let first = lo_int(a.lo_creat("peer1")) as u32;
        let second = lo_int(b.lo_creat("peer2")) as u32;
        assert_ne!(first, second, "two handlers agreed on one OID");
    }

    /// NU-103: an unreadable object must not read back as an empty one.
    ///
    /// `blob_store_get_range(...).unwrap_or_default()` reported a missing or
    /// failed read to the client as a successful zero-length read, which is
    /// indistinguishable from reaching the end of the object.
    #[test]
    fn lo_read_reports_a_missing_object_rather_than_empty_bytes() {
        let executor = make_executor();
        let handler = NucleusHandler::new(executor.clone());
        let oid = lo_int(handler.lo_creat("peer1")) as u32;
        let fd = lo_int(handler.lo_open("peer1", oid, INV_READ | INV_WRITE).unwrap());
        assert!(fd > 0);

        // The object disappears underneath an open descriptor.
        executor.blob_store_delete(&lo_blob_key(oid));

        match handler.lo_read("peer1", fd, 100) {
            ExecResult::Select { rows, .. } => assert_eq!(
                rows[0][0],
                Value::Null,
                "a vanished object read back as a successful empty read"
            ),
            _ => panic!("expected Select result"),
        }
    }

    /// NU-103, the data-loss half: a write must never rebuild an object from
    /// an empty vector.
    ///
    /// `blob_store_get(...).unwrap_or_default()` meant a failed read turned
    /// the next write into "replace the whole object with just this range",
    /// and the client was told the write succeeded.
    #[test]
    fn lo_write_refuses_when_the_object_cannot_be_read() {
        let executor = make_executor();
        let handler = NucleusHandler::new(executor.clone());
        let oid = lo_int(handler.lo_creat("peer1")) as u32;
        let fd = lo_int(handler.lo_open("peer1", oid, INV_READ | INV_WRITE).unwrap());
        executor.blob_store_delete(&lo_blob_key(oid));

        assert_eq!(
            lo_int(handler.lo_write("peer1", fd, b"partial")),
            -1,
            "write reported success against an unreadable object"
        );
        assert!(
            executor.blob_store_get(&lo_blob_key(oid)).is_none(),
            "the refused write resurrected the object as a truncated one"
        );
    }

    /// The ordinary path still works: writes land, reads return them, and the
    /// descriptor offset advances. Without this the three tests above could
    /// all pass against an implementation that refuses everything.
    #[test]
    fn lo_write_then_read_roundtrips() {
        let executor = make_executor();
        let handler = NucleusHandler::new(executor.clone());
        let oid = lo_int(handler.lo_creat("peer1")) as u32;
        let fd = lo_int(handler.lo_open("peer1", oid, INV_READ | INV_WRITE).unwrap());
        assert_eq!(lo_int(handler.lo_write("peer1", fd, b"PAYLOAD")), 7);

        let read_fd = lo_int(handler.lo_open("peer1", oid, INV_READ).unwrap());
        match handler.lo_read("peer1", read_fd, 100) {
            ExecResult::Select { rows, .. } => {
                assert_eq!(rows[0][0], Value::Bytea(b"PAYLOAD".to_vec()))
            }
            _ => panic!("expected Select result"),
        }
    }

    #[test]
    fn lo_creat_returns_oid() {
        let handler = NucleusHandler::new(make_executor());
        let result = handler.lo_creat("peer1");
        match result {
            ExecResult::Select { columns, rows } => {
                assert_eq!(columns[0].0, "lo_creat");
                assert!(rows.len() == 1);
                match &rows[0][0] {
                    Value::Int32(oid) => assert!(*oid > 0),
                    _ => panic!("expected Int32 OID"),
                }
            }
            _ => panic!("expected Select result"),
        }
    }

    #[test]
    fn lo_open_close_roundtrip() {
        let handler = NucleusHandler::new(make_executor());
        // Create a large object first.
        let oid = match handler.lo_creat("peer1") {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(oid) => oid as u32,
                _ => panic!("expected oid"),
            },
            _ => panic!("expected select"),
        };
        // Open it.
        let fd = match handler.lo_open("peer1", oid, INV_READ | INV_WRITE).unwrap() {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(fd) => fd,
                _ => panic!("expected fd"),
            },
            _ => panic!("expected select"),
        };
        assert!(fd > 0);
        // Close it.
        let closed = match handler.lo_close("peer1", fd) {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(v) => v,
                _ => panic!("expected int"),
            },
            _ => panic!("expected select"),
        };
        assert_eq!(closed, 0);
    }

    #[test]
    fn lo_write_and_read() {
        let handler = NucleusHandler::new(make_executor());
        let oid = match handler.lo_creat("peer1") {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(oid) => oid as u32,
                _ => panic!("expected oid"),
            },
            _ => panic!("expected select"),
        };
        let fd = match handler.lo_open("peer1", oid, INV_READ | INV_WRITE).unwrap() {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(fd) => fd,
                _ => panic!("expected fd"),
            },
            _ => panic!("expected select"),
        };
        // Write data.
        let written = match handler.lo_write("peer1", fd, b"hello world") {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(n) => n,
                _ => panic!("expected int"),
            },
            _ => panic!("expected select"),
        };
        assert_eq!(written, 11);

        // Close and reopen to reset offset.
        handler.lo_close("peer1", fd);
        let fd2 = match handler.lo_open("peer1", oid, INV_READ).unwrap() {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(fd) => fd,
                _ => panic!("expected fd"),
            },
            _ => panic!("expected select"),
        };
        // Read back.
        let data = match handler.lo_read("peer1", fd2, 11) {
            ExecResult::Select { rows, .. } => match &rows[0][0] {
                Value::Bytea(b) => b.clone(),
                _ => panic!("expected bytea"),
            },
            _ => panic!("expected select"),
        };
        assert_eq!(data, b"hello world");
    }

    #[test]
    fn lo_unlink_deletes_object() {
        let handler = NucleusHandler::new(make_executor());
        let oid = match handler.lo_creat("peer1") {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(oid) => oid as u32,
                _ => panic!("expected oid"),
            },
            _ => panic!("expected select"),
        };
        // Unlink.
        let result = match handler.lo_unlink(oid) {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(v) => v,
                _ => panic!("expected int"),
            },
            _ => panic!("expected select"),
        };
        assert_eq!(result, 0);
        // Opening it should fail now.
        let fd = match handler.lo_open("peer1", oid, INV_READ).unwrap() {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(fd) => fd,
                _ => panic!("expected fd"),
            },
            _ => panic!("expected select"),
        };
        assert_eq!(fd, -1, "open after unlink should return -1");
    }

    #[test]
    fn lo_read_without_read_permission() {
        let handler = NucleusHandler::new(make_executor());
        let oid = match handler.lo_creat("peer1") {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(oid) => oid as u32,
                _ => panic!("expected oid"),
            },
            _ => panic!("expected select"),
        };
        // Open write-only.
        let fd = match handler.lo_open("peer1", oid, INV_WRITE).unwrap() {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(fd) => fd,
                _ => panic!("expected fd"),
            },
            _ => panic!("expected select"),
        };
        // Read should return null (no read permission).
        match handler.lo_read("peer1", fd, 10) {
            ExecResult::Select { rows, .. } => {
                assert_eq!(rows[0][0], Value::Null);
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn lo_open_nonexistent_returns_minus_one() {
        let handler = NucleusHandler::new(make_executor());
        let fd = match handler.lo_open("peer1", 999_999, INV_READ).unwrap() {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(fd) => fd,
                _ => panic!("expected fd"),
            },
            _ => panic!("expected select"),
        };
        assert_eq!(fd, -1);
    }

    // ── Large Objects SQL interception tests ─────────────────────────

    #[test]
    fn try_handle_lo_creat() {
        let handler = NucleusHandler::new(make_executor());
        let result = handler.try_handle_large_object("peer1", "SELECT lo_creat(-1)");
        assert!(result.is_some());
        match result.unwrap().unwrap() {
            ExecResult::Select { columns, rows } => {
                assert_eq!(columns[0].0, "lo_creat");
                assert!(rows.len() == 1);
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn try_handle_lo_non_matching() {
        let handler = NucleusHandler::new(make_executor());
        assert!(
            handler
                .try_handle_large_object("peer1", "SELECT 1")
                .is_none()
        );
        assert!(
            handler
                .try_handle_large_object("peer1", "INSERT INTO t VALUES (1)")
                .is_none()
        );
        assert!(
            handler
                .try_handle_large_object("peer1", "SELECT lower('X')")
                .is_none()
        );
    }

    #[test]
    fn handler_cleanup_removes_lo_state() {
        let handler = NucleusHandler::new(make_executor());
        let oid = match handler.lo_creat("peer1") {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(oid) => oid as u32,
                _ => panic!("expected oid"),
            },
            _ => panic!("expected select"),
        };
        handler.lo_open("peer1", oid, INV_READ).unwrap();
        assert!(handler.lo_state.lock().contains_key("peer1"));
        handler.cleanup_session("peer1");
        assert!(!handler.lo_state.lock().contains_key("peer1"));
    }

    // ── lo_blob_key formatting ──────────────────────────────────────

    #[test]
    fn lo_blob_key_format() {
        assert_eq!(lo_blob_key(12345), "_lo/12345");
        assert_eq!(lo_blob_key(0), "_lo/0");
    }

    // ── Per-session resource caps (memory-bounding pass) ────────────────
    //
    // Each cap exists because the structure beneath it grew per protocol
    // action with no bound until disconnect. The tests churn each surface
    // PAST its cap and assert the refusal plus the map staying at the bound,
    // with controls for the "release makes room" half.

    /// A minimal in-memory pgwire client: real `MemPortalStore` (the exact
    /// unbounded structure the caps defend), a socket address, a message
    /// sink. Implements just enough of the pgwire traits for the
    /// `on_parse`/`on_bind`/`on_close` overrides to run against it.
    use std::pin::Pin;
    use std::task::{Context, Poll};

    struct MockExtendedClient {
        addr: std::net::SocketAddr,
        store: pgwire::api::store::MemPortalStore<ParsedStatement>,
        sent: parking_lot::Mutex<Vec<String>>,
    }

    impl MockExtendedClient {
        fn new() -> Self {
            Self {
                addr: "127.0.0.1:55555".parse().unwrap(),
                store: pgwire::api::store::MemPortalStore::new(),
                sent: parking_lot::Mutex::new(Vec::new()),
            }
        }
    }

    impl ClientInfo for MockExtendedClient {
        fn socket_addr(&self) -> std::net::SocketAddr {
            self.addr
        }
        fn is_secure(&self) -> bool {
            false
        }
        fn protocol_version(&self) -> pgwire::messages::ProtocolVersion {
            pgwire::messages::ProtocolVersion::PROTOCOL3_0
        }
        fn set_protocol_version(&mut self, _: pgwire::messages::ProtocolVersion) {}
        fn pid_and_secret_key(&self) -> (i32, SecretKey) {
            (0, SecretKey::I32(0))
        }
        fn set_pid_and_secret_key(&mut self, _: i32, _: SecretKey) {}
        fn state(&self) -> PgWireConnectionState {
            PgWireConnectionState::ReadyForQuery
        }
        fn set_state(&mut self, _: PgWireConnectionState) {}
        fn transaction_status(&self) -> pgwire::messages::response::TransactionStatus {
            pgwire::messages::response::TransactionStatus::Idle
        }
        fn set_transaction_status(&mut self, _: pgwire::messages::response::TransactionStatus) {}
        fn metadata(&self) -> &HashMap<String, String> {
            static EMPTY: std::sync::OnceLock<HashMap<String, String>> = std::sync::OnceLock::new();
            EMPTY.get_or_init(HashMap::new)
        }
        fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
            unreachable!("extended-query caps do not touch metadata")
        }
        fn sni_server_name(&self) -> Option<&str> {
            None
        }
        fn client_certificates<'a>(
            &self,
        ) -> Option<&[pgwire::tokio::tokio_rustls::rustls::pki_types::CertificateDer<'a>]> {
            None
        }
    }

    impl ClientPortalStore for MockExtendedClient {
        type PortalStore = pgwire::api::store::MemPortalStore<ParsedStatement>;
        fn portal_store(&self) -> &Self::PortalStore {
            &self.store
        }
    }

    impl Sink<PgWireBackendMessage> for MockExtendedClient {
        type Error = std::io::Error;
        fn poll_ready(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Result<(), std::io::Error>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(
            self: Pin<&mut Self>,
            item: PgWireBackendMessage,
        ) -> Result<(), std::io::Error> {
            let name = match item {
                PgWireBackendMessage::ParseComplete(_) => "ParseComplete",
                PgWireBackendMessage::BindComplete(_) => "BindComplete",
                PgWireBackendMessage::CloseComplete(_) => "CloseComplete",
                PgWireBackendMessage::ErrorResponse(e) => {
                    let code = e
                        .fields
                        .iter()
                        .find(|(k, _)| *k == b'C')
                        .map(|(_, v)| v.clone())
                        .unwrap_or_default();
                    self.sent.lock().push(format!("Error:{code}"));
                    return Ok(());
                }
                other => {
                    self.sent
                        .lock()
                        .push(std::format!("{:?}", std::mem::discriminant(&other)));
                    return Ok(());
                }
            };
            self.sent.lock().push(name.to_string());
            Ok(())
        }
        fn poll_flush(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Result<(), std::io::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Result<(), std::io::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    fn capped_handler() -> NucleusHandler {
        NucleusHandler::new(make_executor()).with_wire_limits(WireLimits {
            max_prepared_statements_per_session: 4,
            max_portals_per_session: 3,
            max_listen_channels_per_session: 3,
            max_large_objects_per_session: 3,
            max_auth_failure_entries: 8,
        })
    }

    fn parse_msg(name: &str, sql: &str) -> Parse {
        Parse::new(Some(name.to_string()), sql.to_string(), vec![])
    }

    /// Named statements are refused past the cap, re-Parse of an existing
    /// name is free, and Close makes room — the counts track the store, not
    /// some lifetime total.
    #[tokio::test]
    async fn named_statement_churn_is_bounded() {
        let handler = capped_handler();
        let mut client = MockExtendedClient::new();
        for i in 0..4 {
            handler
                .on_parse(&mut client, parse_msg(&format!("s{i}"), "SELECT 1"))
                .await
                .expect("within the cap");
        }
        let err = handler
            .on_parse(&mut client, parse_msg("s4", "SELECT 1"))
            .await
            .expect_err("the 5th distinct name must be refused");
        match &err {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "54000", "got: {info}");
                assert!(info.message.contains("too_many_prepared_statements"));
            }
            other => panic!("expected UserError, got {other:?}"),
        }
        assert_eq!(
            handler
                .extended_query_counts
                .lock()
                .get("127.0.0.1:55555")
                .map(|c| c.statements),
            Some(4),
            "the count must sit at the cap, not past it"
        );
        // Control: re-Parsing an EXISTING name replaces in place — no growth,
        // no refusal.
        handler
            .on_parse(&mut client, parse_msg("s0", "SELECT 2"))
            .await
            .expect("replacing an existing name is not growth");
        // Control: Close one → room again.
        handler
            .on_close(
                &mut client,
                Close::new(TARGET_TYPE_BYTE_STATEMENT, Some("s0".to_string())),
            )
            .await
            .unwrap();
        handler
            .on_parse(&mut client, parse_msg("s5", "SELECT 1"))
            .await
            .expect("Close must make room");
        // Disconnect hygiene: teardown clears the counters.
        handler.cleanup_session("127.0.0.1:55555");
        assert!(handler.extended_query_counts.lock().is_empty());
    }

    /// Named portals are refused past their own cap. The unnamed statement is
    /// Bind-able without counting.
    #[tokio::test]
    async fn named_portal_churn_is_bounded() {
        let handler = capped_handler();
        let mut client = MockExtendedClient::new();
        handler
            .on_parse(&mut client, parse_msg("s", "SELECT 1"))
            .await
            .unwrap();
        for i in 0..3 {
            handler
                .on_bind(
                    &mut client,
                    Bind::new(
                        Some(format!("p{i}")),
                        Some("s".to_string()),
                        vec![],
                        vec![],
                        vec![],
                    ),
                )
                .await
                .expect("within the cap");
        }
        let err = handler
            .on_bind(
                &mut client,
                Bind::new(
                    Some("p3".to_string()),
                    Some("s".to_string()),
                    vec![],
                    vec![],
                    vec![],
                ),
            )
            .await
            .expect_err("the 4th distinct portal must be refused");
        match &err {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "54000");
                assert!(info.message.contains("too_many_portals"));
            }
            other => panic!("expected UserError, got {other:?}"),
        }
        // Control: the unnamed portal is self-replacing and never counted.
        handler
            .on_bind(
                &mut client,
                Bind::new(None, Some("s".to_string()), vec![], vec![], vec![]),
            )
            .await
            .expect("the unnamed portal is not counted");
        assert_eq!(
            handler
                .extended_query_counts
                .lock()
                .get("127.0.0.1:55555")
                .map(|c| c.portals),
            Some(3)
        );
    }

    /// LISTEN channels per connection are capped: each holds a broadcast
    /// buffer, so this is a memory bound, not a bookkeeping nicety. Re-LISTEN
    /// of a held channel is free; UNLISTEN makes room; teardown clears both
    /// the per-connection state and the registry channel.
    #[test]
    fn listen_channel_churn_is_bounded() {
        let handler = capped_handler();
        for i in 0..3 {
            handler
                .handle_listen("peer1", &format!("ch{i}"))
                .expect("within the cap");
        }
        let err = handler
            .handle_listen("peer1", "ch3")
            .expect_err("the 4th distinct channel must be refused");
        assert!(
            err.to_string().contains("too_many_listen_channels"),
            "got: {err}"
        );
        // Control: repeating a held channel is not growth.
        handler.handle_listen("peer1", "ch0").unwrap();
        // Control: UNLISTEN makes room.
        handler.handle_unlisten("peer1", "ch0");
        handler.handle_listen("peer1", "ch3").unwrap();
        // And the receivers map sits at the cap, not past it.
        assert_eq!(
            handler
                .notify_state
                .lock()
                .get("peer1")
                .map(|s| s.receivers.len()),
            Some(3)
        );
        // Teardown: connection state AND registry channels both clear.
        handler.cleanup_session("peer1");
        assert!(handler.notify_state.lock().is_empty());
        assert_eq!(handler.notification_registry.channels.len(), 0);
    }

    /// Large-object descriptors per connection are capped; lo_close frees a
    /// slot; teardown clears the map.
    #[test]
    fn large_object_open_churn_is_bounded() {
        let handler = capped_handler();
        let oid = match handler.lo_creat("peer1") {
            ExecResult::Select { rows, .. } => match rows[0][0] {
                Value::Int32(oid) => oid as u32,
                _ => panic!("expected oid"),
            },
            _ => panic!("expected select"),
        };
        let mut fds = Vec::new();
        for _ in 0..3 {
            let fd = match handler.lo_open("peer1", oid, INV_READ).unwrap() {
                ExecResult::Select { rows, .. } => match rows[0][0] {
                    Value::Int32(fd) => fd,
                    _ => panic!("expected fd"),
                },
                _ => panic!("expected select"),
            };
            fds.push(fd);
        }
        let err = handler
            .lo_open("peer1", oid, INV_READ)
            .expect_err("the 4th open descriptor must be refused");
        assert!(
            err.to_string().contains("too_many_large_objects"),
            "got: {err}"
        );
        // Control: closing one frees exactly one slot.
        handler.lo_close("peer1", fds[0]);
        handler.lo_open("peer1", oid, INV_READ).unwrap();
        // At the bound, not past it.
        assert_eq!(
            handler
                .lo_state
                .lock()
                .get("peer1")
                .map(|s| s.descriptors.len()),
            Some(3)
        );
        handler.cleanup_session("peer1");
        assert!(handler.lo_state.lock().is_empty());
    }

    /// The failed-auth table is bounded across distinct source IPs — an
    /// IPv6-range scanner must not grow it forever. At capacity it keeps the
    /// entries that matter (recent failures) and sheds the stalest.
    #[test]
    fn auth_failure_table_is_bounded_across_distinct_ips() {
        let handler = capped_handler();
        let limiter = &handler.login_rate_limiter;
        for i in 0..20u32 {
            let ip: IpAddr = format!("2001:db8::{i}").parse().unwrap();
            limiter.record_failure(ip);
        }
        assert_eq!(limiter.len(), 8, "the table must sit at its capacity");
        // A recent heavy failure still locks out: fill from one IP after the
        // table is full — the prune path must keep it honest.
        let attacker: IpAddr = "198.51.100.7".parse().unwrap();
        for _ in 0..5 {
            limiter.record_failure(attacker);
        }
        assert!(limiter.is_locked_out(attacker));
        limiter.clear(attacker);
        assert!(!limiter.is_locked_out(attacker));
    }

    // ── Describe must not execute side-effecting scalar functions ──

    #[test]
    fn describe_static_fields_covers_mutating_fns() {
        // Bound-parameter shape (statement describe) and substituted
        // literals (portal describe) both resolve statically.
        for sql in [
            "SELECT KV_SETNX($1, $2, 30)",
            "SELECT KV_SETNX('k', 'v', 30)",
            "SELECT kv_setnx('k', 'v')",
        ] {
            let fields = describe_static_fields(sql, None).expect("static describe");
            assert_eq!(fields.len(), 1);
            assert_eq!(fields[0].name(), "kv_setnx");
            assert_eq!(*fields[0].datatype(), Type::BOOL);
        }

        let fields = describe_static_fields("SELECT DOC_INSERT($1)", None).unwrap();
        assert_eq!(*fields[0].datatype(), Type::INT8);
        let fields = describe_static_fields("SELECT STREAM_XADD($1, $2, $3)", None).unwrap();
        assert_eq!(*fields[0].datatype(), Type::TEXT);
        let fields = describe_static_fields("SELECT KV_CDEL($1, $2) AS released", None).unwrap();
        assert_eq!(fields[0].name(), "released");
        assert_eq!(*fields[0].datatype(), Type::BOOL);
    }

    #[test]
    fn describe_static_fields_ignores_pure_queries() {
        // Pure reads keep the probe-execution path (None).
        assert!(describe_static_fields("SELECT KV_GET($1)", None).is_none());
        assert!(describe_static_fields("SELECT * FROM users WHERE id = 1", None).is_none());
        assert!(describe_static_fields("SELECT UPPER('a'), STREAM_XLEN('s')", None).is_none());
    }

    #[test]
    fn describe_static_fields_never_falls_through_on_odd_shapes() {
        // Unparseable or non-plain-select statements containing a mutating
        // call still get a static answer — execution is never the fallback.
        let fields = describe_static_fields("SELECT KV_SETNX('k', 'v', 30) UNION SELECT 1", None);
        assert!(fields.is_some());
    }

    // ── A failing side-effecting function evaluates exactly once ──
    //
    // HANDOFF §4a-quinquies: a failing `SELECT STREAM_XADD(...)` over pgwire
    // evaluated TWICE inside one statement — two WAL-refusal ERROR lines with
    // sequence ids `-0` then `-1` — and the client saw only the second
    // evaluation's error. Root cause: `eval_const_expr`'s Function arm ran
    // `eval_row_expr(..).or_else(|_| eval_scalar_fn(..))`, and since
    // eval_row_expr's Function arm delegates straight to eval_scalar_fn for
    // every non-aggregate name, the retry re-ran the same function with the
    // first error discarded (src/executor/expr.rs).
    //
    // The I/O fault is armed once per process into a OnceLock, so the
    // arm-and-drive runs in a child of this test binary (the same pattern as
    // tests/kv_wal_append_failure.rs). The child starts a REAL pgwire server
    // on a loopback port and speaks both query protocols with a hand-rolled
    // client — the defect is client-visible only over the wire.
    //
    // NUCLEUS_IOFAULT_SKIP=1: the first XADD passes (proving the fault was
    // armed), every later one fails. Exactly-one-evaluation is asserted two
    // ways per protocol: the client sees exactly one ErrorResponse, and the
    // entry id it names ends in `-0` — a reported `-1` can only mean an
    // earlier, swallowed evaluation already consumed `-0` in the same
    // millisecond.

    mod single_eval_pgwire {
        pub(crate) struct PgMessage {
            pub(crate) tag: u8,
            pub(crate) payload: Vec<u8>,
        }

        pub(crate) async fn read_message(stream: &mut tokio::net::TcpStream) -> Option<PgMessage> {
            use tokio::io::AsyncReadExt;
            let mut hdr = [0u8; 5];
            stream.read_exact(&mut hdr).await.ok()?;
            let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
            let mut payload = vec![0u8; len.saturating_sub(4)];
            stream.read_exact(&mut payload).await.ok()?;
            Some(PgMessage {
                tag: hdr[0],
                payload,
            })
        }

        pub(crate) async fn send_message(stream: &mut tokio::net::TcpStream, tag: u8, body: &[u8]) {
            use tokio::io::AsyncWriteExt;
            let len = (body.len() + 4) as i32;
            let mut buf = Vec::with_capacity(body.len() + 5);
            buf.push(tag);
            buf.extend_from_slice(&len.to_be_bytes());
            buf.extend_from_slice(body);
            stream.write_all(&buf).await.unwrap();
        }

        /// The 'M' field of an ErrorResponse.
        pub(crate) fn error_message(payload: &[u8]) -> String {
            let mut i = 0;
            while i < payload.len() && payload[i] != 0 {
                let code = payload[i];
                let start = i + 1;
                let end = payload[start..]
                    .iter()
                    .position(|&b| b == 0)
                    .map(|p| start + p)
                    .unwrap_or(payload.len());
                if code == b'M' {
                    return String::from_utf8_lossy(&payload[start..end]).into_owned();
                }
                i = end + 1;
            }
            String::new()
        }

        /// Text values of the first DataRow seen, for asserting query output.
        pub(crate) fn data_row_values(payload: &[u8]) -> Vec<String> {
            if payload.len() < 2 {
                return Vec::new();
            }
            let ncols = i16::from_be_bytes([payload[0], payload[1]]) as usize;
            let mut out = Vec::with_capacity(ncols);
            let mut i = 2;
            for _ in 0..ncols {
                if i + 4 > payload.len() {
                    break;
                }
                let len = i32::from_be_bytes([
                    payload[i],
                    payload[i + 1],
                    payload[i + 2],
                    payload[i + 3],
                ]);
                i += 4;
                if len < 0 {
                    out.push(String::new());
                    continue;
                }
                let len = len as usize;
                if i + len > payload.len() {
                    break;
                }
                out.push(String::from_utf8_lossy(&payload[i..i + len]).into_owned());
                i += len;
            }
            out
        }

        /// Startup (protocol 3.0, trust) and drain to ReadyForQuery.
        pub(crate) async fn startup(stream: &mut tokio::net::TcpStream) {
            let mut body = Vec::new();
            body.extend_from_slice(&196_608i32.to_be_bytes());
            body.extend_from_slice(b"user\0app\0\0");
            let len = (body.len() + 4) as i32;
            use tokio::io::AsyncWriteExt;
            stream.write_all(&len.to_be_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
            loop {
                let m =
                    tokio::time::timeout(std::time::Duration::from_secs(10), read_message(stream))
                        .await
                        .expect("startup read timeout")
                        .expect("startup eof");
                if m.tag == b'Z' {
                    return;
                }
            }
        }

        /// Simple-protocol Query. Returns (error count, first error message,
        /// first DataRow values).
        pub(crate) async fn simple_query(
            stream: &mut tokio::net::TcpStream,
            sql: &str,
        ) -> (usize, String, Vec<String>) {
            let mut body = sql.as_bytes().to_vec();
            body.push(0);
            send_message(stream, b'Q', &body).await;
            let mut errors = 0usize;
            let mut first_err = String::new();
            let mut first_row = Vec::new();
            loop {
                let m =
                    tokio::time::timeout(std::time::Duration::from_secs(30), read_message(stream))
                        .await
                        .expect("query read timeout")
                        .expect("query eof");
                match m.tag {
                    b'E' => {
                        errors += 1;
                        if first_err.is_empty() {
                            first_err = error_message(&m.payload);
                        }
                    }
                    b'D' if first_row.is_empty() => {
                        first_row = data_row_values(&m.payload);
                    }
                    b'Z' => return (errors, first_err, first_row),
                    _ => {}
                }
            }
        }

        /// Extended protocol (Parse/Describe/Bind/Execute/Sync), one
        /// statement, no parameters. Describe is included because real
        /// drivers (pgx, Prisma) describe before executing, and a describe
        /// that probe-executes would itself be a second evaluation.
        pub(crate) async fn extended_query(
            stream: &mut tokio::net::TcpStream,
            sql: &str,
        ) -> (usize, String, Vec<String>) {
            let mut parse = Vec::new();
            parse.push(0u8); // unnamed statement
            parse.extend_from_slice(sql.as_bytes());
            parse.push(0);
            parse.extend_from_slice(&0i16.to_be_bytes()); // zero param types
            send_message(stream, b'P', &parse).await;

            let mut describe = vec![b'S']; // describe the statement
            describe.push(0u8);
            send_message(stream, b'D', &describe).await;

            let mut bind = Vec::new();
            bind.push(0u8); // unnamed portal
            bind.push(0u8); // unnamed statement
            bind.extend_from_slice(&0i16.to_be_bytes()); // param format codes
            bind.extend_from_slice(&0i16.to_be_bytes()); // params
            bind.extend_from_slice(&0i16.to_be_bytes()); // result format codes
            send_message(stream, b'B', &bind).await;

            let mut execute = Vec::new();
            execute.push(0u8); // unnamed portal
            execute.extend_from_slice(&0i32.to_be_bytes()); // no row limit
            send_message(stream, b'E', &execute).await;

            send_message(stream, b'S', &[]).await; // Sync

            let mut errors = 0usize;
            let mut first_err = String::new();
            let mut first_row = Vec::new();
            loop {
                let m =
                    tokio::time::timeout(std::time::Duration::from_secs(30), read_message(stream))
                        .await
                        .expect("extended query read timeout")
                        .expect("extended query eof");
                match m.tag {
                    b'E' => {
                        errors += 1;
                        if first_err.is_empty() {
                            first_err = error_message(&m.payload);
                        }
                    }
                    b'D' if first_row.is_empty() => {
                        first_row = data_row_values(&m.payload);
                    }
                    b'Z' => return (errors, first_err, first_row),
                    _ => {}
                }
            }
        }
    }

    /// Child half: arms nothing itself (env inherited), runs the real server.
    #[tokio::test]
    #[ignore = "child process driven by failing_stream_xadd_evaluates_once"]
    async fn stream_xadd_single_eval_child() {
        let Ok(dir) = std::env::var("XADD_FAULT_DIR") else {
            return;
        };
        let dir = std::path::PathBuf::from(dir);

        let catalog = Arc::new(crate::catalog::Catalog::new());
        let engine =
            crate::storage::DiskEngine::open(&dir.join("nucleus.db"), catalog.clone()).unwrap();
        let storage: Arc<dyn crate::storage::StorageEngine> = Arc::new(engine);
        let ex = Arc::new(crate::executor::Executor::new_with_persistence(
            catalog,
            storage,
            None,
            Some(&dir),
        ));
        let server = Arc::new(NucleusServer::new(Arc::new(NucleusHandler::new(ex))));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accept = tokio::spawn(async move {
            if let Ok((socket, _)) = listener.accept().await {
                let _ = process_socket_closing_on_terminate(socket, None, server).await;
            }
        });

        let mut client = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            tokio::net::TcpStream::connect(("127.0.0.1", port)),
        )
        .await
        .expect("connect timeout")
        .expect("connect server");
        single_eval_pgwire::startup(&mut client).await;

        // 1. Fault arrives with skip=1, so the first append passes.
        let (errs, err, row) =
            single_eval_pgwire::simple_query(&mut client, "SELECT STREAM_XADD('once','k','v')")
                .await;
        println!(
            "OK1 {errs} {err} {}",
            row.first().cloned().unwrap_or_default()
        );

        // 2. Same statement shape on the SIMPLE protocol — this one fails.
        let (errs, err, _) =
            single_eval_pgwire::simple_query(&mut client, "SELECT STREAM_XADD('once','k','v2')")
                .await;
        println!("SIMPLE {errs} {err}");

        // 3. EXTENDED protocol (Parse/Describe/Bind/Execute/Sync).
        let (errs, err, _) =
            single_eval_pgwire::extended_query(&mut client, "SELECT STREAM_XADD('twice','k','v')")
                .await;
        println!("EXTENDED {errs} {err}");

        // 4. Stream state: only the first (pre-fault) entry survives.
        let (errs, err, row) =
            single_eval_pgwire::simple_query(&mut client, "SELECT STREAM_XLEN('once')").await;
        println!(
            "LEN {errs} {err} {}",
            row.first().cloned().unwrap_or_default()
        );

        println!("DONE");
        drop(client);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), accept).await;
    }

    #[test]
    fn failing_stream_xadd_evaluates_once() {
        let dir = tempfile::tempdir().unwrap();
        let exe = std::env::current_exe().unwrap();
        let out = std::process::Command::new(exe)
            .arg("--exact")
            .arg("wire::security_tests::stream_xadd_single_eval_child")
            .arg("--nocapture")
            .arg("--ignored")
            .env("NUCLEUS_IOFAULT", "streams.wal_append")
            .env("NUCLEUS_IOFAULT_KIND", "full")
            .env("NUCLEUS_IOFAULT_SKIP", "1")
            .env("XADD_FAULT_DIR", dir.path())
            .output()
            .expect("spawn child");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stdout.contains("DONE"),
            "child did not finish:\n{stdout}\n{stderr}"
        );

        // 1. The pre-fault append succeeded with the first sequence id.
        let ok1 = stdout
            .lines()
            .find(|l| l.starts_with("OK1 "))
            .unwrap_or_else(|| panic!("missing OK1 in:\n{stdout}"));
        let (_, rest) = ok1.split_once("OK1 ").unwrap();
        let (errs, rest) = rest.split_once(' ').unwrap();
        assert_eq!(errs, "0", "first append must succeed: {ok1}");
        let id = rest.trim();
        assert!(
            id.ends_with("-0"),
            "first append id must be <ms>-0, got {id}"
        );

        // 2 + 3. Each failing statement: ONE error naming the entry id that
        // evaluation actually attempted. For SIMPLE (the second append to
        // stream 'once'), once-ness is proven by ORDER, not by the literal
        // seq: the attempted id must be the immediate successor of OK1's id.
        // A literal `-0` requirement false-fails when both appends land in
        // the same millisecond (OK1 `<ms>-0`, successor `<ms>-1`); a
        // swallowed-and-rerun evaluation instead consumes TWO ids, so its
        // error names the successor of the successor — which this still
        // catches. EXTENDED appends to a fresh stream, so its first
        // attempted id is always `<ms>-0`.
        let (ok1_ms, ok1_seq) = id
            .rsplit_once('-')
            .and_then(|(ms, seq)| Some((ms.to_string(), seq.parse::<u64>().ok()?)))
            .unwrap_or_else(|| panic!("unparseable OK1 id: {id}"));
        for marker in ["SIMPLE ", "EXTENDED "] {
            let line = stdout
                .lines()
                .find(|l| l.starts_with(marker))
                .unwrap_or_else(|| panic!("missing {marker} line in:\n{stdout}"));
            let rest = &line[marker.len()..];
            let (count, msg) = rest.split_once(' ').unwrap();
            assert_eq!(
                count, "1",
                "{marker}statement must report exactly one ERROR: {line}"
            );
            let entry_id = msg
                .split("entry ")
                .nth(1)
                .and_then(|s| s.split(" for stream").next())
                .unwrap_or_else(|| panic!("no entry id in error: {msg}"));
            let (ms, seq) = entry_id
                .rsplit_once('-')
                .and_then(|(ms, seq)| Some((ms.to_string(), seq.parse::<u64>().ok()?)))
                .unwrap_or_else(|| panic!("unparseable entry id in error: {msg}"));
            let expected: (String, u64) = if marker.trim() == "SIMPLE" && ms == ok1_ms {
                // Same millisecond as OK1: the next seq in that millisecond.
                (ok1_ms.clone(), ok1_seq + 1)
            } else {
                // Later millisecond, or EXTENDED on a fresh stream: seq 0.
                (ms.clone(), 0)
            };
            assert_eq!(
                (ms, seq),
                expected,
                "{marker}error names {entry_id} — the statement must consume \
                 exactly one entry id after OK1's {id}; two ids mean an \
                 earlier evaluation's error was swallowed and the statement \
                 re-run: {msg}"
            );
        }

        // 4. The failed evaluations left no entries behind.
        let len_line = stdout
            .lines()
            .find(|l| l.starts_with("LEN "))
            .unwrap_or_else(|| panic!("missing LEN line in:\n{stdout}"));
        assert!(
            len_line.ends_with(" 1"),
            "stream must hold exactly the pre-fault entry: {len_line}"
        );
    }
}
