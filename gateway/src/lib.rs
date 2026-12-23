pub mod auth;
pub mod db;
pub mod metrics;
pub mod whitelist;

use crate::auth::{
    auth_unavailable_body, authority_is_in_account_data, check_account_data_ownership,
    check_request_auth, db_error_body, decode_account_data, forbidden_body, is_gated,
    is_owner_only, redacts_transaction_errors_for, requested_data_slice, resolve_owned_slot_ranges,
    role_check_error_body, token_account_amount, verify_bearer, AuthDecision, DataSlice, Role,
};
use crate::db::get_user_role;
use crate::whitelist::{wallet_not_allowed_body, Verdict, WithdrawWhitelist};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use clap::Parser;
use governor::clock::DefaultClock;
use governor::state::keyed::DefaultKeyedStateStore;
use governor::{Quota, RateLimiter};
use http_body_util::{BodyExt, Empty, Full, LengthLimitError, Limited};
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use jsonrpsee::types::error::INVALID_REQUEST_CODE;
use jsonwebtoken::DecodingKey;
use serde_json::Value;
use socket2::{SockRef, TcpKeepalive};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::collections::HashMap;
use std::future::Future;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
use tokio_rustls::TlsAcceptor;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

/// Error type of every response body the gateway returns.
type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Metric error type for a forwarded request that ran past `Limits::upstream_timeout`.
const UPSTREAM_TIMEOUT: &str = "upstream_timeout";

/// Metric error type for authorization that ran past `Limits::upstream_timeout`.
const AUTH_TIMEOUT: &str = "auth_timeout";

/// Metric label for a public read shed because `Limits::max_forwarded_reads` was reached.
const READ_CAPACITY: &str = "read_capacity";

/// Metric label for a public withdrawal refused by the escrow whitelist check.
const WALLET_NOT_ALLOWED: &str = "wallet_not_allowed";

/// Methods that scan the blocks table and so share the block listing slots.
const BLOCK_LIST_METHODS: &[&str] = &["getBlocks", "getBlocksWithLimit"];

/// Metric label for a public block listing shed because every block listing slot was taken.
const BLOCK_LIST_CAPACITY: &str = "block_list_capacity";

/// Metric label for a public connection whose TLS handshake failed or timed out.
const TLS_HANDSHAKE: &str = "tls_handshake";

/// The read node's default and maximum Postgres pool size, which the gateway must mirror.
const DEFAULT_READ_POOL_SIZE: u32 = 32;
const MAX_READ_POOL_SIZE: u32 = 256;

/// Reads the pool size as the read node does, so one setting never starts one and stops the
/// other: unset, empty, unparseable or zero means the default, and larger values are clamped.
fn resolve_read_pool_size(raw: Option<&str>) -> u32 {
    raw.and_then(|s| s.parse::<u32>().ok())
        .filter(|&n| n > 0)
        .map(|n| n.min(MAX_READ_POOL_SIZE))
        .unwrap_or(DEFAULT_READ_POOL_SIZE)
}

/// Metric error type for a request the auth path refused, by the status it was
/// refused with, so a bad config or an outage is not counted as a rejected caller.
fn auth_error_type(status: StatusCode) -> &'static str {
    match status {
        StatusCode::BAD_REQUEST => "invalid_params",
        StatusCode::INTERNAL_SERVER_ERROR => "auth_db_error",
        StatusCode::BAD_GATEWAY => "backend_error",
        StatusCode::SERVICE_UNAVAILABLE => "auth_fetch_unavailable",
        _ => "auth_rejected",
    }
}

/// Maximum allowed request body size (64 KB).
const MAX_BODY_SIZE: usize = 64 * 1024;

const KNOWN_RPC_METHODS: &[&str] = &[
    "sendTransaction",
    "getAccountInfo",
    "getSlot",
    "getBlockHeight",
    "getBlock",
    "getTransaction",
    "getRecentBlockhash",
    "getTokenAccountBalance",
    "getLatestBlockhash",
    "getSignatureStatuses",
    "getSignatureStatusSnapshot",
    "getTransactionCount",
    "getFirstAvailableBlock",
    "getBlocks",
    "getBlocksWithLimit",
    "getEpochInfo",
    "getEpochSchedule",
    "getRecentPerformanceSamples",
    "getBlockTime",
    "getVoteAccounts",
    "getSupply",
    "getSlotLeaders",
    "isBlockhashValid",
    "getSignaturesForAddress",
    "simulateTransaction",
    "getAddressIndexSlot",
];

#[derive(Parser, Debug, Clone)]
#[command(name = "private-channel-gateway")]
#[command(about = "JSON RPC gateway that routes requests to write or read nodes")]
pub struct Args {
    /// Port to run the gateway on
    #[arg(short, long, env = "GATEWAY_PORT", default_value = "8898")]
    pub port: u16,

    /// Port for the internal listener, which serves the operator's own services:
    /// no RBAC, no error redaction. Unset or blank means no internal listener.
    ///
    /// It must never be reachable from outside the mesh. Inside a container it
    /// binds all interfaces like the main port; what keeps it internal is that
    /// nothing publishes it to the host.
    ///
    /// Held as a string so a blank value is not a parse error: see
    /// `configured_internal_port`.
    #[arg(long, env = "GATEWAY_INTERNAL_PORT")]
    pub internal_port: Option<String>,

    /// Write node URL (for send_transaction requests)
    #[arg(short, long, env = "GATEWAY_WRITE_URL")]
    pub write_url: String,

    /// Read node URL (for all other requests)
    #[arg(short, long, env = "GATEWAY_READ_URL")]
    pub read_url: String,

    /// CORS Access-Control-Allow-Origin header value
    #[arg(long, default_value = "*", env = "GATEWAY_CORS_ALLOWED_ORIGIN")]
    pub cors_allowed_origin: String,

    /// Path of the PEM certificate chain, leaf first, for TLS on the public port. Set together
    /// with TLS_KEY_FILE; both blank means plain HTTP. Re-read while running, so a renewal
    /// needs no restart. The internal port always stays plain.
    #[arg(long, env = "TLS_CERT_FILE")]
    pub tls_cert_file: Option<String>,

    /// Path of the PEM private key of TLS_CERT_FILE.
    #[arg(long, env = "TLS_KEY_FILE")]
    pub tls_key_file: Option<String>,

    /// The public port accepts only the post-quantum hybrid key exchange (X25519MLKEM768,
    /// TLS 1.3) and refuses classic-only clients. `1`: it prefers the hybrid and accepts
    /// classic key exchange and TLS 1.2 too.
    #[arg(long, env = "TLS_ACCEPT_CLASSIC", value_parser = clap::builder::FalseyValueParser::new())]
    pub tls_accept_classic: bool,

    /// Outgoing rustls connections (the whitelist RPC client) offer only X25519MLKEM768, so a
    /// classic-only server is refused. `1`: they prefer it and accept classic key exchange.
    #[arg(long, env = "TLS_OUTGOING_ACCEPT_CLASSIC", value_parser = clap::builder::FalseyValueParser::new())]
    pub tls_outgoing_accept_classic: bool,

    /// Base58 Ed25519 public key that verifies tokens issued by the auth service, the
    /// same value as auth's JWT_PUBLIC_KEY. If absent, auth enforcement is disabled
    /// (useful for local dev).
    #[arg(long, env = "JWT_PUBLIC_KEY")]
    pub jwt_public_key: Option<String>,

    /// The public key JWT_PUBLIC_KEY replaced, accepted for verification only while
    /// tokens signed for it are still live. Blank means off.
    #[arg(long, env = "JWT_PUBLIC_KEY_PREVIOUS")]
    pub jwt_public_key_previous: Option<String>,

    /// When `1`, refuse to start with a blank JWT_PUBLIC_KEY instead of running with
    /// auth off, so a key lost in deployment cannot silently disable RBAC.
    #[arg(long, env = "GATEWAY_REQUIRE_JWT")]
    pub require_jwt: Option<String>,

    /// Connection URL for the auth service's Postgres database.
    /// Required when JWT_PUBLIC_KEY is set (used for wallet ownership checks).
    #[arg(long, env = "AUTH_DATABASE_URL")]
    pub auth_database_url: Option<String>,

    /// Maximum number of connections in the auth database pool.
    /// Only relevant when AUTH_DATABASE_URL is set. Each concurrent request
    /// that hits a gated method occupies one connection for the ownership
    /// check, so this should be sized to match expected peak concurrency.
    #[arg(long, env = "AUTH_DATABASE_MAX_CONNECTIONS", default_value = "10")]
    pub auth_database_max_connections: NonZeroU32,

    /// Mainnet RPC the withdraw whitelist check reads. Set together with
    /// GATEWAY_WHITELIST_INSTANCE to refuse public withdrawals the escrow would
    /// refuse. Unset or blank leaves the check off.
    #[arg(long, env = "GATEWAY_WHITELIST_RPC_URL")]
    pub whitelist_rpc_url: Option<String>,

    /// Escrow instance PDA whose whitelist public withdrawals are checked against.
    /// Set together with GATEWAY_WHITELIST_RPC_URL.
    #[arg(long, env = "GATEWAY_WHITELIST_INSTANCE")]
    pub whitelist_instance: Option<String>,

    /// Most Mainnet reads per second the withdraw whitelist check makes, across all
    /// clients, of which one client IP gets a tenth (at least 1). Past either, a
    /// withdrawal that needs a read is forwarded unchecked.
    #[arg(long, env = "GATEWAY_WHITELIST_READS_PER_SECOND", default_value = "20")]
    pub whitelist_reads_per_second: NonZeroU32,

    /// Maximum number of concurrent client connections per listener. Connections
    /// beyond this are dropped so a flood cannot exhaust file descriptors or memory.
    #[arg(long, env = "GATEWAY_MAX_CONNECTIONS", default_value = "1024")]
    pub max_connections: NonZeroUsize,

    /// Maximum concurrent connections from a single client IP. Must be below
    /// max_connections, so one client cannot take every slot.
    #[arg(long, env = "GATEWAY_MAX_CONNECTIONS_PER_IP", default_value = "64")]
    pub max_connections_per_ip: NonZeroUsize,

    /// Maximum public requests forwarded to the read node at once. Must be below
    /// max_connections, so writes always find a free connection slot.
    #[arg(long, env = "GATEWAY_MAX_FORWARDED_READS", default_value = "768")]
    pub max_forwarded_reads: NonZeroUsize,

    /// The read node's Postgres pool size. Sizes the cap on public block listings in flight,
    /// so it is read exactly as the read node reads it: see `resolve_read_pool_size`.
    #[arg(long, env = "PRIVATE_CHANNEL_PG_MAX_CONNECTIONS")]
    pub read_node_pg_max_connections: Option<String>,

    /// Seconds a client may take to send the full request header block before
    /// the connection is closed (slowloris protection). Must be non-zero; a
    /// zero timeout would fail every request instantly.
    #[arg(
        long,
        env = "GATEWAY_HEADER_READ_TIMEOUT_SECS",
        default_value = "10",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub header_read_timeout_secs: u64,

    /// Seconds to read the full request body once headers are in. Must be
    /// non-zero; a zero timeout would fail every request instantly.
    #[arg(
        long,
        env = "GATEWAY_BODY_READ_TIMEOUT_SECS",
        default_value = "15",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub body_read_timeout_secs: u64,

    /// Seconds the ownership account fetch may take against the read node before
    /// a gated request is failed with 503. Must be non-zero.
    #[arg(
        long,
        env = "GATEWAY_AUTH_FETCH_TIMEOUT_SECS",
        default_value = "3",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub auth_fetch_timeout_secs: u64,

    /// Seconds a request may take, from authorization until its response is written to the
    /// client, 1 to 3600. A stalled node and a client that reads slowly or not at all hit it
    /// alike: the caller gets a 504, or the connection is closed and its slots released.
    #[arg(
        long,
        env = "GATEWAY_UPSTREAM_TIMEOUT_SECS",
        default_value = "30",
        value_parser = clap::value_parser!(u64).range(1..=3600)
    )]
    pub upstream_timeout_secs: u64,

    /// Idle seconds before the OS starts sending TCP keepalive probes. Must be
    /// non-zero.
    #[arg(
        long,
        env = "GATEWAY_TCP_KEEPALIVE_IDLE_SECS",
        default_value = "60",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub tcp_keepalive_idle_secs: u64,

    /// Seconds between TCP keepalive probes. Must be non-zero.
    #[arg(
        long,
        env = "GATEWAY_TCP_KEEPALIVE_INTERVAL_SECS",
        default_value = "15",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub tcp_keepalive_interval_secs: u64,

    /// Sustained request rate allowed per client IP (requests per second).
    #[arg(long, env = "GATEWAY_RATE_LIMIT_PER_SECOND", default_value = "50")]
    pub rate_limit_per_second: NonZeroU32,

    /// Burst capacity per client IP (token bucket size).
    #[arg(long, env = "GATEWAY_RATE_LIMIT_BURST", default_value = "100")]
    pub rate_limit_burst: NonZeroU32,
}

/// Which trust tier a listener serves. The gateway's RBAC is an application
/// control on the public port; the internal port is a network boundary instead,
/// and the two must not be confused.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Access {
    /// Publicly reachable. RBAC is enforced and transaction errors are collapsed
    /// for everyone but an Operator.
    Public,
    /// Reachable only from the internal network. No RBAC and raw errors: the
    /// operator services carry no JWT, and their confirmation handling routes on
    /// the exact `TransactionError` (an `AccountAlreadyInitialized` means a mint
    /// is already there, an `UninitializedAccount` triggers the JIT mint init).
    Internal,
}

/// Tunable resource limits for the serve loop and request handling.
#[derive(Clone, Copy)]
pub struct Limits {
    /// Max concurrent client connections per listener. Connections past this are
    /// dropped so a flood cannot exhaust file descriptors or memory. Per
    /// listener, not per process: with the internal listener enabled the process
    /// accepts up to twice this, though only the public one is floodable.
    pub max_connections: NonZeroUsize,
    /// Max concurrent connections from a single client IP, so one host cannot
    /// consume the whole global connection budget. `run` requires it strictly below
    /// `max_connections`, which reserves one slot; the struct itself does not check.
    pub max_connections_per_ip: NonZeroUsize,
    /// Max public requests in flight to the read node. Reads past it get a 503,
    /// so a stalled read node can't take the slots writes need.
    pub max_forwarded_reads: NonZeroUsize,
    /// Max public `getBlocks` and `getBlocksWithLimit` calls in flight, of any span. More
    /// get a 503, so block listings can never hold most of the read node's Postgres pool.
    pub max_forwarded_block_lists: NonZeroUsize,
    /// Max time a client may take to send the full request header block.
    /// Slowloris header-trickle connections are closed after this.
    pub header_read_timeout: Duration,
    /// Max time to read the full request body once headers are in. Bounds
    /// slow-body (trickle) clients that the header timeout doesn't cover.
    pub body_read_timeout: Duration,
    /// Max time the ownership account fetch may take against the read node,
    /// covering the request and the response body together. A hung read node
    /// fails the gated request with 503 instead of parking it.
    pub auth_fetch_timeout: Duration,
    /// Max time per request, from authorization until the response is written to the client. A
    /// client that reads slowly or stops reading can trip `upstream_timeout` with a healthy node.
    pub upstream_timeout: Duration,
    /// Idle time before the OS starts sending TCP keepalive probes.
    pub tcp_keepalive_idle: Duration,
    /// Interval between TCP keepalive probes.
    pub tcp_keepalive_interval: Duration,
    /// Sustained request rate allowed per client IP (requests per second).
    pub rate_limit_per_second: NonZeroU32,
    /// Burst capacity per client IP, i.e. the token bucket size.
    pub rate_limit_burst: NonZeroU32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_connections: NonZeroUsize::new(1024).unwrap(),
            max_connections_per_ip: NonZeroUsize::new(64).unwrap(),
            max_forwarded_reads: NonZeroUsize::new(768).unwrap(),
            max_forwarded_block_lists: Self::block_list_slots(DEFAULT_READ_POOL_SIZE),
            header_read_timeout: Duration::from_secs(10),
            body_read_timeout: Duration::from_secs(15),
            auth_fetch_timeout: Duration::from_secs(3),
            upstream_timeout: Duration::from_secs(30),
            tcp_keepalive_idle: Duration::from_secs(60),
            tcp_keepalive_interval: Duration::from_secs(15),
            rate_limit_per_second: NonZeroU32::new(50).unwrap(),
            rate_limit_burst: NonZeroU32::new(100).unwrap(),
        }
    }
}

impl Limits {
    /// Block listing slots for a read node pool of `pool_size`: a quarter of it, so
    /// public listings of any span leave most connections to other reads.
    pub fn block_list_slots(pool_size: u32) -> NonZeroUsize {
        NonZeroUsize::new(pool_size as usize / 4).unwrap_or(NonZeroUsize::MIN)
    }

    /// Listing slots one client may hold: a quarter of them, so one address cannot take them all.
    fn block_lists_per_ip(&self) -> usize {
        (self.max_forwarded_block_lists.get() / 4).max(1)
    }
}

pub struct Gateway {
    write_url: String,
    read_url: String,
    cors_allowed_origin: String,
    limits: Limits,
    client: Client<
        hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
        Full<Bytes>,
    >,
    /// Decoding keys built from JWT_PUBLIC_KEY, then JWT_PUBLIC_KEY_PREVIOUS, at startup.
    /// Empty means auth enforcement is disabled.
    jwt_keys: Vec<DecodingKey>,
    /// Connection pool to the auth service's Postgres database.
    /// Used for wallet ownership checks on gated methods.
    /// `None` when auth enforcement is disabled.
    auth_db: Option<PgPool>,
    /// Cached result of the last upstream readiness probe, refreshed on demand.
    ready_cache: Arc<AsyncMutex<Option<ReadyCache>>>,
    /// Cached auth-DB role confirmations, keyed by user id. Lets a token's
    /// Operator claim be re-checked without a DB lookup on every request.
    role_cache: Arc<Mutex<HashMap<Uuid, CachedRole>>>,
    /// Permits for public requests in flight to the read node, sized by `max_forwarded_reads`.
    read_slots: Arc<Semaphore>,
    /// Permits for public block listings in flight, sized by `max_forwarded_block_lists`.
    block_list_slots: Arc<Semaphore>,
    /// Listing slots each client holds, capped by `Limits::block_lists_per_ip`.
    block_list_ip_counts: IpConnCounts,
    /// Checks public withdrawals against the escrow whitelist. `None` when not configured.
    withdraw_whitelist: Option<WithdrawWhitelist>,
}

#[derive(Clone, Copy)]
struct ReadyCache {
    checked_at: Instant,
    healthy: bool,
}

#[derive(Clone, Copy)]
struct CachedRole {
    is_operator: bool,
    checked_at: Instant,
}

const READY_CACHE_TTL: Duration = Duration::from_secs(2);
const READY_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// How long a DB role confirmation is trusted before re-checking. Bounds the
/// window a demoted operator keeps access to at most this duration.
const ROLE_CACHE_TTL: Duration = Duration::from_secs(30);

/// Outcome of the ownership account fetch. `NotFound` means the read node
/// answered and the account does not exist, which is a real 403. `Unavailable`
/// means we never got a usable answer, which must not be reported to the caller
/// as an ownership failure.
enum AccountFetch {
    Found {
        data: Vec<u8>,
        program_owner: String,
        /// The slot the node answered at.
        context_slot: u64,
    },
    NotFound,
    Unavailable,
}

/// How a proxied call must be shaped for this caller: what the request may ask
/// for, and what the response may carry back.
///
/// Both are independent of whether the request was authorized. A caller may be
/// entitled to a history page and still not to all of it, nor to every field.
struct CallPolicy {
    /// Collapse every transaction error in the response to the generic marker.
    redact_errors: bool,
    /// Inclusive slot windows this caller owned the address for, passed to the
    /// node so `limit` counts rows they may see. `None` asks for everything.
    slot_ranges: Option<Vec<(i64, i64)>>,
    /// What the response must be held to before it reaches the caller.
    response_check: Option<ResponseCheck>,
}

impl CallPolicy {
    /// Nothing to shape, the shape every ungated and internal request takes.
    fn passthrough() -> Self {
        Self {
            redact_errors: false,
            slot_ranges: None,
            response_check: None,
        }
    }
}

/// The ownership fetch and the forwarded read are separate reads, and may reach
/// replicas at different heights, so an account whose authority lives in its
/// bytes can change hands between them. The response is held to the bytes the
/// caller is authorized on.
enum ResponseCheck {
    /// Run the ownership check again on the whole account the response
    /// carries, unless it is the account already authorized, then cut the
    /// caller's `data_slice` from it.
    AccountBytes {
        user_id: Uuid,
        pubkey: String,
        data_slice: Option<DataSlice>,
        authorized_program_owner: String,
        authorized_data: Vec<u8>,
    },
    /// Serve the balance held in the bytes that passed the check, at the slot
    /// they were read at. `amount` is `None` when those bytes were not a token
    /// account and so held no balance.
    AuthorizedBalance {
        amount: Option<u64>,
        context_slot: u64,
    },
}

/// Add the caller's slot scope to an outgoing `getSignaturesForAddress`.
///
/// The scope rides in the config object, so params keep Solana's
/// `[address, config]` shape. It is set, never merged: a caller cannot widen
/// what the gateway decided, and supplying it themselves gains them nothing
/// since it can only narrow a page.
fn apply_slot_ranges(request: &mut Value, ranges: &[(i64, i64)]) {
    let Some(params) = request.get_mut("params").and_then(|p| p.as_array_mut()) else {
        return;
    };
    // params[0] is the address; the config is optional and may be absent.
    if params.len() < 2 {
        params.resize(2, Value::Null);
    }
    if !params[1].is_object() {
        params[1] = serde_json::json!({});
    }
    params[1]["privateChannelSlotRanges"] = serde_json::json!(ranges);
}

/// Ask the node for the whole account in base64, keeping the rest of the
/// caller's config, so the bytes checked are the bytes the reply is cut from.
/// The config was already accepted by `requested_data_slice`.
fn ask_for_whole_base64(request: &mut Value) {
    let Some(params) = request.get_mut("params").and_then(|p| p.as_array_mut()) else {
        return;
    };
    if params.len() < 2 {
        params.resize(2, Value::Null);
    }
    if !params[1].is_object() {
        params[1] = serde_json::json!({});
    }
    params[1]["encoding"] = serde_json::json!("base64");
    if let Some(config) = params[1].as_object_mut() {
        config.remove("dataSlice");
    }
}

/// `amount` base units as a decimal string with trailing zeros trimmed, the way
/// the node's `real_number_string_trimmed` writes `uiAmountString`.
fn ui_amount_string(amount: u64, decimals: u8) -> String {
    let decimals = usize::from(decimals);
    if decimals == 0 {
        return amount.to_string();
    }
    // Padded so there is always a digit before the point.
    let mut digits = format!("{amount:0width$}", width = decimals + 1);
    digits.insert(digits.len() - decimals, '.');
    digits
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_string()
}

/// Tracks how many connections each client IP currently holds. Entries are
/// removed when an IP's count reaches zero, so the map only holds IPs with a
/// live connection and stays bounded by the global connection cap.
type IpConnCounts = Arc<Mutex<HashMap<IpAddr, usize>>>;

/// Per-IP request rate limiter (token bucket). Idle IPs are pruned periodically
/// by `retain_recent` so the keyed store stays bounded.
type IpRateLimiter = RateLimiter<IpAddr, DefaultKeyedStateStore<IpAddr>, DefaultClock>;

/// True for accept errors that reflect one failed connection (the peer went
/// away before we accepted it) rather than a problem with the listener. These
/// are safe to skip without any backoff.
fn is_connection_error(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
    )
}

/// Collapses a peer address to the key the rate limiter buckets by. IPv4 is
/// used as-is; IPv6 is masked to its /64 prefix. A single client is routinely
/// handed a whole /64, so without masking it could mint a fresh key per request
/// and bloat the limiter's keyed store faster than pruning reclaims it.
fn rate_limit_key(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => {
            let mut octets = v6.octets();
            octets[8..].fill(0);
            IpAddr::V6(Ipv6Addr::from(octets))
        }
    }
}

/// Increments the connection count for `ip` when it is below `max`, returning a
/// guard that decrements it on drop. Returns None when the IP is at the cap.
fn try_acquire_ip(counts: &IpConnCounts, ip: IpAddr, max: usize) -> Option<IpConnGuard> {
    let mut map = counts.lock().unwrap();
    let count = map.entry(ip).or_insert(0);
    if *count >= max {
        return None;
    }
    *count += 1;
    Some(IpConnGuard {
        counts: Arc::clone(counts),
        ip,
    })
}

/// Releases one per-IP connection slot on drop.
struct IpConnGuard {
    counts: IpConnCounts,
    ip: IpAddr,
}

impl Drop for IpConnGuard {
    fn drop(&mut self) {
        let mut map = self.counts.lock().unwrap();
        if let Some(count) = map.get_mut(&self.ip) {
            *count -= 1;
            if *count == 0 {
                map.remove(&self.ip);
            }
        }
    }
}

/// A public listing's share of the client's quota and of the global listing budget.
struct BlockListSlot {
    client: IpConnGuard,
    _permit: OwnedSemaphorePermit,
}

/// Upstream response body that errors once the request deadline passes, even mid-stream. An
/// error, unlike a clean end, makes hyper drop the connection, so a cut-off page can't pass as complete.
struct DeadlineBody {
    inner: http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>,
    sleep: Pin<Box<tokio::time::Sleep>>,
    /// Held until the body ends, so a streaming read keeps its read slot.
    _read_permit: Option<OwnedSemaphorePermit>,
    /// Held until the body ends, so one slow-reading client cannot pin more than its share.
    _block_list_client: Option<IpConnGuard>,
}

impl DeadlineBody {
    fn new(
        inner: http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>,
        deadline: tokio::time::Instant,
        read_permit: Option<OwnedSemaphorePermit>,
    ) -> Self {
        Self {
            inner,
            sleep: Box::pin(tokio::time::sleep_until(deadline)),
            _read_permit: read_permit,
            _block_list_client: None,
        }
    }

    fn with_block_list_client(mut self, client: Option<IpConnGuard>) -> Self {
        self._block_list_client = client;
        self
    }
}

impl Body for DeadlineBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let this = self.get_mut();
        // Check the clock first, so an upstream with a frame always ready still stops at the deadline.
        if tokio::time::Instant::now() < this.sleep.deadline() {
            if let Poll::Ready(frame) = Pin::new(&mut this.inner).poll_frame(cx) {
                return Poll::Ready(frame);
            }
            // Polling the sleep also registers the wakeup for when the deadline passes.
            if this.sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
        }
        metrics::GATEWAY_ERRORS_TOTAL
            .with_label_values(&[UPSTREAM_TIMEOUT])
            .inc();
        Poll::Ready(Some(Err("upstream response deadline exceeded".into())))
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Deadline for the response being written on one client connection.
type WriteDeadline = Arc<Mutex<Option<tokio::time::Instant>>>;

/// Client socket whose writes fail once the current response's deadline passes. hyper stops
/// polling the response body while a client isn't reading, so the deadline has to fire here.
struct DeadlineIo<T> {
    inner: T,
    deadline: WriteDeadline,
    sleep: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<T> DeadlineIo<T> {
    fn new(inner: T, deadline: WriteDeadline) -> Self {
        Self {
            inner,
            deadline,
            sleep: None,
        }
    }

    /// Passes a write result through, failing it if it is stuck past the deadline. A stuck
    /// write also arms a timer, so the connection is woken to fail even if nothing else happens.
    fn bound<R>(
        &mut self,
        polled: Poll<std::io::Result<R>>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<R>> {
        if polled.is_ready() {
            return polled;
        }
        let Some(deadline) = *self.deadline.lock().unwrap() else {
            return polled;
        };
        let sleep = self
            .sleep
            .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(deadline)));
        if sleep.deadline() != deadline {
            sleep.as_mut().reset(deadline);
        }
        if sleep.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "client did not read the response before the deadline",
            )));
        }
        polled
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for DeadlineIo<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for DeadlineIo<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_write(cx, buf);
        this.bound(polled, cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.bound(polled, cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_flush(cx);
        this.bound(polled, cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_shutdown(cx);
        this.bound(polled, cx)
    }
}

/// Rejects limits that would let reads or one client take every connection slot.
fn check_limits(limits: &Limits) -> Result<(), String> {
    // Strictly below, so at least one slot is left for other clients.
    if limits.max_connections_per_ip >= limits.max_connections {
        return Err(format!(
            "GATEWAY_MAX_CONNECTIONS_PER_IP ({}) must be below GATEWAY_MAX_CONNECTIONS ({}), \
             or one client can take the whole budget and the per-IP cap never applies",
            limits.max_connections_per_ip, limits.max_connections
        ));
    }
    if limits.max_forwarded_reads >= limits.max_connections {
        return Err(format!(
            "GATEWAY_MAX_FORWARDED_READS ({}) must be below GATEWAY_MAX_CONNECTIONS ({})",
            limits.max_forwarded_reads, limits.max_connections
        ));
    }
    Ok(())
}

/// Every response carries the origin as a header, so one that is not a valid header
/// value would fail each response instead of the startup.
fn check_cors_origin(origin: &str) -> Result<(), String> {
    hyper::header::HeaderValue::from_str(origin)
        .map(|_| ())
        .map_err(|_| {
            format!("GATEWAY_CORS_ALLOWED_ORIGIN ({origin:?}) is not a valid HTTP header value")
        })
}

/// Lenient trim used by `Gateway::new`, which is not a validated entry point: a library
/// caller handing it a blank or whitespace-only key gets RBAC off. `run` applies the
/// strict rule in `resolve_jwt_public_key` before any `Gateway` is built.
fn configured_key(key: Option<&str>) -> Option<&str> {
    key.filter(|s| !s.trim().is_empty())
}

/// A base58 Ed25519 public key, trimmed like the auth service trims it (auth is only
/// a dev-dependency here, so the rule is repeated). The error never includes the value.
fn decode_public_key(name: &str, value: &str) -> Result<DecodingKey, String> {
    bs58::decode(value.trim())
        .into_vec()
        .ok()
        .filter(|bytes| bytes.len() == 32)
        .map(|bytes| DecodingKey::from_ed_der(&bytes))
        .ok_or_else(|| format!("{name} must be a base58 32-byte Ed25519 public key"))
}

/// Startup rule for `JWT_PUBLIC_KEY`. An absent or empty value means RBAC off. Anything
/// else must decode, so a whitespace-only value cannot silently disable auth.
fn resolve_jwt_public_key(key: Option<&str>) -> Result<Option<&str>, String> {
    let Some(key) = key.filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    decode_public_key("JWT_PUBLIC_KEY", key)?;
    Ok(Some(key))
}

/// Startup rule for `JWT_PUBLIC_KEY_PREVIOUS`, given the already resolved current key.
/// Blank means off.
fn resolve_jwt_public_key_previous<'a>(
    current: Option<&str>,
    previous: Option<&'a str>,
) -> Result<Option<&'a str>, String> {
    let Some(previous) = configured_key(previous) else {
        return Ok(None);
    };
    let Some(current) = current else {
        return Err(
            "JWT_PUBLIC_KEY_PREVIOUS is set but JWT_PUBLIC_KEY is blank; \
                    a previous key only makes sense during a rotation"
                .to_string(),
        );
    };
    decode_public_key("JWT_PUBLIC_KEY_PREVIOUS", previous)?;
    // Base58 has one spelling per key, so equal text is an equal key.
    if previous.trim() == current.trim() {
        return Err("JWT_PUBLIC_KEY_PREVIOUS must differ from JWT_PUBLIC_KEY".to_string());
    }
    Ok(Some(previous))
}

/// `GATEWAY_REQUIRE_JWT=1` turns a blank `JWT_PUBLIC_KEY` from "RBAC off" into a startup error.
fn check_require_jwt(require: Option<&str>, auth_enabled: bool) -> Result<(), String> {
    if require == Some("1") && !auth_enabled {
        return Err(
            "GATEWAY_REQUIRE_JWT=1 but JWT_PUBLIC_KEY is blank; refusing to start without auth"
                .to_string(),
        );
    }
    Ok(())
}

/// A blank `GATEWAY_INTERNAL_PORT` means "no internal listener", the same way a
/// blank `JWT_PUBLIC_KEY` means "no auth". Compose substitutes an unset variable as
/// the empty string, so an env file that predates the internal listener must
/// leave the gateway running without one rather than fail to start.
fn configured_internal_port(port: Option<&str>) -> Result<Option<u16>, Box<dyn std::error::Error>> {
    let Some(port) = port.map(str::trim).filter(|port| !port.is_empty()) else {
        return Ok(None);
    };
    let parsed = port
        .parse::<u16>()
        .map_err(|e| format!("GATEWAY_INTERNAL_PORT is not a valid port number: {e}"))?;
    Ok(Some(parsed))
}

/// Replaces every non-null transaction error with one constant marker.
/// Transactions are indexed under every account they touched and their status is
/// readable by anyone holding the signature, so distinct error codes let a
/// caller who owns only the destination of a failed transfer binary-search the
/// source's balance.
///
/// Covers both response shapes: `getSignaturesForAddress` returns a bare array,
/// `getSignatureStatuses` wraps its entries in `result.value` and repeats the
/// same error in a legacy `status` field. The marker is a valid
/// `TransactionError` so clients still parse the page. A body with neither shape
/// carries no error and passes through.
fn redact_transaction_errors(body: Bytes) -> Bytes {
    let Ok(mut json) = serde_json::from_slice::<Value>(&body) else {
        warn!("History response was not JSON, forwarding it unchanged");
        return body;
    };
    let entries = match json.get_mut("result") {
        Some(Value::Array(entries)) => entries,
        Some(result) => match result
            .get_mut("value")
            .and_then(|value| value.as_array_mut())
        {
            Some(entries) => entries,
            None => return body,
        },
        None => return body,
    };
    for entry in entries {
        if let Some(err) = entry.get_mut("err").filter(|err| !err.is_null()) {
            *err = redacted_error();
        }
        // Leaving the legacy `status` untouched would hand back the same value
        // under a different key.
        if let Some(err) = entry
            .get_mut("status")
            .and_then(|status| status.get_mut("Err"))
        {
            *err = redacted_error();
        }
    }
    Bytes::from(json.to_string())
}

/// Report at boot when the ledger table that scopes history can't be read.
///
/// The core node creates it at startup and the gateway only reads it, so on a
/// cold start of the whole stack the gateway can easily win the race. That is
/// why this warns rather than refusing to start: refusing would crash-loop until
/// the node caught up, and the requests that need the table already fail closed
/// with a 500 meanwhile. What they don't do is say why, which is this log line's
/// job.
///
/// Asking for the privilege rather than the relation covers both ways this ends
/// in a 500: a table that isn't there yet, and one this login may not read.
async fn warn_if_owner_change_table_unreadable(pool: &PgPool) {
    // NULL when the table is absent — to_regclass yields NULL and the privilege
    // check is strict. False when it exists and this login cannot read it.
    let readable: Result<Option<bool>, _> = sqlx::query_scalar(
        "SELECT has_table_privilege(to_regclass('public.token_account_owner_change'), 'SELECT')",
    )
    .fetch_one(pool)
    .await;

    match readable {
        Ok(Some(true)) => {}
        Ok(None) => error!(
            "token_account_owner_change is missing from the ledger database. \
             getSignaturesForAddress will answer 500 for every User-role caller \
             until the core node starts and creates it."
        ),
        Ok(Some(false)) => error!(
            "token_account_owner_change is not readable by the gateway's database \
             login. The node grants it when it creates the table; a database that \
             predates that needs init-auth-roles.sql applied. \
             getSignaturesForAddress will answer 500 for every User-role caller \
             until then."
        ),
        Err(e) => error!("Could not check for token_account_owner_change: {}", e),
    }
}

/// The single error every collapsed transaction reports.
fn redacted_error() -> Value {
    serde_json::json!({ "InstructionError": [0, "GenericError"] })
}

impl Gateway {
    pub fn new(
        write_url: String,
        read_url: String,
        cors_allowed_origin: String,
        jwt_public_key: Option<String>,
        auth_db: Option<PgPool>,
    ) -> Self {
        let https = HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .build();
        let client = Client::builder(TokioExecutor::new()).build(https);
        // A malformed key panics rather than leaving RBAC off; `run` validates it first.
        let jwt_keys = configured_key(jwt_public_key.as_deref())
            .map(|key| decode_public_key("JWT_PUBLIC_KEY", key).unwrap())
            .into_iter()
            .collect();
        Self {
            write_url,
            read_url,
            cors_allowed_origin,
            limits: Limits::default(),
            client,
            jwt_keys,
            auth_db,
            ready_cache: Arc::new(AsyncMutex::new(None)),
            role_cache: Arc::new(Mutex::new(HashMap::new())),
            read_slots: Arc::new(Semaphore::new(Limits::default().max_forwarded_reads.get())),
            block_list_slots: Arc::new(Semaphore::new(
                Limits::default().max_forwarded_block_lists.get(),
            )),
            block_list_ip_counts: Arc::new(Mutex::new(HashMap::new())),
            withdraw_whitelist: None,
        }
    }

    /// Also accepts tokens signed for the previous key, checked after the current one.
    /// Like `new`: ignored when blank or when there is no current key.
    pub fn with_previous_jwt_public_key(mut self, previous: Option<String>) -> Self {
        if let (false, Some(previous)) = (
            self.jwt_keys.is_empty(),
            configured_key(previous.as_deref()),
        ) {
            self.jwt_keys
                .push(decode_public_key("JWT_PUBLIC_KEY_PREVIOUS", previous).unwrap());
        }
        self
    }

    /// Overrides the default resource limits.
    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self.read_slots = Arc::new(Semaphore::new(limits.max_forwarded_reads.get()));
        self.block_list_slots = Arc::new(Semaphore::new(limits.max_forwarded_block_lists.get()));
        self
    }

    /// Turns on the withdraw whitelist check for public sends.
    pub fn with_withdraw_whitelist(
        mut self,
        withdraw_whitelist: Option<WithdrawWhitelist>,
    ) -> Self {
        self.withdraw_whitelist = withdraw_whitelist;
        self
    }

    /// Probes a single upstream's /health with a short timeout.
    async fn probe_upstream(&self, url: &str) -> bool {
        let probe_url = format!("{}/health", url.trim_end_matches('/'));
        let Ok(uri) = probe_url.parse::<hyper::Uri>() else {
            return false;
        };
        let Ok(req) = Request::builder()
            .method(hyper::Method::GET)
            .uri(uri)
            .body(Full::new(Bytes::new()))
        else {
            return false;
        };
        match tokio::time::timeout(READY_PROBE_TIMEOUT, self.client.request(req)).await {
            Ok(Ok(resp)) => resp.status().is_success(),
            _ => false,
        }
    }

    /// Returns true if both upstreams pass /health within the cache TTL. Probes are
    /// cached for 2s so probe storms don't cascade into upstream load.
    async fn check_ready(&self) -> bool {
        // Lock held across the probe so concurrent /ready callers single-flight: the first
        // refreshes the cache, the rest wait and read the just-cached result.
        let mut cache = self.ready_cache.lock().await;
        if let Some(c) = *cache {
            if c.checked_at.elapsed() < READY_CACHE_TTL {
                return c.healthy;
            }
        }
        let (write_ok, read_ok) = tokio::join!(
            self.probe_upstream(&self.write_url),
            self.probe_upstream(&self.read_url)
        );
        let healthy = write_ok && read_ok;
        *cache = Some(ReadyCache {
            checked_at: Instant::now(),
            healthy,
        });
        healthy
    }

    fn record_metrics(
        error_type: Option<&str>,
        method: &str,
        target: &str,
        status: &str,
        elapsed: f64,
    ) {
        if let Some(et) = error_type {
            metrics::GATEWAY_ERRORS_TOTAL.with_label_values(&[et]).inc();
        }
        metrics::GATEWAY_REQUESTS_TOTAL
            .with_label_values(&[method, target, status])
            .inc();
        metrics::GATEWAY_REQUEST_DURATION
            .with_label_values(&[method, target])
            .observe(elapsed);
    }

    /// Fetch raw account data from the read node for Phase 2 ownership checks.
    ///
    /// Sends a `getAccountInfo` request with `encoding: "base64"` to the read
    /// node and returns the decoded account bytes alongside the program owner
    /// string (e.g. the SPL Token program ID).
    ///
    /// Only a `result.value` of `null` counts as `NotFound`; every other way of
    /// not getting an answer is `Unavailable`, so an upstream outage is never
    /// reported to the caller as "you don't own this account".
    async fn fetch_account_for_auth(&self, pubkey: &str) -> AccountFetch {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            // Request base64 encoding so we get the raw bytes back as a string.
            "params": [pubkey, { "encoding": "base64" }]
        })
        .to_string();

        let Ok(uri) = self.read_url.parse::<hyper::Uri>() else {
            error!("Read node URL is not a valid URI: {}", self.read_url);
            return AccountFetch::Unavailable;
        };
        let Ok(req) = Request::builder()
            .method(hyper::Method::POST)
            .uri(uri)
            .header("Content-Type", "application/json")
            .body(Full::new(Bytes::from(body)))
        else {
            return AccountFetch::Unavailable;
        };

        // One deadline for the request and the body read together, so a hung read
        // node cannot park a gated request. probe_upstream bounds the same call.
        //
        // Each stage names itself in its error, and the causes are formatted with
        // Debug: hyper's client error displays as a bare "client error (Connect)"
        // and keeps the real cause (refused, DNS, TLS) in its source chain.
        let fetched = tokio::time::timeout(self.limits.auth_fetch_timeout, async {
            let response = self
                .client
                .request(req)
                .await
                .map_err(|e| format!("request failed: {e:?}"))?;
            let body = response
                .into_body()
                .collect()
                .await
                .map_err(|e| format!("response body read failed: {e:?}"))?;
            Ok::<Bytes, String>(body.to_bytes())
        })
        .await;

        let body_bytes = match fetched {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(cause)) => {
                warn!(
                    "Ownership account fetch failed against {}: {}",
                    self.read_url, cause
                );
                return AccountFetch::Unavailable;
            }
            Err(_) => {
                warn!(
                    "Ownership account fetch timed out after {:?}",
                    self.limits.auth_fetch_timeout
                );
                return AccountFetch::Unavailable;
            }
        };

        let Ok(json) = serde_json::from_slice::<Value>(&body_bytes) else {
            warn!("Ownership account fetch returned a non-JSON response");
            return AccountFetch::Unavailable;
        };

        // getAccountInfo returns null for result.value when the account doesn't
        // exist. A missing result means the node answered with a JSON-RPC error,
        // which says nothing about ownership.
        let Some(value) = json.get("result").and_then(|result| result.get("value")) else {
            warn!("Ownership account fetch returned no result: {}", json);
            return AccountFetch::Unavailable;
        };
        if value.is_null() {
            return AccountFetch::NotFound;
        }

        // The program that owns this account — used to confirm it is a token account.
        let Some(program_owner) = value.get("owner").and_then(|owner| owner.as_str()) else {
            warn!("Ownership account fetch returned an account with no owner");
            return AccountFetch::Unavailable;
        };

        // data is [base64_string, encoding_name] — we want index 0.
        let Some(encoded) = value
            .get("data")
            .and_then(|data| data.get(0))
            .and_then(|data| data.as_str())
        else {
            warn!("Ownership account fetch returned an account with no base64 data");
            return AccountFetch::Unavailable;
        };
        let Some(data) = decode_account_data(encoded) else {
            warn!("Ownership account fetch returned undecodable account data");
            return AccountFetch::Unavailable;
        };

        // The slot these bytes were read at, so a reply built from them can say so.
        let Some(context_slot) = json
            .get("result")
            .and_then(|result| result.get("context"))
            .and_then(|context| context.get("slot"))
            .and_then(Value::as_u64)
        else {
            warn!("Ownership account fetch returned an account with no context slot");
            return AccountFetch::Unavailable;
        };

        AccountFetch::Found {
            data,
            program_owner: program_owner.to_owned(),
            context_slot,
        }
    }

    fn error_response(
        &self,
        status: StatusCode,
        body: Option<Bytes>,
    ) -> Response<http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>> {
        let mut builder = Response::builder().status(status).header(
            "Access-Control-Allow-Origin",
            self.cors_allowed_origin.as_str(),
        );
        match body {
            Some(bytes) => {
                builder = builder.header("Content-Type", "application/json");
                builder
                    .body(
                        Full::new(bytes)
                            .map_err(|never| match never {})
                            .boxed_unsync(),
                    )
                    .unwrap()
            }
            None => builder
                .body(Empty::new().map_err(|never| match never {}).boxed_unsync())
                .unwrap(),
        }
    }

    /// Error that also closes the connection, so pipelined requests can't queue behind a stalled node.
    fn closing_error_response(
        &self,
        status: StatusCode,
        body: Option<Bytes>,
    ) -> Response<http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>> {
        let mut response = self.error_response(status, body);
        response.headers_mut().insert(
            hyper::header::CONNECTION,
            hyper::header::HeaderValue::from_static("close"),
        );
        response
    }

    /// Confirms whether `user_id` currently holds the Operator role in the auth
    /// DB, caching the result for `ROLE_CACHE_TTL`. A JWT can outlive a demotion
    /// by up to 24h, so an Operator claim is only honored when this returns
    /// `true`.
    ///
    /// Returns `Err` if the DB is unreachable; the caller fails closed (denies
    /// the operator elevation) rather than trusting a stale claim.
    async fn confirm_operator(&self, auth_db: &PgPool, user_id: Uuid) -> Result<bool, sqlx::Error> {
        // Fast path: a fresh cached confirmation avoids the DB round-trip.
        // The lock is never held across the await below.
        if let Some(entry) = self.role_cache.lock().unwrap().get(&user_id) {
            if entry.checked_at.elapsed() < ROLE_CACHE_TTL {
                return Ok(entry.is_operator);
            }
        }

        // Stamp the check time before the query so a slow lookup can't cache a
        // stale role under a fresh timestamp; staleness stays bounded by the TTL
        // even when concurrent requests race on the same user.
        let checked_at = Instant::now();
        let is_operator = matches!(get_user_role(auth_db, user_id).await?, Some(Role::Operator));

        let mut cache = self.role_cache.lock().unwrap();
        // Evict expired entries so the map stays bounded to recently-active operators.
        cache.retain(|_, entry| entry.checked_at.elapsed() < ROLE_CACHE_TTL);
        cache.insert(
            user_id,
            CachedRole {
                is_operator,
                checked_at,
            },
        );
        Ok(is_operator)
    }

    /// Records an auth-path failure metric and builds the error response.
    fn reject_with_metrics(
        &self,
        method_label: &str,
        status: StatusCode,
        body: Bytes,
        start: Instant,
    ) -> Response<http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>> {
        Self::record_metrics(
            Some(auth_error_type(status)),
            method_label,
            "none",
            &status.as_u16().to_string(),
            start.elapsed().as_secs_f64(),
        );
        self.error_response(status, Some(body))
    }

    /// Enforces RBAC on gated methods.
    ///
    /// Returns `Some(response)` if the request must be rejected, `None` if it may
    /// proceed. No-ops immediately when auth is not configured. Operator claims
    /// are re-checked against the auth DB (cached), so a demoted operator loses
    /// access within `ROLE_CACHE_TTL` rather than when their 24h token expires.
    ///
    /// Returns `Err(response)` if the request must be rejected. `Ok(redact)` if
    /// it may proceed, where `redact` marks a response whose transaction errors
    /// must be collapsed. No-ops immediately when auth is not configured.
    async fn enforce_auth(
        &self,
        auth_header: Option<&str>,
        method: &str,
        method_label: &str,
        params: &Value,
        start: Instant,
    ) -> Result<CallPolicy, Response<http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>>>
    {
        // Auth off, so nothing is redacted either. Every method is ungated in this
        // mode, so a caller reads the balance straight from getTokenAccountBalance
        // instead of inferring it from error codes. Redacting would also hit the
        // operator services, since with no key we cannot tell who is an Operator.
        let (decoding_keys, auth_db) = match (self.jwt_keys.as_slice(), &self.auth_db) {
            (keys @ [_, ..], Some(db)) => (keys, db),
            _ => return Ok(CallPolicy::passthrough()),
        };

        let mut claims = verify_bearer(auth_header, decoding_keys);

        // Re-check an Operator claim against the DB and downgrade to User when the
        // role was revoked. This runs before the ungated branch below so redaction
        // is decided from the confirmed role on every method, not the JWT's claim.
        let mut role_check_failed = false;
        if let Some(caller) = claims.as_mut() {
            if caller.role == Role::Operator {
                let confirmed = match Uuid::parse_str(&caller.sub) {
                    Ok(user_id) => self.confirm_operator(auth_db, user_id).await,
                    // A malformed sub can't map to an operator row.
                    Err(_) => Ok(false),
                };
                match confirmed {
                    Ok(true) => {}                         // still an operator
                    Ok(false) => caller.role = Role::User, // demoted -> effective User
                    Err(_) => {
                        // Unreachable DB: treat as non-operator so redaction fails
                        // closed, and let the gated branch reject the request.
                        caller.role = Role::User;
                        role_check_failed = true;
                    }
                }
            }
        }

        // Public methods need neither a token nor a role check, but redaction is a
        // separate axis: getSignatureStatuses is ungated and still error-bearing.
        // A public method stays available when the auth DB is down; it just redacts.
        if !is_gated(method) {
            return Ok(CallPolicy {
                redact_errors: redacts_transaction_errors_for(claims.as_ref(), method),
                slot_ranges: None,
                response_check: None,
            });
        }

        if role_check_failed {
            return Err(self.reject_with_metrics(
                method_label,
                StatusCode::INTERNAL_SERVER_ERROR,
                role_check_error_body(),
                start,
            ));
        }

        let decision = check_request_auth(claims.as_ref(), method, params);
        // Independent of the decision: authorizing the request says nothing
        // about whether the caller may see why execution failed.
        let redact = redacts_transaction_errors_for(claims.as_ref(), method);

        let (status, body) = match decision {
            // An Operator, whose reads are not scoped to any wallet.
            AuthDecision::Proceed => {
                return Ok(CallPolicy {
                    redact_errors: redact,
                    slot_ranges: None,
                    response_check: None,
                })
            }
            AuthDecision::Reject(status, body) => (status, body),
            AuthDecision::NeedsAccountFetch { user_id, pubkey } => {
                let fetched = self.fetch_account_for_auth(&pubkey).await;
                let result = match &fetched {
                    AccountFetch::Found {
                        data,
                        program_owner,
                        ..
                    } => {
                        check_account_data_ownership(
                            data,
                            program_owner,
                            &pubkey,
                            method,
                            user_id,
                            auth_db,
                        )
                        .await
                    }
                    AccountFetch::NotFound => {
                        AuthDecision::Reject(StatusCode::FORBIDDEN, forbidden_body())
                    }
                    AccountFetch::Unavailable => AuthDecision::Reject(
                        StatusCode::SERVICE_UNAVAILABLE,
                        auth_unavailable_body(),
                    ),
                };
                match result {
                    AuthDecision::Proceed => {
                        // Owning the account now says nothing about who owned it
                        // when its older transactions landed, so a history page
                        // is scoped to the windows this caller held it for.
                        let slot_ranges = match (&fetched, is_owner_only(method)) {
                            (
                                AccountFetch::Found {
                                    data,
                                    program_owner,
                                    context_slot,
                                },
                                true,
                            ) => match resolve_owned_slot_ranges(
                                data,
                                program_owner,
                                &pubkey,
                                *context_slot,
                                user_id,
                                auth_db,
                            )
                            .await
                            {
                                Ok(ranges) => ranges,
                                Err(_) => {
                                    return Err(self.reject_with_metrics(
                                        method_label,
                                        StatusCode::INTERNAL_SERVER_ERROR,
                                        db_error_body(),
                                        start,
                                    ))
                                }
                            },
                            _ => None,
                        };
                        // The forwarded read may see the account after it changed
                        // hands, so it is held to the bytes this check was made on.
                        let response_check = match &fetched {
                            AccountFetch::Found {
                                data,
                                program_owner,
                                ..
                            } if method == "getAccountInfo"
                                && authority_is_in_account_data(program_owner) =>
                            {
                                let data_slice = match requested_data_slice(params) {
                                    Ok(data_slice) => data_slice,
                                    Err(body) => {
                                        return Err(self.reject_with_metrics(
                                            method_label,
                                            StatusCode::BAD_REQUEST,
                                            body,
                                            start,
                                        ))
                                    }
                                };
                                Some(ResponseCheck::AccountBytes {
                                    user_id,
                                    pubkey: pubkey.clone(),
                                    data_slice,
                                    authorized_program_owner: program_owner.clone(),
                                    authorized_data: data.clone(),
                                })
                            }
                            AccountFetch::Found {
                                data,
                                program_owner,
                                context_slot,
                            } if method == "getTokenAccountBalance" => {
                                Some(ResponseCheck::AuthorizedBalance {
                                    amount: token_account_amount(data, program_owner),
                                    context_slot: *context_slot,
                                })
                            }
                            _ => None,
                        };
                        return Ok(CallPolicy {
                            redact_errors: redact,
                            slot_ranges,
                            response_check,
                        });
                    }
                    AuthDecision::Reject(status, body) => (status, body),
                    AuthDecision::NeedsAccountFetch { .. } => unreachable!(),
                }
            }
        };

        Self::record_metrics(
            Some(auth_error_type(status)),
            method_label,
            "none",
            &status.as_u16().to_string(),
            start.elapsed().as_secs_f64(),
        );
        if status == StatusCode::SERVICE_UNAVAILABLE {
            return Err(self.closing_error_response(status, Some(body)));
        }
        Err(self.error_response(status, Some(body)))
    }

    /// Hold a buffered response to what its caller was authorized on. `Ok`
    /// carries the body to serve, `Err` the status and body to refuse with.
    async fn check_response(
        &self,
        check: &ResponseCheck,
        method: &str,
        body: Bytes,
    ) -> Result<Bytes, (StatusCode, Option<Bytes>)> {
        let Some(auth_db) = &self.auth_db else {
            return Err((StatusCode::INTERNAL_SERVER_ERROR, Some(db_error_body())));
        };
        // Not JSON, so not the node's answer: a load balancer's 429 or 503 page.
        // No client parses an account out of it, and serving it keeps the
        // upstream status clients retry on.
        let Ok(mut json) = serde_json::from_slice::<Value>(&body) else {
            return Ok(body);
        };

        match check {
            ResponseCheck::AuthorizedBalance {
                amount: authorized,
                context_slot,
            } => {
                // An error carries no balance.
                let Some(result) = json.get_mut("result") else {
                    return Ok(body);
                };
                let Some(value) = result.get_mut("value") else {
                    return Ok(body);
                };
                // Decimals belong to the mint, which the account's address fixes
                // and whose decimals never change, so the node's read holds.
                let decimals = value
                    .get("decimals")
                    .and_then(Value::as_u64)
                    .and_then(|decimals| u8::try_from(decimals).ok());
                let (Some(amount), Some(decimals)) = (*authorized, decimals) else {
                    return Err((StatusCode::BAD_GATEWAY, None));
                };
                value["amount"] = Value::from(amount.to_string());
                value["uiAmount"] = Value::from(amount as f64 / 10_f64.powi(i32::from(decimals)));
                value["uiAmountString"] = Value::from(ui_amount_string(amount, decimals));
                // The slot the amount was read at, not the one the node answered at.
                let Some(context) = result.get_mut("context").and_then(Value::as_object_mut) else {
                    return Err((StatusCode::BAD_GATEWAY, None));
                };
                context.insert("slot".to_string(), Value::from(*context_slot));
                Ok(Bytes::from(json.to_string()))
            }
            ResponseCheck::AccountBytes {
                user_id,
                pubkey,
                data_slice,
                authorized_program_owner,
                authorized_data,
            } => {
                // An error carries no account, and a null value is one closed
                // since the check. Neither shows anyone's state.
                let Some(account) = json
                    .get("result")
                    .and_then(|result| result.get("value"))
                    .filter(|value| !value.is_null())
                else {
                    return Ok(body);
                };
                let program_owner = account
                    .get("owner")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let served = match account
                    .get("data")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                {
                    Some([Value::String(encoded), Value::String(encoding)])
                        if encoding == "base64" =>
                    {
                        decode_account_data(encoded)
                    }
                    _ => None,
                };
                let data = match served {
                    Some(data) => data,
                    // It was asked for in base64, so any other shape is the
                    // node misbehaving.
                    None if authority_is_in_account_data(program_owner) => {
                        return Err((StatusCode::BAD_GATEWAY, None))
                    }
                    // A wallet's reader is decided by its address, not its bytes.
                    None => Vec::new(),
                };

                // Identical to what was authorized, so that check's verdict holds
                // and its wallet lookup is reused. A wallet unlinked between the
                // two reads is still served, as it was before replies were
                // checked at all; the gap is milliseconds. Compared whole, before
                // any slice, so a cut of a changed account cannot match.
                let unchanged =
                    program_owner == authorized_program_owner.as_str() && data == *authorized_data;
                if !unchanged {
                    match check_account_data_ownership(
                        &data,
                        program_owner,
                        pubkey,
                        method,
                        *user_id,
                        auth_db,
                    )
                    .await
                    {
                        AuthDecision::Proceed => {}
                        AuthDecision::Reject(status, rejection) => {
                            return Err((status, Some(rejection)))
                        }
                        AuthDecision::NeedsAccountFetch { .. } => unreachable!(),
                    }
                }

                // Cut from the bytes that passed, the way the node cuts: an
                // offset past the end gives nothing, and a long slice stops there.
                let Some(DataSlice { offset, length }) = data_slice else {
                    return Ok(body);
                };
                let start = (*offset).min(data.len());
                let end = start.saturating_add(*length).min(data.len());
                json["result"]["value"]["data"] =
                    serde_json::json!([BASE64.encode(&data[start..end]), "base64"]);
                Ok(Bytes::from(json.to_string()))
            }
        }
    }

    /// Build a JSON-RPC–style error body for 413 responses.
    fn payload_too_large_body() -> Bytes {
        Bytes::from(
            serde_json::json!({
                "error": {
                    "code": INVALID_REQUEST_CODE,
                    "message": format!("Request body exceeds maximum size of {} bytes", MAX_BODY_SIZE)
                }
            })
            .to_string(),
        )
    }

    /// Build a JSON-RPC–style error body for 429 responses.
    fn too_many_requests_body() -> Bytes {
        Bytes::from(
            serde_json::json!({
                "error": { "code": -32005, "message": "Too many requests" }
            })
            .to_string(),
        )
    }

    async fn handle_request(
        self: Arc<Self>,
        req: Request<Incoming>,
        rate_key: IpAddr,
        rate_limiter: Arc<IpRateLimiter>,
        access: Access,
        write_deadline: WriteDeadline,
    ) -> Result<Response<http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>>, hyper::Error>
    {
        let start = Instant::now();
        // Every response must reach the client within the timeout, or the connection is closed.
        *write_deadline.lock().unwrap() =
            Some(tokio::time::Instant::now() + self.limits.upstream_timeout);

        if req.method() == hyper::Method::OPTIONS {
            return Ok(Response::builder()
                .status(StatusCode::OK)
                .header(
                    "Access-Control-Allow-Origin",
                    self.cors_allowed_origin.as_str(),
                )
                .header("Access-Control-Allow-Methods", "POST, OPTIONS")
                .header(
                    "Access-Control-Allow-Headers",
                    "Content-Type, Authorization, solana-client",
                )
                .header("Access-Control-Max-Age", "86400")
                .body(Empty::new().map_err(|never| match never {}).boxed_unsync())
                .unwrap());
        }

        // Shallow liveness check — verifies the gateway process is running.
        // Does not probe backend read/write nodes.
        if req.method() == hyper::Method::GET && req.uri().path() == "/health" {
            return Ok(Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "application/json")
                .header(
                    "Access-Control-Allow-Origin",
                    self.cors_allowed_origin.as_str(),
                )
                .body(
                    Full::new(Bytes::from(r#"{"status":"ok"}"#))
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .unwrap());
        }

        // Readiness check — probes both upstreams. For external monitoring only;
        // compose's healthcheck stays on /health so a backend outage doesn't
        // cause the gateway to be restarted (which wouldn't help).
        if req.method() == hyper::Method::GET && req.uri().path() == "/ready" {
            let healthy = self.check_ready().await;
            let (status, body) = if healthy {
                (StatusCode::OK, r#"{"status":"ready"}"#)
            } else {
                (StatusCode::SERVICE_UNAVAILABLE, r#"{"status":"degraded"}"#)
            };
            return Ok(Response::builder()
                .status(status)
                .header("Content-Type", "application/json")
                .header(
                    "Access-Control-Allow-Origin",
                    self.cors_allowed_origin.as_str(),
                )
                .body(
                    Full::new(Bytes::from(body))
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .unwrap());
        }

        if req.method() != hyper::Method::POST {
            Self::record_metrics(
                Some("method_not_allowed"),
                "unknown",
                "none",
                "405",
                start.elapsed().as_secs_f64(),
            );
            return Ok(self.error_response(StatusCode::METHOD_NOT_ALLOWED, None));
        }

        // Rate-limit only the JSON-RPC POST path. OPTIONS preflights, /health,
        // and /ready returned above, so a 429 here never blocks a CORS preflight
        // or trips a health probe. The internal listener is exempt: it isn't
        // reachable from outside the mesh, and one backfill batch alone issues
        // more requests than the public per-IP burst allows.
        if access == Access::Public && rate_limiter.check_key(&rate_key).is_err() {
            metrics::GATEWAY_REJECTED_TOTAL
                .with_label_values(&["rate_limit"])
                .inc();
            Self::record_metrics(
                Some("rate_limited"),
                "unknown",
                "none",
                "429",
                start.elapsed().as_secs_f64(),
            );
            return Ok(self.error_response(
                StatusCode::TOO_MANY_REQUESTS,
                Some(Self::too_many_requests_body()),
            ));
        }

        if let Some(content_length) = req.headers().get(hyper::header::CONTENT_LENGTH) {
            match content_length
                .to_str()
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
            {
                Some(len) if len > MAX_BODY_SIZE => {
                    warn!(
                        "Request body too large: Content-Length {} exceeds limit of {} bytes",
                        len, MAX_BODY_SIZE
                    );
                    Self::record_metrics(
                        Some("payload_too_large"),
                        "unknown",
                        "none",
                        "413",
                        start.elapsed().as_secs_f64(),
                    );
                    return Ok(self.error_response(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        Some(Self::payload_too_large_body()),
                    ));
                }
                None => {
                    warn!("Unparseable Content-Length header: {:?}", content_length);
                }
                _ => {}
            }
        }

        // Extract the Authorization header as an owned String before req is
        // consumed by into_body(). Needed for the auth check after JSON parsing.
        let auth_header = req
            .headers()
            .get(hyper::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_owned());

        let limited_body = Limited::new(req.into_body(), MAX_BODY_SIZE);
        // Bound how long we wait for the body so a slow-body client can't pin
        // the connection open after its headers are in.
        let collected =
            match tokio::time::timeout(self.limits.body_read_timeout, limited_body.collect()).await
            {
                Ok(result) => result,
                Err(_) => {
                    warn!(
                        "Request body read timed out after {:?}",
                        self.limits.body_read_timeout
                    );
                    Self::record_metrics(
                        Some("body_timeout"),
                        "unknown",
                        "none",
                        "408",
                        start.elapsed().as_secs_f64(),
                    );
                    return Ok(self.error_response(StatusCode::REQUEST_TIMEOUT, None));
                }
            };
        let body_bytes = match collected {
            Ok(collected) => collected.to_bytes(),
            Err(e) => {
                if e.downcast_ref::<LengthLimitError>().is_some() {
                    warn!(
                        "Request body exceeded size limit of {} bytes",
                        MAX_BODY_SIZE
                    );
                    Self::record_metrics(
                        Some("payload_too_large"),
                        "unknown",
                        "none",
                        "413",
                        start.elapsed().as_secs_f64(),
                    );
                    return Ok(self.error_response(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        Some(Self::payload_too_large_body()),
                    ));
                }
                warn!("Failed to read request body: {}", e);
                Self::record_metrics(
                    Some("bad_json"),
                    "unknown",
                    "none",
                    "400",
                    start.elapsed().as_secs_f64(),
                );
                return Ok(self.error_response(StatusCode::BAD_REQUEST, None));
            }
        };

        let json: Value = match serde_json::from_slice(&body_bytes) {
            Ok(json) => json,
            Err(e) => {
                warn!("Invalid JSON: {}", e);
                Self::record_metrics(
                    Some("bad_json"),
                    "unknown",
                    "none",
                    "400",
                    start.elapsed().as_secs_f64(),
                );
                return Ok(self.error_response(StatusCode::BAD_REQUEST, None));
            }
        };

        let method = match json.get("method").and_then(|m| m.as_str()) {
            Some(method) => method,
            None => {
                warn!("Missing or invalid 'method' field in JSON-RPC request");
                Self::record_metrics(
                    Some("invalid_method"),
                    "unknown",
                    "none",
                    "400",
                    start.elapsed().as_secs_f64(),
                );
                return Ok(self.error_response(StatusCode::BAD_REQUEST, None));
            }
        };

        let method_label = if KNOWN_RPC_METHODS.contains(&method) {
            method
        } else {
            "unknown"
        };

        // isBlockhashValid must answer from the writer's own admission window.
        let (target_url, target_label) =
            if method == "sendTransaction" || method == "isBlockhashValid" {
                info!("Routing {} to write node", method);
                (&self.write_url, "write")
            } else {
                info!("Routing {} to read node", method);
                (&self.read_url, "read")
            };

        // Public reads past the cap are shed at once, so a stalled read node can't fill the
        // slots writes need. Taken before auth, so the ownership fetch counts too, and held
        // until the exchange ends, streamed body included.
        let read_permit = if access == Access::Public && target_label == "read" {
            match Arc::clone(&self.read_slots).try_acquire_owned() {
                Ok(permit) => Some(permit),
                Err(_) => {
                    warn!("Read capacity reached, shedding {}", method);
                    metrics::GATEWAY_REJECTED_TOTAL
                        .with_label_values(&[READ_CAPACITY])
                        .inc();
                    Self::record_metrics(
                        Some(READ_CAPACITY),
                        method_label,
                        target_label,
                        "503",
                        start.elapsed().as_secs_f64(),
                    );
                    return Ok(self.closing_error_response(StatusCode::SERVICE_UNAVAILABLE, None));
                }
            }
        } else {
            None
        };

        // Public listings of any span share a budget below the read node's pool, and each client
        // gets only a share of it. Only this layer can tell them from the indexer's.
        let block_list_permit = if access == Access::Public && BLOCK_LIST_METHODS.contains(&method)
        {
            let client = try_acquire_ip(
                &self.block_list_ip_counts,
                rate_key,
                self.limits.block_lists_per_ip(),
            );
            let permit = client
                .as_ref()
                .and_then(|_| Arc::clone(&self.block_list_slots).try_acquire_owned().ok());
            match (client, permit) {
                (Some(client), Some(permit)) => Some(BlockListSlot {
                    client,
                    _permit: permit,
                }),
                _ => {
                    warn!("Block listing capacity reached, shedding {}", method);
                    metrics::GATEWAY_REJECTED_TOTAL
                        .with_label_values(&[BLOCK_LIST_CAPACITY])
                        .inc();
                    Self::record_metrics(
                        Some(BLOCK_LIST_CAPACITY),
                        method_label,
                        target_label,
                        "503",
                        start.elapsed().as_secs_f64(),
                    );
                    return Ok(self.closing_error_response(StatusCode::SERVICE_UNAVAILABLE, None));
                }
            }
        } else {
            None
        };

        // --- RBAC enforcement ---
        // Skipped on the internal listener: the operator services carry no JWT,
        // and they need the raw errors their confirmation handling routes on.
        let params = json.get("params").cloned().unwrap_or(Value::Null);
        // One deadline covers authorization and the upstream exchange, so a stalled auth
        // database can't hold the connection or read permit any longer than a stalled node.
        let deadline = tokio::time::Instant::now() + self.limits.upstream_timeout;
        *write_deadline.lock().unwrap() = Some(deadline);
        let call_policy = match access {
            Access::Internal => CallPolicy::passthrough(),
            Access::Public => {
                let auth =
                    self.enforce_auth(auth_header.as_deref(), method, method_label, &params, start);
                match tokio::time::timeout_at(deadline, auth).await {
                    Ok(Ok(policy)) => policy,
                    Ok(Err(rejection)) => return Ok(rejection),
                    Err(_) => {
                        warn!(
                            "Authorization for {} did not finish within {:?}",
                            method, self.limits.upstream_timeout
                        );
                        Self::record_metrics(
                            Some(AUTH_TIMEOUT),
                            method_label,
                            "none",
                            "504",
                            start.elapsed().as_secs_f64(),
                        );
                        return Ok(self.closing_error_response(StatusCode::GATEWAY_TIMEOUT, None));
                    }
                }
            }
        };

        // Refused here, the withdrawal never burns. The escrow still checks every release.
        if access == Access::Public && method == "sendTransaction" {
            if let Some(withdraw_whitelist) = &self.withdraw_whitelist {
                match withdraw_whitelist
                    .check(&self.client, &params, deadline, rate_key)
                    .await
                {
                    Verdict::Allowed => {}
                    Verdict::Refused(wallet) => {
                        info!(
                            "Refused a withdrawal: {} is not allowed to withdraw",
                            wallet
                        );
                        metrics::GATEWAY_REJECTED_TOTAL
                            .with_label_values(&[WALLET_NOT_ALLOWED])
                            .inc();
                        Self::record_metrics(
                            Some(WALLET_NOT_ALLOWED),
                            method_label,
                            "none",
                            "403",
                            start.elapsed().as_secs_f64(),
                        );
                        return Ok(self.error_response(
                            StatusCode::FORBIDDEN,
                            Some(wallet_not_allowed_body(&wallet)),
                        ));
                    }
                    Verdict::Unchecked(reason) => {
                        warn!("Withdraw whitelist not checked, forwarding: {}", reason);
                    }
                }
            }
        }

        let uri = match target_url.parse::<hyper::Uri>() {
            Ok(uri) => uri,
            Err(e) => {
                error!("Invalid target URL {}: {}", target_url, e);
                Self::record_metrics(
                    Some("url_parse"),
                    method_label,
                    target_label,
                    "500",
                    start.elapsed().as_secs_f64(),
                );
                return Ok(self.error_response(StatusCode::INTERNAL_SERVER_ERROR, None));
            }
        };

        // Scoping goes to the node rather than being applied to the page here,
        // so `limit` counts rows this caller may see and every entry they are
        // served is one they can page from.
        let body_bytes = match &call_policy.slot_ranges {
            Some(ranges) => {
                let mut scoped = json.clone();
                apply_slot_ranges(&mut scoped, ranges);
                Bytes::from(scoped.to_string())
            }
            None => body_bytes,
        };
        let body_bytes = match &call_policy.response_check {
            Some(ResponseCheck::AccountBytes { .. }) => {
                let mut whole = json.clone();
                ask_for_whole_base64(&mut whole);
                Bytes::from(whole.to_string())
            }
            _ => body_bytes,
        };

        let forwarded_req = match Request::builder()
            .method(hyper::Method::POST)
            .uri(uri)
            .header("Content-Type", "application/json")
            .body(Full::new(body_bytes))
        {
            Ok(req) => req,
            Err(e) => {
                error!("Failed to build forwarded request: {}", e);
                Self::record_metrics(
                    Some("request_build"),
                    method_label,
                    target_label,
                    "500",
                    start.elapsed().as_secs_f64(),
                );
                return Ok(self.error_response(StatusCode::INTERNAL_SERVER_ERROR, None));
            }
        };

        match tokio::time::timeout_at(deadline, self.client.request(forwarded_req)).await {
            Ok(Ok(response)) => {
                let status = response.status().as_u16().to_string();
                info!(
                    "Forwarded to {} - Status: {}",
                    target_url,
                    response.status()
                );

                let (mut parts, body) = response.into_parts();
                parts.headers.insert(
                    "Access-Control-Allow-Origin",
                    hyper::header::HeaderValue::from_str(&self.cors_allowed_origin).unwrap(),
                );
                parts.headers.insert(
                    "Access-Control-Allow-Methods",
                    hyper::header::HeaderValue::from_static("POST, OPTIONS"),
                );
                parts.headers.insert(
                    "Access-Control-Allow-Headers",
                    hyper::header::HeaderValue::from_static(
                        "Content-Type, Authorization, solana-client",
                    ),
                );
                if !call_policy.redact_errors && call_policy.response_check.is_none() {
                    // The status line goes out now; a later body abort counts as upstream_timeout.
                    Self::record_metrics(
                        None,
                        method_label,
                        target_label,
                        &status,
                        start.elapsed().as_secs_f64(),
                    );
                    // The node's pool is free once headers arrive, so the global listing slot
                    // goes now and only the client's share waits for the body.
                    let body = DeadlineBody::new(
                        body.map_err(BoxError::from).boxed_unsync(),
                        deadline,
                        read_permit,
                    )
                    .with_block_list_client(block_list_permit.map(|slot| slot.client));
                    return Ok(Response::from_parts(parts, body.boxed_unsync()));
                }

                // Checking or rewriting the response means buffering it instead of streaming.
                let collected = match tokio::time::timeout_at(deadline, body.collect()).await {
                    Ok(Ok(collected)) => collected.to_bytes(),
                    Ok(Err(e)) => {
                        error!("Failed to read response from {}: {}", target_url, e);
                        Self::record_metrics(
                            Some("backend_error"),
                            method_label,
                            target_label,
                            "502",
                            start.elapsed().as_secs_f64(),
                        );
                        return Ok(self.error_response(StatusCode::BAD_GATEWAY, None));
                    }
                    Err(_) => {
                        warn!(
                            "Response from {} stalled past {:?}",
                            target_url, self.limits.upstream_timeout
                        );
                        Self::record_metrics(
                            Some(UPSTREAM_TIMEOUT),
                            method_label,
                            target_label,
                            "504",
                            start.elapsed().as_secs_f64(),
                        );
                        return Ok(self.closing_error_response(StatusCode::GATEWAY_TIMEOUT, None));
                    }
                };
                let checked = match &call_policy.response_check {
                    None => collected,
                    Some(check) => match tokio::time::timeout_at(
                        deadline,
                        self.check_response(check, method, collected),
                    )
                    .await
                    {
                        Ok(Ok(body)) => body,
                        Ok(Err((status, body))) => {
                            Self::record_metrics(
                                Some(auth_error_type(status)),
                                method_label,
                                target_label,
                                &status.as_u16().to_string(),
                                start.elapsed().as_secs_f64(),
                            );
                            return Ok(self.error_response(status, body));
                        }
                        Err(_) => {
                            warn!(
                                "Checking the response to {} did not finish within {:?}",
                                method, self.limits.upstream_timeout
                            );
                            Self::record_metrics(
                                Some(AUTH_TIMEOUT),
                                method_label,
                                target_label,
                                "504",
                                start.elapsed().as_secs_f64(),
                            );
                            return Ok(
                                self.closing_error_response(StatusCode::GATEWAY_TIMEOUT, None)
                            );
                        }
                    },
                };
                // Recorded once the body is in, so status and duration match what the client gets.
                Self::record_metrics(
                    None,
                    method_label,
                    target_label,
                    &status,
                    start.elapsed().as_secs_f64(),
                );
                let rewritten = if call_policy.redact_errors {
                    redact_transaction_errors(checked)
                } else {
                    checked
                };

                // Rewriting changes the length, so let hyper re-frame the body.
                parts.headers.remove(hyper::header::CONTENT_LENGTH);
                parts.headers.remove(hyper::header::TRANSFER_ENCODING);
                Ok(Response::from_parts(
                    parts,
                    Full::new(rewritten)
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                ))
            }
            Ok(Err(e)) => {
                error!("Failed to forward request to {}: {}", target_url, e);
                Self::record_metrics(
                    Some("backend_error"),
                    method_label,
                    target_label,
                    "502",
                    start.elapsed().as_secs_f64(),
                );
                Ok(self.error_response(StatusCode::BAD_GATEWAY, None))
            }
            Err(_) => {
                warn!(
                    "{} did not answer within {:?}",
                    target_url, self.limits.upstream_timeout
                );
                Self::record_metrics(
                    Some(UPSTREAM_TIMEOUT),
                    method_label,
                    target_label,
                    "504",
                    start.elapsed().as_secs_f64(),
                );
                Ok(self.closing_error_response(StatusCode::GATEWAY_TIMEOUT, None))
            }
        }
    }
}

/// Serves `gateway` on `listener`. With `tls`, every connection is a TLS one; the per-IP
/// slot is still taken at accept, before the handshake.
pub async fn serve(
    listener: TcpListener,
    gateway: Arc<Gateway>,
    access: Access,
    tls: Option<TlsAcceptor>,
) -> Result<(), Box<dyn std::error::Error>> {
    info!(
        "Gateway listening on {}://{} ({:?})",
        if tls.is_some() { "https" } else { "http" },
        listener.local_addr()?,
        access
    );

    // Cap total concurrent connections. A connection past the cap is dropped
    // at once rather than queued, so a flood can't pile up resources.
    let connection_slots = Arc::new(Semaphore::new(gateway.limits.max_connections.get()));
    // Per-IP connection counts, so one host can't consume the global budget.
    let ip_counts: IpConnCounts = Arc::new(Mutex::new(HashMap::new()));

    // Per-IP request rate limiter (token bucket): refills at rate_limit_per_second
    // and holds up to rate_limit_burst tokens.
    let quota = Quota::per_second(gateway.limits.rate_limit_per_second)
        .allow_burst(gateway.limits.rate_limit_burst);
    let rate_limiter: Arc<IpRateLimiter> = Arc::new(RateLimiter::keyed(quota));

    // Prune IPs that have fully replenished so the keyed store stays bounded.
    // retain_recent only reclaims replenished keys, so run it often to shed
    // entries soon after churning IPs go quiet.
    // The whitelist's per-client share too; each listener prunes it, which is harmless.
    let pruner = Arc::clone(&rate_limiter);
    let whitelist_pruner = Arc::clone(&gateway);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(10));
        loop {
            ticker.tick().await;
            pruner.retain_recent();
            if let Some(withdraw_whitelist) = &whitelist_pruner.withdraw_whitelist {
                withdraw_whitelist.retain_recent();
            }
        }
    });

    loop {
        let (stream, peer_addr) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) if is_connection_error(&e) => continue,
            Err(e) => {
                // Anything else, notably EMFILE/ENFILE under an fd flood, must
                // not kill the listener and restart the process. Back off
                // briefly so we don't spin while the fd table drains.
                warn!("accept() failed: {e}; backing off before retrying");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let ip = peer_addr.ip();

        // Take a global slot. None free means we are at the cap, so drop the
        // socket immediately.
        let permit = match Arc::clone(&connection_slots).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                warn!("Connection limit reached, dropping new connection");
                metrics::GATEWAY_REJECTED_TOTAL
                    .with_label_values(&["global_limit"])
                    .inc();
                continue;
            }
        };

        // Take a per-IP slot. None means this IP is at its cap; continue to drop
        // the socket and release the global permit. Key by the same /64-masked
        // value the rate limiter uses so a client owning a whole IPv6 /64 cannot
        // spray connections across it to bypass the per-IP cap.
        let rate_key = rate_limit_key(ip);
        let ip_guard = match try_acquire_ip(
            &ip_counts,
            rate_key,
            gateway.limits.max_connections_per_ip.get(),
        ) {
            Some(guard) => guard,
            None => {
                warn!("Per-IP connection limit reached for {ip}, dropping connection");
                metrics::GATEWAY_REJECTED_TOTAL
                    .with_label_values(&["per_ip_limit"])
                    .inc();
                continue;
            }
        };

        // Enable OS TCP keepalive so a peer that vanishes without a close (its
        // network dropped) is detected and the socket reclaimed. Best-effort:
        // log and keep serving if it fails.
        let keepalive = TcpKeepalive::new()
            .with_time(gateway.limits.tcp_keepalive_idle)
            .with_interval(gateway.limits.tcp_keepalive_interval);
        if let Err(e) = SockRef::from(&stream).set_tcp_keepalive(&keepalive) {
            warn!("Failed to set TCP keepalive for {ip}: {e}");
        }

        let write_deadline: WriteDeadline = Arc::new(Mutex::new(None));
        let io = DeadlineIo::new(stream, Arc::clone(&write_deadline));
        let gateway = Arc::clone(&gateway);
        let rate_limiter = Arc::clone(&rate_limiter);
        let tls = tls.clone();

        tokio::spawn(async move {
            // Hold both slots for the connection's lifetime; released on drop.
            let _permit = permit;
            let _ip_guard = ip_guard;
            let header_timeout = gateway.limits.header_read_timeout;
            let service = service_fn(move |req| {
                let gateway = Arc::clone(&gateway);
                let rate_limiter = Arc::clone(&rate_limiter);
                let write_deadline = Arc::clone(&write_deadline);
                async move {
                    gateway
                        .handle_request(req, rate_key, rate_limiter, access, write_deadline)
                        .await
                }
            });

            // The timer is required for header_read_timeout to take effect; it
            // closes clients that trickle their headers (slowloris).
            let mut http = http1::Builder::new();
            http.timer(TokioTimer::new())
                .header_read_timeout(header_timeout);
            let served = match tls {
                None => http.serve_connection(TokioIo::new(io), service).await,
                Some(tls) => {
                    // The handshake gets the header timeout too, so a client that stalls in
                    // it is closed like one that trickles its headers. Plain-HTTP clients and
                    // scanners fail here on every connection: counted, logged at debug only. A
                    // probe or port check that closes without sending a byte is not counted.
                    let handshake = tokio::time::timeout(header_timeout, async {
                        if io.inner.peek(&mut [0u8; 1]).await? == 0 {
                            return Ok(None);
                        }
                        tls.accept(io).await.map(Some)
                    })
                    .await;
                    let stream = match handshake {
                        Ok(Ok(Some(stream))) => {
                            metrics::GATEWAY_TLS_HANDSHAKES_TOTAL
                                .with_label_values(&[private_channel_tls::key_exchange_group(
                                    stream.get_ref().1,
                                )])
                                .inc();
                            stream
                        }
                        Ok(Ok(None)) => {
                            debug!("{ip} closed before the TLS handshake");
                            return;
                        }
                        Ok(Err(e)) => {
                            debug!("TLS handshake with {ip} failed: {e}");
                            metrics::GATEWAY_REJECTED_TOTAL
                                .with_label_values(&[TLS_HANDSHAKE])
                                .inc();
                            return;
                        }
                        Err(_) => {
                            debug!("TLS handshake with {ip} timed out");
                            metrics::GATEWAY_REJECTED_TOTAL
                                .with_label_values(&[TLS_HANDSHAKE])
                                .inc();
                            return;
                        }
                    };
                    http.serve_connection(TokioIo::new(stream), service).await
                }
            };
            if let Err(err) = served {
                error!("Error serving connection: {:?}", err);
            }
        });
    }
}

pub async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    info!("Starting PrivateChannel Gateway");
    info!("  Port: {}", args.port);
    let internal_port = configured_internal_port(args.internal_port.as_deref())?;
    info!(
        "  Internal port: {}",
        match internal_port {
            Some(port) => port.to_string(),
            None => "disabled".to_string(),
        }
    );
    info!("  Write URL: {}", args.write_url);
    info!("  Read URL: {}", args.read_url);
    // Checked before it is logged, so a newline in it cannot forge a log line.
    check_cors_origin(&args.cors_allowed_origin)?;
    info!("  CORS Allowed Origin: {}", args.cors_allowed_origin);

    // Config rules run before anything connects, so a bad value never opens the pool.
    let current_key = resolve_jwt_public_key(args.jwt_public_key.as_deref())?;
    let auth_enabled = current_key.is_some();
    check_require_jwt(args.require_jwt.as_deref(), auth_enabled)?;
    let rotating =
        resolve_jwt_public_key_previous(current_key, args.jwt_public_key_previous.as_deref())?
            .is_some();
    info!(
        "  Auth enforcement: {}",
        if auth_enabled { "enabled" } else { "disabled" }
    );
    if rotating {
        info!("  JWT previous key: accepted for verification");
    }
    let limits = Limits {
        max_connections: args.max_connections,
        max_connections_per_ip: args.max_connections_per_ip,
        max_forwarded_reads: args.max_forwarded_reads,
        max_forwarded_block_lists: Limits::block_list_slots(resolve_read_pool_size(
            args.read_node_pg_max_connections.as_deref(),
        )),
        header_read_timeout: Duration::from_secs(args.header_read_timeout_secs),
        body_read_timeout: Duration::from_secs(args.body_read_timeout_secs),
        auth_fetch_timeout: Duration::from_secs(args.auth_fetch_timeout_secs),
        upstream_timeout: Duration::from_secs(args.upstream_timeout_secs),
        tcp_keepalive_idle: Duration::from_secs(args.tcp_keepalive_idle_secs),
        tcp_keepalive_interval: Duration::from_secs(args.tcp_keepalive_interval_secs),
        rate_limit_per_second: args.rate_limit_per_second,
        rate_limit_burst: args.rate_limit_burst,
    };
    check_limits(&limits)?;

    let tls = private_channel_tls::acceptor(
        args.tls_cert_file.as_deref(),
        args.tls_key_file.as_deref(),
        private_channel_tls::RELOAD_INTERVAL,
        !args.tls_accept_classic,
    )?;
    if tls.is_some() {
        info!(
            "  TLS: on the public port, {}",
            if args.tls_accept_classic {
                "classic key exchange accepted (TLS_ACCEPT_CLASSIC)"
            } else {
                "X25519MLKEM768 only"
            }
        );
    } else {
        warn!(
            "TLS_CERT_FILE and TLS_KEY_FILE are blank: the public port serves plain HTTP, \
             so tokens, reads and transactions cross in clear text"
        );
    }

    // Refuse to start if JWT_PUBLIC_KEY is set without AUTH_DATABASE_URL.
    //
    // Auth is intentionally optional: both absent means "run without auth" and
    // is valid for local dev. But JWT_PUBLIC_KEY present without AUTH_DATABASE_URL
    // is a misconfiguration: enforce_auth silently falls through to its wildcard
    // arm and returns None, disabling all enforcement with no indication. An
    // operator who sets JWT_PUBLIC_KEY believes auth is active; failing here at boot
    // ensures that belief is correct rather than every request passing through
    // unguarded at runtime.
    if auth_enabled && args.auth_database_url.is_none() {
        return Err(
            "JWT_PUBLIC_KEY is set but AUTH_DATABASE_URL is not configured. \
             Auth enforcement requires both. Either provide AUTH_DATABASE_URL \
             or unset JWT_PUBLIC_KEY to run without auth."
                .into(),
        );
    }

    // Only one of the two settings is a misconfiguration, refused here like the one above.
    let withdraw_whitelist = WithdrawWhitelist::from_config(
        args.whitelist_rpc_url.as_deref(),
        args.whitelist_instance.as_deref(),
        Quota::per_second(args.whitelist_reads_per_second),
        // One client IP gets a tenth of the budget, at least 1.
        Quota::per_second(
            NonZeroU32::new(args.whitelist_reads_per_second.get() / 10).unwrap_or(NonZeroU32::MIN),
        ),
    )?;
    info!(
        "  Withdraw whitelist check: {}",
        if withdraw_whitelist.is_some() {
            "enabled"
        } else {
            "disabled"
        }
    );

    // Connect to the auth DB if a URL was provided.
    // This pool is used for per-request wallet ownership checks.
    let auth_db = match args.auth_database_url {
        Some(ref url) => {
            let pool = PgPoolOptions::new()
                .max_connections(args.auth_database_max_connections.get())
                .connect(url)
                .await?;
            info!(
                "  Auth DB: connected (max_connections={})",
                args.auth_database_max_connections
            );
            warn_if_owner_change_table_unreadable(&pool).await;
            Some(pool)
        }
        None => {
            info!("  Auth DB: not configured");
            None
        }
    };

    let gateway = Arc::new(
        Gateway::new(
            args.write_url,
            args.read_url,
            args.cors_allowed_origin,
            args.jwt_public_key,
            auth_db,
        )
        .with_previous_jwt_public_key(args.jwt_public_key_previous)
        .with_limits(limits)
        .with_withdraw_whitelist(withdraw_whitelist),
    );

    let public = TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], args.port))).await?;

    let Some(internal_port) = internal_port else {
        return serve(public, gateway, Access::Public, tls).await;
    };

    // The internal listener stays plain: it never leaves the stack's network.
    let internal = TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], internal_port))).await?;
    tokio::try_join!(
        serve(public, Arc::clone(&gateway), Access::Public, tls),
        serve(internal, gateway, Access::Internal, None),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use jsonwebtoken::{encode, Algorithm, Header};
    use private_channel_auth::jwt::encoding_key;
    use private_channel_escrow_program_client::PRIVATE_CHANNEL_ESCROW_PROGRAM_ID;
    use private_channel_withdraw_program_client::instructions::WithdrawFundsBuilder;
    use rustls::crypto::aws_lc_rs::kx_group;
    use rustls::crypto::SupportedKxGroup;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, ServerName};
    use rustls::NamedGroup;
    use serde_json::json;
    use solana_pubkey::Pubkey;
    use solana_sdk::{
        hash::Hash,
        signature::{Keypair, Signer},
        transaction::{Transaction, VersionedTransaction},
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::OnceLock;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// Spawn a test gateway with configurable backend URLs.
    /// Each invocation binds to a unique port via port 0 (OS-assigned).
    async fn start_gateway_with_urls(write_url: &str, read_url: &str) -> SocketAddr {
        start_gateway_with_limits(write_url, read_url, Limits::default()).await
    }

    /// Like `start_gateway_with_urls` but with custom resource limits, for the
    /// guard tests.
    async fn start_gateway_with_limits(
        write_url: &str,
        read_url: &str,
        limits: Limits,
    ) -> SocketAddr {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();

        let gateway = Arc::new(
            Gateway::new(
                write_url.to_string(),
                read_url.to_string(),
                "*".to_string(),
                None, // no auth enforcement in these tests
                None,
            )
            .with_limits(limits),
        );

        // Port 0 lets the OS assign a unique free port; avoids collisions between concurrent tests.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let _ = serve(listener, gateway, Access::Public, None).await;
        });

        addr
    }

    async fn start_test_gateway() -> SocketAddr {
        start_gateway_with_urls("http://127.0.0.1:1", "http://127.0.0.1:1").await
    }

    /// Spawn a minimal HTTP/1.1 backend that replies with a static 200 response body.
    /// Accepts multiple requests in a loop to handle tests that may send more than one request.
    async fn start_mock_http_backend(response_body: &'static str) -> SocketAddr {
        start_counting_backend(response_body).await.0
    }

    /// `start_mock_http_backend`, plus the number of requests it has answered.
    async fn start_counting_backend(response_body: &'static str) -> (SocketAddr, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let answered = requests.clone();

        tokio::spawn(async move {
            // Accept with timeout to prevent indefinite blocking when test exits
            while let Ok(Ok((mut stream, _))) =
                tokio::time::timeout(Duration::from_secs(5), listener.accept()).await
            {
                answered.fetch_add(1, Ordering::SeqCst);
                let mut buf = vec![0u8; 4096];
                let _ = stream.read(&mut buf).await;
                // Close after one reply so the pooled client never reuses a socket this mock drops.
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response_body.len(),
                    response_body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        (addr, requests)
    }

    /// Send raw bytes to the test gateway and return the response as a string.
    async fn send_raw(addr: SocketAddr, data: &[u8]) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(data).await.unwrap();

        // Buffer for reading response from gateway (8KB safely handles all test cases).
        let mut buf = vec![0u8; 8192];
        let n = stream.read(&mut buf).await.unwrap();
        String::from_utf8_lossy(&buf[..n]).into_owned()
    }

    /// Assert the response status line contains the expected HTTP status code.
    fn assert_status(response: &str, expected: u16) {
        let status_line = response.split("\r\n").next().unwrap_or("");
        let code = expected.to_string();
        assert!(
            status_line.contains(&code),
            "Expected {expected} in status line, got: {status_line}"
        );
    }

    #[tokio::test]
    async fn rejects_content_length_over_64kb() {
        let addr = start_test_gateway().await;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n",
            65 * 1024
        );
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 413);
    }

    #[tokio::test]
    async fn rejects_oversized_body_without_content_length() {
        let addr = start_test_gateway().await;

        // Build a chunked request with >64KB of data (no Content-Length header)
        let chunk_size = 65 * 1024;
        let mut raw = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n",
            chunk_size
        )
        .into_bytes();
        raw.extend(vec![b'A'; chunk_size]);
        raw.extend_from_slice(b"\r\n0\r\n\r\n");

        let response = send_raw(addr, &raw).await;
        assert_status(&response, 413);
    }

    #[tokio::test]
    async fn accepts_body_at_exactly_64kb() {
        let addr = start_test_gateway().await;

        // Send exactly MAX_BODY_SIZE bytes — must NOT be rejected as 413
        let body = vec![b'A'; MAX_BODY_SIZE];
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len(),
        );
        let mut raw = req.into_bytes();
        raw.extend_from_slice(&body);

        let response = send_raw(addr, &raw).await;
        let status_line = response.split("\r\n").next().unwrap_or("");
        assert!(
            !status_line.contains("413"),
            "Body at exactly 64KB must not be rejected as too large, got: {}",
            status_line
        );
    }

    #[tokio::test]
    async fn rejects_oversized_body_despite_small_content_length() {
        let addr = start_test_gateway().await;

        // Lie: claim Content-Length: 100 but send 65KB of data
        let oversized = vec![b'A'; 65 * 1024];
        let header = "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\n";
        let mut raw = header.as_bytes().to_vec();
        raw.extend_from_slice(&oversized);

        let response = send_raw(addr, &raw).await;
        let status_line = response.split("\r\n").next().unwrap_or("");
        assert!(
            status_line.contains("413") || status_line.contains("400"),
            "Lying Content-Length with oversized body should be rejected, got: {}",
            status_line
        );
    }

    #[tokio::test]
    async fn accepts_normal_sized_request() {
        let addr = start_test_gateway().await;
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"getSlot"}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );

        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 502);
    }

    #[tokio::test]
    async fn options_request_returns_200_with_cors_headers() {
        let addr = start_test_gateway().await;
        let req = "OPTIONS / HTTP/1.1\r\nHost: localhost\r\n\r\n";
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 200);
        let lower = response.to_lowercase();
        assert!(
            lower.contains("access-control-allow-origin"),
            "CORS origin header missing from OPTIONS response: {response}"
        );
        assert!(
            lower.contains("access-control-allow-methods"),
            "CORS methods header missing from OPTIONS response: {response}"
        );
    }

    #[tokio::test]
    async fn get_health_returns_200_with_status_ok() {
        let addr = start_test_gateway().await;
        let req = "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n";
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 200);
        assert!(
            response.contains(r#""status":"ok""#),
            "Health response must contain status:ok body, got: {response}"
        );
    }

    #[tokio::test]
    async fn non_post_non_options_returns_405() {
        let addr = start_test_gateway().await;
        let req = "PUT / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n";
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 405);
    }

    #[tokio::test]
    async fn invalid_json_body_returns_400() {
        let addr = start_test_gateway().await;
        let body = b"not valid json";
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        let mut raw = req.into_bytes();
        raw.extend_from_slice(body);
        let response = send_raw(addr, &raw).await;
        assert_status(&response, 400);
    }

    #[tokio::test]
    async fn missing_method_field_returns_400() {
        let addr = start_test_gateway().await;
        let body = r#"{"jsonrpc":"2.0","id":1}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 400);
    }

    #[tokio::test]
    async fn send_transaction_attempts_write_node() {
        let addr = start_test_gateway().await;
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"sendTransaction","params":["AAAA"]}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        // Both URLs point to a closed port — gateway must attempt forwarding and return 502
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 502);
    }

    /// What the mock write node answers, so a response carrying it was forwarded.
    const FORWARDED: &str = r#"{"jsonrpc":"2.0","id":1,"result":"forwarded"}"#;

    /// Spawn a gateway on `access` whose withdraw whitelist reads `mainnet_url`.
    async fn start_whitelist_gateway(
        write_url: &str,
        mainnet_url: &str,
        access: Access,
    ) -> SocketAddr {
        let reads = Quota::per_second(NonZeroU32::new(20).unwrap());
        start_whitelist_gateway_with_reads(write_url, mainnet_url, access, reads).await
    }

    /// Spawn a gateway on `access` whose withdraw whitelist reads `mainnet_url` within `reads`.
    async fn start_whitelist_gateway_with_reads(
        write_url: &str,
        mainnet_url: &str,
        access: Access,
        reads: Quota,
    ) -> SocketAddr {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();

        let instance = Pubkey::new_unique().to_string();
        // A per-client share that never binds here, so `reads` is what runs out.
        let withdraw_whitelist = WithdrawWhitelist::from_config(
            Some(mainnet_url),
            Some(instance.as_str()),
            reads,
            Quota::per_second(NonZeroU32::new(20).unwrap()),
        )
        .expect("the whitelist settings are valid");
        let gateway = Arc::new(
            Gateway::new(
                write_url.to_string(),
                "http://127.0.0.1:1".to_string(),
                "*".to_string(),
                None,
                None,
            )
            .with_withdraw_whitelist(withdraw_whitelist),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let _ = serve(listener, gateway, access, None).await;
        });

        addr
    }

    /// A raw `sendTransaction` carrying one WithdrawFunds signed by `withdrawer`.
    fn withdraw_request(withdrawer: &Keypair) -> String {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "sendTransaction",
            "params": withdraw_params(withdrawer),
        })
        .to_string();
        format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    /// `sendTransaction` params carrying one WithdrawFunds signed by `withdrawer`.
    fn withdraw_params(withdrawer: &Keypair) -> Value {
        withdraw_params_to(withdrawer, None)
    }

    /// `withdraw_params`, paying `destination` when given.
    fn withdraw_params_to(withdrawer: &Keypair, destination: Option<Pubkey>) -> Value {
        let mut builder = WithdrawFundsBuilder::new();
        if let Some(destination) = destination {
            builder.destination(destination);
        }
        let instruction = builder
            .user(withdrawer.pubkey())
            .mint(Pubkey::new_unique())
            .token_account(Pubkey::new_unique())
            .token_program(Pubkey::new_unique())
            .associated_token_program(Pubkey::new_unique())
            .withdraw_config(Pubkey::new_unique())
            .treasury_token_account(Pubkey::new_unique())
            .amount(1_000)
            .instruction();
        let transaction = Transaction::new_signed_with_payer(
            &[instruction],
            Some(&withdrawer.pubkey()),
            &[withdrawer],
            Hash::default(),
        );
        let encoded = BASE64.encode(
            wincode::serialize(&VersionedTransaction::from(transaction))
                .expect("the transaction serializes"),
        );
        json!([encoded, { "encoding": "base64" }])
    }

    /// The Clock account of a node whose chain time is `age` behind ours.
    fn clock_account(age: Duration) -> Value {
        let chain_time = (SystemTime::now() - age)
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        // The timestamp is the last of Clock's five 8-byte fields.
        let mut clock = [0; 40];
        clock[32..].copy_from_slice(&chain_time.to_le_bytes());
        json!({
            "owner": "Sysvar1111111111111111111111111111111111111",
            "data": [BASE64.encode(clock), "base64"],
        })
    }

    /// A Mainnet `getMultipleAccounts` answer: the instance, then the withdrawer's entry,
    /// allowed both ways, or null for none, then a current Clock.
    fn mainnet_accounts(withdrawals_whitelisted: bool, withdrawer_listed: bool) -> &'static str {
        // Discriminator, bump, version, seed, admin, deposits flag, withdrawals flag, reserved.
        let mut instance = vec![0, 255, 2];
        instance.extend_from_slice(&[7; 32]);
        instance.extend_from_slice(&[42; 32]);
        instance.extend_from_slice(&[0, u8::from(withdrawals_whitelisted)]);
        instance.extend_from_slice(&[0; 64]);
        // Discriminator, bump, no blocks, reserved.
        let mut allowed_wallet = vec![4, 255, 0, 0];
        allowed_wallet.extend_from_slice(&[0; 32]);
        let owner = PRIVATE_CHANNEL_ESCROW_PROGRAM_ID.to_string();
        let entry = if withdrawer_listed {
            json!({ "owner": owner, "data": [BASE64.encode(allowed_wallet), "base64"] })
        } else {
            Value::Null
        };
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "context": { "slot": 1 },
                "value": [
                    { "owner": owner, "data": [BASE64.encode(&instance), "base64"] },
                    entry,
                    clock_account(Duration::ZERO),
                ],
            },
        })
        .to_string()
        .leak()
    }

    #[tokio::test]
    async fn public_withdrawal_by_an_unlisted_wallet_is_refused() {
        let write_node = start_mock_http_backend(FORWARDED).await;
        let mainnet = start_mock_http_backend(mainnet_accounts(true, false)).await;
        let addr = start_whitelist_gateway(
            &format!("http://{write_node}"),
            &format!("http://{mainnet}"),
            Access::Public,
        )
        .await;
        let withdrawer = Keypair::new();

        let response = send_raw(addr, withdraw_request(&withdrawer).as_bytes()).await;

        assert_status(&response, 403);
        assert!(
            response.contains(&withdrawer.pubkey().to_string()),
            "the refusal must name the wallet, got: {response}"
        );
        assert!(
            !response.contains("forwarded"),
            "a refused withdrawal must not reach the write node"
        );
    }

    #[tokio::test]
    async fn public_withdrawal_by_a_listed_wallet_is_forwarded() {
        let write_node = start_mock_http_backend(FORWARDED).await;
        let mainnet = start_mock_http_backend(mainnet_accounts(true, true)).await;
        let addr = start_whitelist_gateway(
            &format!("http://{write_node}"),
            &format!("http://{mainnet}"),
            Access::Public,
        )
        .await;

        let response = send_raw(addr, withdraw_request(&Keypair::new()).as_bytes()).await;

        assert_status(&response, 200);
        assert!(response.contains("forwarded"), "got: {response}");
    }

    // The check has its own short timeout, so a hung Mainnet RPC costs seconds
    // rather than the whole upstream timeout.
    #[tokio::test]
    async fn withdrawal_is_forwarded_when_mainnet_does_not_answer() {
        let write_node = start_mock_http_backend(FORWARDED).await;
        let mainnet = start_black_hole_backend().await;
        let addr = start_whitelist_gateway(
            &format!("http://{write_node}"),
            &format!("http://{mainnet}"),
            Access::Public,
        )
        .await;
        let started = Instant::now();

        let response = send_raw(addr, withdraw_request(&Keypair::new()).as_bytes()).await;

        assert_status(&response, 200);
        assert!(response.contains("forwarded"), "got: {response}");
        assert!(
            started.elapsed() < Limits::default().upstream_timeout,
            "the check must give up well before the upstream timeout"
        );
    }

    // Operator services use the internal listener and never withdraw.
    #[tokio::test]
    async fn internal_withdrawal_is_not_checked() {
        let write_node = start_mock_http_backend(FORWARDED).await;
        let mainnet = start_mock_http_backend(mainnet_accounts(true, false)).await;
        let addr = start_whitelist_gateway(
            &format!("http://{write_node}"),
            &format!("http://{mainnet}"),
            Access::Internal,
        )
        .await;

        let response = send_raw(addr, withdraw_request(&Keypair::new()).as_bytes()).await;

        assert_status(&response, 200);
        assert!(response.contains("forwarded"), "got: {response}");
    }

    // The first send's reads answer the same wallet's next send, missing entry included,
    // without spending the read budget.
    #[tokio::test]
    async fn a_repeated_withdrawal_reads_mainnet_once() {
        let write_node = start_mock_http_backend(FORWARDED).await;
        let (mainnet, mainnet_requests) =
            start_counting_backend(mainnet_accounts(true, false)).await;
        let addr = start_whitelist_gateway_with_reads(
            &format!("http://{write_node}"),
            &format!("http://{mainnet}"),
            Access::Public,
            Quota::per_hour(NonZeroU32::new(1).unwrap()),
        )
        .await;
        let withdrawer = Keypair::new();

        for _ in 0..2 {
            let response = send_raw(addr, withdraw_request(&withdrawer).as_bytes()).await;
            assert_status(&response, 403);
        }

        assert_eq!(mainnet_requests.load(Ordering::SeqCst), 1);
    }

    // A cached instance that does not whitelist withdrawals answers every wallet.
    #[tokio::test]
    async fn no_entry_is_read_while_withdrawals_are_not_whitelisted() {
        let write_node = start_mock_http_backend(FORWARDED).await;
        let (mainnet, mainnet_requests) =
            start_counting_backend(mainnet_accounts(false, false)).await;
        let addr = start_whitelist_gateway(
            &format!("http://{write_node}"),
            &format!("http://{mainnet}"),
            Access::Public,
        )
        .await;

        for _ in 0..2 {
            let response = send_raw(addr, withdraw_request(&Keypair::new()).as_bytes()).await;
            assert!(response.contains("forwarded"), "got: {response}");
        }

        assert_eq!(mainnet_requests.load(Ordering::SeqCst), 1);
    }

    // Past the read budget, a fresh wallet is forwarded instead of read.
    #[tokio::test]
    async fn a_withdrawal_past_the_read_budget_is_forwarded() {
        let write_node = start_mock_http_backend(FORWARDED).await;
        let (mainnet, mainnet_requests) =
            start_counting_backend(mainnet_accounts(true, false)).await;
        let addr = start_whitelist_gateway_with_reads(
            &format!("http://{write_node}"),
            &format!("http://{mainnet}"),
            Access::Public,
            Quota::per_hour(NonZeroU32::new(1).unwrap()),
        )
        .await;

        let response = send_raw(addr, withdraw_request(&Keypair::new()).as_bytes()).await;
        assert_status(&response, 403);
        let response = send_raw(addr, withdraw_request(&Keypair::new()).as_bytes()).await;
        assert!(response.contains("forwarded"), "got: {response}");

        assert_eq!(mainnet_requests.load(Ordering::SeqCst), 1);
    }

    /// A Mainnet stub answering `instance` with an instance that whitelists withdrawals
    /// when `withdrawals_whitelisted`, the Clock with one of `clocks` per read, the last one
    /// from then on, and every other key with a whitelist entry when `withdrawer_listed`, or
    /// no account.
    async fn start_mainnet_stub(
        instance: Pubkey,
        withdrawals_whitelisted: bool,
        withdrawer_listed: bool,
        clocks: Vec<Value>,
    ) -> SocketAddr {
        let accounts = mainnet_accounts(withdrawals_whitelisted, withdrawer_listed);
        let accounts: Value = serde_json::from_str(accounts).unwrap();
        let instance_account = accounts["result"]["value"][0].clone();
        let entry = accounts["result"]["value"][1].clone();
        let clock_address = solana_sdk::sysvar::clock::ID.to_string();
        let instance = instance.to_string();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let mut answered = 0;
            while let Ok(Ok((mut stream, _))) =
                tokio::time::timeout(Duration::from_secs(5), listener.accept()).await
            {
                let clock = &clocks[answered.min(clocks.len() - 1)];
                answered += 1;
                let mut buf = vec![0u8; 8192];
                let read = stream.read(&mut buf).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..read]).to_string();
                let body: Value = request
                    .split_once("\r\n\r\n")
                    .and_then(|(_, body)| serde_json::from_str(body).ok())
                    .unwrap_or(Value::Null);
                let answers: Vec<Value> = body["params"][0]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|key| {
                        if key.as_str() == Some(instance.as_str()) {
                            instance_account.clone()
                        } else if key.as_str() == Some(clock_address.as_str()) {
                            clock.clone()
                        } else {
                            entry.clone()
                        }
                    })
                    .collect();
                let answer = json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": { "context": { "slot": 1 }, "value": answers },
                })
                .to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",
                    answer.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        addr
    }

    // A client past its share of the reads cannot spend another client's: its fresh
    // wallet goes unchecked, while another client's unlisted wallet is still refused.
    #[tokio::test]
    async fn one_client_cannot_spend_another_clients_reads() {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();
        let instance = Pubkey::new_unique();
        let clocks = vec![clock_account(Duration::ZERO)];
        let mainnet = start_mainnet_stub(instance, true, false, clocks).await;
        let whitelist = WithdrawWhitelist::from_config(
            Some(&format!("http://{mainnet}")),
            Some(&instance.to_string()),
            Quota::per_hour(NonZeroU32::new(2).unwrap()),
            Quota::per_hour(NonZeroU32::new(1).unwrap()),
        )
        .unwrap()
        .unwrap();
        let client =
            Gateway::new("http://w".into(), "http://r".into(), "*".into(), None, None).client;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let first_ip: IpAddr = "10.0.0.1".parse().unwrap();
        let second_ip: IpAddr = "10.0.0.2".parse().unwrap();

        let first = Keypair::new();
        let verdict = whitelist
            .check(&client, &withdraw_params(&first), deadline, first_ip)
            .await;
        assert_eq!(verdict, Verdict::Refused(first.pubkey()));
        let verdict = whitelist
            .check(
                &client,
                &withdraw_params(&Keypair::new()),
                deadline,
                first_ip,
            )
            .await;
        assert!(matches!(verdict, Verdict::Unchecked(_)), "got: {verdict:?}");

        let second = Keypair::new();
        let verdict = whitelist
            .check(&client, &withdraw_params(&second), deadline, second_ip)
            .await;
        assert_eq!(verdict, Verdict::Refused(second.pubkey()));
    }

    /// What the check says of two withdrawals in a row, when Mainnet answers as
    /// `start_mainnet_stub` says. It allows one read per clock, so with a single clock the
    /// second verdict comes from the cache.
    async fn verdicts_on(
        withdrawals: [Value; 2],
        whitelisted: bool,
        listed: bool,
        clocks: Vec<Value>,
    ) -> [Verdict; 2] {
        verdicts_apart(Duration::ZERO, withdrawals, whitelisted, listed, clocks).await
    }

    /// `verdicts_on`, with the second withdrawal sent `pause` after the first.
    async fn verdicts_apart(
        pause: Duration,
        withdrawals: [Value; 2],
        whitelisted: bool,
        listed: bool,
        clocks: Vec<Value>,
    ) -> [Verdict; 2] {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();
        let instance = Pubkey::new_unique();
        let reads = u32::try_from(clocks.len()).unwrap();
        let reads = Quota::per_hour(NonZeroU32::new(reads).unwrap());
        let mainnet = start_mainnet_stub(instance, whitelisted, listed, clocks).await;
        let whitelist = WithdrawWhitelist::from_config(
            Some(&format!("http://{mainnet}")),
            Some(&instance.to_string()),
            reads,
            reads,
        )
        .unwrap()
        .unwrap();
        let client =
            Gateway::new("http://w".into(), "http://r".into(), "*".into(), None, None).client;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let caller: IpAddr = "10.0.0.1".parse().unwrap();
        let [first, second] = withdrawals;
        let first = whitelist.check(&client, &first, deadline, caller).await;
        tokio::time::sleep(pause).await;
        let second = whitelist.check(&client, &second, deadline, caller).await;
        [first, second]
    }

    /// Whether the withdrawal is forwarded because the answer is old, or has no clock to tell.
    fn is_too_old(verdict: &Verdict) -> bool {
        matches!(verdict, Verdict::Unchecked(reason)
            if reason.ends_with("s old") || reason.ends_with("no readable clock"))
    }

    #[tokio::test]
    async fn a_recent_mainnet_answer_allows_a_listed_wallet() {
        let withdrawal = withdraw_params(&Keypair::new());
        let clocks = vec![clock_account(Duration::ZERO)];
        let verdicts = verdicts_on([withdrawal.clone(), withdrawal], true, true, clocks).await;
        assert_eq!(verdicts, [Verdict::Allowed, Verdict::Allowed]);
    }

    // An old answer cannot vouch for a wallet, so its withdrawal is forwarded with a
    // warning, from the cache too. Its refusal stands: a refused withdrawal can be sent
    // again, a forwarded one is burned.
    #[tokio::test]
    async fn an_old_mainnet_answer_refuses_but_does_not_allow() {
        for clock in [clock_account(Duration::from_secs(60)), Value::Null] {
            let withdrawer = Keypair::new();
            let withdrawal = withdraw_params(&withdrawer);
            let withdrawals = [withdrawal.clone(), withdrawal];
            let clocks = vec![clock];

            let refused = verdicts_on(withdrawals.clone(), true, false, clocks.clone()).await;
            for verdict in refused {
                assert_eq!(verdict, Verdict::Refused(withdrawer.pubkey()));
            }

            for verdict in verdicts_on(withdrawals, true, true, clocks).await {
                assert!(is_too_old(&verdict), "got: {verdict:?}");
            }
        }
    }

    // An answer keeps ageing in the cache: recent enough when read, it is too old 3 seconds
    // later, whether or not it says withdrawals are whitelisted.
    #[tokio::test]
    async fn an_answer_that_turns_old_in_the_cache_does_not_allow() {
        let withdrawal = withdraw_params(&Keypair::new());
        let withdrawals = [withdrawal.clone(), withdrawal];
        let clocks = vec![clock_account(Duration::from_secs(28))];
        let pause = Duration::from_secs(3);
        let (whitelisted, open) = tokio::join!(
            verdicts_apart(pause, withdrawals.clone(), true, true, clocks.clone()),
            verdicts_apart(pause, withdrawals, false, false, clocks),
        );
        for [read, cached] in [whitelisted, open] {
            assert_eq!(read, Verdict::Allowed);
            assert!(is_too_old(&cached), "got: {cached:?}");
        }
    }

    // Bob's entry was cached from an old answer. The node catches up, and he withdraws to
    // Carol: her entry is read fresh, but his still comes from the old answer.
    #[tokio::test]
    async fn a_fresh_read_does_not_vouch_for_an_old_cached_entry() {
        let bob = Keypair::new();
        let carol = Pubkey::new_unique();
        let withdrawals = [withdraw_params(&bob), withdraw_params_to(&bob, Some(carol))];
        let clocks = vec![
            clock_account(Duration::from_secs(60)),
            clock_account(Duration::ZERO),
        ];
        for verdict in verdicts_on(withdrawals, true, true, clocks).await {
            assert!(is_too_old(&verdict), "got: {verdict:?}");
        }
    }

    // An old answer that says withdrawals are not whitelisted vouches for no wallet either,
    // and the cache answers with it for every wallet.
    #[tokio::test]
    async fn an_old_answer_with_the_whitelist_off_does_not_allow() {
        let withdrawals = [Keypair::new(), Keypair::new()].map(|wallet| withdraw_params(&wallet));
        let clocks = vec![clock_account(Duration::from_secs(60))];
        for verdict in verdicts_on(withdrawals, false, false, clocks).await {
            assert!(is_too_old(&verdict), "got: {verdict:?}");
        }
    }

    /// A method missing from KNOWN_RPC_METHODS still routes, but its RPC metrics
    /// land in the "unknown" bucket and disappear from the per-method panels.
    #[test]
    fn slot_enumeration_methods_have_their_own_metric_label() {
        for method in ["getBlocks", "getBlocksWithLimit", "getAddressIndexSlot"] {
            assert!(
                KNOWN_RPC_METHODS.contains(&method),
                "{method} would be recorded under the \"unknown\" metric label"
            );
        }
    }

    /// Same metric-label check for the height read clients use to detect an expired blockhash.
    #[test]
    fn block_height_method_has_its_own_metric_label() {
        assert!(
            KNOWN_RPC_METHODS.contains(&"getBlockHeight"),
            "getBlockHeight would be recorded under the \"unknown\" metric label"
        );
    }

    #[tokio::test]
    async fn unknown_rpc_method_attempts_read_node() {
        let addr = start_test_gateway().await;
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"customUnknownMethod"}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        // Unknown method uses "unknown" label; routing attempt to unreachable read node → 502
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 502);
    }

    #[tokio::test]
    async fn invalid_backend_url_returns_500() {
        // "http://[" is an invalid URI (unclosed IPv6 bracket) — triggers URL parse error path
        let addr = start_gateway_with_urls("http://[", "http://[").await;
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"getSlot"}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 500);
    }

    /// The `serve()` function should bind, accept connections, and route requests.
    /// Uses a pre-bound listener (port 0) to avoid TOCTOU race.
    #[tokio::test]
    async fn run_binds_and_serves_requests() {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let gateway = Arc::new(Gateway::new(
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:1".to_string(),
            "*".to_string(),
            None, // no auth enforcement in this test
            None,
        ));
        let handle = tokio::spawn(async move {
            let _ = serve(listener, gateway, Access::Public, None).await;
        });

        let body = r#"{"jsonrpc":"2.0","id":1,"method":"getSlot"}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let response = send_raw(addr, req.as_bytes()).await;
        // Backend is unreachable (port 1) → gateway returns 502.
        assert_status(&response, 502);
        handle.abort();
    }

    /// Invalid Content-Length headers are rejected by Hyper at the HTTP layer.
    /// This test verifies the gateway doesn't crash and returns a proper error response.
    #[tokio::test]
    async fn invalid_content_length_returns_400() {
        let addr = start_test_gateway().await;

        // Hyper's HTTP/1.1 parser validates headers and rejects malformed Content-Length.
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"getSlot"}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: invalid_integer\r\n\r\n{}",
            body
        );
        let response = send_raw(addr, req.as_bytes()).await;
        // Hyper rejects invalid headers at the HTTP layer → 400 Bad Request.
        assert_status(&response, 400);
    }

    #[tokio::test]
    async fn successful_backend_response_includes_cors_headers() {
        let backend_addr = start_mock_http_backend(r#"{"result":42}"#).await;
        let read_url = format!("http://{backend_addr}");
        let addr = start_gateway_with_urls("http://127.0.0.1:1", &read_url).await;

        let body = r#"{"jsonrpc":"2.0","id":1,"method":"getSlot"}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 200);
        assert!(
            response
                .to_lowercase()
                .contains("access-control-allow-origin"),
            "CORS header must be present in forwarded response: {response}"
        );
    }

    #[tokio::test]
    async fn send_transaction_routes_to_write_node_mock() {
        let backend_addr = start_mock_http_backend(r#"{"result":"sig123"}"#).await;
        let write_url = format!("http://{backend_addr}");
        let addr = start_gateway_with_urls(&write_url, "http://127.0.0.1:1").await;

        let body = r#"{"jsonrpc":"2.0","id":1,"method":"sendTransaction","params":["AAAA"]}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 200);
        assert!(
            response.contains("sig123"),
            "response should contain backend body"
        );
    }

    #[tokio::test]
    async fn is_blockhash_valid_routes_to_write_node_mock() {
        let backend_addr = start_mock_http_backend(r#"{"result":"from-writer"}"#).await;
        let write_url = format!("http://{backend_addr}");
        let addr = start_gateway_with_urls(&write_url, "http://127.0.0.1:1").await;

        let body = r#"{"jsonrpc":"2.0","id":1,"method":"isBlockhashValid","params":["11111111111111111111111111111111"]}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 200);
        assert!(
            response.contains("from-writer"),
            "isBlockhashValid must reach the write node: {response}"
        );
    }

    #[tokio::test]
    async fn payload_too_large_body_contains_error_json() {
        let addr = start_test_gateway().await;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n",
            65 * 1024
        );
        let response = send_raw(addr, req.as_bytes()).await;
        assert_status(&response, 413);
        assert!(
            response.contains("exceeds maximum size"),
            "413 body should explain the limit: {response}"
        );
    }

    #[tokio::test]
    async fn known_read_methods_route_to_read_node() {
        let backend_addr = start_mock_http_backend(r#"{"result":"ok"}"#).await;
        let read_url = format!("http://{backend_addr}");
        let addr = start_gateway_with_urls("http://127.0.0.1:1", &read_url).await;

        for method in &[
            "getAccountInfo",
            "getTransaction",
            "getLatestBlockhash",
            "getEpochInfo",
        ] {
            let body = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{}"}}"#, method);
            let req = format!(
                "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            let response = send_raw(addr, req.as_bytes()).await;
            assert_status(&response, 200);
        }
    }

    /// Holds one slot with a keep-alive connection, then asserts a second
    /// connection is refused rather than served. Shared by the connection-cap
    /// guards, which both cap the second connection opened from this IP.
    async fn assert_second_connection_refused(addr: SocketAddr) {
        // Hold a slot with a keep-alive connection. Reading its 200 back proves
        // the connection was accepted and its permit taken; the socket then
        // stays open, holding the slot for the rest of the check.
        let mut held = TcpStream::connect(addr).await.unwrap();
        held.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 1024];
        let n = held.read(&mut buf).await.unwrap();
        assert!(String::from_utf8_lossy(&buf[..n]).contains("200 OK"));

        // A second connection is over the cap. Send it a real request: a broken
        // cap would serve it and return a response, failing the test fast. A
        // working cap drops the socket, so the read ends in EOF or a reset.
        let mut over = TcpStream::connect(addr).await.unwrap();
        // Best-effort: the socket may already be closed by the time we write.
        let _ = over
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await;
        let mut buf = [0u8; 64];
        let read = tokio::time::timeout(Duration::from_secs(2), over.read(&mut buf))
            .await
            .expect("over-cap connection should resolve promptly, not hang");
        match read {
            Ok(0) | Err(_) => {} // EOF or reset: the connection was refused.
            Ok(n) => panic!(
                "connection over the cap was served, got {n} bytes: {:?}",
                String::from_utf8_lossy(&buf[..n])
            ),
        }
    }

    #[tokio::test]
    async fn connection_cap_refuses_over_limit() {
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            Limits {
                max_connections: NonZeroUsize::new(1).unwrap(),
                ..Default::default()
            },
        )
        .await;
        assert_second_connection_refused(addr).await;
    }

    #[tokio::test]
    async fn rate_limit_returns_429_when_exceeded() {
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            Limits {
                rate_limit_per_second: NonZeroU32::new(1).unwrap(),
                rate_limit_burst: NonZeroU32::new(1).unwrap(),
                ..Default::default()
            },
        )
        .await;

        let body = r#"{"jsonrpc":"2.0","id":1,"method":"getSlot"}"#;
        let req = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );

        // Burst of 1 from this IP: the first request passes the limiter (then
        // 502s on the unreachable backend), the immediate second is over budget
        // and is rejected with 429 before it reaches the backend.
        let first = send_raw(addr, req.as_bytes()).await;
        assert_status(&first, 502);
        let second = send_raw(addr, req.as_bytes()).await;
        assert_status(&second, 429);
    }

    #[tokio::test]
    async fn health_and_preflight_are_exempt_from_rate_limit() {
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            Limits {
                rate_limit_per_second: NonZeroU32::new(1).unwrap(),
                rate_limit_burst: NonZeroU32::new(1).unwrap(),
                ..Default::default()
            },
        )
        .await;

        // Drain the one-token bucket for this IP with a POST, so anything the
        // limiter guards is now over budget.
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"getSlot"}"#;
        let post = format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = send_raw(addr, post.as_bytes()).await;

        // The limiter sits behind routing, so /health probes stay 200 with the
        // bucket drained. Under the old in-front placement they would 429 and
        // the orchestrator would read the gateway as down.
        let health = "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n";
        for _ in 0..5 {
            let response = send_raw(addr, health.as_bytes()).await;
            assert_status(&response, 200);
        }

        // A CORS preflight is likewise exempt, so a drained bucket cannot block
        // the real POST it precedes.
        let preflight = "OPTIONS / HTTP/1.1\r\nHost: localhost\r\n\r\n";
        let response = send_raw(addr, preflight.as_bytes()).await;
        assert_status(&response, 200);
    }

    #[tokio::test]
    async fn body_read_timeout_returns_408_for_slow_body() {
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            Limits {
                body_read_timeout: Duration::from_millis(200),
                ..Default::default()
            },
        )
        .await;

        // Finish the headers and promise a body via Content-Length, then send
        // none of it.
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(
            b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n",
        )
        .await
        .unwrap();

        // With the timeout the server replies 408 ~200ms in. Without it the
        // server waits for the body forever and this read hangs; the 2s bound
        // turns that regression into a failure, not a stuck test.
        let mut buf = [0u8; 128];
        let n = tokio::time::timeout(Duration::from_secs(2), conn.read(&mut buf))
            .await
            .expect("server should reply to the slow-body client, not hang")
            .unwrap();
        let response = String::from_utf8_lossy(&buf[..n]);
        assert!(response.contains("408"), "expected 408, got: {response}");
    }

    #[tokio::test]
    async fn header_read_timeout_closes_slow_client() {
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            Limits {
                header_read_timeout: Duration::from_millis(200),
                ..Default::default()
            },
        )
        .await;

        // Slowloris: send a partial request and never finish the header block
        // (no terminating blank line).
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n")
            .await
            .unwrap();

        // With the timeout the server closes it ~200ms in, so the read resolves.
        // Without it the server waits for headers forever and this read hangs;
        // the 2s bound turns that regression into a failure, not a stuck test.
        let mut buf = [0u8; 64];
        let closed = tokio::time::timeout(Duration::from_secs(2), conn.read(&mut buf)).await;
        assert!(
            closed.is_ok(),
            "server should close the slow client, not hang"
        );
    }

    #[tokio::test]
    async fn per_ip_connection_cap_refuses_over_limit() {
        // Global cap stays high; only the per-IP cap of 1 is under test, and all
        // test connections come from 127.0.0.1.
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            Limits {
                max_connections_per_ip: NonZeroUsize::new(1).unwrap(),
                ..Default::default()
            },
        )
        .await;
        assert_second_connection_refused(addr).await;
    }

    /// Self-signed, not a CA, for localhost and 127.0.0.1, valid until 2126.
    const TEST_TLS_CERT: &str = "-----BEGIN CERTIFICATE-----
MIIBmzCCAUKgAwIBAgIULNFgLp7DBci7gda0hLZbbQzV/4QwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIxMDE3MDQxNFoYDzIxMjYxMTE2
MTcwNDE0WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQ3EYTEcIJrHGL09ADOxTf1R4G2f2BO4QkmBXbmQOPbu24XbdWVDmBH
XwV51g/RJ4288JaTFsJE7JmsvrfRwhiBo3AwbjAaBgNVHREEEzARgglsb2NhbGhv
c3SHBH8AAAEwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYDVR0lBAww
CgYIKwYBBQUHAwEwHQYDVR0OBBYEFJsTQzEJx1X+Taq8DHwNfMar0PfNMAoGCCqG
SM49BAMCA0cAMEQCICsnKYfJ384GC3Ll45C6kjFs/8GDmT1KgtYz5OQJ4dPZAiAd
Ok/H1sDupi2FlvRoHEF5IL58hr/hwm3hBqJ0+pglKw==
-----END CERTIFICATE-----
";

    /// The key of `TEST_TLS_CERT`.
    const TEST_TLS_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgHFtDOYyIPImXgCGX
8RO2dRjjFnv8KGnQ1JCpVcjTEdqhRANCAAQ3EYTEcIJrHGL09ADOxTf1R4G2f2BO
4QkmBXbmQOPbu24XbdWVDmBHXwV51g/RJ4288JaTFsJE7JmsvrfRwhiB
-----END PRIVATE KEY-----
";

    /// The test pair's files, written once per test process; no test changes them.
    fn test_tls_files() -> &'static (String, String) {
        static FILES: OnceLock<(String, String)> = OnceLock::new();
        FILES.get_or_init(|| {
            let dir = std::env::temp_dir().join(format!("pc-gateway-tls-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("tls.crt"), TEST_TLS_CERT).unwrap();
            std::fs::write(dir.join("tls.key"), TEST_TLS_KEY).unwrap();
            (
                dir.join("tls.crt").display().to_string(),
                dir.join("tls.key").display().to_string(),
            )
        })
    }

    /// A gateway whose public listener serves TLS with the test certificate.
    async fn start_tls_gateway(limits: Limits) -> SocketAddr {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();

        let gateway = Arc::new(
            Gateway::new(
                "http://127.0.0.1:1".to_string(),
                "http://127.0.0.1:1".to_string(),
                "*".to_string(),
                None,
                None,
            )
            .with_limits(limits),
        );
        let (cert_file, key_file) = test_tls_files();
        let acceptor = private_channel_tls::acceptor(
            Some(cert_file),
            Some(key_file),
            private_channel_tls::RELOAD_INTERVAL,
            false,
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = serve(listener, gateway, Access::Public, acceptor).await;
        });
        addr
    }

    /// A TLS client that offers only `group`, so its handshake fails against a server
    /// that does not offer it.
    async fn connect_offering(
        addr: SocketAddr,
        group: &'static dyn SupportedKxGroup,
    ) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        provider.kx_groups = vec![group];
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_slice(TEST_TLS_CERT.as_bytes()).unwrap())
            .unwrap();
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let tcp = TcpStream::connect(addr).await?;
        tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
    }

    #[tokio::test]
    async fn tls_listener_serves_a_hybrid_only_client() {
        let addr = start_tls_gateway(Limits::default()).await;

        let mut conn = connect_offering(addr, kx_group::X25519MLKEM768)
            .await
            .expect("hybrid-only handshake failed");
        let group = conn.get_ref().1.negotiated_key_exchange_group().unwrap();
        assert_eq!(group.name(), NamedGroup::X25519MLKEM768);

        conn.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 1024];
        let n = conn.read(&mut buf).await.unwrap();
        assert!(String::from_utf8_lossy(&buf[..n]).contains("200 OK"));
    }

    #[tokio::test]
    async fn tls_handshakes_are_counted_by_key_exchange_group() {
        let addr = start_tls_gateway(Limits::default()).await;

        for (group, label) in [
            (kx_group::X25519MLKEM768, "X25519MLKEM768"),
            (kx_group::X25519, "X25519"),
        ] {
            let counter = metrics::GATEWAY_TLS_HANDSHAKES_TOTAL.with_label_values(&[label]);
            let before = counter.get();

            let mut conn = connect_offering(addr, group).await.unwrap();
            // The server counts once its side of the handshake ends, which can be after the
            // client's; the response proves it has.
            conn.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            let mut buf = [0u8; 1024];
            let n = conn.read(&mut buf).await.unwrap();
            assert!(String::from_utf8_lossy(&buf[..n]).contains("200 OK"));

            // Other tests share the counter, so at least one rather than exactly one.
            assert!(
                counter.get() - before >= 1.0,
                "a {label} handshake was not counted"
            );
        }
    }

    #[tokio::test]
    async fn tls_per_ip_connection_cap_refuses_over_limit() {
        let addr = start_tls_gateway(Limits {
            max_connections_per_ip: NonZeroUsize::new(1).unwrap(),
            ..Default::default()
        })
        .await;

        // Reading the 200 back proves the first connection holds its slot.
        let mut held = connect_offering(addr, kx_group::X25519MLKEM768)
            .await
            .unwrap();
        held.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 1024];
        let n = held.read(&mut buf).await.unwrap();
        assert!(String::from_utf8_lossy(&buf[..n]).contains("200 OK"));

        // The slot is taken at accept, before the handshake, so the second connection
        // is dropped and never completes one.
        let over = tokio::time::timeout(
            Duration::from_secs(2),
            connect_offering(addr, kx_group::X25519MLKEM768),
        )
        .await
        .expect("over-cap connection should resolve promptly, not hang");
        assert!(
            over.is_err(),
            "a connection over the per-IP cap completed a TLS handshake"
        );
    }

    #[tokio::test]
    async fn tls_handshake_never_started_is_closed_at_the_header_timeout() {
        let addr = start_tls_gateway(Limits {
            header_read_timeout: Duration::from_millis(200),
            ..Default::default()
        })
        .await;
        let failed = metrics::GATEWAY_REJECTED_TOTAL.with_label_values(&[TLS_HANDSHAKE]);
        let before = failed.get();

        // A probe connects and closes without a byte: not a failed handshake.
        drop(TcpStream::connect(addr).await.unwrap());

        // Connect and send nothing, not even a ClientHello.
        let started = Instant::now();
        let mut conn = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 64];
        let closed = tokio::time::timeout(Duration::from_secs(2), conn.read(&mut buf)).await;
        assert!(
            closed.is_ok(),
            "server should close a client that never starts the handshake, not hang"
        );
        // Not before the timeout: a zero or wrong one would close at once.
        assert!(
            started.elapsed() >= Duration::from_millis(150),
            "closed after {:?}, before the 200ms header timeout",
            started.elapsed()
        );

        // Only the stall counts. No other test fails a handshake, as the counter is shared.
        assert_eq!(failed.get() - before, 1.0, "the probe's close was counted");
    }

    #[test]
    fn rate_limit_key_masks_ipv6_to_64() {
        use std::net::Ipv4Addr;

        // Two addresses sharing a /64 collapse to one key, so a client cannot
        // spray its /64 to bloat the keyed store or dodge the per-IP budget.
        let a: IpAddr = "2001:db8:1:2::1".parse().unwrap();
        let b: IpAddr = "2001:db8:1:2:ffff:ffff:ffff:ffff".parse().unwrap();
        assert_eq!(rate_limit_key(a), rate_limit_key(b));

        // A different /64 stays a distinct key.
        let other: IpAddr = "2001:db8:1:3::1".parse().unwrap();
        assert_ne!(rate_limit_key(a), rate_limit_key(other));

        // IPv4 is keyed by the full address.
        let v4 = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7));
        assert_eq!(rate_limit_key(v4), v4);
    }

    /// The config object is optional in the wire format, so scoping a request
    /// that carries only an address has to create one.
    #[test]
    fn scoping_a_request_without_a_config_adds_one() {
        let mut request = json!({
            "jsonrpc": "2.0", "id": 1,
            "method": "getSignaturesForAddress",
            "params": ["SomePubkey"]
        });

        apply_slot_ranges(&mut request, &[(0, 99), (201, i64::MAX)]);

        assert_eq!(
            request["params"][1]["privateChannelSlotRanges"],
            json!([[0, 99], [201, i64::MAX]])
        );
    }

    /// The caller's own config options survive being scoped.
    #[test]
    fn scoping_a_request_keeps_the_callers_config() {
        let mut request = json!({
            "jsonrpc": "2.0", "id": 1,
            "method": "getSignaturesForAddress",
            "params": ["SomePubkey", {"limit": 10, "before": "sig1"}]
        });

        apply_slot_ranges(&mut request, &[(5, 10)]);

        assert_eq!(request["params"][1]["limit"], json!(10));
        assert_eq!(request["params"][1]["before"], json!("sig1"));
        assert_eq!(
            request["params"][1]["privateChannelSlotRanges"],
            json!([[5, 10]])
        );
    }

    /// A caller cannot widen what the gateway decided by sending a scope of
    /// their own: theirs is replaced, not merged.
    #[test]
    fn a_caller_supplied_scope_is_overwritten() {
        let mut request = json!({
            "jsonrpc": "2.0", "id": 1,
            "method": "getSignaturesForAddress",
            "params": ["SomePubkey", {"privateChannelSlotRanges": [[0, i64::MAX]]}]
        });

        apply_slot_ranges(&mut request, &[(5, 10)]);

        assert_eq!(
            request["params"][1]["privateChannelSlotRanges"],
            json!([[5, 10]])
        );
    }

    /// A balance the gateway writes itself must read exactly as the node would
    /// have written it.
    #[test]
    fn ui_amount_string_matches_the_node_formatting() {
        for (amount, decimals, expected) in [
            (1_234_500, 6, "1.2345"),
            (1_000_000, 6, "1"),
            (5, 6, "0.000005"),
            (0, 6, "0"),
            (42, 0, "42"),
            (u64::MAX, 9, "18446744073.709551615"),
        ] {
            assert_eq!(
                ui_amount_string(amount, decimals),
                expected,
                "{amount} at {decimals} decimals"
            );
        }
    }

    /// A bad config or an outage on the auth path is not a rejected caller, so
    /// each is counted under what failed.
    #[test]
    fn auth_failures_are_labelled_by_what_failed() {
        for (status, expected) in [
            (StatusCode::BAD_REQUEST, "invalid_params"),
            (StatusCode::INTERNAL_SERVER_ERROR, "auth_db_error"),
            (StatusCode::BAD_GATEWAY, "backend_error"),
            (StatusCode::SERVICE_UNAVAILABLE, "auth_fetch_unavailable"),
            (StatusCode::UNAUTHORIZED, "auth_rejected"),
            (StatusCode::FORBIDDEN, "auth_rejected"),
        ] {
            assert_eq!(auth_error_type(status), expected, "{status}");
        }
    }

    /// A served account identical to the one already checked keeps that check's
    /// verdict, wallet lookup included. The auth database here is unreachable,
    /// so a second lookup would turn the reply into a 500.
    #[tokio::test]
    async fn an_unchanged_account_skips_the_second_wallet_lookup() {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();
        let unreachable = PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(100))
            .connect_lazy("postgres://postgres:password@127.0.0.1:1/unused")
            .unwrap();
        let gateway = Gateway::new(
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:1".to_string(),
            "*".to_string(),
            Some(TEST_JWT_PUBLIC_KEY.to_string()),
            Some(unreachable),
        );

        // A channel ATA: Token-2022, account type byte 2 at offset 165.
        let token_program = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
        let account_space = 170;
        let mut account = vec![0u8; account_space];
        account[32..64].copy_from_slice(&[7u8; 32]);
        account[165] = 2;
        let body = Bytes::from(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "context": {"slot": 1},
                    "value": {
                        "lamports": 2_039_280,
                        "owner": token_program,
                        "data": [BASE64.encode(&account), "base64"],
                        "executable": false,
                        "rentEpoch": 0,
                        "space": account_space
                    }
                }
            })
            .to_string(),
        );
        let check = ResponseCheck::AccountBytes {
            user_id: Uuid::nil(),
            pubkey: bs58::encode([8u8; 32]).into_string(),
            data_slice: None,
            authorized_program_owner: token_program.to_string(),
            authorized_data: account,
        };

        assert_eq!(
            gateway
                .check_response(&check, "getAccountInfo", body.clone())
                .await,
            Ok(body)
        );
    }

    /// Both legs of the balance probe (InsufficientFunds above the source
    /// balance, MintMismatch at or below it) must come back indistinguishable.
    #[test]
    fn history_errors_collapse_to_one_marker() {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": [
                {"signature": "sig1", "slot": 1, "err": {"InstructionError": [0, {"Custom": 1}]}},
                {"signature": "sig2", "slot": 2, "err": {"InstructionError": [0, {"Custom": 3}]}},
                {"signature": "sig3", "slot": 3, "err": null}
            ]
        })
        .to_string();

        let redacted: Value =
            serde_json::from_slice(&redact_transaction_errors(Bytes::from(body))).unwrap();

        let entries = redacted["result"].as_array().unwrap();
        assert_eq!(
            entries[0]["err"], entries[1]["err"],
            "two different program errors must not stay distinguishable"
        );
        assert_eq!(
            entries[0]["err"],
            json!({"InstructionError": [0, "GenericError"]})
        );
        assert!(
            entries[2]["err"].is_null(),
            "a landed transaction keeps err: null"
        );
    }

    /// Compose substitutes an unset variable as the empty string, so a blank
    /// value must disable the internal listener rather than fail to start.
    #[test]
    fn blank_internal_port_disables_the_listener() {
        assert_eq!(configured_internal_port(None).unwrap(), None);
        assert_eq!(configured_internal_port(Some("")).unwrap(), None);
        assert_eq!(configured_internal_port(Some("  ")).unwrap(), None);
        assert_eq!(configured_internal_port(Some("8904")).unwrap(), Some(8904));
        assert!(configured_internal_port(Some("not-a-port")).is_err());
    }

    /// `getSignatureStatuses` nests its entries and reports the error twice, so
    /// both copies have to collapse or the probe just reads the other one.
    #[test]
    fn signature_status_errors_collapse_in_both_fields() {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "context": {"slot": 3},
                "value": [
                    {
                        "slot": 1,
                        "confirmations": null,
                        "err": {"InstructionError": [0, {"Custom": 1}]},
                        "status": {"Err": {"InstructionError": [0, {"Custom": 1}]}},
                        "confirmationStatus": "finalized"
                    },
                    {
                        "slot": 2,
                        "confirmations": null,
                        "err": {"InstructionError": [0, {"Custom": 3}]},
                        "status": {"Err": {"InstructionError": [0, {"Custom": 3}]}},
                        "confirmationStatus": "finalized"
                    },
                    {
                        "slot": 3,
                        "confirmations": null,
                        "err": null,
                        "status": {"Ok": null},
                        "confirmationStatus": "finalized"
                    },
                    null
                ]
            }
        })
        .to_string();

        let redacted: Value =
            serde_json::from_slice(&redact_transaction_errors(Bytes::from(body))).unwrap();

        let entries = redacted["result"]["value"].as_array().unwrap();
        let marker = json!({"InstructionError": [0, "GenericError"]});
        assert_eq!(entries[0]["err"], marker);
        assert_eq!(entries[1]["err"], marker);
        assert_eq!(
            entries[0]["status"]["Err"], marker,
            "the legacy status field must not keep the real error"
        );
        assert_eq!(entries[1]["status"]["Err"], marker);
        assert!(entries[2]["err"].is_null());
        assert_eq!(
            entries[2]["status"],
            json!({"Ok": null}),
            "a landed transaction keeps its Ok status"
        );
        assert!(entries[3].is_null(), "an unknown signature stays null");
    }

    /// Test keypair for the ownership-fetch tests below: tokens are signed with the
    /// first, the gateway under test verifies with the second.
    const TEST_JWT_SIGNING_KEY: &str =
        "2ReFNEe1wUYcpYf84RB273u8fk3PdBeECvYyqCStnf9cLo7j7HvmKEvRAKXrBPgmkQVikAAcjkgNDz1qSqC8rpzD";
    const TEST_JWT_PUBLIC_KEY: &str = "6rB8n7nqhEMbN31STXEoxbmYaVvwD5VjX14gXQzzXkiM";

    /// Start a gateway with auth enforcement on. The auth pool is lazy and never
    /// connects: every path these tests exercise rejects before any DB query.
    async fn start_auth_gateway(read_url: &str, limits: Limits) -> SocketAddr {
        start_auth_gateway_with_db(
            read_url,
            "postgres://postgres:password@127.0.0.1:1/unused",
            limits,
        )
        .await
    }

    /// Like `start_auth_gateway`, with the auth database at `db_url`.
    async fn start_auth_gateway_with_db(
        read_url: &str,
        db_url: &str,
        limits: Limits,
    ) -> SocketAddr {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();

        let auth_db = PgPoolOptions::new().connect_lazy(db_url).unwrap();
        let gateway = Arc::new(
            Gateway::new(
                "http://127.0.0.1:1".to_string(),
                read_url.to_string(),
                "*".to_string(),
                Some(TEST_JWT_PUBLIC_KEY.to_string()),
                Some(auth_db),
            )
            .with_limits(limits),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = serve(listener, gateway, Access::Public, None).await;
        });

        addr
    }

    /// Mint a User-role JWT the gateway accepts, so a gated request gets as far
    /// as the ownership account fetch.
    fn user_token() -> String {
        token_with_role("user")
    }

    /// Mint a JWT the gateway accepts for `role`.
    fn token_with_role(role: &str) -> String {
        let claims = json!({
            "sub": "11111111-1111-4111-8111-111111111111",
            "role": role,
            "exp": (Utc::now().timestamp() + 3600) as usize,
            "iss": "private-channel-auth",
            "aud": "private-channel-gateway",
        });
        encode(
            &Header::new(Algorithm::EdDSA),
            &claims,
            &encoding_key(TEST_JWT_SIGNING_KEY).unwrap(),
        )
        .unwrap()
    }

    /// A raw getAccountInfo POST carrying `token`, i.e. a gated request that
    /// triggers the ownership account fetch.
    fn gated_request(token: &str) -> String {
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"getAccountInfo","params":["So11111111111111111111111111111111111111112"]}"#;
        format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nAuthorization: Bearer {}\r\nContent-Length: {}\r\n\r\n{}",
            token,
            body.len(),
            body
        )
    }

    /// Spawn a backend that reads the request and never answers. Accepted streams
    /// are held open so the gateway sees a hang rather than an EOF, which leaves
    /// the fetch deadline as the only way out.
    async fn start_black_hole_backend() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let _ = stream.read(&mut buf).await;
                held.push(stream);
            }
        });

        addr
    }

    #[tokio::test]
    async fn hung_read_node_returns_503_for_gated_method() {
        let backend = start_black_hole_backend().await;
        let addr = start_auth_gateway(
            &format!("http://{backend}"),
            Limits {
                auth_fetch_timeout: Duration::from_millis(300),
                ..Default::default()
            },
        )
        .await;

        let mut conn = TcpStream::connect(addr).await.unwrap();
        let start = Instant::now();
        conn.write_all(gated_request(&user_token()).as_bytes())
            .await
            .unwrap();

        // With the deadline the gateway answers ~300ms in and closes, so pipelined
        // requests can't queue behind the hung node. Without either, this read hangs.
        let response = read_to_close(&mut conn).await;
        let elapsed = start.elapsed();

        assert_status(&response, 503);
        // The backend holds the connection open, so the deadline is the only way
        // out. An immediate reply would mean the socket broke and the timeout was
        // never exercised.
        assert!(
            elapsed >= Duration::from_millis(250),
            "expected the fetch deadline to fire, got a reply after {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn ownership_fetch_counts_against_the_read_cap() {
        // A gated read stalls in its ownership fetch while holding the only read slot.
        let backend = start_black_hole_backend().await;
        let addr = start_auth_gateway(
            &format!("http://{backend}"),
            Limits {
                max_connections: NonZeroUsize::new(2).unwrap(),
                auth_fetch_timeout: Duration::from_secs(5),
                ..one_read_slot()
            },
        )
        .await;
        let mut held = TcpStream::connect(addr).await.unwrap();
        held.write_all(gated_request(&user_token()).as_bytes())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;

        // A second gated read is shed at once instead of queuing a second fetch.
        let mut shed = TcpStream::connect(addr).await.unwrap();
        let start = Instant::now();
        shed.write_all(gated_request(&user_token()).as_bytes())
            .await
            .unwrap();
        assert_status(&read_to_close(&mut shed).await, 503);
        assert!(start.elapsed() < Duration::from_secs(1));

        // That leaves the second connection slot for a write; 502 means it was served,
        // since this gateway's write node is unreachable.
        let response = send_raw(addr, rpc_request("sendTransaction").as_bytes()).await;
        assert_status(&response, 502);
    }

    #[tokio::test]
    async fn stalled_auth_database_is_bounded_by_the_deadline() {
        // The auth database accepts connections and never answers, so the operator role check hangs.
        let auth_db = start_black_hole_backend().await;
        let read_node = start_mock_http_backend(r#"{"result":7}"#).await;
        let addr = start_auth_gateway_with_db(
            &format!("http://{read_node}"),
            &format!("postgres://postgres:password@{auth_db}/unused"),
            Limits {
                max_forwarded_reads: NonZeroUsize::new(1).unwrap(),
                ..stall_limits()
            },
        )
        .await;

        let timeouts_before = errors_recorded(AUTH_TIMEOUT);
        let mut stalled = TcpStream::connect(addr).await.unwrap();
        let start = Instant::now();
        stalled
            .write_all(gated_request(&token_with_role("operator")).as_bytes())
            .await
            .unwrap();
        assert_status(&read_to_close(&mut stalled).await, 504);
        assert_deadline_fired(start.elapsed());
        assert!(errors_recorded(AUTH_TIMEOUT) > timeouts_before);

        // The read slot it held is free again.
        let response = send_raw(addr, rpc_request("getSlot").as_bytes()).await;
        assert_status(&response, 200);
    }

    #[tokio::test]
    async fn read_node_rpc_error_is_503_not_403() {
        // A node answering with a JSON-RPC error says nothing about ownership, so
        // the caller must not be told the account isn't theirs.
        let backend = start_mock_http_backend(
            r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"node is behind"}}"#,
        )
        .await;
        let addr = start_auth_gateway(&format!("http://{backend}"), Limits::default()).await;

        let response = send_raw(addr, gated_request(&user_token()).as_bytes()).await;
        assert_status(&response, 503);
        assert!(
            response.contains("-32004"),
            "503 body should carry the unavailable code: {response}"
        );
    }

    #[tokio::test]
    async fn nonexistent_account_stays_403() {
        // The read node answered: the account really doesn't exist, so this stays a
        // 403 and the 503 split doesn't swallow it.
        let backend =
            start_mock_http_backend(r#"{"jsonrpc":"2.0","id":1,"result":{"value":null}}"#).await;
        let addr = start_auth_gateway(&format!("http://{backend}"), Limits::default()).await;

        let response = send_raw(addr, gated_request(&user_token()).as_bytes()).await;
        assert_status(&response, 403);
    }

    /// Current value of an error-type counter; tests run in parallel, so only compare for growth.
    fn errors_recorded(error_type: &str) -> f64 {
        metrics::GATEWAY_ERRORS_TOTAL
            .with_label_values(&[error_type])
            .get()
    }

    /// Upstream deadline used by the stall tests below.
    const DEADLINE: Duration = Duration::from_millis(300);

    fn stall_limits() -> Limits {
        Limits {
            upstream_timeout: DEADLINE,
            ..Default::default()
        }
    }

    /// A raw JSON-RPC POST for `method`.
    fn rpc_request(method: &str) -> String {
        let body = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":[]}}"#);
        format!(
            "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    /// Reads until the gateway closes the connection, failing if it is still open after 3s.
    async fn read_to_close(conn: &mut TcpStream) -> String {
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                match conn.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => out.extend_from_slice(&buf[..n]),
                }
            }
        })
        .await
        .expect("gateway hung instead of closing the connection");
        String::from_utf8_lossy(&out).into_owned()
    }

    /// An instant reply would mean the socket broke, not that the deadline fired.
    fn assert_deadline_fired(elapsed: Duration) {
        assert!(
            elapsed >= Duration::from_millis(250),
            "expected the upstream deadline to fire, got a reply after {elapsed:?}"
        );
    }

    /// Spawn a backend that sends headers and 10 of 64 body bytes, then stalls.
    async fn start_stalled_body_backend() -> SocketAddr {
        start_partial_body_backend(true).await
    }

    /// Spawn a backend that sends headers and 10 of 64 body bytes, then stalls if `hold`,
    /// or closes the connection if not.
    async fn start_partial_body_backend(hold: bool) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let _ = stream.read(&mut buf).await;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 64\r\n\r\n{\"jsonrpc\"",
                    )
                    .await;
                if hold {
                    held.push(stream);
                }
            }
        });

        addr
    }

    #[tokio::test]
    async fn redacted_body_read_failure_records_502() {
        // The node closes mid-body, so collecting the page for redaction fails.
        let backend = start_partial_body_backend(false).await;
        let addr = start_auth_gateway(&format!("http://{backend}"), Limits::default()).await;
        let recorded = |status: &str| {
            metrics::GATEWAY_REQUESTS_TOTAL
                .with_label_values(&["getSignatureStatuses", "read", status])
                .get()
        };
        let (ok_before, failed_before) = (recorded("200"), recorded("502"));

        let response = send_raw(addr, rpc_request("getSignatureStatuses").as_bytes()).await;

        assert_status(&response, 502);
        assert!(recorded("502") > failed_before);
        assert_eq!(recorded("200"), ok_before);
    }

    /// Body size large enough to fill every buffer between the gateway and a client that stops reading.
    const LARGE_BODY: usize = 64 * 1024 * 1024;

    /// Spawn a backend that answers every request with `len` bytes, sent as fast as the gateway takes them.
    async fn start_large_body_backend(len: usize) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
                    );
                    if stream.write_all(head.as_bytes()).await.is_err() {
                        return;
                    }
                    let chunk = vec![b'0'; 64 * 1024];
                    let mut sent = 0;
                    while sent < len {
                        let n = chunk.len().min(len - sent);
                        if stream.write_all(&chunk[..n]).await.is_err() {
                            return;
                        }
                        sent += n;
                    }
                });
            }
        });

        addr
    }

    /// Connects with a small receive buffer, so the gateway's writes back up quickly.
    async fn connect_small_window(addr: SocketAddr) -> TcpStream {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        socket.connect(addr).await.unwrap()
    }

    #[tokio::test]
    async fn client_that_stops_reading_releases_its_slot() {
        let read_node = start_large_body_backend(LARGE_BODY).await;
        // One connection slot and one read slot, so a later read proves both were released.
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            &format!("http://{read_node}"),
            Limits {
                max_connections: NonZeroUsize::new(1).unwrap(),
                max_forwarded_reads: NonZeroUsize::new(1).unwrap(),
                upstream_timeout: Duration::from_secs(2),
                ..Default::default()
            },
        )
        .await;

        // Ask for a large body, then never read it.
        let mut stuck = connect_small_window(addr).await;
        stuck
            .write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(3500)).await;

        // Past the deadline the stuck exchange is gone, so an ordinary read is served.
        let mut next = TcpStream::connect(addr).await.unwrap();
        next.write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        let mut buf = [0u8; 1024];
        let n = tokio::time::timeout(Duration::from_secs(2), next.read(&mut buf))
            .await
            .expect("the read should be served, not left waiting")
            .unwrap();
        assert_status(&String::from_utf8_lossy(&buf[..n]), 200);
        drop(next);

        // The stuck client's connection was closed by the gateway, not left open.
        read_to_close(&mut stuck).await;
    }

    #[tokio::test]
    async fn slow_steady_reader_within_the_deadline_gets_the_whole_body() {
        const BODY: usize = 8 * 1024 * 1024;
        let read_node = start_large_body_backend(BODY).await;
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            &format!("http://{read_node}"),
            Limits {
                upstream_timeout: Duration::from_secs(20),
                ..Default::default()
            },
        )
        .await;

        // A small window plus pauses keeps the gateway's writes waiting on this client.
        let mut conn = connect_small_window(addr).await;
        conn.write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        let mut received = Vec::with_capacity(BODY + 1024);
        let mut buf = vec![0u8; 64 * 1024];
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                match conn.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => received.extend_from_slice(&buf[..n]),
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("a steady reader should finish well inside the deadline");

        let head_end = received
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("response head")
            + 4;
        assert_eq!(
            received.len() - head_end,
            BODY,
            "the body must arrive whole"
        );
    }

    #[tokio::test]
    async fn idle_keep_alive_outlives_the_write_deadline() {
        // Every request arms the write deadline, but it only acts on a response waiting on the client.
        let addr =
            start_gateway_with_limits("http://127.0.0.1:1", "http://127.0.0.1:1", stall_limits())
                .await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 1024];
        let request = b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n";

        conn.write_all(request).await.unwrap();
        let n = conn.read(&mut buf).await.unwrap();
        assert_status(&String::from_utf8_lossy(&buf[..n]), 200);

        // Idle well past the deadline, then reuse the same connection.
        tokio::time::sleep(DEADLINE * 3).await;
        conn.write_all(request).await.unwrap();
        let n = tokio::time::timeout(Duration::from_secs(2), conn.read(&mut buf))
            .await
            .expect("the idle connection should still answer")
            .unwrap();
        assert_status(&String::from_utf8_lossy(&buf[..n]), 200);
    }

    #[tokio::test]
    async fn stalled_upstream_headers_return_504() {
        // Reads stall on the read node, sendTransaction on the write node.
        for method in ["getSlot", "sendTransaction"] {
            let stalled = format!("http://{}", start_black_hole_backend().await);
            let (write_url, read_url) = if method == "sendTransaction" {
                (stalled.as_str(), "http://127.0.0.1:1")
            } else {
                ("http://127.0.0.1:1", stalled.as_str())
            };
            let addr = start_gateway_with_limits(write_url, read_url, stall_limits()).await;

            let target = if method == "sendTransaction" {
                "write"
            } else {
                "read"
            };
            let recorded = || {
                metrics::GATEWAY_REQUESTS_TOTAL
                    .with_label_values(&[method, target, "504"])
                    .get()
            };
            let timeouts_before = recorded();

            // Two pipelined requests: the 504 must close the connection and drop the second.
            let mut conn = TcpStream::connect(addr).await.unwrap();
            let start = Instant::now();
            let req = rpc_request(method);
            conn.write_all(format!("{req}{req}").as_bytes())
                .await
                .unwrap();
            let response = read_to_close(&mut conn).await;

            assert_status(&response, 504);
            assert_eq!(
                response.matches("HTTP/1.1 ").count(),
                1,
                "{method}: the pipelined request must not be served: {response}"
            );
            assert_deadline_fired(start.elapsed());
            assert!(recorded() > timeouts_before);
        }
    }

    #[tokio::test]
    async fn stalled_streamed_body_aborts_connection() {
        let backend = start_stalled_body_backend().await;
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            &format!("http://{backend}"),
            stall_limits(),
        )
        .await;

        let timeouts_before = errors_recorded(UPSTREAM_TIMEOUT);
        let mut conn = TcpStream::connect(addr).await.unwrap();
        let start = Instant::now();
        conn.write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        let response = read_to_close(&mut conn).await;
        assert!(errors_recorded(UPSTREAM_TIMEOUT) > timeouts_before);

        // Headers were already sent, so the only signal left is a body shorter than declared.
        assert_status(&response, 200);
        let body = response.split("\r\n\r\n").nth(1).unwrap_or("");
        assert!(
            body.len() < 64,
            "a stalled body must end short of its Content-Length: {response}"
        );
        assert_deadline_fired(start.elapsed());
    }

    #[tokio::test]
    async fn stalled_redacted_body_returns_504() {
        // An anonymous getSignatureStatuses is ungated but redacted, so the body is
        // collected before anything is sent, and no DB query runs.
        let backend = start_stalled_body_backend().await;
        let addr = start_auth_gateway(&format!("http://{backend}"), stall_limits()).await;
        let recorded = |status: &str| {
            metrics::GATEWAY_REQUESTS_TOTAL
                .with_label_values(&["getSignatureStatuses", "read", status])
                .get()
        };
        let (ok_before, timeout_before) = (recorded("200"), recorded("504"));

        let mut conn = TcpStream::connect(addr).await.unwrap();
        let start = Instant::now();
        conn.write_all(rpc_request("getSignatureStatuses").as_bytes())
            .await
            .unwrap();
        let response = read_to_close(&mut conn).await;

        assert_status(&response, 504);
        assert_deadline_fired(start.elapsed());
        // Recorded as the 504 the client got, not the 200 the node's headers carried.
        assert_eq!(recorded("200"), ok_before);
        assert!(recorded("504") > timeout_before);
    }

    #[tokio::test]
    async fn stalled_read_frees_slot_for_send_transaction() {
        let read_node = start_black_hole_backend().await;
        let write_node = start_mock_http_backend(r#"{"result":"sig123"}"#).await;
        let addr = start_gateway_with_limits(
            &format!("http://{write_node}"),
            &format!("http://{read_node}"),
            Limits {
                max_connections: NonZeroUsize::new(1).unwrap(),
                ..stall_limits()
            },
        )
        .await;

        // A read against the stalled node takes the only slot.
        let mut stalled = TcpStream::connect(addr).await.unwrap();
        stalled
            .write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        let response = read_to_close(&mut stalled).await;
        assert_status(&response, 504);

        // The gateway closed that connection, so a write gets the slot.
        let response = send_raw(addr, rpc_request("sendTransaction").as_bytes()).await;
        assert_status(&response, 200);
        assert!(
            response.contains("sig123"),
            "write should reach the healthy node: {response}"
        );
    }

    /// One read slot and a deadline long enough to outlast each read-shedding test.
    fn one_read_slot() -> Limits {
        Limits {
            max_forwarded_reads: NonZeroUsize::new(1).unwrap(),
            upstream_timeout: Duration::from_secs(5),
            ..Default::default()
        }
    }

    /// Sends a read that sits on a stalled node, taking the only read slot.
    async fn hold_read_slot(addr: SocketAddr) -> TcpStream {
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        // Let the gateway take the permit and reach the upstream.
        tokio::time::sleep(Duration::from_millis(200)).await;
        conn
    }

    #[tokio::test]
    async fn read_over_capacity_gets_fast_503_and_close() {
        let read_node = start_black_hole_backend().await;
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            &format!("http://{read_node}"),
            one_read_slot(),
        )
        .await;
        let _held = hold_read_slot(addr).await;
        let shed_before = metrics::GATEWAY_REJECTED_TOTAL
            .with_label_values(&[READ_CAPACITY])
            .get();

        let mut conn = TcpStream::connect(addr).await.unwrap();
        let start = Instant::now();
        conn.write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        let response = read_to_close(&mut conn).await;

        // Shed at once and closed, not queued behind the stalled read.
        assert_status(&response, 503);
        assert!(
            metrics::GATEWAY_REJECTED_TOTAL
                .with_label_values(&[READ_CAPACITY])
                .get()
                > shed_before
        );
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "an over-capacity read must be shed at once, took {:?}",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn send_transaction_succeeds_while_reads_are_shed() {
        let read_node = start_black_hole_backend().await;
        let write_node = start_mock_http_backend(r#"{"result":"sig123"}"#).await;
        // Two connection slots and one read slot: the shed read must leave a slot for the write.
        let addr = start_gateway_with_limits(
            &format!("http://{write_node}"),
            &format!("http://{read_node}"),
            Limits {
                max_connections: NonZeroUsize::new(2).unwrap(),
                ..one_read_slot()
            },
        )
        .await;
        let _held = hold_read_slot(addr).await;

        let mut shed = TcpStream::connect(addr).await.unwrap();
        shed.write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        assert_status(&read_to_close(&mut shed).await, 503);

        let response = send_raw(addr, rpc_request("sendTransaction").as_bytes()).await;
        assert_status(&response, 200);
        assert!(
            response.contains("sig123"),
            "write should reach the healthy node: {response}"
        );
    }

    #[tokio::test]
    async fn streamed_read_keeps_its_slot_until_the_body_ends() {
        let read_node = start_stalled_body_backend().await;
        let addr = start_gateway_with_limits(
            "http://127.0.0.1:1",
            &format!("http://{read_node}"),
            Limits {
                upstream_timeout: Duration::from_secs(1),
                ..one_read_slot()
            },
        )
        .await;

        // The first read has its headers back and is mid-body.
        let mut streaming = TcpStream::connect(addr).await.unwrap();
        streaming
            .write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        let mut buf = [0u8; 1024];
        let n = streaming.read(&mut buf).await.unwrap();
        assert_status(&String::from_utf8_lossy(&buf[..n]), 200);

        // Its handler has returned, but the streaming body still holds the slot.
        let mut second = TcpStream::connect(addr).await.unwrap();
        second
            .write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        assert_status(&read_to_close(&mut second).await, 503);

        // Once the body ends, the slot is free again.
        read_to_close(&mut streaming).await;
        let mut third = TcpStream::connect(addr).await.unwrap();
        third
            .write_all(rpc_request("getSlot").as_bytes())
            .await
            .unwrap();
        let n = tokio::time::timeout(Duration::from_secs(2), third.read(&mut buf))
            .await
            .expect("a read should be forwarded once the slot is free")
            .unwrap();
        assert_status(&String::from_utf8_lossy(&buf[..n]), 200);
    }

    /// Serves `access` with every read slot already taken.
    async fn start_gateway_with_reads_exhausted(
        write_url: &str,
        read_url: &str,
        access: Access,
    ) -> (SocketAddr, OwnedSemaphorePermit) {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();
        let gateway = Arc::new(
            Gateway::new(
                write_url.to_string(),
                read_url.to_string(),
                "*".to_string(),
                None,
                None,
            )
            .with_limits(one_read_slot()),
        );
        let all_reads = Arc::clone(&gateway.read_slots).try_acquire_owned().unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = serve(listener, gateway, access, None).await;
        });
        (addr, all_reads)
    }

    #[tokio::test]
    async fn writes_never_take_read_slots() {
        let write_node = start_mock_http_backend(r#"{"result":"sig123"}"#).await;
        let (addr, _all_reads) = start_gateway_with_reads_exhausted(
            &format!("http://{write_node}"),
            "http://127.0.0.1:1",
            Access::Public,
        )
        .await;

        let response = send_raw(addr, rpc_request("sendTransaction").as_bytes()).await;
        assert_status(&response, 200);
    }

    #[tokio::test]
    async fn internal_reads_are_not_shed() {
        // The cap guards public connection slots; operator reads on the internal listener skip it.
        let read_node = start_mock_http_backend(r#"{"result":7}"#).await;
        let (addr, _all_reads) = start_gateway_with_reads_exhausted(
            "http://127.0.0.1:1",
            &format!("http://{read_node}"),
            Access::Internal,
        )
        .await;

        let response = send_raw(addr, rpc_request("getSlot").as_bytes()).await;
        assert_status(&response, 200);
    }

    /// Serves `access` against `read_url` with every block listing slot already taken.
    async fn start_gateway_with_block_lists_exhausted(
        read_url: &str,
        access: Access,
    ) -> (SocketAddr, OwnedSemaphorePermit) {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();
        let gateway = Arc::new(Gateway::new(
            "http://127.0.0.1:1".to_string(),
            read_url.to_string(),
            "*".to_string(),
            None,
            None,
        ));
        let slots = Arc::clone(&gateway.block_list_slots);
        let free = slots.available_permits() as u32;
        let all_block_lists = slots.try_acquire_many_owned(free).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = serve(listener, gateway, access, None).await;
        });
        (addr, all_block_lists)
    }

    #[tokio::test]
    async fn public_block_list_over_capacity_gets_fast_503_and_close() {
        for method in BLOCK_LIST_METHODS {
            let read_node = start_mock_http_backend(r#"{"result":[]}"#).await;
            let (addr, _all_block_lists) = start_gateway_with_block_lists_exhausted(
                &format!("http://{read_node}"),
                Access::Public,
            )
            .await;
            let shed_before = metrics::GATEWAY_REJECTED_TOTAL
                .with_label_values(&[BLOCK_LIST_CAPACITY])
                .get();

            let mut conn = TcpStream::connect(addr).await.unwrap();
            conn.write_all(rpc_request(method).as_bytes())
                .await
                .unwrap();
            let response = read_to_close(&mut conn).await;

            assert_status(&response, 503);
            assert!(
                metrics::GATEWAY_REJECTED_TOTAL
                    .with_label_values(&[BLOCK_LIST_CAPACITY])
                    .get()
                    > shed_before,
                "{method} should count as a block listing shed"
            );
        }
    }

    #[tokio::test]
    async fn answered_block_lists_release_their_slots() {
        let read_node = start_mock_http_backend(r#"{"result":[]}"#).await;
        let addr =
            start_gateway_with_urls("http://127.0.0.1:1", &format!("http://{read_node}")).await;

        // One more call than there are slots: each must hand its slot back once answered.
        for _ in 0..=Limits::default().max_forwarded_block_lists.get() {
            let response = send_raw(addr, rpc_request("getBlocks").as_bytes()).await;
            assert_status(&response, 200);
        }
    }

    #[tokio::test]
    async fn other_public_reads_pass_while_block_lists_are_full() {
        let read_node = start_mock_http_backend(r#"{"result":7}"#).await;
        let (addr, _all_block_lists) = start_gateway_with_block_lists_exhausted(
            &format!("http://{read_node}"),
            Access::Public,
        )
        .await;

        let response = send_raw(addr, rpc_request("getSlot").as_bytes()).await;
        assert_status(&response, 200);
    }

    #[tokio::test]
    async fn internal_block_lists_are_not_capped() {
        let read_node = start_mock_http_backend(r#"{"result":[]}"#).await;
        let (addr, _all_block_lists) = start_gateway_with_block_lists_exhausted(
            &format!("http://{read_node}"),
            Access::Internal,
        )
        .await;

        let response = send_raw(addr, rpc_request("getBlocks").as_bytes()).await;
        assert_status(&response, 200);
    }

    #[tokio::test]
    async fn streamed_block_list_frees_its_global_slot_at_headers() {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();
        let read_node = start_stalled_body_backend().await;
        let gateway = Arc::new(
            Gateway::new(
                "http://127.0.0.1:1".to_string(),
                format!("http://{read_node}"),
                "*".to_string(),
                None,
                None,
            )
            .with_limits(Limits {
                upstream_timeout: Duration::from_secs(1),
                ..Default::default()
            }),
        );
        let slots = Arc::clone(&gateway.block_list_slots);
        let all = slots.available_permits();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = serve(listener, gateway, Access::Public, None).await;
        });

        // The listing has its headers back and its body never finishes.
        let mut streaming = TcpStream::connect(addr).await.unwrap();
        streaming
            .write_all(rpc_request("getBlocks").as_bytes())
            .await
            .unwrap();
        let mut buf = [0u8; 1024];
        let n = streaming.read(&mut buf).await.unwrap();
        assert_status(&String::from_utf8_lossy(&buf[..n]), 200);

        // The node is done with the database by then, so an unread body holds no global slot.
        assert_eq!(slots.available_permits(), all);
    }

    #[tokio::test]
    async fn one_client_cannot_take_every_block_list_slot() {
        let read_node = start_stalled_body_backend().await;
        let limits = Limits {
            upstream_timeout: Duration::from_secs(1),
            ..Default::default()
        };
        let per_client = limits.block_lists_per_ip();
        assert!(per_client < limits.max_forwarded_block_lists.get());
        let addr =
            start_gateway_with_limits("http://127.0.0.1:1", &format!("http://{read_node}"), limits)
                .await;

        // This client fills its own share with listings that never finish streaming.
        let mut buf = [0u8; 1024];
        let mut streaming = Vec::new();
        for _ in 0..per_client {
            let mut conn = TcpStream::connect(addr).await.unwrap();
            conn.write_all(rpc_request("getBlocks").as_bytes())
                .await
                .unwrap();
            let n = conn.read(&mut buf).await.unwrap();
            assert_status(&String::from_utf8_lossy(&buf[..n]), 200);
            streaming.push(conn);
        }

        // Global slots are still free, but this client gets no more of them.
        let mut over = TcpStream::connect(addr).await.unwrap();
        over.write_all(rpc_request("getBlocks").as_bytes())
            .await
            .unwrap();
        assert_status(&read_to_close(&mut over).await, 503);

        // Once its listings end, its share is free again.
        for mut conn in streaming {
            read_to_close(&mut conn).await;
        }
        let mut again = TcpStream::connect(addr).await.unwrap();
        again
            .write_all(rpc_request("getBlocks").as_bytes())
            .await
            .unwrap();
        let n = tokio::time::timeout(Duration::from_secs(2), again.read(&mut buf))
            .await
            .expect("a listing should be forwarded once the client's share is free")
            .unwrap();
        assert_status(&String::from_utf8_lossy(&buf[..n]), 200);
    }

    #[test]
    fn read_pool_size_is_resolved_like_the_read_node() {
        for (raw, pool) in [
            (None, 32),
            (Some(""), 32),
            (Some("abc"), 32),
            (Some("0"), 32),
            (Some("64"), 64),
            (Some("256"), 256),
            (Some("300"), 256),
        ] {
            assert_eq!(resolve_read_pool_size(raw), pool, "raw {raw:?}");
        }
    }

    #[test]
    fn gateway_block_list_slots_scale_with_pool() {
        for (pool, slots) in [(1, 1), (7, 1), (8, 2), (32, 8), (256, 64)] {
            assert_eq!(Limits::block_list_slots(pool).get(), slots, "pool {pool}");
        }
    }

    #[test]
    fn forwarded_read_limit_must_stay_below_max_connections() {
        let limits = |reads, connections| Limits {
            max_forwarded_reads: NonZeroUsize::new(reads).unwrap(),
            max_connections: NonZeroUsize::new(connections).unwrap(),
            ..Default::default()
        };
        assert!(check_limits(&Limits::default()).is_ok());
        assert!(check_limits(&limits(1023, 1024)).is_ok());
        assert!(check_limits(&limits(1024, 1024)).is_err());
        assert!(check_limits(&limits(2000, 1024)).is_err());
    }

    #[test]
    fn upstream_timeout_flag_is_bounded() {
        let parse = |secs: &str| {
            Args::try_parse_from([
                "gateway",
                "--write-url",
                "http://w",
                "--read-url",
                "http://r",
                "--upstream-timeout-secs",
                secs,
            ])
        };
        // Zero fails every request, and a huge value overflows the deadline math.
        assert!(parse("0").is_err());
        assert!(parse("3601").is_err());
        assert_eq!(parse("3600").unwrap().upstream_timeout_secs, 3600);
    }

    /// Body that never yields, like an upstream that stopped sending.
    struct PendingBody;

    impl Body for PendingBody {
        type Data = Bytes;
        type Error = BoxError;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
            Poll::Pending
        }
    }

    fn full_body(
        data: &'static str,
    ) -> http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError> {
        Full::new(Bytes::from(data))
            .map_err(|never| match never {})
            .boxed_unsync()
    }

    #[tokio::test]
    async fn deadline_body_passes_frames_and_framing() {
        let far = tokio::time::Instant::now() + Duration::from_secs(60);

        // A known length must survive the wrapper, or hyper would switch to chunked.
        let body = DeadlineBody::new(full_body("abc"), far, None);
        assert_eq!(body.size_hint().exact(), Some(3));
        assert!(!body.is_end_stream());
        assert_eq!(&body.collect().await.unwrap().to_bytes()[..], b"abc");

        let empty = DeadlineBody::new(
            Empty::new().map_err(|never| match never {}).boxed_unsync(),
            far,
            None,
        );
        assert!(empty.is_end_stream());
    }

    #[tokio::test]
    async fn deadline_body_errors_once_deadline_passes() {
        let start = Instant::now();
        let mut body = DeadlineBody::new(
            PendingBody.boxed_unsync(),
            tokio::time::Instant::now() + Duration::from_millis(200),
            None,
        );

        let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("the deadline should end a stalled body");
        assert!(
            matches!(frame, Some(Err(_))),
            "a stalled body must error, not end cleanly"
        );
        assert!(start.elapsed() >= Duration::from_millis(150));
    }

    /// Body with a frame ready on every poll, like an upstream that dribbles forever.
    struct EndlessBody;

    impl Body for EndlessBody {
        type Data = Bytes;
        type Error = BoxError;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"x")))))
        }
    }

    #[tokio::test]
    async fn write_deadline_closes_a_connection_whose_client_stopped_reading() {
        // A small pipe the client never reads, and a body that always has data, so hyper's
        // write buffer fills and it stops polling the body.
        let (mut client, server) = tokio::io::duplex(1024);
        let deadline: WriteDeadline = Arc::new(Mutex::new(Some(
            tokio::time::Instant::now() + Duration::from_millis(200),
        )));
        let service = service_fn(|_req| async {
            Ok::<_, std::convert::Infallible>(Response::new(EndlessBody))
        });
        let conn = http1::Builder::new()
            .serve_connection(TokioIo::new(DeadlineIo::new(server, deadline)), service);
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();

        let start = Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(2), conn)
            .await
            .expect("the connection should end once the write deadline passes");
        assert!(result.is_err(), "a stuck write must fail the connection");
        assert!(start.elapsed() >= Duration::from_millis(150));
    }

    #[tokio::test]
    async fn deadline_body_errors_when_frames_keep_arriving() {
        let start = Instant::now();
        let mut body = DeadlineBody::new(
            EndlessBody.boxed_unsync(),
            tokio::time::Instant::now() + Duration::from_millis(200),
            None,
        );

        // Frames never stop, so only the deadline can end this loop.
        loop {
            match body.frame().await {
                Some(Ok(_)) => assert!(
                    start.elapsed() < Duration::from_secs(2),
                    "frames kept flowing past the deadline"
                ),
                Some(Err(_)) => break,
                None => panic!("an endless body must not end cleanly"),
            }
        }
        assert!(start.elapsed() >= Duration::from_millis(150));
    }

    fn parse_args(extra: &[&str]) -> Args {
        let mut argv = vec![
            "gateway",
            "--write-url",
            "http://w",
            "--read-url",
            "http://r",
        ];
        argv.extend_from_slice(extra);
        Args::try_parse_from(argv).expect("test args must parse")
    }

    /// An address nothing listens on, so a run that gets past validation fails to connect.
    const UNREACHABLE_AUTH_DB: &str = "postgres://127.0.0.1:1/auth";

    #[test]
    fn per_ip_cap_must_stay_below_max_connections() {
        let limits = |per_ip, connections| Limits {
            max_connections_per_ip: NonZeroUsize::new(per_ip).unwrap(),
            max_connections: NonZeroUsize::new(connections).unwrap(),
            max_forwarded_reads: NonZeroUsize::new(1).unwrap(),
            ..Default::default()
        };
        assert!(check_limits(&limits(63, 64)).is_ok());
        for (per_ip, connections) in [(64, 64), (65, 64)] {
            let err = check_limits(&limits(per_ip, connections))
                .expect_err("a per-IP cap that is not below the global cap must be refused");
            assert!(err.contains("GATEWAY_MAX_CONNECTIONS_PER_IP"), "got: {err}");
            assert!(err.contains("must be below"), "got: {err}");
        }
    }

    #[test]
    fn jwt_public_key_rule() {
        for off in [None, Some("")] {
            assert_eq!(
                resolve_jwt_public_key(off),
                Ok(None),
                "blank means RBAC off"
            );
        }
        for bad in ["   \t\n", "LEAKMARKER-xyz", TEST_JWT_SIGNING_KEY] {
            let err = resolve_jwt_public_key(Some(bad)).expect_err("must be rejected");
            assert!(err.contains("JWT_PUBLIC_KEY"), "got: {err}");
            assert!(
                !err.contains("LEAK") && !err.contains(TEST_JWT_SIGNING_KEY),
                "leaked: {err}"
            );
        }
        for good in [
            TEST_JWT_PUBLIC_KEY.to_string(),
            format!(" {TEST_JWT_PUBLIC_KEY}\n"),
        ] {
            assert_eq!(resolve_jwt_public_key(Some(&good)), Ok(Some(good.as_str())));
        }
    }

    #[test]
    fn jwt_public_key_previous_rule() {
        let current = TEST_JWT_PUBLIC_KEY;
        let previous = Keypair::new().pubkey().to_string();
        for off in [None, Some(""), Some("  \t\n")] {
            assert_eq!(
                resolve_jwt_public_key_previous(Some(current), off),
                Ok(None)
            );
            assert_eq!(resolve_jwt_public_key_previous(None, off), Ok(None));
        }
        for (current, bad) in [
            (None, previous.clone()),
            (Some(current), "LEAKMARKER-xyz".to_string()),
            (Some(current), current.to_string()),
            (Some(current), format!(" {current}\n")),
        ] {
            let err = resolve_jwt_public_key_previous(current, Some(&bad))
                .expect_err("previous must be refused");
            assert!(err.contains("JWT_PUBLIC_KEY_PREVIOUS"), "got: {err}");
            assert!(!err.contains("LEAK"), "leaked: {err}");
        }
        for good in [previous.clone(), format!(" {previous}\n")] {
            assert_eq!(
                resolve_jwt_public_key_previous(Some(current), Some(&good)),
                Ok(Some(good.as_str()))
            );
        }
    }

    /// Previous is only used when there is a current to rotate from, and blank means off.
    #[test]
    fn the_gateway_holds_current_then_previous() {
        let gateway = |current: Option<&str>, previous: Option<&str>| {
            Gateway::new(
                "http://w".into(),
                "http://r".into(),
                "*".into(),
                current.map(str::to_string),
                None,
            )
            .with_previous_jwt_public_key(previous.map(str::to_string))
        };
        let current = Some(TEST_JWT_PUBLIC_KEY);
        let previous = Keypair::new().pubkey().to_string();
        assert_eq!(gateway(current, None).jwt_keys.len(), 1);
        assert_eq!(gateway(current, Some(" ")).jwt_keys.len(), 1);
        assert_eq!(gateway(current, Some(&previous)).jwt_keys.len(), 2);
        assert_eq!(gateway(None, Some(&previous)).jwt_keys.len(), 0);
        assert_eq!(gateway(Some(" "), Some(&previous)).jwt_keys.len(), 0);
    }

    #[test]
    fn require_jwt_refuses_only_a_blank_key_when_set_to_one() {
        let err = check_require_jwt(Some("1"), false).expect_err("blank key with 1");
        assert!(err.contains("GATEWAY_REQUIRE_JWT"), "got: {err}");
        assert!(err.contains("JWT_PUBLIC_KEY"), "got: {err}");
        assert_eq!(check_require_jwt(Some("1"), true), Ok(()));
        for off in [None, Some(""), Some("0")] {
            assert_eq!(check_require_jwt(off, false), Ok(()), "{off:?}");
        }
    }

    #[test]
    fn a_zero_auth_pool_size_is_rejected_by_the_parser() {
        let parsed = Args::try_parse_from([
            "gateway",
            "--write-url",
            "http://w",
            "--read-url",
            "http://r",
            "--auth-database-max-connections",
            "0",
        ]);
        assert!(parsed.is_err(), "a zero pool panics in sqlx pool creation");
    }

    /// `run` must refuse a bad key before it builds the pool, so the error is the
    /// validation message and not a connection failure to the unreachable database.
    #[tokio::test]
    async fn run_refuses_a_malformed_or_whitespace_key_before_connecting() {
        let marker = "LEAKMARKER-xyz";
        for key in [marker, "   ", TEST_JWT_SIGNING_KEY] {
            let args = parse_args(&[
                "--port",
                "0",
                "--jwt-public-key",
                key,
                "--auth-database-url",
                UNREACHABLE_AUTH_DB,
            ]);
            let err = tokio::time::timeout(Duration::from_secs(5), run(args))
                .await
                .expect("a bad key must be refused, not served")
                .expect_err("a bad key must be refused");
            let msg = err.to_string();
            assert!(msg.contains("JWT_PUBLIC_KEY"), "got: {msg}");
            assert!(!msg.contains(marker), "value leaked: {msg}");
        }
    }

    #[tokio::test]
    async fn run_refuses_equal_connection_caps_before_connecting() {
        let args = parse_args(&[
            "--port",
            "0",
            "--jwt-public-key",
            "",
            "--auth-database-url",
            UNREACHABLE_AUTH_DB,
            "--max-connections",
            "100",
            "--max-connections-per-ip",
            "100",
            "--max-forwarded-reads",
            "50",
        ]);
        let err = tokio::time::timeout(Duration::from_secs(5), run(args))
            .await
            .expect("bad limits must be refused, not served")
            .expect_err("bad limits must be refused");
        assert!(
            err.to_string().contains("GATEWAY_MAX_CONNECTIONS_PER_IP"),
            "got: {err}"
        );
    }

    /// An origin that is not a valid header value would panic every response, so `run`
    /// must refuse it before connecting or binding.
    #[tokio::test]
    async fn run_refuses_an_invalid_cors_origin_before_connecting() {
        let args = parse_args(&[
            "--port",
            "0",
            "--jwt-public-key",
            "",
            "--auth-database-url",
            UNREACHABLE_AUTH_DB,
            "--cors-allowed-origin",
            "https://app.example.com\r\nX-Injected: 1",
        ]);
        let err = tokio::time::timeout(Duration::from_secs(5), run(args))
            .await
            .expect("a bad origin must be refused, not served")
            .expect_err("a bad origin must be refused");
        assert!(
            err.to_string().contains("GATEWAY_CORS_ALLOWED_ORIGIN"),
            "got: {err}"
        );
    }

    /// A valid key passes and reaches the next check, which wants the auth database
    /// next to it.
    #[tokio::test]
    async fn run_accepts_a_valid_key_and_moves_on_to_the_database_check() {
        let mut args = parse_args(&["--port", "0", "--jwt-public-key", TEST_JWT_PUBLIC_KEY]);
        // The flag also reads AUTH_DATABASE_URL from the environment.
        args.auth_database_url = None;
        let err = tokio::time::timeout(Duration::from_secs(5), run(args))
            .await
            .expect("a missing auth database must be refused, not served")
            .expect_err("a key without an auth database is refused");
        assert!(
            err.to_string()
                .contains("AUTH_DATABASE_URL is not configured"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn run_refuses_a_bad_previous_key_before_connecting() {
        let current = TEST_JWT_PUBLIC_KEY;
        let marker = "LEAKMARKER-xyz";
        for (current, previous) in [(current, marker), (current, current), ("", current)] {
            let args = parse_args(&[
                "--port",
                "0",
                "--jwt-public-key",
                current,
                "--jwt-public-key-previous",
                previous,
                "--auth-database-url",
                UNREACHABLE_AUTH_DB,
            ]);
            let err = tokio::time::timeout(Duration::from_secs(5), run(args))
                .await
                .expect("a bad previous key must be refused, not served")
                .expect_err("a bad previous key must be refused");
            let msg = err.to_string();
            assert!(msg.contains("JWT_PUBLIC_KEY_PREVIOUS"), "got: {msg}");
            assert!(!msg.contains(marker), "value leaked: {msg}");
        }
    }

    #[tokio::test]
    async fn run_refuses_a_blank_key_when_jwt_is_required() {
        let mut args = parse_args(&["--port", "0", "--jwt-public-key", "", "--require-jwt", "1"]);
        args.jwt_public_key_previous = None;
        args.auth_database_url = None;
        let err = tokio::time::timeout(Duration::from_secs(5), run(args))
            .await
            .expect("a required but blank key must be refused, not served")
            .expect_err("a required but blank key must be refused");
        assert!(
            err.to_string().contains("GATEWAY_REQUIRE_JWT"),
            "got: {err}"
        );
    }

    /// Blank means RBAC off, so the gateway keeps serving.
    #[tokio::test]
    async fn run_serves_with_a_blank_key() {
        let mut args = parse_args(&["--port", "0", "--jwt-public-key", ""]);
        args.auth_database_url = None;
        // Both also read the environment; unset is the case under test.
        args.require_jwt = None;
        args.jwt_public_key_previous = None;
        let outcome = tokio::time::timeout(Duration::from_millis(500), run(args)).await;
        assert!(
            outcome.is_err(),
            "a blank key must leave the gateway serving"
        );
    }
}
