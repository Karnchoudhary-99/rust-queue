//! TCP server: serves [`Request`](crate::protocol::Request)s over
//! newline-delimited JSON, one thread per connection.
//!
//! A server holds one store per queue name, created lazily on first use:
//!
//! - [`Server::in_memory`] — queues live only in RAM (quick demos).
//! - [`Server::durable`] — each queue is a [`PersistentQueue`] in
//!   `<data-dir>/<queue-name>/`, so tasks survive a server restart.
//!
//! Concurrency model (deliberately simple): all stores sit behind one
//! `Mutex`, locked for the duration of a single request. That makes the
//! server correct under concurrent clients at the cost of throughput —
//! a request never runs in parallel with another. Fine for a queue
//! whose bottleneck is `fsync`, documented as a limitation in
//! `docs/wire-protocol.md`.
//!
//! The server never panics on bad input: a malformed line yields an
//! `error` response and the connection stays open; a line over
//! [`MAX_LINE_BYTES`](crate::protocol::MAX_LINE_BYTES) yields an error
//! and the connection is closed.
use crate::metrics::Metrics;
use crate::persist::PersistentQueue;
use crate::protocol::{
    decode_request, encode_response, Request, Response, MAX_LINE_BYTES, MAX_WAIT_SECS,
};
use crate::queue::{EnqueueOutcome, Queue};
use crate::schedule::ScheduleRegistry;
use crate::stats::QueueStats;
use crate::store::{QueueStore, StoreError};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Current Unix time in seconds (0 if the clock is unavailable).
fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// How often a waiting long-poll claim re-checks the queue: short
/// enough that a task arriving mid-wait is handed out promptly, long
/// enough not to spin the lock. The store lock is released between
/// checks, so other requests proceed while a worker waits.
const LONG_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// The op tag of a request, for metrics counting.
fn op_name(req: &Request) -> &'static str {
    match req {
        Request::Ping => "ping",
        Request::Enqueue { .. } => "enqueue",
        Request::EnqueueMany { .. } => "enqueue_many",
        Request::Import { .. } => "import",
        Request::Claim { .. } => "claim",
        Request::ClaimMany { .. } => "claim_many",
        Request::ClaimAny { .. } => "claim_any",
        Request::Expire { .. } => "expire",
        Request::Ack { .. } => "ack",
        Request::AckMany { .. } => "ack_many",
        Request::GetResult { .. } => "get_result",
        Request::ListTasks { .. } => "list_tasks",
        Request::GetTask { .. } => "get_task",
        Request::QueueStats { .. } => "queue_stats",
        Request::Dump { .. } => "dump",
        Request::Fail { .. } => "fail",
        Request::FailMany { .. } => "fail_many",
        Request::ExtendClaim { .. } => "extend_claim",
        Request::Status { .. } => "status",
        Request::Schedule { .. } => "schedule",
        Request::CancelSchedule { .. } => "cancel_schedule",
        Request::ListSchedules => "list_schedules",
        Request::ListDead { .. } => "list_dead",
        Request::RequeueDead { .. } => "requeue_dead",
        Request::DiscardDead { .. } => "discard_dead",
        Request::Cancel { .. } => "cancel",
        Request::PurgeDead { .. } => "purge_dead",
        Request::PurgeQueue { .. } => "purge_queue",
        Request::SetMaxDepth { .. } => "set_max_depth",
        Request::SetAging { .. } => "set_aging",
        Request::SetRateLimit { .. } => "set_rate_limit",
        Request::SetPaused { .. } => "set_paused",
        Request::SetVisibilityTimeout { .. } => "set_visibility_timeout",
        Request::SetPriority { .. } => "set_priority",
        Request::Authenticate { .. } => "authenticate",
        Request::Shutdown => "shutdown",
    }
}

/// A queue name is also a directory name in durable mode, so it must be
/// a single safe path component: non-empty, no `/` or `\`, not `.`/`..`.
fn valid_queue_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains('\0')
}

/// A factory that opens (or creates) the store for a queue name.
type QueueFactory = dyn Fn(&str) -> Result<Box<dyn QueueStore>, StoreError> + Send + Sync;

/// Whether a queue already has durable state on disk (used by the
/// read-only ops, below). In-memory servers have nothing on disk, so
/// this is always false there.
type QueueExists = dyn Fn(&str) -> bool + Send + Sync;

/// A task-queue server over TCP. Cheap to clone: clones share the same
/// stores, factory, and schedules.
pub struct Server {
    stores: Arc<Mutex<HashMap<String, Box<dyn QueueStore>>>>,
    open: Arc<QueueFactory>,
    /// Whether a queue name already has a store on disk. Read-only
    /// ops (`status`, `list_dead`, `get_result`) load a queue that
    /// exists, but never create one — so a restarted durable server
    /// answers from the real state instead of reporting an unloaded
    /// queue as empty.
    exists: Arc<QueueExists>,
    schedules: Arc<Mutex<ScheduleRegistry>>,
    metrics: Arc<Metrics>,
    /// Where schedules are saved in durable mode (`None` = in-memory).
    schedule_path: Option<PathBuf>,
    /// Set by a `shutdown` request: once true the server takes no
    /// new work (see [`Server::is_draining`]).
    draining: Arc<AtomicBool>,
    /// Requests currently inside [`Server::handle`]. The accept loop
    /// waits for this to reach 0 after draining starts.
    in_flight: Arc<AtomicUsize>,
    /// Shared-secret bearer token, when authentication is enabled
    /// (see [`Server::with_auth_token`]). `None` means no auth: any
    /// connection may send any request, as before. The token is
    /// never logged and never leaves the process except in the
    /// constant-time comparison in [`Server::authenticate`].
    auth_token: Option<std::sync::Arc<str>>,
    /// TLS config, when TLS is enabled (see
    /// [`Server::with_tls_config`]). `None` means plain TCP, as
    /// before. Present only with the `tls` feature.
    #[cfg(feature = "tls")]
    tls_config: Option<std::sync::Arc<rustls::ServerConfig>>,
}

impl Clone for Server {
    fn clone(&self) -> Self {
        Self {
            stores: Arc::clone(&self.stores),
            open: Arc::clone(&self.open),
            exists: Arc::clone(&self.exists),
            schedules: Arc::clone(&self.schedules),
            metrics: Arc::clone(&self.metrics),
            schedule_path: self.schedule_path.clone(),
            draining: Arc::clone(&self.draining),
            in_flight: Arc::clone(&self.in_flight),
            auth_token: self.auth_token.clone(),
            #[cfg(feature = "tls")]
            tls_config: self.tls_config.clone(),
        }
    }
}

impl Server {
    /// Build a server from a queue factory: called with a queue name
    /// whenever a request touches a queue that is not loaded yet.
    /// Read-only ops never create a queue: they load one only when
    /// the `exists` check says it already has durable state.
    pub fn new(
        open: impl Fn(&str) -> Result<Box<dyn QueueStore>, StoreError> + Send + Sync + 'static,
    ) -> Self {
        Self::new_with_exists(open, |_| false)
    }

    /// Like [`Server::new`], with an explicit existence check for
    /// read-only ops: `exists(name)` is true when the queue already
    /// has state to load (a directory on disk in durable mode).
    pub fn new_with_exists(
        open: impl Fn(&str) -> Result<Box<dyn QueueStore>, StoreError> + Send + Sync + 'static,
        exists: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            stores: Arc::new(Mutex::new(HashMap::new())),
            open: Arc::new(open),
            exists: Arc::new(exists),
            schedules: Arc::new(Mutex::new(ScheduleRegistry::new())),
            metrics: Arc::new(Metrics::new()),
            schedule_path: None,
            draining: Arc::new(AtomicBool::new(false)),
            in_flight: Arc::new(AtomicUsize::new(0)),
            auth_token: None,
            #[cfg(feature = "tls")]
            tls_config: None,
        }
    }

    /// Enable shared-secret authentication with `token` (see
    /// `docs/auth.md`). Returns the server so the call chains after
    /// [`Server::in_memory`] / [`Server::durable`]:
    ///
    /// ```no_run
    /// use rust_queue::Server;
    /// let _server = Server::in_memory().with_auth_token("hunter2");
    /// ```
    ///
    /// An empty token is rejected: auth that accepts an empty
    /// secret is auth in name only. When enabled, every wire
    /// connection must authenticate first and every admin HTTP
    /// request must carry `Authorization: Bearer <token>`.
    pub fn with_auth_token(self, token: impl Into<String>) -> Self {
        let token = token.into();
        assert!(
            !token.is_empty(),
            "auth token must not be empty: a server with an empty token would authenticate anyone who guessed nothing"
        );
        Self {
            auth_token: Some(token.into()),
            ..self
        }
    }

    /// True when a token is configured: wire connections must
    /// authenticate and admin requests must carry a Bearer header.
    pub fn requires_auth(&self) -> bool {
        self.auth_token.is_some()
    }

    /// Serve the wire protocol over TLS (see `docs/tls.md`) with a
    /// pre-built rustls config. Returns the server so the call
    /// chains after [`Server::in_memory`] / [`Server::durable`]:
    ///
    /// ```no_run
    /// # #[cfg(feature = "tls")]
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use rust_queue::Server;
    /// let config = rust_queue::tls::load_server_config(
    ///     std::path::Path::new("server.crt"),
    ///     std::path::Path::new("server.key"),
    /// )?;
    /// let _server = Server::in_memory().with_tls_config(config);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Only the wire port is TLS: the admin HTTP port stays plain
    /// HTTP. A client that speaks plain TCP to a TLS server gets
    /// its connection closed after a failed handshake — the two
    /// protocols are never mixed on one port.
    #[cfg(feature = "tls")]
    pub fn with_tls_config(self, config: rustls::ServerConfig) -> Self {
        Self {
            tls_config: Some(std::sync::Arc::new(config)),
            ..self
        }
    }

    /// Like [`Server::with_tls_config`], loading the certificate
    /// chain and private key from PEM files. Fails (instead of
    /// serving plain by accident) when either file is missing or
    /// unparseable, or the key does not match the certificate.
    #[cfg(feature = "tls")]
    pub fn with_tls_files(
        self,
        cert_path: &std::path::Path,
        key_path: &std::path::Path,
    ) -> Result<Self, crate::tls::TlsError> {
        let config = crate::tls::load_server_config(cert_path, key_path)?;
        Ok(self.with_tls_config(config))
    }

    /// True when TLS is enabled on the wire port.
    #[cfg(feature = "tls")]
    pub fn tls_enabled(&self) -> bool {
        self.tls_config.is_some()
    }

    /// The TLS config, if one is set (cloned `Arc`, cheap).
    #[cfg(feature = "tls")]
    fn tls_config(&self) -> Option<std::sync::Arc<rustls::ServerConfig>> {
        self.tls_config.clone()
    }

    /// Check a presented token against the configured one. When no
    /// token is configured every token is accepted (auth is off, so
    /// there is nothing to check against). The comparison is
    /// constant-time in content — see
    /// [`crate::auth::constant_time_eq`].
    pub fn authenticate(&self, token: &str) -> bool {
        match &self.auth_token {
            None => true,
            Some(expected) => crate::auth::constant_time_eq(token, expected),
        }
    }

    /// In-memory server: queues vanish when the process exits.
    pub fn in_memory() -> Self {
        Self::new(|name| Ok(Box::new(Queue::new(name))))
    }

    /// Durable server: each queue is persisted under
    /// `<data-dir>/<queue-name>/` and reloaded on first use after a
    /// restart. Schedules live in `<data-dir>/schedules.json` and are
    /// reloaded at startup; a corrupt schedules file is logged and
    /// the server starts with an empty registry (queued tasks are
    /// the durable-critical state — schedules can be re-registered).
    pub fn durable(data_dir: impl Into<PathBuf>) -> Self {
        let data_dir = data_dir.into();
        let schedule_path = data_dir.join("schedules.json");
        let schedules = match ScheduleRegistry::load(&schedule_path) {
            Ok(reg) => reg,
            Err(e) => {
                eprintln!("rq-server: ignoring corrupt schedules file {schedule_path:?}: {e}");
                ScheduleRegistry::new()
            }
        };
        let exists_dir = data_dir.clone();
        let mut server = Self::new_with_exists(
            move |name| {
                let queue = PersistentQueue::open(data_dir.join(name), name)?;
                Ok(Box::new(queue))
            },
            move |name| exists_dir.join(name).is_dir(),
        );
        server.schedules = Arc::new(Mutex::new(schedules));
        server.schedule_path = Some(schedule_path);
        server
    }

    /// Save the schedule registry to disk when durable. Failures are
    /// logged, not fatal: the in-memory registry stays correct, and
    /// only a restart would lose the change.
    fn save_schedules(&self) {
        let Some(path) = &self.schedule_path else {
            return;
        };
        let schedules = self.schedules.lock().unwrap_or_else(|e| e.into_inner());
        if let Err(e) = schedules.save(path) {
            eprintln!("rq-server: failed to save schedules to {path:?}: {e}");
        }
    }

    /// Load the store for `queue`, creating it via the factory when it
    /// is not loaded yet. Note: an ack/fail/claim against a never-seen
    /// queue name creates that (empty) queue — see `docs/wire-protocol.md`.
    fn store<'a>(
        &self,
        stores: &'a mut HashMap<String, Box<dyn QueueStore>>,
        queue: &str,
    ) -> Result<&'a mut Box<dyn QueueStore>, StoreError> {
        if !valid_queue_name(queue) {
            return Err(StoreError::Queue(crate::queue::QueueError::NotFound(
                format!("invalid queue name: {queue}"),
            )));
        }
        if !stores.contains_key(queue) {
            let store = (self.open)(queue)?;
            stores.insert(queue.to_string(), store);
        }
        Ok(stores.get_mut(queue).expect("just inserted"))
    }

    /// Load the store for `queue` for a read-only op: the queue is
    /// returned when already loaded, or loaded from disk when the
    /// `exists` check says it has durable state. `None` means the
    /// queue was never seen and has nothing on disk — the caller
    /// reports empty/zero/`None` without creating anything. A
    /// queue name that fails validation is an error, like
    /// [`Server::store`]: a read must not be smuggled past the
    /// name check by being read-only.
    fn store_if_exists<'a>(
        &self,
        stores: &'a mut HashMap<String, Box<dyn QueueStore>>,
        queue: &str,
    ) -> Result<Option<&'a mut Box<dyn QueueStore>>, StoreError> {
        if !valid_queue_name(queue) {
            return Err(StoreError::Queue(crate::queue::QueueError::NotFound(
                format!("invalid queue name: {queue}"),
            )));
        }
        if !stores.contains_key(queue) {
            if !(self.exists)(queue) {
                return Ok(None);
            }
            let store = (self.open)(queue)?;
            stores.insert(queue.to_string(), store);
        }
        Ok(stores.get_mut(queue))
    }

    /// Handle one request and produce its response. Pure except for the
    /// shared store lock — no sockets involved, so tests can drive the
    /// server without a network. Every handled request is counted in
    /// the server's [`metrics`](Self::metrics). The request counts as
    /// in flight from entry until the response is produced, so the
    /// drain logic in [`Server::serve`] can wait for quiescence.
    pub fn handle(&self, req: Request) -> Response {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        let op = op_name(&req);
        let resp = self.dispatch(req);
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.record(op, &resp);
        resp
    }

    /// True once a `shutdown` was requested: the server takes no new
    /// work. In-flight requests and ack/fail/status/ping keep working
    /// so tasks already claimed can finish.
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// Requests currently inside [`Server::handle`].
    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }

    /// Tasks currently claimed across all loaded queues — work handed
    /// out but not yet acked or failed. The drain waits for these
    /// too (bounded by the drain timeout), so a worker holding a
    /// task gets a chance to finish it before the process exits.
    /// Unloaded queues hold no claimed tasks by definition.
    pub fn claimed_total(&self) -> usize {
        let now = now_secs();
        let stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        stores.values().map(|store| store.counts(now).1).sum()
    }

    /// Start draining: set the draining flag and return how many
    /// requests are in flight right now, excluding the shutdown
    /// request itself (it returns immediately). Idempotent — a second
    /// shutdown just re-reports the current count.
    pub fn request_shutdown(&self) -> usize {
        self.draining.store(true, Ordering::SeqCst);
        self.in_flight().saturating_sub(1)
    }

    /// The shared metrics counters for this server.
    pub fn metrics(&self) -> Arc<Metrics> {
        Arc::clone(&self.metrics)
    }

    /// Names of the queues currently loaded (read-only snapshot).
    pub fn queue_names(&self) -> Vec<String> {
        let stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        let mut names: Vec<String> = stores.keys().cloned().collect();
        names.sort();
        names
    }

    /// Counts for one loaded queue, or `None` when the queue was never
    /// seen. Read-only: it does not create the queue.
    pub fn counts_for(&self, queue: &str) -> Option<crate::store::QueueCounts> {
        let stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        stores.get(queue).map(|store| store.counts(now_secs()))
    }

    /// Whether one loaded queue is paused, or `None` when the queue
    /// was never seen. Read-only: it does not create the queue.
    pub fn paused_for(&self, queue: &str) -> Option<bool> {
        let stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        stores.get(queue).map(|store| store.is_paused())
    }

    /// Statistics for one loaded queue, or `None` when the queue was
    /// never seen. Read-only: it does not create the queue.
    pub fn stats_for(&self, queue: &str) -> Option<QueueStats> {
        let stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        stores.get(queue).map(|store| store.stats(now_secs()))
    }

    /// Count one handled request: a successful op bumps its counter,
    /// any error response bumps `errors`.
    fn record(&self, op: &str, resp: &Response) {
        if matches!(resp, Response::Error { .. }) {
            self.metrics.inc_errors();
            return;
        }
        match (op, resp) {
            ("enqueue", Response::Enqueued { duplicate, .. }) => {
                self.metrics.inc_enqueued();
                if *duplicate {
                    self.metrics.inc_duplicates();
                }
            }
            ("enqueue_many", Response::EnqueuedMany { ids, .. }) => {
                for _ in ids {
                    self.metrics.inc_enqueued();
                }
            }
            (
                "claim" | "claim_any",
                Response::Claimed {
                    task: Some(task), ..
                },
            ) => {
                self.metrics.inc_claimed();
                if task.effective_priority > task.task.priority {
                    self.metrics.inc_aged_claims();
                }
            }
            ("claim_many", Response::ClaimedMany { tasks, .. }) => {
                for task in tasks {
                    self.metrics.inc_claimed();
                    if task.effective_priority > task.task.priority {
                        self.metrics.inc_aged_claims();
                    }
                }
            }
            ("ack", Response::Acked { result_stored, .. }) => {
                self.metrics.inc_acked();
                if *result_stored {
                    self.metrics.inc_results_stored();
                }
            }
            ("ack_many", Response::AckedMany { acked, .. }) => {
                for _ in acked {
                    self.metrics.inc_acked();
                }
            }
            ("fail", Response::Failed { state, .. }) => {
                self.metrics.inc_failed();
                if *state == crate::task::TaskState::Dead {
                    self.metrics.inc_dead_lettered();
                }
            }
            ("fail_many", Response::FailedMany { failed, .. }) => {
                for outcome in failed {
                    self.metrics.inc_failed();
                    if outcome.state == crate::task::TaskState::Dead {
                        self.metrics.inc_dead_lettered();
                    }
                }
            }
            ("schedule", Response::Scheduled { .. }) => self.metrics.inc_schedules_registered(),
            ("cancel_schedule", Response::ScheduleCancelled { .. }) => {
                self.metrics.inc_schedules_cancelled()
            }
            ("set_paused", Response::PausedSet { .. }) => self.metrics.inc_pause_changes(),
            ("set_priority", Response::PrioritySet { .. }) => self.metrics.inc_priority_changes(),
            ("cancel", Response::Cancelled { .. }) => self.metrics.inc_cancelled(),
            _ => {}
        }
    }

    /// One ordered claim attempt across `queues`: the first queue
    /// with a claimable task wins, and the response names that queue.
    /// Every name is validated before any claim is attempted, so a
    /// bad name fails without claiming from an earlier queue; an
    /// empty list is an error. A paused queue yields nothing and the
    /// attempt moves on to the next queue, like a single claim on a
    /// paused queue yields nothing. When no queue has a task the
    /// answer is an empty claim naming the first queue — the
    /// `queue` field has no better value then, and the typed client
    /// ignores it on `None` anyway.
    fn claim_any_attempt(
        &self,
        stores: &mut HashMap<String, Box<dyn QueueStore>>,
        queues: &[String],
        visibility_timeout_secs: Option<u64>,
        now: u64,
    ) -> Response {
        if queues.is_empty() {
            return Response::Error {
                message: "claim_any needs at least one queue".to_string(),
            };
        }
        for queue in queues {
            if !valid_queue_name(queue) {
                return Response::Error {
                    message: format!("invalid queue name: {queue}"),
                };
            }
        }
        for queue in queues {
            match self.store(stores, queue) {
                Ok(store) => {
                    let secs =
                        visibility_timeout_secs.unwrap_or_else(|| store.visibility_timeout_secs());
                    match store.claim(now, secs) {
                        Ok(Some(task)) => {
                            return Response::Claimed {
                                queue: queue.clone(),
                                task: Some(task),
                            };
                        }
                        Ok(None) => continue,
                        Err(e) => {
                            return Response::Error {
                                message: e.to_string(),
                            };
                        }
                    }
                }
                Err(e) => {
                    return Response::Error {
                        message: e.to_string(),
                    };
                }
            }
        }
        Response::Claimed {
            queue: queues[0].clone(),
            task: None,
        }
    }

    /// Long-poll claim: try once, and while nothing is claimable
    /// and the wait budget remains, release the store lock, sleep
    /// [`LONG_POLL_INTERVAL`], and try again. The lock is never held
    /// while sleeping, so enqueues (and other requests) proceed while
    /// a worker waits — a waiting claim must not stall the server.
    /// A claim that arrives while the server starts draining answers
    /// at once instead of waiting out its budget, so a shutdown is
    /// never held up by a long-poll. Claims served after waiting
    /// count as `long_poll_served`; claims that wait the whole budget
    /// and get nothing count as `long_poll_timeouts`.
    fn claim_with_wait(&self, req: Request) -> Response {
        let (queue, visibility_timeout_secs, wait_secs, many, count) = match req {
            Request::Claim {
                queue,
                visibility_timeout_secs,
                wait_secs,
            } => (queue, visibility_timeout_secs, wait_secs, false, 1),
            Request::ClaimMany {
                queue,
                visibility_timeout_secs,
                wait_secs,
                count,
            } => (queue, visibility_timeout_secs, wait_secs, true, count),
            _ => unreachable!("claim_with_wait called with a non-claim request"),
        };
        if wait_secs > MAX_WAIT_SECS {
            return Response::Error {
                message: format!("wait_secs must be 0..={MAX_WAIT_SECS}"),
            };
        }
        let deadline = Instant::now() + Duration::from_secs(wait_secs);
        let mut waited = false;
        loop {
            let resp = {
                let now = now_secs();
                let mut stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
                match self.store(&mut stores, &queue) {
                    // An omitted per-call timeout resolves against
                    // the queue's configured timeout — the queue
                    // owns the default, the claim only overrides it.
                    Ok(store) if many => {
                        let secs = visibility_timeout_secs
                            .unwrap_or_else(|| store.visibility_timeout_secs());
                        match store.claim_many(now, secs, count) {
                            Ok(tasks) => Response::ClaimedMany {
                                queue: queue.clone(),
                                tasks,
                            },
                            Err(e) => Response::Error {
                                message: e.to_string(),
                            },
                        }
                    }
                    Ok(store) => {
                        let secs = visibility_timeout_secs
                            .unwrap_or_else(|| store.visibility_timeout_secs());
                        match store.claim(now, secs) {
                            Ok(task) => Response::Claimed {
                                queue: queue.clone(),
                                task,
                            },
                            Err(e) => Response::Error {
                                message: e.to_string(),
                            },
                        }
                    }
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            };
            let served = match &resp {
                Response::Claimed { task: Some(_), .. } => true,
                Response::ClaimedMany { tasks, .. } => !tasks.is_empty(),
                _ => false,
            };
            if served {
                if waited {
                    self.metrics.inc_long_poll_served();
                }
                return resp;
            }
            // A real error (bad queue name, journal failure) will not
            // fix itself by waiting: answer at once.
            if matches!(resp, Response::Error { .. }) {
                return resp;
            }
            if self.is_draining() || Instant::now() >= deadline {
                if !self.is_draining() {
                    self.metrics.inc_long_poll_timeouts();
                }
                return resp;
            }
            waited = true;
            std::thread::sleep(LONG_POLL_INTERVAL);
        }
    }

    /// Long-poll multi-queue claim: the same wait loop as
    /// [`claim_with_wait`](Self::claim_with_wait), but each attempt
    /// tries every queue in order ([`claim_any_attempt`](Self::claim_any_attempt)).
    /// A task arriving in *any* of the queues serves the claim; the
    /// metrics count it exactly like a waited single-queue claim.
    fn claim_any_with_wait(&self, req: Request) -> Response {
        let (queues, visibility_timeout_secs, wait_secs) = match req {
            Request::ClaimAny {
                queues,
                visibility_timeout_secs,
                wait_secs,
            } => (queues, visibility_timeout_secs, wait_secs),
            _ => unreachable!("claim_any_with_wait called with a non-claim_any request"),
        };
        if wait_secs > MAX_WAIT_SECS {
            return Response::Error {
                message: format!("wait_secs must be 0..={MAX_WAIT_SECS}"),
            };
        }
        let deadline = Instant::now() + Duration::from_secs(wait_secs);
        let mut waited = false;
        loop {
            let resp = {
                let now = now_secs();
                let mut stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
                self.claim_any_attempt(&mut stores, &queues, visibility_timeout_secs, now)
            };
            let served = matches!(&resp, Response::Claimed { task: Some(_), .. });
            if served {
                if waited {
                    self.metrics.inc_long_poll_served();
                }
                return resp;
            }
            // A real error (empty list, bad queue name, journal
            // failure) will not fix itself by waiting: answer at once.
            if matches!(resp, Response::Error { .. }) {
                return resp;
            }
            if self.is_draining() || Instant::now() >= deadline {
                if !self.is_draining() {
                    self.metrics.inc_long_poll_timeouts();
                }
                return resp;
            }
            waited = true;
            std::thread::sleep(LONG_POLL_INTERVAL);
        }
    }

    /// The request handling itself, split out so [`handle`](Self::handle)
    /// can count every request — including ones that return early.
    fn dispatch(&self, req: Request) -> Response {
        let now = now_secs();
        // While draining, no new work is accepted: enqueues, claims
        // and schedules are rejected, but ack/fail (so claimed tasks
        // can finish), status/ping and dead-letter admin keep working.
        if self.is_draining()
            && matches!(
                req,
                Request::Enqueue { .. }
                    | Request::EnqueueMany { .. }
                    | Request::Import { .. }
                    | Request::Claim { .. }
                    | Request::ClaimMany { .. }
                    | Request::ClaimAny { .. }
                    | Request::Schedule { .. }
            )
        {
            return Response::Error {
                message: "server is draining: no new work accepted".to_string(),
            };
        }
        // A claim that asks to wait is handled by the long-poll
        // loop, which releases the store lock between checks — it
        // must not run under the single lock the rest of dispatch
        // holds for the whole request.
        let wants_wait = match &req {
            Request::Claim { wait_secs, .. }
            | Request::ClaimMany { wait_secs, .. }
            | Request::ClaimAny { wait_secs, .. } => *wait_secs > 0,
            _ => false,
        };
        if wants_wait {
            return match req {
                Request::ClaimAny { .. } => self.claim_any_with_wait(req),
                _ => self.claim_with_wait(req),
            };
        }
        let mut stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        match req {
            Request::Ping => Response::Pong,
            Request::Authenticate { token } => {
                // No store involved: authenticating must work even
                // while draining (a worker reconnecting mid-drain
                // still needs to ack), and must never create a queue.
                if self.authenticate(&token) {
                    Response::Authenticated
                } else {
                    self.metrics.inc_auth_failures();
                    Response::Error {
                        message: "authentication failed".to_string(),
                    }
                }
            }
            Request::Shutdown => {
                let in_flight = self.request_shutdown();
                Response::ShuttingDown { in_flight }
            }
            Request::Enqueue {
                queue,
                mut task,
                delay_secs,
                ttl_secs,
            } => {
                match self.store(&mut stores, &queue) {
                    Ok(store) => {
                        // The server is authoritative about which queue a
                        // task belongs to, and stamps creation time when
                        // the client left it unset. A requested delay
                        // moves the task's earliest claim time forward.
                        task.queue = queue.clone();
                        if task.created_at == 0 {
                            task.created_at = now;
                        }
                        if delay_secs > 0 {
                            task.not_before = now + delay_secs;
                        }
                        if ttl_secs > 0 {
                            task.expires_at = now + ttl_secs;
                        }
                        let id = task.id.clone();
                        match store.enqueue_idempotent(task) {
                            Ok(EnqueueOutcome::Enqueued) => Response::Enqueued {
                                queue,
                                id,
                                duplicate: false,
                            },
                            Ok(EnqueueOutcome::Duplicate(existing)) => Response::Enqueued {
                                queue,
                                id: existing,
                                duplicate: true,
                            },
                            Err(e) => {
                                // Backpressure is its own signal, not
                                // a generic error: count rejections
                                // separately so operators can alert on
                                // a full queue without wading through
                                // every error.
                                if e.is_queue_full() {
                                    self.metrics.inc_rejected();
                                } else if e.is_rate_limited() {
                                    self.metrics.inc_rate_limited();
                                }
                                Response::Error {
                                    message: e.to_string(),
                                }
                            }
                        }
                    }
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::EnqueueMany {
                queue,
                mut tasks,
                delay_secs,
                ttl_secs,
            } => match self.store(&mut stores, &queue) {
                Ok(store) => {
                    for task in &mut tasks {
                        task.queue = queue.clone();
                        if task.created_at == 0 {
                            task.created_at = now;
                        }
                        if delay_secs > 0 {
                            task.not_before = now + delay_secs;
                        }
                        if ttl_secs > 0 {
                            task.expires_at = now + ttl_secs;
                        }
                    }
                    let ids: Vec<String> = tasks.iter().map(|t| t.id.clone()).collect();
                    match store.enqueue_many(tasks) {
                        Ok(()) => Response::EnqueuedMany { queue, ids },
                        Err(e) => {
                            if e.is_queue_full() {
                                self.metrics.inc_rejected();
                            } else if e.is_rate_limited() {
                                self.metrics.inc_rate_limited();
                            }
                            Response::Error {
                                message: e.to_string(),
                            }
                        }
                    }
                }
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::Import { queue, mut tasks } => match self.store(&mut stores, &queue) {
                Ok(store) => {
                    // Like a fresh enqueue, the server stamps the
                    // creation time when the client left it unset —
                    // a dump from a queue with no clock must not
                    // come back looking infinitely old to aging.
                    // The queue field is re-stamped by the import
                    // itself, so tasks keep their original ids.
                    for task in &mut tasks {
                        if task.created_at == 0 {
                            task.created_at = now;
                        }
                    }
                    match store.import_tasks(tasks, now) {
                        Ok(outcome) => {
                            self.metrics.add_imported(outcome.imported.len() as u64);
                            self.metrics
                                .add_import_skipped(outcome.skipped.len() as u64);
                            Response::Imported {
                                queue,
                                imported: outcome.imported,
                                skipped: outcome
                                    .skipped
                                    .into_iter()
                                    .map(|(id, message)| crate::protocol::BatchError {
                                        id,
                                        message,
                                    })
                                    .collect(),
                            }
                        }
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    }
                }
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::Claim {
                queue,
                visibility_timeout_secs,
                ..
            } => match self.store(&mut stores, &queue) {
                Ok(store) => {
                    let secs =
                        visibility_timeout_secs.unwrap_or_else(|| store.visibility_timeout_secs());
                    match store.claim(now, secs) {
                        Ok(task) => Response::Claimed { queue, task },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    }
                }
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::ClaimMany {
                queue,
                visibility_timeout_secs,
                count,
                ..
            } => match self.store(&mut stores, &queue) {
                Ok(store) => {
                    let secs =
                        visibility_timeout_secs.unwrap_or_else(|| store.visibility_timeout_secs());
                    match store.claim_many(now, secs, count) {
                        Ok(tasks) => Response::ClaimedMany { queue, tasks },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    }
                }
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::ClaimAny {
                queues,
                visibility_timeout_secs,
                ..
            } => self.claim_any_attempt(&mut stores, &queues, visibility_timeout_secs, now),
            Request::Expire { queue } => match self.store(&mut stores, &queue) {
                Ok(store) => match store.expire(now) {
                    Ok(ids) => Response::Expired { queue, ids },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::Ack { queue, id, result } => match self.store(&mut stores, &queue) {
                Ok(store) => {
                    let result_stored = result.is_some();
                    // Both paths go through `ack_with_result` with the
                    // server clock: a plain ack records its processing
                    // sample like an ack with a result does (the
                    // clock-less `ack` records none).
                    let acked = store.ack_with_result(&id, result, now);
                    match acked {
                        Ok(task) => Response::Acked {
                            queue,
                            id: task.id,
                            result_stored,
                        },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    }
                }
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::AckMany { queue, ids } => match self.store(&mut stores, &queue) {
                // Acks are not new work: they stay available while
                // draining, like a single ack, so a worker finishing
                // a batch during a drain can still complete it.
                Ok(store) => match store.ack_many(&ids, now) {
                    Ok((acked, errors)) => Response::AckedMany {
                        queue,
                        acked,
                        errors: errors
                            .into_iter()
                            .map(|(id, message)| crate::protocol::BatchError { id, message })
                            .collect(),
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::GetResult { queue, id } => {
                // Read-only like status: it must not create the queue,
                // but a queue that exists on disk (durable mode, after
                // a restart) is loaded — otherwise a stored result
                // would be invisible until some mutating op happened
                // to load the queue first.
                match self.store_if_exists(&mut stores, &queue) {
                    Ok(Some(store)) => Response::TaskResult {
                        queue,
                        id: id.clone(),
                        result: store.result(&id),
                    },
                    Ok(None) => Response::TaskResult {
                        queue,
                        id,
                        result: None,
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::Fail {
                queue,
                id,
                backoff_secs,
            } => match self.store(&mut stores, &queue) {
                Ok(store) => {
                    // An explicit backoff overrides the task's policy
                    // for this one failure; None means "use the policy".
                    let result = match backoff_secs {
                        Some(backoff) => store.fail(&id, now, backoff),
                        None => store.fail_with_policy(&id, now),
                    };
                    match result {
                        Ok(state) => Response::Failed { queue, id, state },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    }
                }
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::FailMany { queue, ids } => match self.store(&mut stores, &queue) {
                // Failing is not new work: it stays available while
                // draining, like a single fail, so a worker finishing
                // a batch during a drain can still report it.
                Ok(store) => match store.fail_many(&ids, now) {
                    Ok((failed, errors)) => Response::FailedMany {
                        queue,
                        failed: failed
                            .into_iter()
                            .map(|(id, state)| crate::protocol::FailedOutcome { id, state })
                            .collect(),
                        errors: errors
                            .into_iter()
                            .map(|(id, message)| crate::protocol::BatchError { id, message })
                            .collect(),
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::ExtendClaim {
                queue,
                id,
                extra_secs,
            } => match self.store(&mut stores, &queue) {
                // Renewing a lease is not new work: it stays available
                // while draining, like ack/fail, so a worker finishing
                // its task during a drain can still hold its claim.
                Ok(store) => match store.extend_claim(&id, now, extra_secs) {
                    Ok(claim_deadline) => {
                        self.metrics.inc_claims_extended();
                        Response::ClaimExtended {
                            queue,
                            id,
                            claim_deadline,
                        }
                    }
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::Status { queue } => {
                // Status is read-only: it must not create the queue,
                // but a queue that exists on disk (durable mode, after
                // a restart) is loaded so the counts are real, not
                // zeros for an unloaded queue.
                // `in_flight` excludes this status request itself (it
                // returns immediately), so a drain-wait loop polling
                // status can observe 0 and know the server is quiet.
                let in_flight = self.in_flight().saturating_sub(1);
                match self.store_if_exists(&mut stores, &queue) {
                    Ok(Some(store)) => {
                        let (queued, claimed, delayed, waiting, dead) = store.counts(now);
                        Response::Status {
                            queue,
                            queued,
                            claimed,
                            delayed,
                            waiting,
                            dead,
                            draining: self.is_draining(),
                            in_flight,
                            max_depth: store.max_depth(),
                            aging: store.aging(),
                            rate_limit: store.rate_limit(),
                            paused: store.is_paused(),
                            visibility_timeout_secs: store.visibility_timeout_secs(),
                        }
                    }
                    Ok(None) => Response::Status {
                        queue,
                        queued: 0,
                        claimed: 0,
                        delayed: 0,
                        waiting: 0,
                        dead: 0,
                        draining: self.is_draining(),
                        in_flight,
                        max_depth: None,
                        aging: None,
                        rate_limit: None,
                        paused: false,
                        visibility_timeout_secs: crate::queue::DEFAULT_VISIBILITY_TIMEOUT_SECS,
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::Schedule {
                queue,
                payload,
                priority,
                max_attempts,
                retry_policy,
                interval_secs,
            } => {
                if !valid_queue_name(&queue) {
                    return Response::Error {
                        message: format!("invalid queue name: {queue}"),
                    };
                }
                let result = {
                    let mut schedules = self.schedules.lock().unwrap_or_else(|e| e.into_inner());
                    schedules.add_with_policy(
                        queue.clone(),
                        payload,
                        priority,
                        max_attempts,
                        retry_policy.unwrap_or_default(),
                        interval_secs,
                        now,
                    )
                };
                match result {
                    Ok(schedule) => {
                        self.save_schedules();
                        Response::Scheduled {
                            id: schedule.id,
                            queue,
                            next_run_at: schedule.next_run_at,
                        }
                    }
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::CancelSchedule { id } => {
                let removed = {
                    let mut schedules = self.schedules.lock().unwrap_or_else(|e| e.into_inner());
                    schedules.remove(&id)
                };
                if removed {
                    self.save_schedules();
                    Response::ScheduleCancelled { id }
                } else {
                    Response::Error {
                        message: format!("schedule {id} not found"),
                    }
                }
            }
            Request::ListSchedules => {
                let schedules = self.schedules.lock().unwrap_or_else(|e| e.into_inner());
                Response::Schedules {
                    schedules: schedules.list(),
                }
            }
            Request::ListDead { queue } => {
                // Read-only like status: it must not create the queue,
                // but a queue that exists on disk is loaded so the
                // list is real.
                match self.store_if_exists(&mut stores, &queue) {
                    Ok(Some(store)) => Response::DeadTasks {
                        queue,
                        tasks: store.dead_tasks(),
                    },
                    Ok(None) => Response::DeadTasks {
                        queue,
                        tasks: vec![],
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::ListTasks {
                queue,
                state,
                label,
                limit,
                offset,
            } => {
                // Read-only like list_dead: never creates the queue,
                // but loads one that exists on disk so the list is
                // real. Also stays available while draining — an
                // operator inspecting a draining queue is exactly
                // when this is needed.
                match self.store_if_exists(&mut stores, &queue) {
                    Ok(Some(store)) => {
                        let (tasks, total) =
                            store.list_tasks(state, label.as_deref(), limit, offset);
                        Response::TaskList {
                            queue,
                            tasks,
                            total,
                        }
                    }
                    Ok(None) => Response::TaskList {
                        queue,
                        tasks: vec![],
                        total: 0,
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::GetTask { queue, id } => {
                // Read-only like get_result: never creates the queue.
                match self.store_if_exists(&mut stores, &queue) {
                    Ok(Some(store)) => Response::TaskFound {
                        queue,
                        id: id.clone(),
                        task: store.get_task(&id),
                    },
                    Ok(None) => Response::TaskFound {
                        queue,
                        id,
                        task: None,
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::QueueStats { queue } => {
                // Read-only like get_task: never creates the queue,
                // but loads one that exists on disk so the stats are
                // real. Also stays available while draining — an
                // operator watching a draining queue needs its stats
                // most. An unknown queue answers all-zero stats.
                match self.store_if_exists(&mut stores, &queue) {
                    Ok(Some(store)) => Response::QueueStats {
                        queue: queue.clone(),
                        stats: store.stats(now),
                    },
                    Ok(None) => Response::QueueStats {
                        queue: queue.clone(),
                        stats: QueueStats::empty(&queue),
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::Dump {
                queue,
                limit,
                offset,
            } => {
                // Read-only like list_tasks: never creates the queue,
                // but loads one that exists on disk so the dump is
                // real, and stays available while draining — an
                // operator backing up a draining queue is exactly
                // when this is needed. Pagination is list_tasks with
                // no state filter: same oldest-first order, same
                // total, so the pages concatenate into the full
                // dump.
                match self.store_if_exists(&mut stores, &queue) {
                    Ok(Some(store)) => {
                        let (tasks, total) = store.list_tasks(None, None, limit, offset);
                        Response::Dumped {
                            queue,
                            tasks,
                            total,
                        }
                    }
                    Ok(None) => Response::Dumped {
                        queue,
                        tasks: vec![],
                        total: 0,
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::RequeueDead { queue, id } => match self.store(&mut stores, &queue) {
                Ok(store) => match store.requeue_dead(&id) {
                    Ok(task) => Response::DeadRequeued { queue, id: task.id },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::DiscardDead { queue, id } => match self.store(&mut stores, &queue) {
                Ok(store) => match store.discard_dead(&id) {
                    Ok(task) => Response::DeadDiscarded { queue, id: task.id },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::Cancel { queue, id } => {
                // A removal, not new work: it stays available while
                // draining, like the dead-letter ops — a producer
                // withdrawing work mid-shutdown must not be stuck.
                match self.store(&mut stores, &queue) {
                    Ok(store) => match store.cancel(&id) {
                        Ok(task) => Response::Cancelled { queue, id: task.id },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::PurgeDead { queue } => match self.store(&mut stores, &queue) {
                Ok(store) => match store.purge_dead() {
                    Ok(count) => Response::DeadPurged { queue, count },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::PurgeQueue { queue } => match self.store(&mut stores, &queue) {
                Ok(store) => match store.purge() {
                    Ok((live, dead)) => Response::QueuePurged { queue, live, dead },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::SetMaxDepth { queue, max_depth } => {
                // A cap change is admin config, not new work: it stays
                // available while draining, like the dead-letter ops.
                match self.store(&mut stores, &queue) {
                    Ok(store) => match store.set_max_depth(max_depth) {
                        Ok(()) => Response::MaxDepthSet { queue, max_depth },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::SetAging { queue, aging } => {
                // A config change is admin config, not new work: it
                // stays available while draining, like set_max_depth.
                match self.store(&mut stores, &queue) {
                    Ok(store) => match store.set_aging(aging) {
                        Ok(()) => Response::AgingSet { queue, aging },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::SetRateLimit { queue, rate_limit } => {
                // A config change is admin config, not new work: it
                // stays available while draining, like set_aging —
                // an operator can throttle a queue mid-shutdown.
                // An invalid config is rejected with an error.
                match self.store(&mut stores, &queue) {
                    Ok(store) => match store.set_rate_limit(rate_limit) {
                        Ok(()) => Response::RateLimitSet { queue, rate_limit },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::SetPaused { queue, paused } => {
                // A pause change is admin config, not new work: it
                // stays available while draining, like set_max_depth
                // — an operator can pause a queue mid-shutdown.
                match self.store(&mut stores, &queue) {
                    Ok(store) => match store.set_paused(paused) {
                        Ok(()) => Response::PausedSet { queue, paused },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::SetVisibilityTimeout { queue, secs } => {
                // A timeout change is admin config, not new work: it
                // stays available while draining, like set_paused —
                // an operator can lengthen a lease mid-shutdown.
                // An out-of-range timeout is rejected with an error.
                match self.store(&mut stores, &queue) {
                    Ok(store) => match store.set_visibility_timeout(secs) {
                        Ok(()) => Response::VisibilityTimeoutSet { queue, secs },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::SetPriority {
                queue,
                id,
                priority,
            } => {
                // Reprioritizing one queued task is admin config, not
                // new work: it stays available while draining, like
                // set_paused — an operator can promote a task
                // mid-shutdown. An unknown id, or a claimed task, is
                // an error, not a queue creation.
                match self.store(&mut stores, &queue) {
                    Ok(store) => match store.set_priority(&id, priority) {
                        Ok(old_priority) => Response::PrioritySet {
                            queue,
                            id,
                            priority,
                            old_priority,
                        },
                        Err(e) => Response::Error {
                            message: e.to_string(),
                        },
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
        }
    }

    /// Fire every schedule that is due right now: one fresh task per
    /// due schedule, enqueued into its queue (created lazily, durable
    /// when the server is). A failed enqueue is logged and skipped —
    /// the schedule's `next_run_at` has already advanced, so a failed
    /// firing is lost rather than retried (the registry documents
    /// this: missed runs are skipped, never backfilled).
    pub fn fire_due_schedules(&self) {
        let now = now_secs();
        let due = {
            let mut schedules = self.schedules.lock().unwrap_or_else(|e| e.into_inner());
            schedules.take_due(now)
        };
        if due.is_empty() {
            return;
        }
        let mut stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        for schedule in due {
            let mut task = schedule.fired_task(schedule.runs);
            // Stamp the firing time: the rate-limit bucket's clock is
            // the task's created_at, and the wait-time stats measure
            // from it too — a fired task stamped 0 would never
            // refill the bucket and would report an absurd wait.
            // (The enqueue dispatch stamps the same way.)
            if task.created_at == 0 {
                task.created_at = now;
            }
            let id = task.id.clone();
            match self.store(&mut stores, &schedule.queue) {
                Ok(store) => match store.enqueue(task) {
                    Ok(()) => self.metrics.inc_schedules_fired(),
                    Err(e) => {
                        self.metrics.inc_errors();
                        eprintln!(
                            "rq-server: schedule {} failed to enqueue {id}: {e}",
                            schedule.id
                        )
                    }
                },
                Err(e) => {
                    self.metrics.inc_errors();
                    eprintln!(
                        "rq-server: schedule {} failed to open queue: {e}",
                        schedule.id
                    )
                }
            }
        }
        drop(stores);
        // Persist the advanced next_run_at / run counts, so a restart
        // does not re-fire what already fired.
        self.save_schedules();
    }

    /// Drop expired tasks from every loaded queue. Called by the
    /// scheduler ticker once a second, so a TTL is enforced even when
    /// nobody sends an `expire` request. Queues not loaded yet hold
    /// no in-memory state, so there is nothing to sweep there; their
    /// expired tasks are dropped the first time they are loaded and
    /// swept (or claimed — `is_ready` refuses expired tasks anyway).
    /// Sweep errors are logged, not fatal: the next tick retries.
    pub fn sweep_expired(&self) {
        let now = now_secs();
        let mut stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        for store in stores.values_mut() {
            if let Err(e) = store.expire(now) {
                eprintln!("rq-server: expiry sweep failed for {}: {e}", store.name());
            }
        }
    }

    /// Spawn the scheduler ticker: a background thread that fires due
    /// schedules once a second for the lifetime of the process. Call
    /// once per server (the thread is detached; stopping the process
    /// stops it). The ticker stops on its own once the server starts
    /// draining, so no schedule fires new work during a shutdown.
    pub fn start_scheduler(&self) {
        let server = self.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_secs(1));
            if server.is_draining() {
                return;
            }
            server.fire_due_schedules();
            server.sweep_expired();
        });
    }

    /// Serve on an already-bound listener until the listener is
    /// closed — or, once a `shutdown` was requested, until no request
    /// is in flight and no task is claimed (the drain timeout, 30 s,
    /// then forces the exit even with requests or claimed tasks still
    /// outstanding). Each connection gets its own thread; a thread
    /// blocked reading from an idle client does not hold the drain
    /// up — exiting the process drops it.
    pub fn serve(&self, listener: TcpListener) -> std::io::Result<()> {
        self.serve_with_drain_timeout(listener, Duration::from_secs(30))
    }

    /// Like [`Server::serve`], with an explicit drain timeout: after
    /// draining starts, the server exits once in flight and claimed
    /// both hit 0, or once `drain_timeout` has elapsed, whichever
    /// comes first.
    pub fn serve_with_drain_timeout(
        &self,
        listener: TcpListener,
        drain_timeout: Duration,
    ) -> std::io::Result<()> {
        listener.set_nonblocking(true)?;
        let mut drain_started: Option<Instant> = None;
        // Quiescence is checked twice on consecutive polls (~50 ms
        // apart): a connection thread that just read a request line
        // increments `in_flight` microseconds later, so a single 0
        // reading could race with a request that is about to be
        // handled.
        let mut quiet_observations = 0;
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    let server = self.clone();
                    // A TLS server wraps the socket before the
                    // connection loop runs: the handshake happens
                    // first, so a plain-TCP client never reaches a
                    // queue op. The plain path is unchanged.
                    #[cfg(feature = "tls")]
                    if let Some(config) = server.tls_config() {
                        std::thread::spawn(move || server.serve_conn_tls(stream, config));
                        continue;
                    }
                    std::thread::spawn(move || server.serve_conn(stream));
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if self.is_draining() {
                        if drain_started.is_none() {
                            drain_started = Some(Instant::now());
                            eprintln!("rq-server: draining, waiting for in-flight requests");
                        }
                        if self.in_flight() == 0 && self.claimed_total() == 0 {
                            quiet_observations += 1;
                            if quiet_observations >= 2 {
                                eprintln!("rq-server: drained, exiting");
                                return Ok(());
                            }
                        } else {
                            quiet_observations = 0;
                        }
                        if drain_started
                            .map(|t| t.elapsed() > drain_timeout)
                            .unwrap_or(false)
                        {
                            eprintln!(
                                "rq-server: drain timeout ({} request(s) in flight, {} task(s) claimed), exiting anyway",
                                self.in_flight(),
                                self.claimed_total()
                            );
                            return Ok(());
                        }
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => eprintln!("rq-server: accept error: {e}"),
            }
        }
    }

    /// Bind `addr` and serve (30 s drain timeout).
    pub fn serve_addr(&self, addr: &str) -> std::io::Result<()> {
        self.serve_addr_with_drain_timeout(addr, Duration::from_secs(30))
    }

    /// Bind `addr` and serve with an explicit drain timeout.
    pub fn serve_addr_with_drain_timeout(
        &self,
        addr: &str,
        drain_timeout: Duration,
    ) -> std::io::Result<()> {
        let listener = TcpListener::bind(addr)?;
        eprintln!("rq-server: listening on {}", listener.local_addr()?);
        self.serve_with_drain_timeout(listener, drain_timeout)
    }

    /// One client connection: read request lines, write response lines.
    fn serve_conn(&self, stream: TcpStream) {
        // Small request/response pairs (one NDJSON line each way) hit
        // the Nagle + delayed-ACK interaction (~40 ms per round-trip
        // on loopback) unless Nagle is off. This is a latency-critical
        // path, so disable it; the cost is one small packet per reply.
        if let Err(e) = stream.set_nodelay(true) {
            eprintln!("rq-server: set_nodelay: {e}");
        }
        let reader_stream = match stream.try_clone() {
            Ok(s) => s,
            Err(e) => {
                eprintln!("rq-server: clone stream: {e}");
                return;
            }
        };
        let reader = BufReader::new(reader_stream);
        let writer = BufWriter::new(stream);
        self.serve_conn_io(reader, writer);
    }

    /// One TLS client connection: handshake first, then the same
    /// request/response loop as [`Server::serve_conn`]. A failed
    /// handshake is counted and the connection closed — a
    /// plain-TCP client on a TLS port never reaches a queue op.
    #[cfg(feature = "tls")]
    fn serve_conn_tls(&self, stream: TcpStream, config: std::sync::Arc<rustls::ServerConfig>) {
        if let Err(e) = stream.set_nodelay(true) {
            eprintln!("rq-server: set_nodelay: {e}");
        }
        let conn = match rustls::ServerConnection::new(config) {
            Ok(conn) => conn,
            Err(e) => {
                eprintln!("rq-server: tls connection: {e}");
                self.metrics.inc_tls_handshake_failures();
                return;
            }
        };
        // Clone the socket before wrapping it: the shared stream
        // needs a second handle for timeouts (see tls.rs).
        let sock = match stream.try_clone() {
            Ok(sock) => sock,
            Err(e) => {
                eprintln!("rq-server: clone stream: {e}");
                self.metrics.inc_tls_handshake_failures();
                return;
            }
        };
        let tls = crate::tls::ServerTlsStream::new(rustls::StreamOwned::new(conn, stream), sock);
        if let Err(e) = tls.handshake(crate::tls::HANDSHAKE_TIMEOUT) {
            eprintln!("rq-server: tls handshake failed: {e}");
            self.metrics.inc_tls_handshake_failures();
            return;
        }
        self.metrics.inc_tls_handshakes();
        let reader = BufReader::new(tls.clone());
        let writer = BufWriter::new(tls);
        self.serve_conn_io(reader, writer);
    }

    /// The request/response loop shared by the plain and TLS
    /// connection handlers: read one NDJSON line, answer one
    /// response line, until the client closes the connection or
    /// sends a bad line. Generic over the stream halves so the
    /// same loop serves `TcpStream` and a TLS stream.
    fn serve_conn_io<R: Read, W: Write>(&self, mut reader: BufReader<R>, mut writer: BufWriter<W>) {
        // On a protected server a connection starts unauthenticated
        // and must send `{"op":"authenticate",...}` first: any other
        // request is rejected and the connection closed, so an
        // unauthenticated client can never reach a queue op (or even
        // learn whether a queue name exists). On a server without a
        // token this starts true and nothing changes.
        let mut authenticated = !self.requires_auth();
        loop {
            let mut line = Vec::new();
            // Cap the read: at most MAX_LINE_BYTES + 1, so a client that
            // never sends a newline cannot grow the buffer unboundedly.
            let n = match (&mut reader)
                .take(MAX_LINE_BYTES as u64 + 1)
                .read_until(b'\n', &mut line)
            {
                Ok(n) => n,
                Err(e) => {
                    eprintln!("rq-server: read error: {e}");
                    return;
                }
            };
            if n == 0 {
                return; // client closed the connection
            }
            if !line.ends_with(b"\n") && line.len() > MAX_LINE_BYTES {
                let _ = write_response(
                    &mut writer,
                    &Response::Error {
                        message: format!("request line exceeds {MAX_LINE_BYTES} bytes"),
                    },
                );
                return; // close: the rest of the line would desync framing
            }
            let text = String::from_utf8_lossy(&line);
            let response = match decode_request(&text) {
                Ok(req) => {
                    if authenticated {
                        self.handle(req)
                    } else {
                        match req {
                            Request::Authenticate { .. } => {
                                let resp = self.handle(req);
                                if matches!(resp, Response::Authenticated) {
                                    authenticated = true;
                                    resp
                                } else {
                                    // Wrong token: the failure is
                                    // already counted in dispatch.
                                    // Answer, then close — a guessing
                                    // client gets one try per
                                    // connection.
                                    let _ = write_response(&mut writer, &resp);
                                    return;
                                }
                            }
                            _ => {
                                self.metrics.inc_auth_failures();
                                let resp = Response::Error {
                                    message: "authentication required: send {\"op\":\"authenticate\",\"token\":\"...\"} first"
                                        .to_string(),
                                };
                                let _ = write_response(&mut writer, &resp);
                                return;
                            }
                        }
                    }
                }
                Err(e) => Response::Error {
                    message: format!("malformed request: {e}"),
                },
            };
            if write_response(&mut writer, &response).is_err() {
                return;
            }
        }
    }
}

fn write_response<W: Write>(writer: &mut BufWriter<W>, resp: &Response) -> std::io::Result<()> {
    writer.write_all(encode_response(resp).as_bytes())?;
    writer.write_all(b"\n")?;
    writer.flush()
}
