//! Worker loop: claim tasks, run a handler, ack on success / fail on
//! error.
//!
//! A [`Worker`] owns a [`Client`] and a [`WorkerConfig`] and runs the
//! loop every queue consumer needs:
//!
//! ```text
//! claim -> handler(task) -> Ok: ack | Err: fail (retry with backoff)
//! ```
//!
//! Shutdown is graceful, not abrupt. A worker can be asked to drain:
//!
//! - in-process: [`Worker::shutdown_handle`] hands out a
//!   [`WorkerShutdown`] flag — request it from another thread and the
//!   worker finishes the task it is currently handling, acks/fails it,
//!   then stops claiming new ones ([`WorkerStats::drained`] is set);
//! - from a supervisor: [`WorkerConfig::stop_file`] names a file —
//!   `touch` it and the worker drains the same way (useful where the
//!   supervisor cannot call into the process, e.g. a shell loop).
//!
//! Either way nothing is lost: a task claimed but not yet acked when
//! the worker exits reappears in the queue when its visibility
//! timeout expires — that is what the timeout is for. Bound a run
//! with [`WorkerConfig::max_tasks`] when you need a deterministic
//! stop (demos, tests, one-shot jobs).
//!
//! Transport errors (server down, connection dropped) do not kill the
//! worker at once: the loop sleeps for `poll_interval` and retries,
//! giving up only after `max_consecutive_errors` in a row. A
//! supervisor (systemd, Kubernetes, a shell loop) restarts the worker
//! with a fresh connection after that.
use crate::client::{Client, ClientError};
use crate::task::{Task, TaskState};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thiserror::Error;

/// What a handler returns when a task cannot be processed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerError {
    /// Human-readable reason; logged by the worker.
    pub message: String,
    /// Advisory only. The server retries a failed task until
    /// `max_attempts` either way, using the task's retry policy
    /// unless the worker configured a fixed backoff override — the
    /// worker cannot skip retries, it can only choose the backoff.
    /// Return `retry: false` for a permanent failure so logs (and
    /// callers) can tell it apart from a transient one; the task is
    /// still dead-lettered after its remaining attempts.
    pub retry: bool,
}

impl HandlerError {
    /// A transient failure: worth retrying after the backoff.
    pub fn retry(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retry: true,
        }
    }

    /// A permanent failure: retrying will not help (bad payload,
    /// unknown job type, ...). The task still consumes an attempt.
    pub fn permanent(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retry: false,
        }
    }
}

impl std::fmt::Display for HandlerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for HandlerError {}

impl From<String> for HandlerError {
    fn from(message: String) -> Self {
        Self::retry(message)
    }
}

impl From<&str> for HandlerError {
    fn from(message: &str) -> Self {
        Self::retry(message)
    }
}

/// Configuration for a [`Worker`].
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Queue to consume.
    pub queue: String,
    /// How long a claimed task stays invisible to other workers.
    /// Must exceed the handler's worst-case runtime, or another
    /// worker may claim the same task twice.
    pub visibility_timeout_secs: u64,
    /// How long to sleep between claims when the queue is empty (and
    /// after a transport error).
    pub poll_interval: Duration,
    /// Delay before a failed task becomes claimable again.
    /// `None` (the default) means "use each task's own retry
    /// policy"; `Some(secs)` overrides the policy with a fixed
    /// delay for every failure this worker reports.
    pub backoff_secs: Option<u64>,
    /// Stop after this many tasks have been processed (`None` = run
    /// forever). A processed task is one that was claimed, whether it
    /// was acked or failed.
    pub max_tasks: Option<usize>,
    /// How many tasks to handle at once
    /// ([`Worker::run_concurrent`](Worker::run_concurrent)). `1`
    /// (the default) is the sequential loop: claim one task, run its
    /// handler to completion, ack/fail it, then claim the next. `N >
    /// 1` runs N handler threads, each with its own connection, so
    /// slow handlers overlap instead of queueing behind each other.
    /// Must be in `1..=MAX_CONCURRENCY` (64); anything else makes
    /// `run_concurrent` return [`WorkerError::Config`]. With
    /// concurrency above 1, `max_tasks` is a soft cap: up to
    /// `concurrency - 1` extra tasks may be processed past it,
    /// because threads claim in parallel and each checks the budget
    /// before its own claim. [`Worker::run`] stays sequential
    /// whatever this is set to — concurrency only applies to
    /// `run_concurrent`.
    pub concurrency: usize,
    /// Give up after this many transport errors in a row.
    pub max_consecutive_errors: usize,
    /// Drain when this file appears (`None` = no file watch). The
    /// worker checks once per loop iteration, so a task already in
    /// progress always finishes first. The file is never created or
    /// deleted by the worker — a supervisor `touch`es it to ask for a
    /// graceful stop and removes it before the next start.
    pub stop_file: Option<PathBuf>,
    /// Renew the claim while a handler runs: every `heartbeat_secs`
    /// a background thread extends the task's visibility timeout by
    /// `visibility_timeout_secs`, so a handler slower than the
    /// timeout does not lose its task to another worker mid-work.
    /// `None` (the default) means no heartbeat — a task whose handler
    /// outruns its visibility timeout is reclaimed, as before.
    /// Pick an interval well under `visibility_timeout_secs` (a third
    /// is a good rule): an interval at or above the timeout renews
    /// too late to help, and the extension fails (logged, not fatal).
    pub heartbeat_secs: Option<Duration>,
    /// Wait for work instead of polling for it: when set, an empty
    /// claim waits up to this long server-side for a task to arrive
    /// (long-polling — see `docs/long-polling.md`), and the worker
    /// does not sleep `poll_interval` after an empty answer, since
    /// the server already waited. `None` (the default) keeps the old
    /// behaviour: immediate claim + `poll_interval` sleep. Must be
    /// at most [`MAX_WAIT_SECS`](crate::protocol::MAX_WAIT_SECS)
    /// seconds; the server rejects anything longer.
    pub long_poll_secs: Option<Duration>,
    /// Shared-secret token for a protected server (see
    /// `docs/auth.md`). `None` (the default) means no auth. When
    /// set, the worker's main client must already be authenticated
    /// (connect with [`Client::connect_auth`](crate::client::Client::connect_auth)),
    /// and the heartbeat thread authenticates its own connection
    /// with the same token — without it, extensions on a protected
    /// server would be rejected and long handlers would lose their
    /// claim mid-work.
    pub auth_token: Option<String>,
    /// TLS settings for a TLS server (see `docs/tls.md`). `None`
    /// (the default) means plain TCP. When set, the worker's main
    /// client must already be a TLS client (connect with
    /// [`Client::connect_tls`](crate::client::Client::connect_tls)),
    /// and the heartbeat thread opens its own TLS connection with
    /// the same settings — without it, extensions on a TLS server
    /// would fail the handshake and long handlers would lose their
    /// claim mid-work.
    #[cfg(feature = "tls")]
    pub tls: Option<crate::tls::TlsClientConfig>,
}

impl WorkerConfig {
    pub fn new(queue: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            ..Default::default()
        }
    }
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            queue: "default".to_string(),
            visibility_timeout_secs: 30,
            poll_interval: Duration::from_millis(500),
            backoff_secs: None,
            max_tasks: None,
            concurrency: 1,
            max_consecutive_errors: 5,
            stop_file: None,
            heartbeat_secs: None,
            long_poll_secs: None,
            auth_token: None,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }
}

/// A drain request for a running [`Worker`]: cheap to clone, safe to
/// share across threads. Requesting it does not interrupt the task
/// currently being handled — the worker finishes it (ack/fail) and
/// then stops claiming new ones.
#[derive(Debug, Clone, Default)]
pub struct WorkerShutdown {
    requested: Arc<AtomicBool>,
}

impl WorkerShutdown {
    /// Ask the worker to drain after its current task.
    pub fn request(&self) {
        self.requested.store(true, Ordering::SeqCst);
    }

    /// True once [`WorkerShutdown::request`] was called.
    pub fn is_requested(&self) -> bool {
        self.requested.load(Ordering::SeqCst)
    }
}

/// Run totals for a [`Worker`]. `processed` counts claimed tasks
/// (acked + failed); `dead` is a subset of `failed`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WorkerStats {
    pub processed: usize,
    pub acked: usize,
    pub failed: usize,
    pub dead: usize,
    /// Transport errors seen (including ones the worker recovered from).
    pub errors: usize,
    /// Most handlers running at once. A sequential run that processed
    /// at least one task reports 1; a run that processed nothing
    /// reports 0; a concurrent run reports the observed peak, which
    /// is how you tell the threads actually overlapped.
    pub peak_in_flight: usize,
    /// True when the loop stopped because a drain was requested
    /// (shutdown handle or stop file), rather than `max_tasks`.
    pub drained: bool,
}

/// Errors that stop a [`Worker::run`] loop.
#[derive(Debug, Error)]
pub enum WorkerError {
    /// The client failed `max_consecutive_errors` times in a row.
    #[error("client error: {0}")]
    Client(#[from] ClientError),
    /// The configuration is unusable — e.g. `concurrency` outside
    /// `1..=MAX_CONCURRENCY`. Returned before any thread starts, so
    /// nothing is claimed.
    #[error("invalid worker config: {0}")]
    Config(String),
}

/// The most handler threads a concurrent worker may run. Above this
/// a worker is almost certainly misconfigured (each thread holds a
/// connection and a claim); raise it deliberately, not by accident.
pub const MAX_CONCURRENCY: usize = 64;

/// A queue consumer: claims tasks and hands them to a handler.
pub struct Worker {
    client: Client,
    config: WorkerConfig,
    stats: WorkerStats,
    shutdown: WorkerShutdown,
}

/// Open a second connection to the server at `addr`, with the same
/// transport the worker's main client uses: TLS when the config
/// carries TLS settings (plus auth when the server is protected),
/// plain otherwise. Heartbeat threads and concurrent-worker threads
/// both need one — a [`Client`] is a single TCP stream and cannot be
/// shared — so the match lives here once instead of in each caller.
fn connect_like(config: &WorkerConfig, addr: &str) -> Result<Client, ClientError> {
    #[cfg(feature = "tls")]
    {
        match (&config.tls, &config.auth_token) {
            (Some(tls), Some(token)) => {
                Client::connect_timeout_tls_auth(addr, Duration::from_secs(30), tls, token)
            }
            (Some(tls), None) => Client::connect_timeout_tls(addr, Duration::from_secs(30), tls),
            (None, Some(token)) => Client::connect_auth(addr, token),
            (None, None) => Client::connect(addr),
        }
    }
    #[cfg(not(feature = "tls"))]
    {
        match &config.auth_token {
            Some(token) => Client::connect_auth(addr, token),
            None => Client::connect(addr),
        }
    }
}

/// Start the claim heartbeat for task `id`, if `config` asks for
/// one ([`WorkerConfig::heartbeat_secs`]). Returns the stop flag and
/// the thread handle: the caller sets the flag and joins the thread
/// once the handler returns. The thread opens its own connection
/// (see [`connect_like`]) and extends the claim by
/// `visibility_timeout_secs` every interval. A failed extension is
/// logged, never fatal: the worst case is the old behaviour (the
/// claim lapses and the task is reclaimed by another worker). A
/// failed heartbeat connection logs once and the thread exits; the
/// handler still runs to completion.
fn start_heartbeat(
    config: &WorkerConfig,
    addr: &str,
    id: &str,
) -> Option<(Arc<AtomicBool>, std::thread::JoinHandle<()>)> {
    let interval = config.heartbeat_secs?;
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let addr = addr.to_string();
    let queue = config.queue.clone();
    let id = id.to_string();
    let extra = config.visibility_timeout_secs;
    let config = config.clone();
    let handle = std::thread::spawn(move || {
        let mut hb = match connect_like(&config, &addr) {
            Ok(client) => client,
            Err(e) => {
                eprintln!("rq-worker: heartbeat connect failed: {e}");
                return;
            }
        };
        loop {
            std::thread::sleep(interval);
            if stop_flag.load(Ordering::SeqCst) {
                break;
            }
            if let Err(e) = hb.extend_claim(&queue, &id, extra) {
                eprintln!("rq-worker: heartbeat extend failed for {id}: {e}");
            }
        }
    });
    Some((stop, handle))
}

/// State shared by the threads of one concurrent run: atomic run
/// totals, the drain flag, and the first fatal transport error.
/// Everything a thread needs that the sequential loop kept in
/// `self` lives here, so no `&mut Worker` crosses a thread.
struct ConcurrentShared {
    config: WorkerConfig,
    shutdown: WorkerShutdown,
    processed: AtomicUsize,
    acked: AtomicUsize,
    failed: AtomicUsize,
    dead: AtomicUsize,
    errors: AtomicUsize,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    /// First transport error that exhausted a thread's retries (or a
    /// failed connect). Once set, every thread stops claiming and
    /// the run fails with it — the same fail-fast the sequential
    /// loop has when its client gives up.
    fatal: Mutex<Option<ClientError>>,
}

impl ConcurrentShared {
    /// True when a drain was requested via the shutdown handle or
    /// when the configured stop file exists — the same rule the
    /// sequential loop uses, shared so every thread sees it.
    fn drain_requested(&self) -> bool {
        self.shutdown.is_requested()
            || self
                .config
                .stop_file
                .as_ref()
                .map(|p| p.exists())
                .unwrap_or(false)
    }

    fn stats(&self) -> WorkerStats {
        WorkerStats {
            processed: self.processed.load(Ordering::SeqCst),
            acked: self.acked.load(Ordering::SeqCst),
            failed: self.failed.load(Ordering::SeqCst),
            dead: self.dead.load(Ordering::SeqCst),
            errors: self.errors.load(Ordering::SeqCst),
            peak_in_flight: self.peak_in_flight.load(Ordering::SeqCst),
            drained: self.drain_requested(),
        }
    }
}

/// One thread of a concurrent run: the sequential loop's body, minus
/// the `&mut self`. Each thread owns its own connection (a `Client`
/// is a single TCP stream), claims, runs the shared handler, and
/// acks/fails on that connection. Transport errors behave like the
/// sequential loop — retry a few times, then fail the run — except
/// the failure is recorded in `shared.fatal` so the other threads
/// stop claiming too instead of working on a dead server.
fn concurrent_thread<G>(shared: Arc<ConcurrentShared>, handler: Arc<G>, addr: String)
where
    G: Fn(&Task) -> Result<Option<serde_json::Value>, HandlerError> + Send + Sync,
{
    let mut client = match connect_like(&shared.config, &addr) {
        Ok(client) => client,
        Err(e) => {
            *shared.fatal.lock().unwrap_or_else(|e| e.into_inner()) = Some(e);
            return;
        }
    };
    let mut consecutive_errors = 0usize;
    loop {
        if shared.drain_requested()
            || shared
                .fatal
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_some()
        {
            break;
        }
        if let Some(max) = shared.config.max_tasks {
            if shared.processed.load(Ordering::SeqCst) >= max {
                break;
            }
        }
        let claimed = match shared.config.long_poll_secs {
            Some(wait) => client.claim_wait(
                &shared.config.queue,
                shared.config.visibility_timeout_secs,
                wait.as_secs(),
            ),
            None => client.claim(&shared.config.queue, shared.config.visibility_timeout_secs),
        };
        match claimed {
            Ok(Some(claimed)) => {
                consecutive_errors = 0;
                shared.processed.fetch_add(1, Ordering::SeqCst);
                let in_flight = shared.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                shared.peak_in_flight.fetch_max(in_flight, Ordering::SeqCst);
                let id = claimed.task.id.clone();
                // The heartbeat runs while the handler runs, then
                // stops before the ack/fail — the ack must not race
                // an extension of a task that is already done.
                let heartbeat = start_heartbeat(&shared.config, &addr, &id);
                let outcome = handler(&claimed.task);
                if let Some((stop, handle)) = heartbeat {
                    stop.store(true, Ordering::SeqCst);
                    let _ = handle.join();
                }
                // An ack/fail error fails the run, like the
                // sequential loop's `?` — the task itself is not
                // lost: its visibility timeout requeues it.
                let mut fatal: Option<ClientError> = None;
                match outcome {
                    Ok(result) => match client.ack_with_result(&shared.config.queue, &id, result) {
                        Ok(_stored) => {
                            shared.acked.fetch_add(1, Ordering::SeqCst);
                        }
                        Err(e) => fatal = Some(e),
                    },
                    Err(e) => {
                        let kind = if e.retry { "retryable" } else { "permanent" };
                        eprintln!("rq-worker: task {id} failed ({kind}): {}", e.message);
                        let state = match shared.config.backoff_secs {
                            Some(backoff) => client.fail(&shared.config.queue, &id, backoff),
                            // No worker-level override: the server
                            // applies the task's own retry policy.
                            None => client.fail_with_policy(&shared.config.queue, &id),
                        };
                        match state {
                            Ok(state) => {
                                shared.failed.fetch_add(1, Ordering::SeqCst);
                                if state == TaskState::Dead {
                                    shared.dead.fetch_add(1, Ordering::SeqCst);
                                }
                            }
                            Err(e) => fatal = Some(e),
                        }
                    }
                }
                shared.in_flight.fetch_sub(1, Ordering::SeqCst);
                if let Some(e) = fatal {
                    *shared.fatal.lock().unwrap_or_else(|e| e.into_inner()) = Some(e);
                    break;
                }
            }
            Ok(None) => {
                consecutive_errors = 0;
                // A long-poll already waited server-side; sleeping
                // again would double the idle delay between tasks.
                // Plain polling still sleeps poll_interval.
                if shared.config.long_poll_secs.is_none() {
                    std::thread::sleep(shared.config.poll_interval);
                }
            }
            Err(e) => {
                consecutive_errors += 1;
                shared.errors.fetch_add(1, Ordering::SeqCst);
                eprintln!(
                    "rq-worker: claim error ({consecutive_errors}/{}): {e}",
                    shared.config.max_consecutive_errors
                );
                if consecutive_errors >= shared.config.max_consecutive_errors {
                    *shared.fatal.lock().unwrap_or_else(|e| e.into_inner()) = Some(e);
                    break;
                }
                std::thread::sleep(shared.config.poll_interval);
            }
        }
    }
}

impl Worker {
    pub fn new(client: Client, config: WorkerConfig) -> Self {
        Self {
            client,
            config,
            stats: WorkerStats::default(),
            shutdown: WorkerShutdown::default(),
        }
    }

    /// Run totals so far (also the return value of [`Worker::run`]).
    pub fn stats(&self) -> WorkerStats {
        self.stats
    }

    /// A handle that asks this worker to drain: request it from any
    /// thread and the worker finishes its current task, then stops
    /// claiming. The handle stays valid for the worker's lifetime.
    pub fn shutdown_handle(&self) -> WorkerShutdown {
        self.shutdown.clone()
    }

    /// True when a drain was requested via the shutdown handle or
    /// when the configured stop file exists.
    fn drain_requested(&self) -> bool {
        self.shutdown.is_requested()
            || self
                .config
                .stop_file
                .as_ref()
                .map(|p| p.exists())
                .unwrap_or(false)
    }

    /// Start the claim heartbeat for task `id`, if one is configured
    /// ([`WorkerConfig::heartbeat_secs`]). Returns the stop flag and
    /// the thread handle: the caller sets the flag and joins the
    /// thread once the handler returns. The thread opens its own
    /// connection — the worker's client is a single TCP stream and
    /// cannot be shared — and extends the claim by
    /// `visibility_timeout_secs` every interval. A failed extension
    /// is logged, never fatal: the worst case is the old behaviour
    /// (the claim lapses and the task is reclaimed by another
    /// worker). A failed heartbeat connection logs once and the
    /// thread exits; the handler still runs to completion.
    fn start_heartbeat(&self, id: &str) -> Option<(Arc<AtomicBool>, std::thread::JoinHandle<()>)> {
        start_heartbeat(&self.config, self.client.addr(), id)
    }

    /// Run the claim/handle/ack loop until `max_tasks` is reached, a
    /// drain is requested, or the client fails
    /// `max_consecutive_errors` times in a row. A drain never cuts a
    /// task short: the check happens between tasks, so the handler
    /// always runs to completion and the task is acked/failed before
    /// the loop exits.
    /// Handler failures never stop the loop: the task is failed with
    /// the task's retry policy (or the configured fixed backoff when
    /// one is set) and the worker moves on.
    pub fn run<F>(&mut self, mut handler: F) -> Result<WorkerStats, WorkerError>
    where
        F: FnMut(&Task) -> Result<(), HandlerError>,
    {
        self.run_inner(|task| handler(task).map(|()| None))
    }

    /// Like [`Worker::run`], but the handler returns the task's result
    /// on success: `Ok(Some(value))` acks the task and stores `value`
    /// as its result (fetchable later with `get_result`),
    /// `Ok(None)` acks without storing anything. Use this when the
    /// producer needs the outcome, not just "it finished".
    pub fn run_with_result<F>(&mut self, handler: F) -> Result<WorkerStats, WorkerError>
    where
        F: FnMut(&Task) -> Result<Option<serde_json::Value>, HandlerError>,
    {
        self.run_inner(handler)
    }

    /// The shared loop behind [`Worker::run`] and
    /// [`Worker::run_with_result`]: the handler's `Ok` carries an
    /// optional result value to store on ack.
    fn run_inner<G>(&mut self, mut handler: G) -> Result<WorkerStats, WorkerError>
    where
        G: FnMut(&Task) -> Result<Option<serde_json::Value>, HandlerError>,
    {
        let mut consecutive_errors = 0usize;
        loop {
            if self.drain_requested() {
                self.stats.drained = true;
                break;
            }
            if let Some(max) = self.config.max_tasks {
                if self.stats.processed >= max {
                    break;
                }
            }
            let claimed = match self.config.long_poll_secs {
                Some(wait) => self.client.claim_wait(
                    &self.config.queue,
                    self.config.visibility_timeout_secs,
                    wait.as_secs(),
                ),
                None => self
                    .client
                    .claim(&self.config.queue, self.config.visibility_timeout_secs),
            };
            match claimed {
                Ok(Some(claimed)) => {
                    consecutive_errors = 0;
                    self.stats.processed += 1;
                    let id = claimed.task.id.clone();
                    // The heartbeat runs while the handler runs, then
                    // stops before the ack/fail — the ack must not race
                    // an extension of a task that is already done.
                    let heartbeat = self.start_heartbeat(&id);
                    let outcome = handler(&claimed.task);
                    if let Some((stop, handle)) = heartbeat {
                        stop.store(true, Ordering::SeqCst);
                        let _ = handle.join();
                    }
                    match outcome {
                        Ok(result) => {
                            self.client
                                .ack_with_result(&self.config.queue, &id, result)?;
                            self.stats.acked += 1;
                        }
                        Err(e) => {
                            let kind = if e.retry { "retryable" } else { "permanent" };
                            eprintln!("rq-worker: task {id} failed ({kind}): {}", e.message);
                            let state = match self.config.backoff_secs {
                                Some(backoff) => {
                                    self.client.fail(&self.config.queue, &id, backoff)?
                                }
                                // No worker-level override: the server
                                // applies the task's own retry policy.
                                None => self.client.fail_with_policy(&self.config.queue, &id)?,
                            };
                            self.stats.failed += 1;
                            if state == TaskState::Dead {
                                self.stats.dead += 1;
                            }
                        }
                    }
                }
                Ok(None) => {
                    consecutive_errors = 0;
                    // A long-poll already waited server-side; sleeping
                    // again would double the idle delay between tasks.
                    // Plain polling still sleeps poll_interval.
                    if self.config.long_poll_secs.is_none() {
                        std::thread::sleep(self.config.poll_interval);
                    }
                }
                Err(e) => {
                    consecutive_errors += 1;
                    self.stats.errors += 1;
                    eprintln!(
                        "rq-worker: claim error ({consecutive_errors}/{}): {e}",
                        self.config.max_consecutive_errors
                    );
                    if consecutive_errors >= self.config.max_consecutive_errors {
                        return Err(WorkerError::Client(e));
                    }
                    std::thread::sleep(self.config.poll_interval);
                }
            }
        }
        if self.stats.processed > 0 {
            self.stats.peak_in_flight = 1;
        }
        Ok(self.stats)
    }

    /// Like [`Worker::run`], but the handler runs on
    /// [`WorkerConfig::concurrency`] threads at once, each with its
    /// own connection (see [`connect_like`]). A task is still claimed
    /// by exactly one thread, and a drain still finishes every
    /// in-flight task before the run returns — the threads join, so
    /// nothing is cut short. `max_tasks` is a soft cap here (see the
    /// `concurrency` docs): up to `concurrency - 1` extra tasks may
    /// be processed past it.
    pub fn run_concurrent<F>(&mut self, handler: F) -> Result<WorkerStats, WorkerError>
    where
        F: Fn(&Task) -> Result<(), HandlerError> + Send + Sync + 'static,
    {
        self.run_concurrent_inner(move |task| handler(task).map(|()| None))
    }

    /// Like [`Worker::run_with_result`], but concurrent — see
    /// [`Worker::run_concurrent`].
    pub fn run_concurrent_with_result<F>(&mut self, handler: F) -> Result<WorkerStats, WorkerError>
    where
        F: Fn(&Task) -> Result<Option<serde_json::Value>, HandlerError> + Send + Sync + 'static,
    {
        self.run_concurrent_inner(handler)
    }

    /// The shared loop behind [`Worker::run_concurrent`] and
    /// [`Worker::run_concurrent_with_result`]: the handler's `Ok`
    /// carries an optional result value to store on ack.
    fn run_concurrent_inner<G>(&mut self, handler: G) -> Result<WorkerStats, WorkerError>
    where
        G: Fn(&Task) -> Result<Option<serde_json::Value>, HandlerError> + Send + Sync + 'static,
    {
        if self.config.concurrency == 0 || self.config.concurrency > MAX_CONCURRENCY {
            return Err(WorkerError::Config(format!(
                "concurrency must be 1..={MAX_CONCURRENCY}, got {}",
                self.config.concurrency
            )));
        }
        if self.config.concurrency == 1 {
            // One thread is the sequential loop: same stats, same
            // error behaviour, no thread-spawn overhead.
            return self.run_inner(handler);
        }
        let shared = Arc::new(ConcurrentShared {
            config: self.config.clone(),
            shutdown: self.shutdown.clone(),
            processed: AtomicUsize::new(0),
            acked: AtomicUsize::new(0),
            failed: AtomicUsize::new(0),
            dead: AtomicUsize::new(0),
            errors: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            peak_in_flight: AtomicUsize::new(0),
            fatal: Mutex::new(None),
        });
        let handler = Arc::new(handler);
        let addr = self.client.addr().to_string();
        let mut handles = Vec::with_capacity(self.config.concurrency);
        for _ in 0..self.config.concurrency {
            let shared = Arc::clone(&shared);
            let handler = Arc::clone(&handler);
            let addr = addr.clone();
            handles.push(std::thread::spawn(move || {
                concurrent_thread(shared, handler, addr);
            }));
        }
        for handle in handles {
            // A handler panic must not hang the run: the thread is
            // already gone, the task it held reappears when its
            // visibility timeout expires, and the other threads keep
            // working. Join errors are swallowed for the same reason
            // the sequential loop never panics on a handler — the
            // run's stats still report what was processed.
            let _ = handle.join();
        }
        if let Some(e) = shared
            .fatal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            return Err(WorkerError::Client(e));
        }
        Ok(shared.stats())
    }
}
