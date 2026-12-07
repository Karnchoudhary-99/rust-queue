//! Blocking TCP client for the rust-queue wire protocol.
//!
//! [`Client`] is a thin wrapper over one TCP connection: it writes one
//! NDJSON request line and reads one response line per call. It is
//! deliberately synchronous (no async runtime) — a worker process
//! runs one client per thread, and [`crate::worker::Worker`] drives
//! the claim/handle/ack loop on top of it. TLS is available via
//! [`Client::connect_tls`] (feature `tls`, on by default); building
//! with `--no-default-features` keeps the std-only client.
//!
//! A client is bound to a single connection for its whole lifetime:
//! if the server closes it (or the connection drops), calls start
//! failing with [`ClientError::Io`] or [`ClientError::Protocol`] and
//! the caller should reconnect with a fresh [`Client::connect`].
//! [`crate::worker::Worker`] does not reconnect for you — it counts
//! consecutive transport errors and gives up after
//! [`crate::worker::WorkerConfig::max_consecutive_errors`], so a
//! supervisor (systemd, Kubernetes, or a shell loop) can restart it
//! with a clean connection.
use crate::aging::AgingConfig;
use crate::protocol::{decode_response, encode_request, Request, Response, MAX_LINE_BYTES};
use crate::queue::{BatchAcked, BatchFailed, BatchImported, ClaimedTask};
use crate::rate_limit::RateLimit;
use crate::stats::QueueStats;
use crate::task::{Priority, Task, TaskState};
#[cfg(feature = "tls")]
use crate::tls::TlsClientConfig;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;
use thiserror::Error;

/// Default read/write timeout on a client connection: a dead server
/// must not stall a worker forever. Long-running handlers run outside
/// the client call, so 30 s is generous for a single request/response.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Errors a [`Client`] call can return.
#[derive(Debug, Error)]
pub enum ClientError {
    /// The TCP connection failed (connect, read, or write).
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    /// The server's response was not a valid response line, or it
    /// closed the connection mid-request.
    #[error("protocol error: {0}")]
    Protocol(String),
    /// The server answered with an `error` response (unknown task id,
    /// invalid queue name, duplicate task id, ...). The message is the
    /// server's, verbatim.
    #[error("server error: {0}")]
    Server(String),
    /// The server answered with a well-formed response of the wrong
    /// kind for the request that was sent.
    #[error("unexpected response: expected {expected}, got {got:?}")]
    UnexpectedResponse {
        expected: &'static str,
        got: Box<Response>,
    },
    /// The server sent a response line longer than
    /// [`MAX_LINE_BYTES`]; the connection is left in an unknown state
    /// and should be dropped.
    #[error("response line exceeds {MAX_LINE_BYTES} bytes")]
    ResponseTooLong,
    /// TLS setup failed (bad CA file, bad server name) or the
    /// handshake failed (wrong CA, expired cert, plain server).
    #[cfg(feature = "tls")]
    #[error("tls error: {0}")]
    Tls(#[from] crate::tls::TlsError),
}

/// One half of a client connection: plain TCP, or a TLS stream
/// shared with the other half (see
/// [`SharedStream`](crate::tls::SharedStream)). A `Client` holds a
/// reader and a writer half; `TcpStream` clones for that, a TLS
/// stream does not, so both variants funnel through this enum.
#[derive(Debug)]
enum ConnStream {
    Plain(TcpStream),
    #[cfg(feature = "tls")]
    Tls(crate::tls::ClientTlsStream),
}

impl Read for ConnStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            ConnStream::Plain(stream) => stream.read(buf),
            #[cfg(feature = "tls")]
            ConnStream::Tls(stream) => stream.read(buf),
        }
    }
}

impl Write for ConnStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            ConnStream::Plain(stream) => stream.write(buf),
            #[cfg(feature = "tls")]
            ConnStream::Tls(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            ConnStream::Plain(stream) => stream.flush(),
            #[cfg(feature = "tls")]
            ConnStream::Tls(stream) => stream.flush(),
        }
    }
}

impl ConnStream {
    /// Socket read timeout: timeouts are socket-level, so one
    /// handle covers both halves (and, for TLS, the wrapped
    /// socket inside the shared stream).
    fn set_read_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
        match self {
            ConnStream::Plain(stream) => stream.set_read_timeout(timeout),
            #[cfg(feature = "tls")]
            ConnStream::Tls(stream) => stream.set_read_timeout(timeout),
        }
    }

    /// Socket write timeout.
    fn set_write_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
        match self {
            ConnStream::Plain(stream) => stream.set_write_timeout(timeout),
            #[cfg(feature = "tls")]
            ConnStream::Tls(stream) => stream.set_write_timeout(timeout),
        }
    }

    /// Disable Nagle on the socket.
    fn set_nodelay(&self, nodelay: bool) -> std::io::Result<()> {
        match self {
            ConnStream::Plain(stream) => stream.set_nodelay(nodelay),
            #[cfg(feature = "tls")]
            ConnStream::Tls(stream) => stream.set_nodelay(nodelay),
        }
    }
}

/// Queue depth snapshot, as returned by [`Client::status`].
/// `PartialEq` only, not `Eq`: the rate limit carries an `f64`,
/// and floats are never `Eq`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QueueStatus {
    pub queued: usize,
    pub claimed: usize,
    /// Queued tasks whose `not_before` is still in the future.
    pub delayed: usize,
    /// Queued tasks blocked on unfinished dependencies.
    pub waiting: usize,
    pub dead: usize,
    /// True once a `shutdown` was requested: the server takes no
    /// new work.
    pub draining: bool,
    /// Requests being handled at the moment of the status check,
    /// excluding the status request itself.
    pub in_flight: usize,
    /// The live-task cap, if one is set (`None` = unlimited).
    pub max_depth: Option<usize>,
    /// The priority-aging config, if one is set (`None` = aging off).
    pub aging: Option<AgingConfig>,
    /// The intake rate limit, if one is set (`None` = unlimited).
    pub rate_limit: Option<RateLimit>,
    /// Whether the queue is paused: no task can be claimed while
    /// paused.
    pub paused: bool,
    /// The per-queue visibility timeout (seconds) applied to claims
    /// without an explicit per-call timeout.
    pub visibility_timeout_secs: u64,
}

/// A blocking client for one rust-queue server connection.
#[derive(Debug)]
pub struct Client {
    /// The address this client connected to — a worker's heartbeat
    /// thread opens its own connection to the same server.
    addr: String,
    writer: ConnStream,
    reader: BufReader<ConnStream>,
}

impl Client {
    /// Connect to `addr` (e.g. `"127.0.0.1:7878"`) with
    /// [`DEFAULT_TIMEOUT`] read/write timeouts.
    pub fn connect(addr: &str) -> Result<Self, ClientError> {
        Self::connect_timeout(addr, DEFAULT_TIMEOUT)
    }

    /// Connect with explicit read/write timeouts. Use a short timeout
    /// in tests so a dead server fails fast instead of hanging the run.
    pub fn connect_timeout(addr: &str, timeout: Duration) -> Result<Self, ClientError> {
        let stream = TcpStream::connect(addr)?;
        let reader_stream = stream.try_clone()?;
        // Match the server: one small NDJSON line each way, so Nagle
        // would add ~40 ms of delayed-ACK latency per round-trip.
        let writer = ConnStream::Plain(stream);
        writer.set_nodelay(true)?;
        writer.set_read_timeout(Some(timeout))?;
        writer.set_write_timeout(Some(timeout))?;
        let reader = BufReader::new(ConnStream::Plain(reader_stream));
        Ok(Self {
            addr: addr.to_string(),
            writer,
            reader,
        })
    }

    /// Connect over TLS to a server started with
    /// `--tls-cert/--tls-key` (see `docs/tls.md`), with
    /// [`DEFAULT_TIMEOUT`] read/write timeouts. `tls` says which CA
    /// to trust and which server name to verify; the handshake runs
    /// at connect time, so a wrong CA, an expired certificate, or a
    /// plain-TCP server fails here, before any queue op is
    /// attempted. A plain [`Client::connect`] to a TLS server fails
    /// the same way on the other side.
    #[cfg(feature = "tls")]
    pub fn connect_tls(addr: &str, tls: &TlsClientConfig) -> Result<Self, ClientError> {
        Self::connect_timeout_tls(addr, DEFAULT_TIMEOUT, tls)
    }

    /// Like [`Client::connect_tls`], with explicit read/write
    /// timeouts.
    #[cfg(feature = "tls")]
    pub fn connect_timeout_tls(
        addr: &str,
        timeout: Duration,
        tls: &TlsClientConfig,
    ) -> Result<Self, ClientError> {
        let config = tls.load()?;
        let name = tls.server_name()?;
        let stream = TcpStream::connect(addr)?;
        let conn =
            rustls::ClientConnection::new(config, name).map_err(crate::tls::TlsError::Rustls)?;
        // Clone the socket before wrapping it: the shared stream
        // needs a second handle for timeouts (see tls.rs).
        let sock = stream.try_clone()?;
        let tls_stream =
            crate::tls::ClientTlsStream::new(rustls::StreamOwned::new(conn, stream), sock);
        tls_stream.handshake(crate::tls::HANDSHAKE_TIMEOUT)?;
        let reader = BufReader::new(ConnStream::Tls(tls_stream.clone()));
        let writer = ConnStream::Tls(tls_stream);
        // Match the server: one small NDJSON line each way, so Nagle
        // would add ~40 ms of delayed-ACK latency per round-trip.
        writer.set_nodelay(true)?;
        writer.set_read_timeout(Some(timeout))?;
        writer.set_write_timeout(Some(timeout))?;
        Ok(Self {
            addr: addr.to_string(),
            writer,
            reader,
        })
    }

    /// Connect over TLS to a server that requires authentication
    /// (see `docs/auth.md` + `docs/tls.md`), with
    /// [`DEFAULT_TIMEOUT`] read/write timeouts. Authenticates
    /// immediately after the handshake: a wrong token fails here,
    /// before any queue op is attempted.
    #[cfg(feature = "tls")]
    pub fn connect_tls_auth(
        addr: &str,
        tls: &TlsClientConfig,
        token: &str,
    ) -> Result<Self, ClientError> {
        Self::connect_timeout_tls_auth(addr, DEFAULT_TIMEOUT, tls, token)
    }

    /// Like [`Client::connect_tls_auth`], with explicit read/write
    /// timeouts.
    #[cfg(feature = "tls")]
    pub fn connect_timeout_tls_auth(
        addr: &str,
        timeout: Duration,
        tls: &TlsClientConfig,
        token: &str,
    ) -> Result<Self, ClientError> {
        let mut client = Self::connect_timeout_tls(addr, timeout, tls)?;
        client.authenticate(token)?;
        Ok(client)
    }

    /// Connect to a server that requires authentication (see
    /// `docs/auth.md`), with [`DEFAULT_TIMEOUT`] read/write
    /// timeouts. Authenticates immediately after connecting: the
    /// first request on the connection is `authenticate`, so a wrong
    /// token fails here, before any queue op is attempted. On a
    /// server without a token configured this works too — the server
    /// accepts any token when auth is off.
    pub fn connect_auth(addr: &str, token: &str) -> Result<Self, ClientError> {
        Self::connect_timeout_auth(addr, DEFAULT_TIMEOUT, token)
    }

    /// Like [`Client::connect_auth`], with explicit read/write
    /// timeouts.
    pub fn connect_timeout_auth(
        addr: &str,
        timeout: Duration,
        token: &str,
    ) -> Result<Self, ClientError> {
        let mut client = Self::connect_timeout(addr, timeout)?;
        client.authenticate(token)?;
        Ok(client)
    }

    /// Authenticate this connection with the server's shared secret.
    /// Send this as the first request on a protected server; a wrong
    /// token fails with [`ClientError::Server`] ("authentication
    /// failed") and the server closes the connection, so the client
    /// must be dropped and reconnected. On a server without a token
    /// configured any token authenticates. Exposed so raw-socket
    /// callers and demos can authenticate an already-open
    /// connection; [`Client::connect_auth`] does this for you.
    pub fn authenticate(&mut self, token: &str) -> Result<(), ClientError> {
        match Self::ok_or_server(self.request(&Request::Authenticate {
            token: token.to_string(),
        })?)? {
            Response::Authenticated => Ok(()),
            other => Err(ClientError::UnexpectedResponse {
                expected: "authenticated",
                got: Box::new(other),
            }),
        }
    }

    /// The address this client is connected to, as passed to
    /// [`Client::connect`]. A heartbeat thread uses it to open a
    /// second connection to the same server.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Send one request and read one response line. This is the raw
    /// form of every typed method below: it returns the response
    /// as-is, including [`Response::Error`], so callers can inspect
    /// server errors themselves.
    /// One request/response round-trip with an explicit read timeout
    /// for this call only. The timeout is restored to
    /// [`DEFAULT_TIMEOUT`] afterwards, whatever the outcome — a
    /// long-poll claim must not leave later calls waiting longer
    /// than usual. Both stream halves share one socket, so setting
    /// the timeout on the writer covers the reader too.
    fn request_with_timeout(
        &mut self,
        req: &Request,
        timeout: Duration,
    ) -> Result<Response, ClientError> {
        self.writer.set_read_timeout(Some(timeout))?;
        let result = self.request(req);
        let _ = self.writer.set_read_timeout(Some(DEFAULT_TIMEOUT));
        result
    }

    pub fn request(&mut self, req: &Request) -> Result<Response, ClientError> {
        let line = encode_request(req);
        self.writer.write_all(line.as_bytes())?;
        self.writer.write_all(b"\n")?;
        self.writer.flush()?;
        let mut buf = Vec::new();
        // Cap the read like the server does: a peer that never sends a
        // newline must not grow this buffer unboundedly.
        let n = (&mut self.reader)
            .take(MAX_LINE_BYTES as u64 + 1)
            .read_until(b'\n', &mut buf)?;
        if n == 0 {
            return Err(ClientError::Protocol(
                "server closed the connection".to_string(),
            ));
        }
        if buf.len() > MAX_LINE_BYTES {
            return Err(ClientError::ResponseTooLong);
        }
        let text = String::from_utf8_lossy(&buf);
        decode_response(&text).map_err(ClientError::Protocol)
    }

    /// Turn an `error` response into [`ClientError::Server`], pass any
    /// other response through.
    fn ok_or_server(resp: Response) -> Result<Response, ClientError> {
        match resp {
            Response::Error { message } => Err(ClientError::Server(message)),
            other => Ok(other),
        }
    }

    /// Liveness check.
    pub fn ping(&mut self) -> Result<(), ClientError> {
        match Self::ok_or_server(self.request(&Request::Ping)?)? {
            Response::Pong => Ok(()),
            other => Err(ClientError::UnexpectedResponse {
                expected: "pong",
                got: Box::new(other),
            }),
        }
    }

    /// Enqueue `task` in `queue`, creating the queue if needed.
    /// Returns the task id the server stored.
    pub fn enqueue(&mut self, queue: &str, task: Task) -> Result<String, ClientError> {
        self.enqueue_delayed(queue, task, 0)
    }

    /// Enqueue `task` in `queue`, not claimable until `delay_secs`
    /// seconds from now. Returns the task id the server stored.
    pub fn enqueue_delayed(
        &mut self,
        queue: &str,
        task: Task,
        delay_secs: u64,
    ) -> Result<String, ClientError> {
        let req = Request::Enqueue {
            queue: queue.to_string(),
            task,
            delay_secs,
            ttl_secs: 0,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Enqueued { id, .. } => Ok(id),
            other => Err(ClientError::UnexpectedResponse {
                expected: "enqueued",
                got: Box::new(other),
            }),
        }
    }

    /// Enqueue `task` in `queue` with a time-to-live: the task
    /// expires `ttl_secs` seconds from now and is dropped by the
    /// server's expiry sweep. Returns the task id the server stored.
    pub fn enqueue_ttl(
        &mut self,
        queue: &str,
        task: Task,
        ttl_secs: u64,
    ) -> Result<String, ClientError> {
        let req = Request::Enqueue {
            queue: queue.to_string(),
            task,
            delay_secs: 0,
            ttl_secs,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Enqueued { id, .. } => Ok(id),
            other => Err(ClientError::UnexpectedResponse {
                expected: "enqueued",
                got: Box::new(other),
            }),
        }
    }

    /// Enqueue `task` in `queue` with idempotency: the task must
    /// carry an idempotency key (see
    /// [`Task::with_idempotency_key`](crate::task::Task::with_idempotency_key)).
    /// When a task with the same key already exists, the server stores
    /// nothing new and returns the original task's id. Returns
    /// `(id, was_duplicate)` — `was_duplicate` is true when the
    /// enqueue was a producer retry, not a fresh task.
    pub fn enqueue_idempotent(
        &mut self,
        queue: &str,
        task: Task,
    ) -> Result<(String, bool), ClientError> {
        let req = Request::Enqueue {
            queue: queue.to_string(),
            task,
            delay_secs: 0,
            ttl_secs: 0,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Enqueued { id, duplicate, .. } => Ok((id, duplicate)),
            other => Err(ClientError::UnexpectedResponse {
                expected: "enqueued",
                got: Box::new(other),
            }),
        }
    }

    /// Enqueue several tasks at once, atomically (all or none).
    /// Returns the ids the server stored, in batch order.
    pub fn enqueue_many(
        &mut self,
        queue: &str,
        tasks: Vec<Task>,
    ) -> Result<Vec<String>, ClientError> {
        self.enqueue_many_delayed(queue, tasks, 0, 0)
    }

    /// Enqueue several tasks at once, with a shared delay and TTL
    /// applied to every task in the batch.
    pub fn enqueue_many_delayed(
        &mut self,
        queue: &str,
        tasks: Vec<Task>,
        delay_secs: u64,
        ttl_secs: u64,
    ) -> Result<Vec<String>, ClientError> {
        let req = Request::EnqueueMany {
            queue: queue.to_string(),
            tasks,
            delay_secs,
            ttl_secs,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::EnqueuedMany { ids, .. } => Ok(ids),
            other => Err(ClientError::UnexpectedResponse {
                expected: "enqueued_many",
                got: Box::new(other),
            }),
        }
    }

    /// Register a recurring job: every `interval_secs` seconds the
    /// server enqueues a fresh task with `payload` into `queue`.
    /// Fired tasks use the default fixed 5-second retry policy; use
    /// [`Client::schedule_with_policy`] to choose one. Returns the
    /// schedule id (e.g. `sched-1`).
    pub fn schedule(
        &mut self,
        queue: &str,
        payload: serde_json::Value,
        priority: crate::task::Priority,
        max_attempts: u32,
        interval_secs: u64,
    ) -> Result<String, ClientError> {
        self.schedule_with_policy(queue, payload, priority, max_attempts, None, interval_secs)
    }

    /// Register a recurring job whose fired tasks carry
    /// `retry_policy` (`None` = default fixed 5-second backoff).
    pub fn schedule_with_policy(
        &mut self,
        queue: &str,
        payload: serde_json::Value,
        priority: crate::task::Priority,
        max_attempts: u32,
        retry_policy: Option<crate::retry::RetryPolicy>,
        interval_secs: u64,
    ) -> Result<String, ClientError> {
        let req = Request::Schedule {
            queue: queue.to_string(),
            payload,
            priority,
            max_attempts,
            retry_policy,
            interval_secs,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Scheduled { id, .. } => Ok(id),
            other => Err(ClientError::UnexpectedResponse {
                expected: "scheduled",
                got: Box::new(other),
            }),
        }
    }

    /// Cancel a schedule by id.
    pub fn cancel_schedule(&mut self, id: &str) -> Result<(), ClientError> {
        let req = Request::CancelSchedule { id: id.to_string() };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::ScheduleCancelled { .. } => Ok(()),
            other => Err(ClientError::UnexpectedResponse {
                expected: "schedule_cancelled",
                got: Box::new(other),
            }),
        }
    }

    /// List all registered schedules, sorted by id.
    pub fn list_schedules(&mut self) -> Result<Vec<crate::schedule::Schedule>, ClientError> {
        let req = Request::ListSchedules;
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Schedules { schedules } => Ok(schedules),
            other => Err(ClientError::UnexpectedResponse {
                expected: "schedules",
                got: Box::new(other),
            }),
        }
    }

    /// Claim the highest-priority ready task, or `None` when the queue
    /// is empty or every task is claimed/delayed.
    pub fn claim(
        &mut self,
        queue: &str,
        visibility_timeout_secs: u64,
    ) -> Result<Option<ClaimedTask>, ClientError> {
        self.claim_wait(queue, visibility_timeout_secs, 0)
    }

    /// Claim, waiting up to `wait_secs` seconds for a task to become
    /// claimable before answering `None` (long-polling — see
    /// `docs/long-polling.md`). The read timeout for this one call is
    /// raised to `wait_secs + 15` s so the socket does not time out
    /// while the server waits, then restored.
    pub fn claim_wait(
        &mut self,
        queue: &str,
        visibility_timeout_secs: u64,
        wait_secs: u64,
    ) -> Result<Option<ClaimedTask>, ClientError> {
        let req = Request::Claim {
            queue: queue.to_string(),
            visibility_timeout_secs: Some(visibility_timeout_secs),
            wait_secs,
        };
        let resp = self.request_with_timeout(&req, Duration::from_secs(wait_secs + 15))?;
        match Self::ok_or_server(resp)? {
            Response::Claimed { task, .. } => Ok(task),
            other => Err(ClientError::UnexpectedResponse {
                expected: "claimed",
                got: Box::new(other),
            }),
        }
    }

    /// Claim up to `count` ready tasks, highest priority first.
    /// The list is shorter than `count` when fewer tasks are ready.
    pub fn claim_many(
        &mut self,
        queue: &str,
        visibility_timeout_secs: u64,
        count: usize,
    ) -> Result<Vec<ClaimedTask>, ClientError> {
        self.claim_many_wait(queue, visibility_timeout_secs, count, 0)
    }

    /// Like [`Client::claim_many`], but waits up to `wait_secs`
    /// seconds for the first task before answering an empty list.
    /// The read timeout for this one call is raised like in
    /// [`Client::claim_wait`].
    pub fn claim_many_wait(
        &mut self,
        queue: &str,
        visibility_timeout_secs: u64,
        count: usize,
        wait_secs: u64,
    ) -> Result<Vec<ClaimedTask>, ClientError> {
        let req = Request::ClaimMany {
            queue: queue.to_string(),
            visibility_timeout_secs: Some(visibility_timeout_secs),
            wait_secs,
            count,
        };
        let resp = self.request_with_timeout(&req, Duration::from_secs(wait_secs + 15))?;
        match Self::ok_or_server(resp)? {
            Response::ClaimedMany { tasks, .. } => Ok(tasks),
            other => Err(ClientError::UnexpectedResponse {
                expected: "claimed_many",
                got: Box::new(other),
            }),
        }
    }

    /// Claim the highest-priority ready task using the queue's
    /// configured visibility timeout (see
    /// [`Client::set_visibility_timeout`]) instead of an explicit
    /// per-call timeout. `None` when the queue is empty or every
    /// task is claimed/delayed.
    pub fn claim_with_queue_timeout(
        &mut self,
        queue: &str,
    ) -> Result<Option<ClaimedTask>, ClientError> {
        let req = Request::Claim {
            queue: queue.to_string(),
            visibility_timeout_secs: None,
            wait_secs: 0,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Claimed { task, .. } => Ok(task),
            other => Err(ClientError::UnexpectedResponse {
                expected: "claimed",
                got: Box::new(other),
            }),
        }
    }

    /// Claim up to `count` ready tasks using the queue's configured
    /// visibility timeout (see [`Client::set_visibility_timeout`]).
    /// The list is shorter than `count` when fewer tasks are ready.
    pub fn claim_many_with_queue_timeout(
        &mut self,
        queue: &str,
        count: usize,
    ) -> Result<Vec<ClaimedTask>, ClientError> {
        let req = Request::ClaimMany {
            queue: queue.to_string(),
            visibility_timeout_secs: None,
            wait_secs: 0,
            count,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::ClaimedMany { tasks, .. } => Ok(tasks),
            other => Err(ClientError::UnexpectedResponse {
                expected: "claimed_many",
                got: Box::new(other),
            }),
        }
    }

    /// Claim the highest-priority ready task from the first queue in
    /// `queues` that has one, or `None` when every queue is empty or
    /// every task is claimed/delayed. Returns the queue the task
    /// came from with the claim — ack/fail need that queue name.
    /// See `docs/multi-queue-claim.md`.
    pub fn claim_any(
        &mut self,
        queues: &[&str],
        visibility_timeout_secs: u64,
    ) -> Result<Option<(String, ClaimedTask)>, ClientError> {
        self.claim_any_wait(queues, visibility_timeout_secs, 0)
    }

    /// Like [`Client::claim_any`], but waits up to `wait_secs`
    /// seconds for a task to become claimable in *any* of the queues
    /// before answering `None` (long-polling — see
    /// `docs/long-polling.md`). The read timeout for this one call
    /// is raised to `wait_secs + 15` s so the socket does not time
    /// out while the server waits, then restored.
    pub fn claim_any_wait(
        &mut self,
        queues: &[&str],
        visibility_timeout_secs: u64,
        wait_secs: u64,
    ) -> Result<Option<(String, ClaimedTask)>, ClientError> {
        let req = Request::ClaimAny {
            queues: queues.iter().map(|q| q.to_string()).collect(),
            visibility_timeout_secs: Some(visibility_timeout_secs),
            wait_secs,
        };
        let resp = self.request_with_timeout(&req, Duration::from_secs(wait_secs + 15))?;
        match Self::ok_or_server(resp)? {
            Response::Claimed { queue, task } => Ok(task.map(|t| (queue, t))),
            other => Err(ClientError::UnexpectedResponse {
                expected: "claimed",
                got: Box::new(other),
            }),
        }
    }

    /// Drop every task in `queue` whose TTL has passed, on demand.
    /// Returns the ids removed. (The server also sweeps once a
    /// second on its own, so this is mainly for tests and for
    /// forcing a sweep.)
    pub fn expire(&mut self, queue: &str) -> Result<Vec<String>, ClientError> {
        let req = Request::Expire {
            queue: queue.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Expired { ids, .. } => Ok(ids),
            other => Err(ClientError::UnexpectedResponse {
                expected: "expired",
                got: Box::new(other),
            }),
        }
    }

    /// Acknowledge a claimed task: it is done and removed.
    pub fn ack(&mut self, queue: &str, id: &str) -> Result<(), ClientError> {
        self.ack_with_result(queue, id, None).map(|_| ())
    }

    /// Acknowledge a claimed task, storing `result` as the task's
    /// return value when `Some`. Returns whether the server stored
    /// the result (`true` exactly when a result was given). Fetch it
    /// later with [`Client::get_result`].
    pub fn ack_with_result(
        &mut self,
        queue: &str,
        id: &str,
        result: Option<serde_json::Value>,
    ) -> Result<bool, ClientError> {
        let req = Request::Ack {
            queue: queue.to_string(),
            id: id.to_string(),
            result,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Acked { result_stored, .. } => Ok(result_stored),
            other => Err(ClientError::UnexpectedResponse {
                expected: "acked",
                got: Box::new(other),
            }),
        }
    }

    /// Acknowledge several claimed tasks at once. Returns
    /// `(acked, errors)`: the ids acked, in the order given, and
    /// `(id, message)` pairs for the ones that failed (unknown, or
    /// not claimed). A batch with every id bad returns empty `acked`
    /// and one error per id — not a client error — so the caller can
    /// retry just the failed ids. No result is stored for any task.
    pub fn ack_many(&mut self, queue: &str, ids: &[String]) -> Result<BatchAcked, ClientError> {
        let req = Request::AckMany {
            queue: queue.to_string(),
            ids: ids.to_vec(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::AckedMany { acked, errors, .. } => Ok((
                acked,
                errors.into_iter().map(|e| (e.id, e.message)).collect(),
            )),
            other => Err(ClientError::UnexpectedResponse {
                expected: "acked_many",
                got: Box::new(other),
            }),
        }
    }

    /// Fail several claimed tasks at once, each with its own retry
    /// policy. Returns `(failed, errors)`: `(id, state)` pairs for
    /// the tasks failed (`Queued` for a retry, `Dead` for a
    /// dead-letter), and `(id, message)` pairs for the ones that
    /// failed to fail.
    pub fn fail_many(&mut self, queue: &str, ids: &[String]) -> Result<BatchFailed, ClientError> {
        let req = Request::FailMany {
            queue: queue.to_string(),
            ids: ids.to_vec(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::FailedMany { failed, errors, .. } => Ok((
                failed.into_iter().map(|o| (o.id, o.state)).collect(),
                errors.into_iter().map(|e| (e.id, e.message)).collect(),
            )),
            other => Err(ClientError::UnexpectedResponse {
                expected: "failed_many",
                got: Box::new(other),
            }),
        }
    }

    /// Fetch the stored result of a finished task, or `None` when the
    /// task was never acked with a result, was acked without one, or
    /// its result was already evicted. An unknown queue answers
    /// `None` (the server does not create it).
    pub fn get_result(
        &mut self,
        queue: &str,
        id: &str,
    ) -> Result<Option<crate::result::TaskResult>, ClientError> {
        let req = Request::GetResult {
            queue: queue.to_string(),
            id: id.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::TaskResult { result, .. } => Ok(result),
            other => Err(ClientError::UnexpectedResponse {
                expected: "task_result",
                got: Box::new(other),
            }),
        }
    }

    /// Fail a claimed task: it retries with `backoff_secs` delay, or
    /// is dead-lettered once `max_attempts` is reached. An explicit
    /// backoff overrides the task's retry policy for this one
    /// failure; use [`Client::fail_with_policy`] to let the policy
    /// decide. Returns the task's state after the failure
    /// ([`TaskState::Queued`] for a retry, [`TaskState::Dead`] for a
    /// dead-letter).
    pub fn fail(
        &mut self,
        queue: &str,
        id: &str,
        backoff_secs: u64,
    ) -> Result<TaskState, ClientError> {
        let req = Request::Fail {
            queue: queue.to_string(),
            id: id.to_string(),
            backoff_secs: Some(backoff_secs),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Failed { state, .. } => Ok(state),
            other => Err(ClientError::UnexpectedResponse {
                expected: "failed",
                got: Box::new(other),
            }),
        }
    }

    /// Fail a claimed task using the task's own retry policy for the
    /// delay (the delay grows with `attempts` for linear and
    /// exponential policies). Returns the task's state after the
    /// failure ([`TaskState::Queued`] for a retry,
    /// [`TaskState::Dead`] for a dead-letter).
    pub fn fail_with_policy(&mut self, queue: &str, id: &str) -> Result<TaskState, ClientError> {
        let req = Request::Fail {
            queue: queue.to_string(),
            id: id.to_string(),
            backoff_secs: None,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Failed { state, .. } => Ok(state),
            other => Err(ClientError::UnexpectedResponse {
                expected: "failed",
                got: Box::new(other),
            }),
        }
    }

    /// Renew a claimed task's visibility timeout, returning the new
    /// claim deadline (epoch seconds). The extension is measured from
    /// the server's clock at receipt — see
    /// [`Request::ExtendClaim`](crate::protocol::Request::ExtendClaim).
    pub fn extend_claim(
        &mut self,
        queue: &str,
        id: &str,
        extra_secs: u64,
    ) -> Result<u64, ClientError> {
        let req = Request::ExtendClaim {
            queue: queue.to_string(),
            id: id.to_string(),
            extra_secs,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::ClaimExtended { claim_deadline, .. } => Ok(claim_deadline),
            other => Err(ClientError::UnexpectedResponse {
                expected: "claim_extended",
                got: Box::new(other),
            }),
        }
    }

    /// List tasks in `queue` for inspection, oldest first, filtered
    /// by `state` (`None` = every task, live and dead-lettered) and
    /// paginated by `limit`/`offset`. Returns `(page, total)`. An
    /// unknown queue lists empty (the server does not create it).
    pub fn list_tasks(
        &mut self,
        queue: &str,
        state: Option<TaskState>,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Task>, usize), ClientError> {
        self.list_tasks_with_label(queue, state, None, limit, offset)
    }

    /// Like [`Client::list_tasks`], but only tasks carrying `label`
    /// are returned (see `docs/task-labels.md`).
    pub fn list_tasks_with_label(
        &mut self,
        queue: &str,
        state: Option<TaskState>,
        label: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Task>, usize), ClientError> {
        let req = Request::ListTasks {
            queue: queue.to_string(),
            state,
            label: label.map(str::to_string),
            limit,
            offset,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::TaskList { tasks, total, .. } => Ok((tasks, total)),
            other => Err(ClientError::UnexpectedResponse {
                expected: "task_list",
                got: Box::new(other),
            }),
        }
    }

    /// Export `queue` for backup or migration: every task, live and
    /// dead-lettered, oldest first, paginated by `limit`/`offset`.
    /// Returns `(page, total)`. An unknown queue dumps empty (the
    /// server does not create it). Concatenate the pages to get the
    /// whole dump — a JSON array of tasks, which is exactly what
    /// [`Client::import`] reads back.
    pub fn dump(
        &mut self,
        queue: &str,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Task>, usize), ClientError> {
        let req = Request::Dump {
            queue: queue.to_string(),
            limit,
            offset,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Dumped { tasks, total, .. } => Ok((tasks, total)),
            other => Err(ClientError::UnexpectedResponse {
                expected: "dumped",
                got: Box::new(other),
            }),
        }
    }

    /// Restore tasks previously exported by [`Client::dump`] (or
    /// built the same way) into `queue`, creating it if needed.
    /// Returns `(imported, skipped)`: the ids that landed, in input
    /// order, and the ids skipped with the server's reason for each.
    /// A batch with every task skipped is a normal response with an
    /// empty `imported`, not an error.
    pub fn import(&mut self, queue: &str, tasks: Vec<Task>) -> Result<BatchImported, ClientError> {
        let req = Request::Import {
            queue: queue.to_string(),
            tasks,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Imported {
                imported, skipped, ..
            } => Ok((
                imported,
                skipped.into_iter().map(|e| (e.id, e.message)).collect(),
            )),
            other => Err(ClientError::UnexpectedResponse {
                expected: "imported",
                got: Box::new(other),
            }),
        }
    }

    /// Fetch one task by id, live or dead-lettered. `None` when the id
    /// is unknown or was acked; an unknown queue also answers `None`.
    pub fn get_task(&mut self, queue: &str, id: &str) -> Result<Option<Task>, ClientError> {
        let req = Request::GetTask {
            queue: queue.to_string(),
            id: id.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::TaskFound { task, .. } => Ok(task),
            other => Err(ClientError::UnexpectedResponse {
                expected: "task_found",
                got: Box::new(other),
            }),
        }
    }

    /// Point-in-time statistics for `queue`: live depth, lifetime
    /// totals, and wait / processing timing. An unknown queue answers
    /// all-zero stats (the server does not create it).
    pub fn queue_stats(&mut self, queue: &str) -> Result<QueueStats, ClientError> {
        let req = Request::QueueStats {
            queue: queue.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::QueueStats { stats, .. } => Ok(stats),
            other => Err(ClientError::UnexpectedResponse {
                expected: "queue_stats",
                got: Box::new(other),
            }),
        }
    }

    /// List dead-lettered tasks in `queue`, oldest first. An unknown
    /// queue lists empty (the server does not create it).
    pub fn list_dead(&mut self, queue: &str) -> Result<Vec<Task>, ClientError> {
        let req = Request::ListDead {
            queue: queue.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::DeadTasks { tasks, .. } => Ok(tasks),
            other => Err(ClientError::UnexpectedResponse {
                expected: "dead_tasks",
                got: Box::new(other),
            }),
        }
    }

    /// Requeue a dead-lettered task with a fresh retry budget.
    pub fn requeue_dead(&mut self, queue: &str, id: &str) -> Result<(), ClientError> {
        let req = Request::RequeueDead {
            queue: queue.to_string(),
            id: id.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::DeadRequeued { .. } => Ok(()),
            other => Err(ClientError::UnexpectedResponse {
                expected: "dead_requeued",
                got: Box::new(other),
            }),
        }
    }

    /// Discard one dead-lettered task permanently.
    pub fn discard_dead(&mut self, queue: &str, id: &str) -> Result<(), ClientError> {
        let req = Request::DiscardDead {
            queue: queue.to_string(),
            id: id.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::DeadDiscarded { .. } => Ok(()),
            other => Err(ClientError::UnexpectedResponse {
                expected: "dead_discarded",
                got: Box::new(other),
            }),
        }
    }

    /// Cancel one queued task permanently (it never runs). An error
    /// when the id is unknown (including dead-lettered or acked) or
    /// the task is claimed.
    pub fn cancel(&mut self, queue: &str, id: &str) -> Result<(), ClientError> {
        let req = Request::Cancel {
            queue: queue.to_string(),
            id: id.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Cancelled { .. } => Ok(()),
            other => Err(ClientError::UnexpectedResponse {
                expected: "cancelled",
                got: Box::new(other),
            }),
        }
    }

    /// Drop every dead-lettered task. Returns how many were dropped.
    pub fn purge_dead(&mut self, queue: &str) -> Result<usize, ClientError> {
        let req = Request::PurgeDead {
            queue: queue.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::DeadPurged { count, .. } => Ok(count),
            other => Err(ClientError::UnexpectedResponse {
                expected: "dead_purged",
                got: Box::new(other),
            }),
        }
    }

    /// Drop every task in the queue (live + dead). Returns
    /// `(live_removed, dead_removed)`.
    pub fn purge_queue(&mut self, queue: &str) -> Result<(usize, usize), ClientError> {
        let req = Request::PurgeQueue {
            queue: queue.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::QueuePurged { live, dead, .. } => Ok((live, dead)),
            other => Err(ClientError::UnexpectedResponse {
                expected: "queue_purged",
                got: Box::new(other),
            }),
        }
    }

    /// Queue depth and dead-letter counts. A never-seen queue reports
    /// all zeros (the server does not create it for a status check).
    pub fn status(&mut self, queue: &str) -> Result<QueueStatus, ClientError> {
        let req = Request::Status {
            queue: queue.to_string(),
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::Status {
                queued,
                claimed,
                delayed,
                waiting,
                dead,
                draining,
                in_flight,
                max_depth,
                aging,
                rate_limit,
                paused,
                visibility_timeout_secs,
                ..
            } => Ok(QueueStatus {
                queued,
                claimed,
                delayed,
                waiting,
                dead,
                draining,
                in_flight,
                max_depth,
                aging,
                rate_limit,
                paused,
                visibility_timeout_secs,
            }),
            other => Err(ClientError::UnexpectedResponse {
                expected: "status",
                got: Box::new(other),
            }),
        }
    }

    /// Set the live-task cap for `queue` (`None` = unlimited).
    /// Returns the cap the server stored. Creates the queue if
    /// needed; in durable mode the cap is journaled and survives
    /// restarts. While the cap is in force, enqueues past it are
    /// rejected with a server error naming the queue as full.
    pub fn set_max_depth(
        &mut self,
        queue: &str,
        max_depth: Option<usize>,
    ) -> Result<Option<usize>, ClientError> {
        let req = Request::SetMaxDepth {
            queue: queue.to_string(),
            max_depth,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::MaxDepthSet { max_depth, .. } => Ok(max_depth),
            other => Err(ClientError::UnexpectedResponse {
                expected: "max_depth_set",
                got: Box::new(other),
            }),
        }
    }

    /// Set the priority-aging config for `queue` (`None` = aging
    /// off). Returns the config the server stored. Creates the queue
    /// if needed; in durable mode the config is journaled and
    /// survives restarts. A zero-interval config is rejected by the
    /// server with an error.
    pub fn set_aging(
        &mut self,
        queue: &str,
        aging: Option<AgingConfig>,
    ) -> Result<Option<AgingConfig>, ClientError> {
        let req = Request::SetAging {
            queue: queue.to_string(),
            aging,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::AgingSet { aging, .. } => Ok(aging),
            other => Err(ClientError::UnexpectedResponse {
                expected: "aging_set",
                got: Box::new(other),
            }),
        }
    }

    /// Set the intake rate limit for `queue` (`None` = unlimited).
    /// Returns the config the server stored. Creates the queue if
    /// needed; in durable mode the config is journaled and survives
    /// restarts. While the limit is in force, enqueues past the
    /// bucket are rejected with a server error naming the queue as
    /// rate-limited. An invalid config (rate <= 0, non-finite, or
    /// burst 0) is rejected by the server with an error.
    pub fn set_rate_limit(
        &mut self,
        queue: &str,
        rate_limit: Option<RateLimit>,
    ) -> Result<Option<RateLimit>, ClientError> {
        let req = Request::SetRateLimit {
            queue: queue.to_string(),
            rate_limit,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::RateLimitSet { rate_limit, .. } => Ok(rate_limit),
            other => Err(ClientError::UnexpectedResponse {
                expected: "rate_limit_set",
                got: Box::new(other),
            }),
        }
    }

    /// Pause (`true`) or resume (`false`) `queue`. While paused no
    /// task can be claimed, but enqueues still land and in-flight
    /// work can still be acked or failed. Returns the paused state
    /// the server stored. Creates the queue if needed; in durable
    /// mode the change is journaled and survives restarts.
    pub fn set_paused(&mut self, queue: &str, paused: bool) -> Result<bool, ClientError> {
        let req = Request::SetPaused {
            queue: queue.to_string(),
            paused,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::PausedSet { paused, .. } => Ok(paused),
            other => Err(ClientError::UnexpectedResponse {
                expected: "paused_set",
                got: Box::new(other),
            }),
        }
    }

    /// Set the per-queue visibility timeout (seconds) for `queue`:
    /// the lease applied to claims that do not carry an explicit
    /// per-call timeout. Returns the timeout the server stored.
    /// Creates the queue if needed; in durable mode the timeout is
    /// journaled and survives restarts. Out of range (1 s..=24 h)
    /// is rejected by the server with an error.
    pub fn set_visibility_timeout(&mut self, queue: &str, secs: u64) -> Result<u64, ClientError> {
        let req = Request::SetVisibilityTimeout {
            queue: queue.to_string(),
            secs,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::VisibilityTimeoutSet { secs, .. } => Ok(secs),
            other => Err(ClientError::UnexpectedResponse {
                expected: "visibility_timeout_set",
                got: Box::new(other),
            }),
        }
    }

    /// Change a queued task's priority. Returns `(old_priority,
    /// new_priority)` as the server stored them. Only a queued task
    /// can move: an unknown id (including dead-lettered or acked)
    /// or a claimed task is a server error. In durable mode the
    /// change is journaled and survives restarts; the new priority
    /// takes effect on the next claim.
    pub fn set_priority(
        &mut self,
        queue: &str,
        id: &str,
        priority: Priority,
    ) -> Result<(Priority, Priority), ClientError> {
        let req = Request::SetPriority {
            queue: queue.to_string(),
            id: id.to_string(),
            priority,
        };
        match Self::ok_or_server(self.request(&req)?)? {
            Response::PrioritySet {
                priority,
                old_priority,
                ..
            } => Ok((old_priority, priority)),
            other => Err(ClientError::UnexpectedResponse {
                expected: "priority_set",
                got: Box::new(other),
            }),
        }
    }

    /// Ask the server to shut down gracefully: it stops accepting
    /// new work, finishes in-flight requests, then exits. Returns how
    /// many requests were in flight when the shutdown was requested
    /// (excluding the shutdown request itself).
    pub fn shutdown(&mut self) -> Result<usize, ClientError> {
        match Self::ok_or_server(self.request(&Request::Shutdown)?)? {
            Response::ShuttingDown { in_flight } => Ok(in_flight),
            other => Err(ClientError::UnexpectedResponse {
                expected: "shutting_down",
                got: Box::new(other),
            }),
        }
    }
}
