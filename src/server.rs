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
use crate::persist::PersistentQueue;
use crate::protocol::{decode_request, encode_response, Request, Response, MAX_LINE_BYTES};
use crate::queue::Queue;
use crate::schedule::ScheduleRegistry;
use crate::store::{QueueStore, StoreError};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// Current Unix time in seconds (0 if the clock is unavailable).
fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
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

/// A task-queue server over TCP. Cheap to clone: clones share the same
/// stores, factory, and schedules.
pub struct Server {
    stores: Arc<Mutex<HashMap<String, Box<dyn QueueStore>>>>,
    open: Arc<QueueFactory>,
    schedules: Arc<Mutex<ScheduleRegistry>>,
}

impl Clone for Server {
    fn clone(&self) -> Self {
        Self {
            stores: Arc::clone(&self.stores),
            open: Arc::clone(&self.open),
            schedules: Arc::clone(&self.schedules),
        }
    }
}

impl Server {
    /// Build a server from a queue factory: called with a queue name
    /// whenever a request touches a queue that is not loaded yet.
    pub fn new(
        open: impl Fn(&str) -> Result<Box<dyn QueueStore>, StoreError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            stores: Arc::new(Mutex::new(HashMap::new())),
            open: Arc::new(open),
            schedules: Arc::new(Mutex::new(ScheduleRegistry::new())),
        }
    }

    /// In-memory server: queues vanish when the process exits.
    pub fn in_memory() -> Self {
        Self::new(|name| Ok(Box::new(Queue::new(name))))
    }

    /// Durable server: each queue is persisted under
    /// `<data-dir>/<queue-name>/` and reloaded on first use after a
    /// restart.
    pub fn durable(data_dir: impl Into<PathBuf>) -> Self {
        let data_dir = data_dir.into();
        Self::new(move |name| {
            let queue = PersistentQueue::open(data_dir.join(name), name)?;
            Ok(Box::new(queue))
        })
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

    /// Handle one request and produce its response. Pure except for the
    /// shared store lock — no sockets involved, so tests can drive the
    /// server without a network.
    pub fn handle(&self, req: Request) -> Response {
        let now = now_secs();
        let mut stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        match req {
            Request::Ping => Response::Pong,
            Request::Enqueue {
                queue,
                mut task,
                delay_secs,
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
                        let id = task.id.clone();
                        match store.enqueue(task) {
                            Ok(()) => Response::Enqueued { queue, id },
                            Err(e) => Response::Error {
                                message: e.to_string(),
                            },
                        }
                    }
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::Claim {
                queue,
                visibility_timeout_secs,
            } => match self.store(&mut stores, &queue) {
                Ok(store) => match store.claim(now, visibility_timeout_secs) {
                    Ok(task) => Response::Claimed { queue, task },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::Ack { queue, id } => match self.store(&mut stores, &queue) {
                Ok(store) => match store.ack(&id) {
                    Ok(task) => Response::Acked { queue, id: task.id },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::Fail {
                queue,
                id,
                backoff_secs,
            } => match self.store(&mut stores, &queue) {
                Ok(store) => match store.fail(&id, now, backoff_secs) {
                    Ok(state) => Response::Failed { queue, id, state },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                },
                Err(e) => Response::Error {
                    message: e.to_string(),
                },
            },
            Request::Status { queue } => {
                if !valid_queue_name(&queue) {
                    return Response::Error {
                        message: format!("invalid queue name: {queue}"),
                    };
                }
                // Status is read-only: it must not create the queue.
                match stores.get(&queue) {
                    Some(store) => {
                        let (queued, claimed, delayed, dead) = store.counts(now);
                        Response::Status {
                            queue,
                            queued,
                            claimed,
                            delayed,
                            dead,
                        }
                    }
                    None => Response::Status {
                        queue,
                        queued: 0,
                        claimed: 0,
                        delayed: 0,
                        dead: 0,
                    },
                }
            }
            Request::Schedule {
                queue,
                payload,
                priority,
                max_attempts,
                interval_secs,
            } => {
                if !valid_queue_name(&queue) {
                    return Response::Error {
                        message: format!("invalid queue name: {queue}"),
                    };
                }
                let mut schedules = self.schedules.lock().unwrap_or_else(|e| e.into_inner());
                match schedules.add(
                    queue.clone(),
                    payload,
                    priority,
                    max_attempts,
                    interval_secs,
                    now,
                ) {
                    Ok(schedule) => Response::Scheduled {
                        id: schedule.id,
                        queue,
                        next_run_at: schedule.next_run_at,
                    },
                    Err(e) => Response::Error {
                        message: e.to_string(),
                    },
                }
            }
            Request::CancelSchedule { id } => {
                let mut schedules = self.schedules.lock().unwrap_or_else(|e| e.into_inner());
                if schedules.remove(&id) {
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
            let task = schedule.fired_task(schedule.runs);
            let id = task.id.clone();
            match self.store(&mut stores, &schedule.queue) {
                Ok(store) => match store.enqueue(task) {
                    Ok(()) => {}
                    Err(e) => eprintln!(
                        "rq-server: schedule {} failed to enqueue {id}: {e}",
                        schedule.id
                    ),
                },
                Err(e) => eprintln!(
                    "rq-server: schedule {} failed to open queue: {e}",
                    schedule.id
                ),
            }
        }
    }

    /// Spawn the scheduler ticker: a background thread that fires due
    /// schedules once a second for the lifetime of the process. Call
    /// once per server (the thread is detached; stopping the process
    /// stops it).
    pub fn start_scheduler(&self) {
        let server = self.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_secs(1));
            server.fire_due_schedules();
        });
    }

    /// Serve on an already-bound listener forever (until the listener
    /// is closed). Each connection gets its own thread.
    pub fn serve(&self, listener: TcpListener) -> std::io::Result<()> {
        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let server = self.clone();
                    std::thread::spawn(move || server.serve_conn(stream));
                }
                Err(e) => eprintln!("rq-server: accept error: {e}"),
            }
        }
        Ok(())
    }

    /// Bind `addr` and serve forever.
    pub fn serve_addr(&self, addr: &str) -> std::io::Result<()> {
        let listener = TcpListener::bind(addr)?;
        eprintln!("rq-server: listening on {}", listener.local_addr()?);
        self.serve(listener)
    }

    /// One client connection: read request lines, write response lines.
    fn serve_conn(&self, stream: TcpStream) {
        let reader_stream = match stream.try_clone() {
            Ok(s) => s,
            Err(e) => {
                eprintln!("rq-server: clone stream: {e}");
                return;
            }
        };
        let mut reader = BufReader::new(reader_stream);
        let mut writer = BufWriter::new(stream);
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
                Ok(req) => self.handle(req),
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

fn write_response(writer: &mut BufWriter<TcpStream>, resp: &Response) -> std::io::Result<()> {
    writer.write_all(encode_response(resp).as_bytes())?;
    writer.write_all(b"\n")?;
    writer.flush()
}
