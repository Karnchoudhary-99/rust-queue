//! Client + worker tests over real TCP: a server thread on an
//! ephemeral port, the library [`Client`], and the [`Worker`] loop.
use rust_queue::{
    Client, ClientError, HandlerError, Priority, Server, Task, TaskState, Worker, WorkerConfig,
    WorkerError, MAX_CONCURRENCY,
};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

fn start_server(server: Server) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    thread::spawn(move || server.serve(listener).expect("serve"));
    addr
}

fn task(id: &str) -> Task {
    Task::new(id, "q", serde_json::json!({"job": id}))
}

fn connect(addr: &std::net::SocketAddr) -> Client {
    Client::connect_timeout(&addr.to_string(), Duration::from_secs(5)).expect("connect")
}

#[test]
fn client_round_trip_enqueue_claim_ack_status() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client.ping().expect("ping");

    let id = client
        .enqueue("emails", task("t1").with_priority(Priority::High))
        .expect("enqueue");
    assert_eq!(id, "t1");
    client.enqueue("emails", task("t2")).expect("enqueue t2");

    let claimed = client.claim("emails", 30).expect("claim").expect("a task");
    assert_eq!(claimed.task.id, "t1"); // high priority first
    client.ack("emails", "t1").expect("ack");

    let status = client.status("emails").expect("status");
    assert_eq!(status.queued, 1);
    assert_eq!(status.claimed, 0);
    assert_eq!(status.dead, 0);

    // A never-seen queue reports all zeros instead of an error.
    let status = client.status("never-seen").expect("status");
    assert_eq!((status.queued, status.claimed, status.dead), (0, 0, 0));
}

#[test]
fn client_claim_empty_returns_none() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    assert!(client.claim("empty", 30).expect("claim").is_none());
}

#[test]
fn client_claim_any_returns_winning_queue_and_task() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client
        .enqueue(
            "default",
            Task::new(
                "default-task",
                "default",
                serde_json::json!({"job": "nightly-report"}),
            ),
        )
        .expect("enqueue default");
    // The empty urgent queue is skipped; the answer names default.
    let (queue, claimed) = client
        .claim_any(&["urgent", "default"], 30)
        .expect("claim_any")
        .expect("a task");
    assert_eq!(queue, "default");
    assert_eq!(claimed.task.id, "default-task");
    // The winning queue is the one to ack against.
    client.ack(&queue, &claimed.task.id).expect("ack");
    // Both queues empty now.
    assert!(client
        .claim_any(&["urgent", "default"], 30)
        .expect("claim_any")
        .is_none());
    // And the long-poll variant waits across queues: a task landing
    // in the second queue mid-wait is served.
    let waiter_addr = addr;
    let waiter = thread::spawn(move || {
        let mut client = connect(&waiter_addr);
        let start = std::time::Instant::now();
        let claimed = client
            .claim_any_wait(&["urgent", "default"], 30, 5)
            .expect("claim_any_wait");
        (claimed.map(|(q, c)| (q, c.task.id)), start.elapsed())
    });
    thread::sleep(Duration::from_millis(600));
    let mut producer = connect(&addr);
    producer.enqueue("default", task("late")).expect("enqueue");
    let (claimed, waited) = waiter.join().expect("waiter thread");
    assert_eq!(
        claimed.as_ref().map(|(q, id)| (q.as_str(), id.as_str())),
        Some(("default", "late"))
    );
    assert!(waited >= Duration::from_millis(500), "waited {waited:?}");
    assert!(waited < Duration::from_secs(5), "waited {waited:?}");
}

#[test]
fn client_claim_wait_returns_task_enqueued_mid_wait() {
    let addr = start_server(Server::in_memory());
    // The test client connects with a 5 s timeout — shorter than
    // the wait + 15 s the long-poll call needs — so this also proves
    // claim_wait raises the read timeout for its own call.
    let waiter_addr = addr;
    let waiter = thread::spawn(move || {
        let mut client = connect(&waiter_addr);
        let start = std::time::Instant::now();
        let claimed = client.claim_wait("q", 30, 5).expect("claim wait");
        (claimed.map(|c| c.task.id), start.elapsed())
    });
    thread::sleep(Duration::from_millis(600));
    let mut producer = connect(&addr);
    producer.enqueue("q", task("late")).expect("enqueue");
    let (id, waited) = waiter.join().expect("waiter thread");
    assert_eq!(id.as_deref(), Some("late"));
    assert!(waited >= Duration::from_millis(500), "waited {waited:?}");
    assert!(waited < Duration::from_secs(5), "waited {waited:?}");
}

#[test]
fn client_claim_many_wait_waits_for_first_task() {
    let addr = start_server(Server::in_memory());
    let waiter_addr = addr;
    let waiter = thread::spawn(move || {
        let mut client = connect(&waiter_addr);
        client
            .claim_many_wait("q", 30, 3, 5)
            .expect("claim many wait")
    });
    thread::sleep(Duration::from_millis(600));
    let mut producer = connect(&addr);
    producer.enqueue("q", task("only")).expect("enqueue");
    let tasks = waiter.join().expect("waiter thread");
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].task.id, "only");
}

#[test]
fn worker_long_poll_waits_for_task() {
    let addr = start_server(Server::in_memory());
    let producer_addr = addr;
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(600));
        let mut producer = connect(&producer_addr);
        producer.enqueue("jobs", task("late")).expect("enqueue");
    });
    let config = WorkerConfig {
        queue: "jobs".to_string(),
        long_poll_secs: Some(Duration::from_secs(5)),
        poll_interval: Duration::from_millis(10),
        max_tasks: Some(1),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let start = std::time::Instant::now();
    let stats = worker.run(|_: &Task| Ok(())).expect("worker run");
    assert_eq!((stats.processed, stats.acked), (1, 1));
    // The worker waited server-side instead of spinning on empty
    // claims: the run took at least until the task arrived.
    assert!(start.elapsed() >= Duration::from_millis(500));
}

#[test]
fn worker_concurrent_processes_tasks_in_parallel() {
    let addr = start_server(Server::in_memory());
    let mut producer = connect(&addr);
    for i in 0..8 {
        producer
            .enqueue("jobs", task(&format!("t{i}")))
            .expect("enqueue");
    }
    // The handler tracks how many of its own invocations overlap,
    // independently of the worker's peak_in_flight stat.
    let in_flight = Arc::new(AtomicUsize::new(0));
    let handler_peak = Arc::new(AtomicUsize::new(0));
    let in_flight_h = Arc::clone(&in_flight);
    let handler_peak_h = Arc::clone(&handler_peak);
    let config = WorkerConfig {
        queue: "jobs".to_string(),
        concurrency: 4,
        poll_interval: Duration::from_millis(10),
        max_tasks: Some(8),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let start = std::time::Instant::now();
    let stats = worker
        .run_concurrent(move |_: &Task| {
            let n = in_flight_h.fetch_add(1, Ordering::SeqCst) + 1;
            handler_peak_h.fetch_max(n, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(200));
            in_flight_h.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        })
        .expect("worker run");
    let elapsed = start.elapsed();
    assert_eq!((stats.processed, stats.acked), (8, 8));
    assert!(
        stats.peak_in_flight >= 2,
        "peak_in_flight {}",
        stats.peak_in_flight
    );
    assert!(
        handler_peak.load(Ordering::SeqCst) >= 2,
        "handlers never overlapped"
    );
    // Sequential would take at least 8 x 200 ms = 1.6 s; four
    // threads should finish in about 400 ms. The 1.4 s bar leaves
    // generous headroom for a loaded machine while still proving
    // the work overlapped.
    assert!(
        elapsed < Duration::from_millis(1400),
        "elapsed {elapsed:?} — no parallelism"
    );
}

#[test]
fn worker_concurrent_drains_after_in_flight_task() {
    let addr = start_server(Server::in_memory());
    let mut producer = connect(&addr);
    producer.enqueue("jobs", task("slow")).expect("enqueue");
    let config = WorkerConfig {
        queue: "jobs".to_string(),
        concurrency: 2,
        poll_interval: Duration::from_millis(10),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let shutdown = worker.shutdown_handle();
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(150));
        shutdown.request();
    });
    let stats = worker
        .run_concurrent(|_: &Task| {
            std::thread::sleep(Duration::from_millis(300));
            Ok(())
        })
        .expect("worker run");
    // The drain was requested mid-handler: the in-flight task still
    // ran to completion and was acked, and no second task was
    // claimed after it.
    assert_eq!((stats.processed, stats.acked), (1, 1));
    assert!(stats.drained);
}

#[test]
fn worker_concurrent_rejects_bad_concurrency() {
    let addr = start_server(Server::in_memory());
    for bad in [0, MAX_CONCURRENCY + 1] {
        let config = WorkerConfig {
            queue: "jobs".to_string(),
            concurrency: bad,
            ..WorkerConfig::default()
        };
        let mut worker = Worker::new(worker_client(&addr), config);
        let err = worker.run_concurrent(|_: &Task| Ok(())).unwrap_err();
        assert!(
            matches!(err, WorkerError::Config(_)),
            "concurrency {bad}: got {err:?}"
        );
    }
}

#[test]
fn worker_concurrent_counts_failures() {
    let addr = start_server(Server::in_memory());
    let mut producer = connect(&addr);
    for i in 0..4 {
        producer
            .enqueue("jobs", task(&format!("f{i}")))
            .expect("enqueue");
    }
    let config = WorkerConfig {
        queue: "jobs".to_string(),
        concurrency: 2,
        poll_interval: Duration::from_millis(10),
        max_tasks: Some(4),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let stats = worker
        .run_concurrent(|_: &Task| Err(HandlerError::retry("boom")))
        .expect("worker run");
    // Each task failed once (its retry policy puts it back after a
    // backoff, so no task is claimed twice within this run).
    assert_eq!((stats.processed, stats.failed, stats.acked), (4, 4, 0));
}

#[test]
fn client_server_error_surfaces_for_unknown_task() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    let err = client.ack("q", "no-such-task").unwrap_err();
    assert!(
        matches!(err, ClientError::Server(_)),
        "expected server error, got {err:?}"
    );
    // Duplicate enqueue is a server error too.
    client.enqueue("q", task("dup")).expect("enqueue");
    let err = client.enqueue("q", task("dup")).unwrap_err();
    assert!(matches!(err, ClientError::Server(_)));
}

#[test]
fn client_fail_retries_then_dead_letters() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client
        .enqueue("q", task("flaky").with_max_attempts(2))
        .expect("enqueue");

    // First failure: backoff 0, immediately claimable, still queued.
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    let state = client.fail("q", &claimed.task.id, 0).expect("fail");
    assert_eq!(state, TaskState::Queued);

    // Second failure exhausts max_attempts: dead-lettered.
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    let state = client.fail("q", &claimed.task.id, 0).expect("fail");
    assert_eq!(state, TaskState::Dead);

    let status = client.status("q").expect("status");
    assert_eq!((status.queued, status.claimed, status.dead), (0, 0, 1));
}

#[test]
fn client_fail_with_policy_uses_task_retry_policy() {
    use rust_queue::RetryPolicy;
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client
        .enqueue(
            "q",
            task("flaky")
                .with_max_attempts(3)
                .with_retry_policy(RetryPolicy::Exponential {
                    base_secs: 1,
                    factor: 2,
                    max_secs: 0,
                }),
        )
        .expect("enqueue");

    // First failure: policy says 1s (attempt 1: 1 * 2^0).
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    let state = client
        .fail_with_policy("q", &claimed.task.id)
        .expect("fail");
    assert_eq!(state, TaskState::Queued);
    assert!(client.claim("q", 30).expect("claim").is_none());
    let status = client.status("q").expect("status");
    assert_eq!(status.delayed, 1);

    // After 1s the task is claimable again; the second failure
    // waits 2s (attempt 2: 1 * 2^1).
    thread::sleep(Duration::from_millis(1100));
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    let state = client
        .fail_with_policy("q", &claimed.task.id)
        .expect("fail");
    assert_eq!(state, TaskState::Queued);
    assert!(client.claim("q", 30).expect("claim").is_none());
    thread::sleep(Duration::from_millis(2100));
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    client.ack("q", &claimed.task.id).expect("ack");

    // An explicit backoff still overrides the policy: fail with 0
    // on a fresh task and it is claimable immediately.
    client
        .enqueue("q", task("override").with_max_attempts(2))
        .expect("enqueue");
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    let state = client.fail("q", &claimed.task.id, 0).expect("fail");
    assert_eq!(state, TaskState::Queued);
    assert!(client.claim("q", 30).expect("claim").is_some());
}

#[test]
fn client_connect_to_nothing_is_io_error() {
    // Port 1 on loopback refuses connections; a fast failure, not a hang.
    let err = Client::connect_timeout("127.0.0.1:1", Duration::from_secs(2)).unwrap_err();
    assert!(matches!(err, ClientError::Io(_)), "got {err:?}");
}

fn worker_client(addr: &std::net::SocketAddr) -> Client {
    connect(addr)
}

#[test]
fn worker_acks_successful_tasks() {
    let addr = start_server(Server::in_memory());
    let mut seeder = connect(&addr);
    for id in ["w1", "w2", "w3"] {
        seeder.enqueue("jobs", task(id)).expect("enqueue");
    }
    drop(seeder);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_in_handler = Arc::clone(&seen);
    let config = WorkerConfig {
        queue: "jobs".to_string(),
        poll_interval: Duration::from_millis(10),
        max_tasks: Some(3),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let stats = worker
        .run(|t: &Task| {
            seen_in_handler.lock().unwrap().push(t.id.clone());
            Ok(())
        })
        .expect("worker run");
    assert_eq!(stats.processed, 3);
    assert_eq!(stats.acked, 3);
    assert_eq!(stats.failed, 0);
    assert_eq!(seen.lock().unwrap().len(), 3);

    let mut checker = connect(&addr);
    let status = checker.status("jobs").expect("status");
    assert_eq!((status.queued, status.claimed, status.dead), (0, 0, 0));
}

#[test]
fn worker_fails_and_dead_letters_after_max_attempts() {
    let addr = start_server(Server::in_memory());
    let mut seeder = connect(&addr);
    seeder
        .enqueue("jobs", task("doomed").with_max_attempts(1))
        .expect("enqueue");
    drop(seeder);

    let config = WorkerConfig {
        queue: "jobs".to_string(),
        poll_interval: Duration::from_millis(10),
        backoff_secs: Some(0),
        max_tasks: Some(1),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let stats = worker
        .run(|_: &Task| Err(HandlerError::permanent("bad payload")))
        .expect("worker run");
    assert_eq!(
        (stats.processed, stats.acked, stats.failed, stats.dead),
        (1, 0, 1, 1)
    );

    let mut checker = connect(&addr);
    let status = checker.status("jobs").expect("status");
    assert_eq!(status.dead, 1);
}

#[test]
fn worker_polls_empty_queue_until_task_arrives() {
    let addr = start_server(Server::in_memory());
    let addr_for_seeder = addr;
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        let mut seeder = connect(&addr_for_seeder);
        seeder.enqueue("late", task("late-1")).expect("enqueue");
    });

    let config = WorkerConfig {
        queue: "late".to_string(),
        poll_interval: Duration::from_millis(10),
        max_tasks: Some(1),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let stats = worker.run(|_: &Task| Ok(())).expect("worker run");
    assert_eq!(stats.acked, 1);
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);
    port
}

/// A spawned `rq-server` that is killed and reaped when dropped, so a
/// test panic cannot leak a zombie process.
struct ServerGuard(std::process::Child);

impl Drop for ServerGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Spawn a real `rq-server` process on a free port; wait until it
/// accepts connections. Returns the guard (kill it when done) and its
/// address.
fn start_server_process() -> (ServerGuard, std::net::SocketAddr) {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let child = std::process::Command::new(env!("CARGO_BIN_EXE_rq-server"))
        .arg("--addr")
        .arg(addr.to_string())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn rq-server");
    let guard = ServerGuard(child);
    for _ in 0..100 {
        if TcpStream::connect(addr).is_ok() {
            return (guard, addr);
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("rq-server did not start on {addr}");
}

#[test]
fn cli_dry_run_consumes_tasks() {
    let (_server, addr) = start_server_process();
    let mut client = connect(&addr);
    client.enqueue("jobs", task("cli-1")).expect("enqueue");
    drop(client);

    let out = std::process::Command::new(env!("CARGO_BIN_EXE_rq-worker"))
        .arg("--addr")
        .arg(addr.to_string())
        .arg("--queue")
        .arg("jobs")
        .arg("--dry-run")
        .arg("--max-tasks")
        .arg("1")
        .output()
        .expect("run rq-worker");
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("cli-1"), "stdout was: {stdout}");

    let mut checker = connect(&addr);
    let status = checker.status("jobs").expect("status");
    assert_eq!((status.queued, status.claimed, status.dead), (0, 0, 0));
}

#[test]
fn cli_exec_failure_dead_letters() {
    let (_server, addr) = start_server_process();
    let mut client = connect(&addr);
    client
        .enqueue("jobs", task("cli-2").with_max_attempts(1))
        .expect("enqueue");
    drop(client);

    // `false` exits non-zero, so the task fails and — with only one
    // attempt — is dead-lettered.
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_rq-worker"))
        .arg("--addr")
        .arg(addr.to_string())
        .arg("--queue")
        .arg("jobs")
        .arg("--exec")
        .arg("false")
        .arg("--max-tasks")
        .arg("1")
        .output()
        .expect("run rq-worker");
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let mut checker = connect(&addr);
    let status = checker.status("jobs").expect("status");
    assert_eq!(status.dead, 1);
}

#[test]
fn worker_stops_when_server_disappears_mid_run() {
    // A fake server that accepts one connection, reads one line, then
    // closes without answering — the worker's first claim gets EOF,
    // and the next claim fails on the dead connection.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local addr");
    thread::spawn(move || {
        // Accept exactly one connection, read one line, then close
        // without answering — the client gets EOF on its first claim.
        if let Ok((mut stream, _)) = listener.accept() {
            use std::io::Read;
            let mut buf = [0u8; 64];
            let _ = stream.read(&mut buf);
        }
    });
    let client =
        Client::connect_timeout(&addr.to_string(), Duration::from_secs(2)).expect("connect");
    let config = WorkerConfig {
        queue: "q".to_string(),
        poll_interval: Duration::from_millis(1),
        max_consecutive_errors: 2,
        max_tasks: Some(10),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(client, config);
    let err = worker.run(|_: &Task| Ok(())).unwrap_err();
    assert!(matches!(err, rust_queue::WorkerError::Client(_)));
    assert!(worker.stats().errors >= 2);
}

#[test]
fn client_enqueue_delayed_reports_delayed_then_claims() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client
        .enqueue_delayed("q", task("later"), 3600)
        .expect("enqueue delayed");
    // Still delayed: nothing to claim, status shows it as delayed.
    assert!(client.claim("q", 30).expect("claim").is_none());
    let status = client.status("q").expect("status");
    assert_eq!((status.queued, status.delayed, status.dead), (0, 1, 0));
    // A short delay becomes claimable.
    client
        .enqueue_delayed("q", task("soon"), 1)
        .expect("enqueue delayed");
    thread::sleep(Duration::from_millis(1200));
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    assert_eq!(claimed.task.id, "soon");
}

#[test]
fn client_schedule_list_cancel_round_trip() {
    let server = Server::in_memory();
    server.start_scheduler();
    let addr = start_server(server);
    let mut client = connect(&addr);
    let id = client
        .schedule(
            "ticks",
            serde_json::json!({"job": "tick"}),
            Priority::Normal,
            3,
            1,
        )
        .expect("schedule");
    assert_eq!(id, "sched-1");
    let listed = client.list_schedules().expect("list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].queue, "ticks");
    assert_eq!(listed[0].interval_secs, 1);

    // The ticker fires the schedule into the queue.
    thread::sleep(Duration::from_millis(1500));
    let status = client.status("ticks").expect("status");
    assert!(status.queued >= 1, "schedule did not fire: {status:?}");

    client.cancel_schedule(&id).expect("cancel");
    assert!(client.list_schedules().expect("list").is_empty());
    // Cancelling twice is a server error.
    let err = client.cancel_schedule(&id).unwrap_err();
    assert!(matches!(err, ClientError::Server(_)));
    // A zero interval is a server error too.
    let err = client
        .schedule("q", serde_json::json!({}), Priority::Normal, 3, 0)
        .unwrap_err();
    assert!(matches!(err, ClientError::Server(_)));
}

#[test]
fn client_dead_letter_admin_round_trip() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);

    // Unknown queue lists empty, like status reports zeros.
    assert!(client
        .list_dead("never-seen")
        .expect("list dead")
        .is_empty());

    client
        .enqueue("q", task("flaky").with_max_attempts(1))
        .expect("enqueue");
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    assert_eq!(
        client.fail("q", &claimed.task.id, 0).expect("fail"),
        TaskState::Dead
    );

    let dead = client.list_dead("q").expect("list dead");
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].id, "flaky");
    assert_eq!(dead[0].attempts, 1);

    // Requeueing restores it with a fresh budget; the worker can
    // claim it again and it dead-letters once more.
    client.requeue_dead("q", "flaky").expect("requeue");
    assert!(client.list_dead("q").expect("list dead").is_empty());
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    assert_eq!(claimed.task.attempts, 1);
    assert_eq!(
        client.fail("q", &claimed.task.id, 0).expect("fail"),
        TaskState::Dead
    );

    // Unknown ids are server errors, not silent no-ops.
    let err = client.requeue_dead("q", "nope").unwrap_err();
    assert!(matches!(err, ClientError::Server(_)), "got {err:?}");
    let err = client.discard_dead("q", "nope").unwrap_err();
    assert!(matches!(err, ClientError::Server(_)), "got {err:?}");

    // Discard, then purge-dead on an empty dead list drops zero.
    client.discard_dead("q", "flaky").expect("discard");
    assert_eq!(client.purge_dead("q").expect("purge dead"), 0);

    // Purge the whole queue: live + dead counts reported back.
    client.enqueue("q", task("live")).expect("enqueue live");
    client
        .enqueue(
            "q",
            task("doomed")
                .with_max_attempts(1)
                .with_priority(Priority::High),
        )
        .expect("enqueue doomed");
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    assert_eq!(claimed.task.id, "doomed"); // high priority claims first
    assert_eq!(
        client.fail("q", &claimed.task.id, 0).expect("fail"),
        TaskState::Dead
    );
    assert_eq!(client.purge_queue("q").expect("purge"), (1, 1));
    let status = client.status("q").expect("status");
    assert_eq!((status.queued, status.claimed, status.dead), (0, 0, 0));
}

#[test]
fn client_batch_and_ttl_helpers() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    let ids = client
        .enqueue_many(
            "jobs",
            vec![
                task("b1").with_priority(Priority::Low),
                task("b2").with_priority(Priority::High),
            ],
        )
        .expect("enqueue_many");
    assert_eq!(ids, vec!["b1", "b2"]);
    // A batch containing a duplicate is rejected atomically.
    assert!(client
        .enqueue_many("jobs", vec![task("b3"), task("b1")])
        .is_err());
    assert_eq!(client.status("jobs").expect("status").queued, 2);

    let claimed = client.claim_many("jobs", 30, 5).expect("claim_many");
    assert_eq!(claimed.len(), 2);
    assert_eq!(claimed[0].task.id, "b2"); // high priority first
    assert_eq!(claimed[1].task.id, "b1");

    // TTL: a task enqueued with a 1s TTL is claimable now, gone later.
    client
        .enqueue_ttl("jobs", task("short"), 1)
        .expect("enqueue_ttl");
    let claimed = client.claim("jobs", 30).expect("claim").expect("short");
    assert_eq!(claimed.task.id, "short");
    client.ack("jobs", "short").expect("ack short");
    client
        .enqueue_ttl("jobs", task("short-2"), 1)
        .expect("enqueue_ttl");
    std::thread::sleep(Duration::from_millis(1200));
    assert!(client.claim("jobs", 30).expect("claim").is_none());
    assert_eq!(client.expire("jobs").expect("expire"), vec!["short-2"]);
    assert_eq!(client.status("jobs").expect("status").queued, 0);
}

#[test]
fn client_status_reports_waiting_dependencies() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client.enqueue("q", task("extract")).expect("enqueue dep");
    client
        .enqueue("q", task("transform").with_depends_on(["extract"]))
        .expect("enqueue dependent");
    let status = client.status("q").expect("status");
    assert_eq!(status.queued, 1);
    assert_eq!(status.waiting, 1);
    assert_eq!(status.dead, 0);
    // A worker claiming over the same client sees only the dependency.
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    assert_eq!(claimed.task.id, "extract");
    client.ack("q", "extract").expect("ack");
    let status = client.status("q").expect("status");
    assert_eq!(status.waiting, 0);
    assert_eq!(status.queued, 1);
}

#[test]
fn client_enqueue_with_unknown_dependency_is_a_server_error() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    let err = client
        .enqueue("q", task("child").with_depends_on(["ghost"]))
        .unwrap_err();
    match err {
        ClientError::Server(message) => assert!(message.contains("ghost")),
        other => panic!("expected a server error, got: {other:?}"),
    }
}

#[test]
fn client_idempotent_enqueue_dedupes_over_tcp() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    let (id, dup) = client
        .enqueue_idempotent("emails", task("t1").with_idempotency_key("order-42"))
        .expect("enqueue");
    assert_eq!((id.as_str(), dup), ("t1", false));
    // Producer retry: fresh id, same key — the original id comes back
    // and no second task is stored.
    let (id, dup) = client
        .enqueue_idempotent("emails", task("t2").with_idempotency_key("order-42"))
        .expect("retry");
    assert_eq!((id.as_str(), dup), ("t1", true));
    let status = client.status("emails").expect("status");
    assert_eq!(status.queued, 1);
    // After ack the key frees up: the same key enqueues fresh.
    let claimed = client.claim("emails", 30).expect("claim").expect("a task");
    assert_eq!(claimed.task.id, "t1");
    client.ack("emails", "t1").expect("ack");
    let (id, dup) = client
        .enqueue_idempotent("emails", task("t3").with_idempotency_key("order-42"))
        .expect("re-enqueue");
    assert_eq!((id.as_str(), dup), ("t3", false));
}

#[test]
fn client_shutdown_reports_in_flight_and_blocks_new_work() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client.enqueue("jobs", task("j1")).expect("enqueue");
    let in_flight = client.shutdown().expect("shutdown");
    assert_eq!(in_flight, 0);
    let status = client.status("jobs").expect("status");
    assert!(status.draining);
    assert_eq!(status.in_flight, 0);
    let err = client
        .enqueue("jobs", task("j2"))
        .expect_err("enqueue after shutdown must fail");
    assert!(matches!(err, ClientError::Server(msg) if msg.contains("draining")));
}

#[test]
fn worker_drains_after_current_task_when_handle_requested() {
    let addr = start_server(Server::in_memory());
    let mut seeder = connect(&addr);
    for id in ["d1", "d2", "d3"] {
        seeder.enqueue("jobs", task(id)).expect("enqueue");
    }
    drop(seeder);

    let config = WorkerConfig {
        queue: "jobs".to_string(),
        poll_interval: Duration::from_millis(10),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let handle = worker.shutdown_handle();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_in_handler = Arc::clone(&seen);
    let stats = worker
        .run(|t: &Task| {
            seen_in_handler.lock().unwrap().push(t.id.clone());
            // Ask for a drain mid-run: the current task still
            // finishes (acked) but no new task is claimed.
            handle.request();
            Ok(())
        })
        .expect("worker run");
    assert_eq!((stats.processed, stats.acked), (1, 1));
    assert!(stats.drained);
    assert_eq!(seen.lock().unwrap().len(), 1);

    // The other two tasks are still queued, untouched.
    let mut checker = connect(&addr);
    assert_eq!(checker.status("jobs").expect("status").queued, 2);
}

#[test]
fn worker_drains_when_stop_file_appears() {
    let addr = start_server(Server::in_memory());
    let mut seeder = connect(&addr);
    for id in ["s1", "s2"] {
        seeder.enqueue("jobs", task(id)).expect("enqueue");
    }
    drop(seeder);

    let stop_file = std::env::temp_dir().join(format!(
        "rq-stop-{}.tmp",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let stop_file_in_handler = stop_file.clone();
    let config = WorkerConfig {
        queue: "jobs".to_string(),
        poll_interval: Duration::from_millis(10),
        stop_file: Some(stop_file.clone()),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let stats = worker
        .run(|_: &Task| {
            std::fs::write(&stop_file_in_handler, b"stop").expect("write stop file");
            Ok(())
        })
        .expect("worker run");
    assert_eq!((stats.processed, stats.acked), (1, 1));
    assert!(stats.drained);
    let _ = std::fs::remove_file(&stop_file);
}

#[test]
fn client_set_max_depth_and_status_reports_cap() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    assert_eq!(client.set_max_depth("q", Some(1)).unwrap(), Some(1));
    let status = client.status("q").unwrap();
    assert_eq!(status.max_depth, Some(1));
    client.enqueue("q", task("a")).unwrap();
    // Over the cap: a typed server error naming the queue as full.
    let err = client.enqueue("q", task("b")).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("is full (limit 1 live tasks)"), "{msg}");
    // The cap survives an ack freeing a slot.
    let claimed = client.claim("q", 30).unwrap().expect("claimable");
    client.ack("q", &claimed.task.id).unwrap();
    client.enqueue("q", task("b")).unwrap();
    // Clearing the cap removes it from status too.
    assert_eq!(client.set_max_depth("q", None).unwrap(), None);
    assert_eq!(client.status("q").unwrap().max_depth, None);
}

#[test]
fn client_set_aging_and_status_reports_config() {
    use rust_queue::AgingConfig;
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    assert_eq!(client.status("q").unwrap().aging, None);
    assert_eq!(
        client.set_aging("q", AgingConfig::new(60, 2)).unwrap(),
        AgingConfig::new(60, 2)
    );
    assert_eq!(client.status("q").unwrap().aging, AgingConfig::new(60, 2));
    assert_eq!(client.set_aging("q", None).unwrap(), None);
    assert_eq!(client.status("q").unwrap().aging, None);
}

#[test]
fn aged_claim_over_the_wire_uses_effective_priority() {
    use rust_queue::AgingConfig;
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    client.set_aging("q", AgingConfig::new(60, 2)).unwrap();
    // The server only stamps created_at when the client leaves it
    // at 0, so an explicit past timestamp survives the enqueue.
    let mut old_low = task("old-low").with_priority(Priority::Low);
    old_low.created_at = now - 1000;
    client.enqueue("q", old_low).unwrap();
    client
        .enqueue("q", task("fresh-high").with_priority(Priority::High))
        .unwrap();
    let claimed = client.claim("q", 30).unwrap().expect("claimable");
    assert_eq!(claimed.task.id, "old-low");
    assert_eq!(claimed.task.priority, Priority::Low);
    assert_eq!(claimed.effective_priority, Priority::High);
}

#[test]
fn client_ack_with_result_and_get_result_over_the_wire() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    // Unknown ids and queues answer None — never an error, and the
    // server does not create the queue for a read.
    assert_eq!(client.get_result("nope", "t1").unwrap(), None);
    client.enqueue("q", task("t1")).unwrap();
    assert_eq!(client.get_result("q", "t1").unwrap(), None);
    let claimed = client.claim("q", 30).unwrap().expect("claimable");
    let stored = client
        .ack_with_result("q", &claimed.task.id, Some(serde_json::json!({"rows": 42})))
        .unwrap();
    assert!(stored);
    let result = client
        .get_result("q", "t1")
        .unwrap()
        .expect("result stored");
    assert_eq!(result.id, "t1");
    assert_eq!(result.queue, "q");
    assert_eq!(result.result, serde_json::json!({"rows": 42}));
    assert_eq!(result.attempts, 1);
    assert!(result.finished_at > 0);
    // A plain ack stores nothing: get_result stays None.
    client.enqueue("q", task("t2")).unwrap();
    let claimed = client.claim("q", 30).unwrap().expect("claimable");
    let stored = client.ack_with_result("q", &claimed.task.id, None).unwrap();
    assert!(!stored);
    assert_eq!(client.get_result("q", "t2").unwrap(), None);
    // And the plain ack() helper keeps working unchanged.
    client.enqueue("q", task("t3")).unwrap();
    let claimed = client.claim("q", 30).unwrap().expect("claimable");
    client.ack("q", &claimed.task.id).unwrap();
    assert_eq!(client.get_result("q", "t3").unwrap(), None);
}

#[test]
fn worker_run_with_result_stores_handler_return_values() {
    let addr = start_server(Server::in_memory());
    let mut seeder = connect(&addr);
    for id in ["w1", "w2"] {
        seeder.enqueue("jobs", task(id)).expect("enqueue");
    }
    drop(seeder);

    let config = WorkerConfig {
        queue: "jobs".to_string(),
        poll_interval: Duration::from_millis(10),
        max_tasks: Some(2),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let stats = worker
        .run_with_result(|t: &Task| {
            if t.id == "w1" {
                Ok(Some(serde_json::json!({"processed": t.id.clone()})))
            } else {
                Ok(None)
            }
        })
        .expect("worker run");
    assert_eq!((stats.processed, stats.acked, stats.failed), (2, 2, 0));

    let mut checker = connect(&addr);
    let first = checker
        .get_result("jobs", "w1")
        .unwrap()
        .expect("w1 result");
    assert_eq!(first.result, serde_json::json!({"processed": "w1"}));
    assert_eq!(first.attempts, 1);
    assert_eq!(checker.get_result("jobs", "w2").unwrap(), None);
}

#[test]
fn client_extend_claim_round_trip() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client.enqueue("q", task("t1")).expect("enqueue");
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    let first_deadline = claimed.claim_deadline;
    let new_deadline = client.extend_claim("q", "t1", 60).expect("extend claim");
    assert!(new_deadline > first_deadline);
    // A queued task cannot be extended.
    client.enqueue("q", task("t2")).expect("enqueue t2");
    let err = client.extend_claim("q", "t2", 60).unwrap_err();
    assert!(
        matches!(err, ClientError::Server(_)),
        "expected server error, got {err:?}"
    );
    client.ack("q", "t1").expect("ack");
}

#[test]
fn worker_heartbeat_keeps_slow_task_claimed() {
    let addr = start_server(Server::in_memory());
    let mut seeder = connect(&addr);
    seeder.enqueue("jobs", task("slow")).expect("enqueue");
    drop(seeder);

    // A second client tries to steal the task 5s in — past the 4s
    // visibility timeout. Without the heartbeat it would succeed;
    // with it, the lease is still alive.
    let addr_for_checker = addr;
    let stolen = thread::spawn(move || {
        thread::sleep(Duration::from_secs(5));
        let mut checker = connect(&addr_for_checker);
        checker
            .claim("jobs", 30)
            .expect("checker claim")
            .map(|c| c.task.id)
    });

    let config = WorkerConfig {
        queue: "jobs".to_string(),
        visibility_timeout_secs: 4,
        heartbeat_secs: Some(Duration::from_secs(1)),
        poll_interval: Duration::from_millis(10),
        max_tasks: Some(1),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(worker_client(&addr), config);
    let stats = worker
        .run(|_: &Task| {
            // Slower than the 4s visibility timeout: without the
            // heartbeat this task would be reclaimed mid-work.
            thread::sleep(Duration::from_secs(6));
            Ok(())
        })
        .expect("worker run");
    assert_eq!((stats.processed, stats.acked), (1, 1));
    assert_eq!(stolen.join().expect("checker thread"), None);
}

#[test]
fn client_pause_resume_round_trip() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client.enqueue("emails", task("t1")).expect("enqueue");
    assert!(client.set_paused("emails", true).expect("pause"));
    let status = client.status("emails").expect("status");
    assert!(status.paused);
    assert!(status.queued == 1);
    assert!(client.claim("emails", 30).expect("claim").is_none());
    assert!(!client.set_paused("emails", false).expect("resume"));
    let status = client.status("emails").expect("status");
    assert!(!status.paused);
    assert!(client.claim("emails", 30).expect("claim").is_some());
    // A never-seen queue reports unpaused, like all the other
    // zero defaults.
    assert!(!client.status("never-seen").expect("status").paused);
}

#[test]
fn client_ack_many_and_fail_many_round_trip() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    for id in ["t1", "t2", "t3"] {
        client.enqueue("emails", task(id)).expect("enqueue");
    }
    let claimed = client.claim_many("emails", 30, 3).expect("claim many");
    assert_eq!(claimed.len(), 3);
    let (acked, errors) = client
        .ack_many("emails", &["t1".into(), "nope".into(), "t2".into()])
        .expect("ack many");
    assert_eq!(acked, vec!["t1".to_string(), "t2".to_string()]);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].0, "nope");
    let (failed, errors) = client
        .fail_many("emails", &["t3".into(), "gone".into()])
        .expect("fail many");
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].0, "t3");
    assert_eq!(failed[0].1, TaskState::Queued);
    assert_eq!(errors.len(), 1);
    let status = client.status("emails").expect("status");
    // t3 is retrying with the default fixed 5s backoff, so it is
    // delayed, not queued, right after the fail.
    assert_eq!(status.queued, 0);
    assert_eq!(status.delayed, 1);
    assert_eq!(status.claimed, 0);
}

#[test]
fn client_queue_stats_reports_totals_and_timing() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client.enqueue("emails", task("t1")).expect("enqueue t1");
    client.enqueue("emails", task("t2")).expect("enqueue t2");
    let claimed = client.claim("emails", 30).expect("claim").expect("a task");
    client.ack("emails", &claimed.task.id).expect("ack");

    let stats = client.queue_stats("emails").expect("queue stats");
    assert_eq!(stats.queue, "emails");
    assert_eq!(stats.queued, 1);
    assert_eq!(stats.claimed, 0);
    assert_eq!(stats.total_enqueued, 2);
    assert_eq!(stats.total_claimed, 1);
    assert_eq!(stats.total_acked, 1);
    assert_eq!(stats.wait.count, 1);
    assert_eq!(stats.processing.count, 1);

    // An unknown queue answers all-zero stats, not an error.
    let stats = client.queue_stats("never-seen").expect("unknown stats");
    assert_eq!(stats.queue, "never-seen");
    assert_eq!((stats.queued, stats.total_enqueued), (0, 0));
}

#[test]
fn client_set_rate_limit_and_status_reports_config() {
    use rust_queue::RateLimit;
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    assert_eq!(client.status("q").unwrap().rate_limit, None);
    assert_eq!(
        client.set_rate_limit("q", RateLimit::new(1.0, 1)).unwrap(),
        RateLimit::new(1.0, 1)
    );
    assert_eq!(
        client.status("q").unwrap().rate_limit,
        RateLimit::new(1.0, 1)
    );
    client.enqueue("q", task("a")).unwrap();
    // Bucket empty: a typed server error naming the queue as
    // rate-limited.
    let err = client.enqueue("q", task("b")).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("is rate-limited (1/s)"), "{msg}");
    // Clearing the limit lets the same enqueue land.
    assert_eq!(client.set_rate_limit("q", None).unwrap(), None);
    assert_eq!(client.status("q").unwrap().rate_limit, None);
    client.enqueue("q", task("b")).unwrap();
}

#[test]
fn client_set_priority_round_trip() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client.enqueue("q", task("a")).expect("enqueue a");
    client.enqueue("q", task("b")).expect("enqueue b");
    let (old, new) = client
        .set_priority("q", "b", Priority::Critical)
        .expect("set priority");
    assert_eq!(old, Priority::Normal);
    assert_eq!(new, Priority::Critical);
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    assert_eq!(claimed.task.id, "b");
    // A claimed task cannot move.
    let err = client.set_priority("q", "b", Priority::Low).unwrap_err();
    assert!(matches!(err, ClientError::Server(_)));
    // Unknown id.
    let err = client.set_priority("q", "nope", Priority::Low).unwrap_err();
    assert!(matches!(err, ClientError::Server(_)));
}

#[test]
fn client_dump_import_round_trip() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client
        .enqueue("src", task("a").with_priority(Priority::High))
        .unwrap();
    client.enqueue("src", task("b")).unwrap();
    // Dead-letter "c": Critical so the claim picks it, one attempt
    // so the first fail dead-letters it.
    client
        .enqueue(
            "src",
            task("c")
                .with_priority(Priority::Critical)
                .with_max_attempts(1),
        )
        .unwrap();
    let claimed = client.claim("src", 30).unwrap().expect("claim c");
    assert_eq!(claimed.task.id, "c");
    assert_eq!(client.fail("src", "c", 30).unwrap(), TaskState::Dead);

    let (dumped, total) = client.dump("src", 100, 0).unwrap();
    assert_eq!(total, 3);
    assert_eq!(dumped.len(), 3);

    let (imported, skipped) = client.import("dst", dumped).unwrap();
    assert_eq!(imported, vec!["a", "b", "c"]);
    assert!(skipped.is_empty());
    // The restored queue claims in priority order, and the dead
    // task is back in the dead-letter list.
    let claimed = client.claim("dst", 30).unwrap().expect("claim a");
    assert_eq!(claimed.task.id, "a");
    assert_eq!(client.list_dead("dst").unwrap().len(), 1);
}

#[test]
fn client_dump_unknown_queue_is_empty() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    let (dumped, total) = client.dump("ghost", 100, 0).unwrap();
    assert!(dumped.is_empty());
    assert_eq!(total, 0);
}

#[test]
fn client_import_reports_skips() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client.enqueue("q", task("a")).unwrap();
    let (imported, skipped) = client.import("q", vec![task("a"), task("b")]).unwrap();
    assert_eq!(imported, vec!["b"]);
    assert_eq!(skipped.len(), 1);
    assert_eq!(skipped[0].0, "a");
    assert!(skipped[0].1.contains("already exists"), "{}", skipped[0].1);
}

#[test]
fn client_connect_auth_succeeds_with_right_token_and_fails_with_wrong() {
    let addr = start_server(Server::in_memory().with_auth_token("secret"));

    // Wrong token fails at connect, before any queue op is attempted.
    let err = Client::connect_auth(&addr.to_string(), "nope").expect_err("wrong token must fail");
    assert!(
        matches!(&err, ClientError::Server(msg) if msg == "authentication failed"),
        "unexpected error: {err:?}"
    );

    // Right token: full round-trip works.
    let mut client = Client::connect_auth(&addr.to_string(), "secret").expect("connect_auth");
    client.ping().expect("ping");
    let id = client.enqueue("emails", task("t1")).expect("enqueue");
    assert_eq!(id, "t1");

    // connect_auth also works against a server with no token at all:
    // auth off means any token is accepted.
    let plain_addr = start_server(Server::in_memory());
    let mut client =
        Client::connect_auth(&plain_addr.to_string(), "anything").expect("connect_auth plain");
    client.ping().expect("ping plain");
}

#[test]
fn client_authenticate_on_plain_connection() {
    let addr = start_server(Server::in_memory().with_auth_token("secret"));

    // A plain connect leaves the connection unauthenticated: the
    // first queue op is rejected by the gate.
    let mut client = connect(&addr);
    let err = client.ping().expect_err("ping without auth must fail");
    assert!(
        matches!(&err, ClientError::Server(msg) if msg.contains("authentication required")),
        "unexpected error: {err:?}"
    );

    // A fresh plain connection can authenticate by hand.
    let mut client = connect(&addr);
    client.authenticate("secret").expect("authenticate");
    client.ping().expect("ping after auth");

    // And the wrong token fails the same way, closing the connection.
    let mut client = connect(&addr);
    let err = client
        .authenticate("nope")
        .expect_err("wrong token must fail");
    assert!(
        matches!(&err, ClientError::Server(msg) if msg == "authentication failed"),
        "unexpected error: {err:?}"
    );
}

#[test]
fn worker_heartbeat_authenticates_on_protected_server() {
    let addr = start_server(Server::in_memory().with_auth_token("secret"));
    let mut seeder = Client::connect_auth(&addr.to_string(), "secret").expect("connect_auth");
    seeder.enqueue("jobs", task("slow")).expect("enqueue");
    drop(seeder);

    // A second client tries to steal the task 5s in — past the 4s
    // visibility timeout. Without the heartbeat it would succeed;
    // with it, the lease is still alive. The checker authenticates
    // too: on a protected server an unauthenticated claim never
    // reaches the queue.
    let addr_for_checker = addr;
    let stolen = thread::spawn(move || {
        thread::sleep(Duration::from_secs(5));
        let mut checker =
            Client::connect_auth(&addr_for_checker.to_string(), "secret").expect("connect_auth");
        checker
            .claim("jobs", 30)
            .expect("checker claim")
            .map(|c| c.task.id)
    });

    let config = WorkerConfig {
        queue: "jobs".to_string(),
        visibility_timeout_secs: 4,
        heartbeat_secs: Some(Duration::from_secs(1)),
        poll_interval: Duration::from_millis(10),
        max_tasks: Some(1),
        auth_token: Some("secret".to_string()),
        ..WorkerConfig::default()
    };
    let worker_client = Client::connect_auth(&addr.to_string(), "secret").expect("connect_auth");
    let mut worker = Worker::new(worker_client, config);
    let stats = worker
        .run(|_: &Task| {
            // Slower than the 4s visibility timeout: without the
            // heartbeat this task would be reclaimed mid-work.
            thread::sleep(Duration::from_secs(6));
            Ok(())
        })
        .expect("worker run");
    assert_eq!((stats.processed, stats.acked), (1, 1));
    assert_eq!(stolen.join().expect("checker thread"), None);
}

#[test]
fn cli_worker_with_auth_token_consumes_tasks() {
    use std::process::{Command, Stdio};

    fn free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .expect("bind")
            .local_addr()
            .expect("addr")
            .port()
    }
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_rq-server"))
        .arg("--addr")
        .arg(addr.to_string())
        .arg("--auth-token")
        .arg("secret")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn rq-server");
    struct Guard(std::process::Child);
    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let _guard = Guard(child);
    // Wait until the server accepts connections.
    for _ in 0..100 {
        if TcpStream::connect(addr).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }

    // A plain client cannot enqueue on the protected server.
    let mut plain = connect(&addr);
    assert!(plain.enqueue("jobs", task("cli-auth")).is_err());
    drop(plain);

    // An authenticated client can.
    let mut client = Client::connect_auth(&addr.to_string(), "secret").expect("connect_auth");
    client.enqueue("jobs", task("cli-auth")).expect("enqueue");
    drop(client);

    // rq-worker with the flag consumes the task.
    let out = Command::new(env!("CARGO_BIN_EXE_rq-worker"))
        .arg("--addr")
        .arg(addr.to_string())
        .arg("--queue")
        .arg("jobs")
        .arg("--dry-run")
        .arg("--max-tasks")
        .arg("1")
        .arg("--auth-token")
        .arg("secret")
        .output()
        .expect("run rq-worker");
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("cli-auth"),
        "stdout was: {}",
        String::from_utf8_lossy(&out.stdout)
    );

    let mut checker = Client::connect_auth(&addr.to_string(), "secret").expect("connect_auth");
    let status = checker.status("jobs").expect("status");
    assert_eq!((status.queued, status.claimed, status.dead), (0, 0, 0));
}

#[test]
fn client_cancel_round_trip() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);

    client.enqueue("q", task("a")).expect("enqueue a");
    client.enqueue("q", task("b")).expect("enqueue b");

    // Cancel a queued task: it never runs — the next claim is b.
    client.cancel("q", "a").expect("cancel");
    let claimed = client.claim("q", 30).expect("claim").expect("a task");
    assert_eq!(claimed.task.id, "b");

    // A claimed task cannot be cancelled, and an unknown id is a
    // server error, not a silent no-op.
    let err = client.cancel("q", "b").unwrap_err();
    assert!(matches!(err, ClientError::Server(_)), "got {err:?}");
    let err = client.cancel("q", "nope").unwrap_err();
    assert!(matches!(err, ClientError::Server(_)), "got {err:?}");
    // The cancelled id is gone from the queue entirely.
    assert!(client.get_task("q", "a").expect("get").is_none());
    assert!(client.get_task("q", "b").expect("get").is_some());

    // Stats count the cancellation for this process's lifetime.
    let stats = client.queue_stats("q").expect("stats");
    assert_eq!(stats.total_cancelled, 1);
    assert_eq!(stats.total_enqueued, 2);
}

#[test]
fn client_set_visibility_timeout_and_status_reports_it() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    assert_eq!(client.status("q").unwrap().visibility_timeout_secs, 30);
    assert_eq!(client.set_visibility_timeout("q", 300).unwrap(), 300);
    assert_eq!(client.status("q").unwrap().visibility_timeout_secs, 300);
    // Out of range is a server error and leaves the timeout alone.
    assert!(client.set_visibility_timeout("q", 0).is_err());
    assert_eq!(client.status("q").unwrap().visibility_timeout_secs, 300);
}

#[test]
fn client_claim_with_queue_timeout_uses_configured_lease() {
    let addr = start_server(Server::in_memory());
    let mut client = connect(&addr);
    client.set_visibility_timeout("q", 300).unwrap();
    client.enqueue("q", task("t1")).unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let claimed = client
        .claim_with_queue_timeout("q")
        .unwrap()
        .expect("claimable");
    assert_eq!(claimed.task.id, "t1");
    assert!(claimed.claim_deadline >= now + 300);
    assert!(claimed.claim_deadline <= now + 302);
    // An explicit per-call timeout still overrides the queue's.
    client.enqueue("q", task("t2")).unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let claimed = client.claim("q", 5).unwrap().expect("claimable");
    assert_eq!(claimed.task.id, "t2");
    assert!(claimed.claim_deadline >= now + 5);
    assert!(claimed.claim_deadline <= now + 7);
}
