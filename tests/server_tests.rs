//! Server tests over real TCP: a server thread on an ephemeral port,
//! a small NDJSON client, and the full request/response cycle.
use rust_queue::protocol::{decode_response, encode_request, MAX_LINE_BYTES};
use rust_queue::{Priority, Request, Response, Server, Task, TaskState};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

/// A minimal NDJSON client for the tests.
struct Client {
    writer: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Client {
    fn connect(addr: &std::net::SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).expect("connect");
        let reader = BufReader::new(stream.try_clone().expect("clone"));
        Self {
            writer: stream,
            reader,
        }
    }

    fn request(&mut self, req: &Request) -> Response {
        self.writer
            .write_all(encode_request(req).as_bytes())
            .expect("write request");
        self.writer.write_all(b"\n").expect("write newline");
        self.writer.flush().expect("flush");
        self.read_response()
    }

    fn read_response(&mut self) -> Response {
        let mut line = String::new();
        let n = self.reader.read_line(&mut line).expect("read response");
        assert!(n > 0, "server closed the connection");
        decode_response(&line).expect("parse response")
    }

    /// Read one raw response line; `None` when the server closed
    /// the connection without answering (the auth gate closes
    /// rejected connections, so this is how those tests observe it).
    fn read_raw(&mut self) -> Option<String> {
        let mut out = String::new();
        match self.reader.read_line(&mut out) {
            Ok(0) => None,
            Ok(_) => Some(out),
            Err(_) => None,
        }
    }

    /// Send a raw line (no JSON encoding) and read one raw response line.
    fn raw(&mut self, line: &str) -> String {
        self.writer.write_all(line.as_bytes()).expect("write raw");
        self.writer.write_all(b"\n").expect("write newline");
        self.writer.flush().expect("flush");
        let mut out = String::new();
        self.reader.read_line(&mut out).expect("read raw response");
        out
    }
}

fn start_server(server: Server) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    thread::spawn(move || server.serve(listener).expect("serve"));
    addr
}

fn task(id: &str) -> Task {
    Task::new(id, "q", serde_json::json!({"job": id}))
}

#[test]
fn ping_pong_over_tcp() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    assert!(matches!(client.request(&Request::Ping), Response::Pong));
}

#[test]
fn enqueue_claim_ack_round_trip() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let enq = client.request(&Request::Enqueue {
        queue: "emails".into(),
        task: task("low").with_priority(Priority::Low),
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(enq, Response::Enqueued { id, .. } if id == "low"));
    client.request(&Request::Enqueue {
        queue: "emails".into(),
        task: task("high").with_priority(Priority::High),
        delay_secs: 0,
        ttl_secs: 0,
    });

    // High priority is claimed first even though it was enqueued second.
    let claimed = client.request(&Request::Claim {
        queue: "emails".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    let claimed_id = match claimed {
        Response::Claimed { task: Some(c), .. } => c.task.id,
        other => panic!("unexpected response: {other:?}"),
    };
    assert_eq!(claimed_id, "high");

    let acked = client.request(&Request::Ack {
        queue: "emails".into(),
        id: claimed_id,
        result: None,
    });
    assert!(matches!(acked, Response::Acked { id, .. } if id == "high"));

    let status = client.request(&Request::Status {
        queue: "emails".into(),
    });
    assert!(matches!(
        status,
        Response::Status {
            queued: 1,
            claimed: 0,
            dead: 0,
            ..
        }
    ));
}

#[test]
fn claim_empty_queue_returns_none() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let resp = client.request(&Request::Claim {
        queue: "empty".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(resp, Response::Claimed { task: None, .. }));
}

#[test]
fn long_poll_claim_returns_task_enqueued_mid_wait() {
    let server = Server::in_memory();
    let metrics = server.metrics();
    let addr = start_server(server);
    let start = std::time::Instant::now();
    // The claim runs on its own connection: it blocks server-side
    // while the producer enqueues on another connection.
    let waiter = thread::spawn(move || {
        let mut client = Client::connect(&addr);
        client.request(&Request::Claim {
            queue: "jobs".into(),
            wait_secs: 5,
            visibility_timeout_secs: Some(30),
        })
    });
    thread::sleep(Duration::from_millis(600));
    let mut producer = Client::connect(&addr);
    assert!(matches!(
        producer.request(&Request::Enqueue {
            queue: "jobs".into(),
            task: task("late"),
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { .. }
    ));
    match waiter.join().expect("waiter thread") {
        Response::Claimed { task: Some(c), .. } => assert_eq!(c.task.id, "late"),
        other => panic!("unexpected claim response: {other:?}"),
    }
    let waited = start.elapsed();
    assert!(waited >= Duration::from_millis(500), "waited {waited:?}");
    assert!(waited < Duration::from_secs(5), "waited {waited:?}");
    assert_eq!(metrics.snapshot().long_poll_served, 1);
    assert_eq!(metrics.snapshot().long_poll_timeouts, 0);
}

#[test]
fn long_poll_claim_times_out_empty() {
    let server = Server::in_memory();
    let metrics = server.metrics();
    let addr = start_server(server);
    let mut client = Client::connect(&addr);
    let start = std::time::Instant::now();
    let resp = client.request(&Request::Claim {
        queue: "empty".into(),
        wait_secs: 2,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(resp, Response::Claimed { task: None, .. }));
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert_eq!(metrics.snapshot().long_poll_served, 0);
    assert_eq!(metrics.snapshot().long_poll_timeouts, 1);
}

#[test]
fn long_poll_claim_many_waits_for_first_task() {
    let server = Server::in_memory();
    let addr = start_server(server);
    let waiter = thread::spawn(move || {
        let mut client = Client::connect(&addr);
        client.request(&Request::ClaimMany {
            queue: "jobs".into(),
            wait_secs: 5,
            visibility_timeout_secs: Some(30),
            count: 3,
        })
    });
    thread::sleep(Duration::from_millis(600));
    let mut producer = Client::connect(&addr);
    assert!(matches!(
        producer.request(&Request::Enqueue {
            queue: "jobs".into(),
            task: task("only"),
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { .. }
    ));
    match waiter.join().expect("waiter thread") {
        Response::ClaimedMany { tasks, .. } => {
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].task.id, "only");
        }
        other => panic!("unexpected claim response: {other:?}"),
    }
}

#[test]
fn long_poll_claim_returns_immediately_when_task_ready() {
    let server = Server::in_memory();
    let metrics = server.metrics();
    let addr = start_server(server);
    let mut client = Client::connect(&addr);
    assert!(matches!(
        client.request(&Request::Enqueue {
            queue: "jobs".into(),
            task: task("ready"),
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { .. }
    ));
    let start = std::time::Instant::now();
    let resp = client.request(&Request::Claim {
        queue: "jobs".into(),
        wait_secs: 5,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(resp, Response::Claimed { task: Some(_), .. }));
    // No waiting happened: the answer came back at once, and the
    // served-after-waiting counter stayed at zero.
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(metrics.snapshot().long_poll_served, 0);
}

#[test]
fn claim_any_serves_first_non_empty_queue_in_order() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for (queue, id) in [("default", "default-task"), ("urgent", "urgent-task")] {
        assert!(matches!(
            client.request(&Request::Enqueue {
                queue: queue.into(),
                task: Task::new(id, queue, serde_json::json!({"job": id})),
                delay_secs: 0,
                ttl_secs: 0,
            }),
            Response::Enqueued { .. }
        ));
    }
    // Both queues have work: the first queue in the list wins,
    // even though default's task was enqueued first.
    match client.request(&Request::ClaimAny {
        queues: vec!["urgent".into(), "default".into()],
        visibility_timeout_secs: Some(30),
        wait_secs: 0,
    }) {
        Response::Claimed {
            queue,
            task: Some(c),
        } => {
            assert_eq!(queue, "urgent");
            assert_eq!(c.task.id, "urgent-task");
        }
        other => panic!("unexpected response: {other:?}"),
    }
    // Urgent is empty now: the claim falls through to default.
    match client.request(&Request::ClaimAny {
        queues: vec!["urgent".into(), "default".into()],
        visibility_timeout_secs: Some(30),
        wait_secs: 0,
    }) {
        Response::Claimed {
            queue,
            task: Some(c),
        } => {
            assert_eq!(queue, "default");
            assert_eq!(c.task.id, "default-task");
        }
        other => panic!("unexpected response: {other:?}"),
    }
    // Both empty: an empty claim names the first queue.
    match client.request(&Request::ClaimAny {
        queues: vec!["urgent".into(), "default".into()],
        visibility_timeout_secs: Some(30),
        wait_secs: 0,
    }) {
        Response::Claimed { queue, task: None } => assert_eq!(queue, "urgent"),
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn claim_any_respects_priority_within_the_winning_queue() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for (id, priority) in [("low", Priority::Low), ("high", Priority::High)] {
        assert!(matches!(
            client.request(&Request::Enqueue {
                queue: "jobs".into(),
                task: task(id).with_priority(priority),
                delay_secs: 0,
                ttl_secs: 0,
            }),
            Response::Enqueued { .. }
        ));
    }
    match client.request(&Request::ClaimAny {
        queues: vec!["jobs".into()],
        visibility_timeout_secs: Some(30),
        wait_secs: 0,
    }) {
        Response::Claimed { task: Some(c), .. } => assert_eq!(c.task.id, "high"),
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn claim_any_skips_a_paused_queue() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for (queue, id) in [("urgent", "urgent-task"), ("default", "default-task")] {
        assert!(matches!(
            client.request(&Request::Enqueue {
                queue: queue.into(),
                task: Task::new(id, queue, serde_json::json!({"job": id})),
                delay_secs: 0,
                ttl_secs: 0,
            }),
            Response::Enqueued { .. }
        ));
    }
    assert!(matches!(
        client.request(&Request::SetPaused {
            queue: "urgent".into(),
            paused: true,
        }),
        Response::PausedSet { paused: true, .. }
    ));
    // The paused queue is skipped, not an error: default serves.
    match client.request(&Request::ClaimAny {
        queues: vec!["urgent".into(), "default".into()],
        visibility_timeout_secs: Some(30),
        wait_secs: 0,
    }) {
        Response::Claimed {
            queue,
            task: Some(c),
        } => {
            assert_eq!(queue, "default");
            assert_eq!(c.task.id, "default-task");
        }
        other => panic!("unexpected response: {other:?}"),
    }
    // Resume: the urgent task is claimable again.
    assert!(matches!(
        client.request(&Request::SetPaused {
            queue: "urgent".into(),
            paused: false,
        }),
        Response::PausedSet { paused: false, .. }
    ));
    match client.request(&Request::ClaimAny {
        queues: vec!["urgent".into(), "default".into()],
        visibility_timeout_secs: Some(30),
        wait_secs: 0,
    }) {
        Response::Claimed { task: Some(c), .. } => assert_eq!(c.task.id, "urgent-task"),
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn claim_any_rejects_empty_list_and_bad_name_before_claiming() {
    let server = Server::in_memory();
    let metrics = server.metrics();
    let addr = start_server(server);
    let mut client = Client::connect(&addr);
    assert!(matches!(
        client.request(&Request::Enqueue {
            queue: "ok".into(),
            task: task("t1"),
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { .. }
    ));
    assert!(matches!(
        client.request(&Request::ClaimAny {
            queues: vec![],
            visibility_timeout_secs: Some(30),
            wait_secs: 0,
        }),
        Response::Error { .. }
    ));
    // The bad name is second: validation runs before any claim, so
    // the task in "ok" is still queued afterwards.
    assert!(matches!(
        client.request(&Request::ClaimAny {
            queues: vec!["ok".into(), "bad/name".into()],
            visibility_timeout_secs: Some(30),
            wait_secs: 0,
        }),
        Response::Error { .. }
    ));
    match client.request(&Request::Claim {
        queue: "ok".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    }) {
        Response::Claimed { task: Some(c), .. } => assert_eq!(c.task.id, "t1"),
        other => panic!("unexpected response: {other:?}"),
    }
    // wait_secs above the 20s cap is rejected, like on claim.
    assert!(matches!(
        client.request(&Request::ClaimAny {
            queues: vec!["ok".into()],
            visibility_timeout_secs: Some(30),
            wait_secs: 21,
        }),
        Response::Error { .. }
    ));
    assert_eq!(metrics.snapshot().claimed, 1);
    assert_eq!(metrics.snapshot().errors, 3);
}

#[test]
fn long_poll_claim_any_returns_task_enqueued_mid_wait() {
    let server = Server::in_memory();
    let metrics = server.metrics();
    let addr = start_server(server);
    let start = std::time::Instant::now();
    // The claim waits on its own connection for work in *either*
    // queue; the producer enqueues into the second one.
    let waiter = thread::spawn(move || {
        let mut client = Client::connect(&addr);
        client.request(&Request::ClaimAny {
            queues: vec!["a".into(), "b".into()],
            wait_secs: 5,
            visibility_timeout_secs: Some(30),
        })
    });
    thread::sleep(Duration::from_millis(600));
    let mut producer = Client::connect(&addr);
    assert!(matches!(
        producer.request(&Request::Enqueue {
            queue: "b".into(),
            task: task("late"),
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { .. }
    ));
    match waiter.join().expect("waiter thread") {
        Response::Claimed {
            queue,
            task: Some(c),
        } => {
            assert_eq!(queue, "b");
            assert_eq!(c.task.id, "late");
        }
        other => panic!("unexpected claim response: {other:?}"),
    }
    let waited = start.elapsed();
    assert!(waited >= Duration::from_millis(500), "waited {waited:?}");
    assert!(waited < Duration::from_secs(5), "waited {waited:?}");
    assert_eq!(metrics.snapshot().long_poll_served, 1);
    assert_eq!(metrics.snapshot().long_poll_timeouts, 0);
    assert_eq!(metrics.snapshot().claimed, 1);
}

#[test]
fn long_poll_claim_any_times_out_empty() {
    let server = Server::in_memory();
    let metrics = server.metrics();
    let addr = start_server(server);
    let mut client = Client::connect(&addr);
    let start = std::time::Instant::now();
    let resp = client.request(&Request::ClaimAny {
        queues: vec!["a".into(), "b".into()],
        wait_secs: 2,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(resp, Response::Claimed { task: None, .. }));
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert_eq!(metrics.snapshot().long_poll_served, 0);
    assert_eq!(metrics.snapshot().long_poll_timeouts, 1);
}

#[test]
fn wait_secs_above_cap_is_an_error() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let resp = client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 21,
        visibility_timeout_secs: Some(30),
    });
    match resp {
        Response::Error { message } => assert!(message.contains("wait_secs"), "{message}"),
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn ack_unknown_task_is_error() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let resp = client.request(&Request::Ack {
        queue: "q".into(),
        id: "nope".into(),
        result: None,
    });
    assert!(matches!(resp, Response::Error { .. }));
}

#[test]
fn duplicate_enqueue_is_error() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let resp = client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(resp, Response::Error { .. }));
}

#[test]
fn fail_retries_then_dead_letters() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("t1").with_max_attempts(1),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let claimed = client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(claimed, Response::Claimed { task: Some(_), .. }));
    let failed = client.request(&Request::Fail {
        queue: "q".into(),
        id: "t1".into(),
        backoff_secs: Some(0),
    });
    assert!(matches!(
        failed,
        Response::Failed {
            state: TaskState::Dead,
            ..
        }
    ));
    let status = client.request(&Request::Status { queue: "q".into() });
    assert!(matches!(
        status,
        Response::Status {
            queued: 0,
            claimed: 0,
            dead: 1,
            ..
        }
    ));
}

#[test]
fn malformed_line_returns_error_and_connection_survives() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let resp = client.raw("this is not json");
    let parsed = decode_response(&resp).expect("error response parses");
    assert!(matches!(parsed, Response::Error { .. }));
    assert!(matches!(client.request(&Request::Ping), Response::Pong));
}

#[test]
fn queues_are_isolated() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    client.request(&Request::Enqueue {
        queue: "a".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    client.request(&Request::Enqueue {
        queue: "b".into(),
        task: task("t2"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let claimed = client.request(&Request::Claim {
        queue: "a".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    match claimed {
        Response::Claimed { task: Some(c), .. } => assert_eq!(c.task.id, "t1"),
        other => panic!("unexpected response: {other:?}"),
    }
    let status_b = client.request(&Request::Status { queue: "b".into() });
    assert!(matches!(status_b, Response::Status { queued: 1, .. }));
}

#[test]
fn invalid_queue_name_is_rejected() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let resp = client.request(&Request::Enqueue {
        queue: "../escape".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(resp, Response::Error { .. }));
}

#[test]
fn status_of_unknown_queue_is_zero_not_error() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let resp = client.request(&Request::Status {
        queue: "never-seen".into(),
    });
    assert!(matches!(
        resp,
        Response::Status {
            queued: 0,
            claimed: 0,
            dead: 0,
            ..
        }
    ));
}

#[test]
fn concurrent_clients_enqueue_safely() {
    let addr = start_server(Server::in_memory());
    let mut handles = Vec::new();
    for i in 0..5 {
        handles.push(thread::spawn(move || {
            let mut client = Client::connect(&addr);
            client.request(&Request::Enqueue {
                queue: "shared".into(),
                task: task(&format!("t{i}")),
                delay_secs: 0,
                ttl_secs: 0,
            });
        }));
    }
    for h in handles {
        h.join().expect("client thread");
    }
    let mut client = Client::connect(&addr);
    let status = client.request(&Request::Status {
        queue: "shared".into(),
    });
    assert!(matches!(status, Response::Status { queued: 5, .. }));
}

#[test]
fn oversized_line_is_rejected_and_connection_closes() {
    let addr = start_server(Server::in_memory());
    let mut stream = TcpStream::connect(addr).expect("connect");
    // One line, no newline, over the limit: the server must answer with
    // an error and then close, not grow an unbounded buffer.
    let big = "x".repeat(MAX_LINE_BYTES + 16);
    stream.write_all(big.as_bytes()).expect("write big line");
    stream.flush().expect("flush");
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    let mut line = String::new();
    let n = reader.read_line(&mut line).expect("read error response");
    assert!(n > 0, "server closed without an error response");
    assert!(matches!(
        decode_response(&line).expect("parse"),
        Response::Error { .. }
    ));
    // The connection is closed after the oversized line.
    let mut next = String::new();
    assert_eq!(reader.read_line(&mut next).expect("read eof"), 0);
}

#[test]
fn durable_server_survives_kill_and_restart() {
    use std::process::{Child, Command, Stdio};
    use std::time::Duration;

    // A scratch data dir unique to this test run.
    let dir = std::env::temp_dir().join(format!("rq-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let dir_str = dir.to_str().expect("temp dir is utf-8").to_string();

    // A free port, picked by binding to :0 first.
    let port = TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");

    fn start_server_process(port: u16, dir: &str) -> Child {
        Command::new(env!("CARGO_BIN_EXE_rq-server"))
            .args(["--addr", &format!("127.0.0.1:{port}"), "--data-dir", dir])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn rq-server")
    }

    fn wait_for_server(addr: &std::net::SocketAddr) {
        for _ in 0..100 {
            if TcpStream::connect(addr).is_ok() {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
        panic!("rq-server did not start listening on {addr}");
    }

    let mut child = start_server_process(port, &dir_str);
    wait_for_server(&addr);
    {
        let mut client = Client::connect(&addr);
        client.request(&Request::Enqueue {
            queue: "jobs".into(),
            task: task("survivor"),
            delay_secs: 0,
            ttl_secs: 0,
        });
        let status = client.request(&Request::Status {
            queue: "jobs".into(),
        });
        assert!(matches!(status, Response::Status { queued: 1, .. }));
    }
    // Hard kill: no graceful shutdown, no flush on exit — the journal
    // fsync on every mutation is what must save the task.
    child.kill().expect("kill rq-server");
    child.wait().expect("wait");

    let mut child2 = start_server_process(port, &dir_str);
    wait_for_server(&addr);
    {
        let mut client = Client::connect(&addr);
        let claimed = client.request(&Request::Claim {
            queue: "jobs".into(),
            wait_secs: 0,
            visibility_timeout_secs: Some(30),
        });
        match claimed {
            Response::Claimed { task: Some(c), .. } => assert_eq!(c.task.id, "survivor"),
            other => panic!("task did not survive restart: {other:?}"),
        }
    }
    child2.kill().expect("kill rq-server (2nd)");
    child2.wait().expect("wait (2nd)");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn delayed_task_is_not_claimable_until_its_time() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    // A task delayed by an hour: not claimable, visible as delayed.
    client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("later"),
        delay_secs: 3600,
        ttl_secs: 0,
    });
    let claimed = client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(claimed, Response::Claimed { task: None, .. }));
    let status = client.request(&Request::Status { queue: "q".into() });
    assert!(matches!(
        status,
        Response::Status {
            queued: 0,
            delayed: 1,
            ..
        }
    ));
    // A 2-second delay becomes claimable after it passes. (1s was
    // flaky: an enqueue at second X and a claim at second X+1 made
    // the task claimable immediately — observed once on main after
    // the PR #11 merge. With a 2s delay the immediate claim is
    // always inside the delay, and the 2.3s sleep always passes it.)
    client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("soon"),
        delay_secs: 2,
        ttl_secs: 0,
    });
    let claimed = client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(claimed, Response::Claimed { task: None, .. }));
    std::thread::sleep(std::time::Duration::from_millis(2300));
    let claimed = client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    match claimed {
        Response::Claimed { task: Some(c), .. } => assert_eq!(c.task.id, "soon"),
        other => panic!("delayed task never became claimable: {other:?}"),
    }
}

#[test]
fn schedule_with_policy_fires_tasks_carrying_it() {
    use rust_queue::RetryPolicy;
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let policy = RetryPolicy::Linear {
        base_secs: 10,
        step_secs: 5,
        max_secs: 60,
    };
    let scheduled = client.request(&Request::Schedule {
        queue: "reports".into(),
        payload: serde_json::json!({"job": "nightly"}),
        priority: Priority::Normal,
        max_attempts: 3,
        retry_policy: Some(policy.clone()),
        interval_secs: 3600,
    });
    let id = match scheduled {
        Response::Scheduled { id, .. } => id,
        other => panic!("schedule failed: {other:?}"),
    };
    let listed = client.request(&Request::ListSchedules);
    match listed {
        Response::Schedules { schedules } => {
            assert_eq!(schedules.len(), 1);
            assert_eq!(schedules[0].id, id);
            assert_eq!(schedules[0].retry_policy, policy);
            // A fired task carries the same policy.
            assert_eq!(schedules[0].fired_task(1).retry_policy, policy);
        }
        other => panic!("unexpected list response: {other:?}"),
    }
}

#[test]
fn schedule_fires_recurring_tasks_and_cancel_stops_it() {
    let server = Server::in_memory();
    server.start_scheduler();
    let addr = start_server(server);
    let mut client = Client::connect(&addr);
    let scheduled = client.request(&Request::Schedule {
        queue: "ticks".into(),
        payload: serde_json::json!({"job": "tick"}),
        priority: Priority::Normal,
        max_attempts: 3,
        retry_policy: None,
        interval_secs: 1,
    });
    let id = match scheduled {
        Response::Scheduled { id, .. } => id,
        other => panic!("schedule failed: {other:?}"),
    };
    assert_eq!(id, "sched-1");

    // At least two firings: the ticker runs every 1s and the interval
    // is 1s, so two firings land in ~2s — but poll with a deadline
    // instead of a fixed sleep, so a loaded runner (CI) that delays
    // one tick does not flake the test (it did on PR #18's first CI
    // run: 1 firing in 2.6s).
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
    let mut queued = 0;
    while std::time::Instant::now() < deadline {
        let status = client.request(&Request::Status {
            queue: "ticks".into(),
        });
        queued = match status {
            Response::Status { queued, .. } => queued,
            other => panic!("unexpected status: {other:?}"),
        };
        if queued >= 2 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    assert!(queued >= 2, "expected >= 2 fired tasks, got {queued}");

    // Fired tasks trace back to the schedule.
    let claimed = client.request(&Request::Claim {
        queue: "ticks".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    match claimed {
        Response::Claimed { task: Some(c), .. } => {
            assert!(c.task.id.starts_with("sched-1-"), "id: {}", c.task.id)
        }
        other => panic!("no fired task to claim: {other:?}"),
    }

    // Cancel stops further firings.
    let cancelled = client.request(&Request::CancelSchedule { id: id.clone() });
    assert!(matches!(
        cancelled,
        Response::ScheduleCancelled { id: got } if got == id
    ));
    let listed = client.request(&Request::ListSchedules);
    assert!(matches!(listed, Response::Schedules { schedules } if schedules.is_empty()));
    let before = match client.request(&Request::Status {
        queue: "ticks".into(),
    }) {
        Response::Status { queued, .. } => queued,
        other => panic!("unexpected status: {other:?}"),
    };
    std::thread::sleep(std::time::Duration::from_millis(1500));
    let after = match client.request(&Request::Status {
        queue: "ticks".into(),
    }) {
        Response::Status { queued, .. } => queued,
        other => panic!("unexpected status: {other:?}"),
    };
    // `before` was measured after the claim above, so with the
    // schedule cancelled the count must not move at all.
    assert_eq!(after, before, "cancelled schedule kept firing");
}

#[test]
fn schedule_validation_errors() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let zero = client.request(&Request::Schedule {
        queue: "q".into(),
        payload: serde_json::json!({}),
        priority: Priority::Normal,
        max_attempts: 3,
        retry_policy: None,
        interval_secs: 0,
    });
    assert!(matches!(zero, Response::Error { .. }));
    let bad_queue = client.request(&Request::Schedule {
        queue: "../escape".into(),
        payload: serde_json::json!({}),
        priority: Priority::Normal,
        max_attempts: 3,
        retry_policy: None,
        interval_secs: 60,
    });
    assert!(matches!(bad_queue, Response::Error { .. }));
    let unknown = client.request(&Request::CancelSchedule {
        id: "sched-99".into(),
    });
    assert!(matches!(unknown, Response::Error { .. }));
}

#[test]
fn schedules_survive_durable_restart() {
    let dir = std::env::temp_dir().join(format!("rq-sched-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let server = Server::durable(&dir);
    let scheduled = server.handle(Request::Schedule {
        queue: "nightly".into(),
        payload: serde_json::json!({"job": "report"}),
        priority: Priority::High,
        max_attempts: 2,
        retry_policy: None,
        interval_secs: 3600,
    });
    assert!(matches!(scheduled, Response::Scheduled { .. }));
    drop(server);

    // A fresh server on the same data dir reloads the schedule.
    let server2 = Server::durable(&dir);
    let listed = server2.handle(Request::ListSchedules);
    match listed {
        Response::Schedules { schedules } => {
            assert_eq!(schedules.len(), 1);
            assert_eq!(schedules[0].id, "sched-1");
            assert_eq!(schedules[0].queue, "nightly");
            assert_eq!(schedules[0].priority, Priority::High);
        }
        other => panic!("schedules did not survive restart: {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn server_metrics_count_handled_requests() {
    let server = Server::in_memory();
    let enqueue = |id: &str, max_attempts: u32| {
        server.handle(Request::Enqueue {
            queue: "q".into(),
            task: task(id).with_max_attempts(max_attempts),
            delay_secs: 0,
            ttl_secs: 0,
        })
    };
    assert!(matches!(enqueue("t1", 1), Response::Enqueued { .. }));
    assert!(matches!(enqueue("t2", 3), Response::Enqueued { .. }));
    // Claim + fail t1 once: max_attempts 1, so it dead-letters.
    assert!(matches!(
        server.handle(Request::Claim {
            queue: "q".into(),
            wait_secs: 0,
            visibility_timeout_secs: Some(30),
        }),
        Response::Claimed { task: Some(_), .. }
    ));
    let failed = server.handle(Request::Fail {
        queue: "q".into(),
        id: "t1".into(),
        backoff_secs: Some(0),
    });
    assert!(matches!(
        failed,
        Response::Failed {
            state: TaskState::Dead,
            ..
        }
    ));
    // Claim + ack t2.
    let claimed = server.handle(Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    let claimed_id = match claimed {
        Response::Claimed { task: Some(c), .. } => c.task.id,
        other => panic!("expected a claim, got {other:?}"),
    };
    assert_eq!(claimed_id, "t2");
    assert!(matches!(
        server.handle(Request::Ack {
            queue: "q".into(),
            id: "t2".into(),
            result: None,
        }),
        Response::Acked { .. }
    ));
    // One error response, plus a schedule register + cancel.
    assert!(matches!(
        server.handle(Request::Ack {
            queue: "q".into(),
            id: "nope".into(),
            result: None,
        }),
        Response::Error { .. }
    ));
    assert!(matches!(
        server.handle(Request::Schedule {
            queue: "q".into(),
            payload: serde_json::json!({}),
            priority: Priority::Normal,
            max_attempts: 3,
            retry_policy: None,
            interval_secs: 60,
        }),
        Response::Scheduled { .. }
    ));
    assert!(matches!(
        server.handle(Request::CancelSchedule {
            id: "sched-1".into(),
        }),
        Response::ScheduleCancelled { .. }
    ));
    // Status and ping do not move any counter.
    server.handle(Request::Status { queue: "q".into() });
    server.handle(Request::Ping);

    let snap = server.metrics().snapshot();
    assert_eq!(snap.enqueued, 2);
    assert_eq!(snap.claimed, 2);
    assert_eq!(snap.acked, 1);
    assert_eq!(snap.failed, 1);
    assert_eq!(snap.dead_lettered, 1);
    assert_eq!(snap.schedules_registered, 1);
    assert_eq!(snap.schedules_cancelled, 1);
    assert_eq!(snap.schedules_fired, 0);
    assert_eq!(snap.errors, 1);
}

#[test]
fn admin_endpoints_live_on_real_server_process() {
    use std::io::Read;
    use std::process::{Child, Command, Stdio};
    use std::time::Duration;

    fn free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .expect("bind")
            .local_addr()
            .expect("addr")
            .port()
    }
    fn wait_for(addr: &std::net::SocketAddr) {
        for _ in 0..100 {
            if TcpStream::connect(addr).is_ok() {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
        panic!("server did not start listening on {addr}");
    }
    fn http_get(addr: &std::net::SocketAddr, path: &str) -> String {
        let mut stream = TcpStream::connect(addr).expect("connect admin");
        stream
            .write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
            .expect("write http");
        let mut out = String::new();
        stream.read_to_string(&mut out).expect("read http");
        out
    }

    let port = free_port();
    let admin_port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");
    let admin_addr: std::net::SocketAddr = format!("127.0.0.1:{admin_port}").parse().expect("addr");
    let mut child: Child = Command::new(env!("CARGO_BIN_EXE_rq-server"))
        .args([
            "--addr",
            &format!("127.0.0.1:{port}"),
            "--admin-addr",
            &format!("127.0.0.1:{admin_port}"),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn rq-server");
    wait_for(&addr);
    wait_for(&admin_addr);
    {
        let mut client = Client::connect(&addr);
        client.request(&Request::Enqueue {
            queue: "jobs".into(),
            task: task("j1"),
            delay_secs: 0,
            ttl_secs: 0,
        });
    }
    let health = http_get(&admin_addr, "/healthz");
    assert!(health.starts_with("HTTP/1.1 200 OK\r\n"), "{health}");
    assert!(health.contains(r#""status":"ok""#));
    assert!(health.contains(r#""draining":false"#));
    let metrics = http_get(&admin_addr, "/metrics");
    assert!(metrics.starts_with("HTTP/1.1 200 OK\r\n"), "{metrics}");
    assert!(metrics.contains("rust_queue_enqueued_total 1\n"));
    assert!(metrics.contains("rust_queue_queued{queue=\"jobs\"} 1\n"));
    let queues = http_get(&admin_addr, "/queues");
    assert!(queues.starts_with("HTTP/1.1 200 OK\r\n"), "{queues}");
    assert!(queues.contains(r#""queue":"jobs""#));
    let missing = http_get(&admin_addr, "/nope");
    assert!(
        missing.starts_with("HTTP/1.1 404 Not Found\r\n"),
        "{missing}"
    );
    child.kill().expect("kill rq-server");
    child.wait().expect("wait");
}

/// Drive one task to the dead-letter list over the wire.
/// High priority, so the claim picks it even when other tasks are
/// queued (the server stamps `created_at`, which can straddle a
/// second boundary and would otherwise make the pick racy).
fn dead_letter(client: &mut Client, id: &str) {
    client.request(&Request::Enqueue {
        queue: "jobs".into(),
        task: task(id).with_max_attempts(1).with_priority(Priority::High),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let claimed = client.request(&Request::Claim {
        queue: "jobs".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    let claimed_id = match claimed {
        Response::Claimed { task: Some(c), .. } => c.task.id,
        other => panic!("unexpected response: {other:?}"),
    };
    assert_eq!(claimed_id, id);
    let failed = client.request(&Request::Fail {
        queue: "jobs".into(),
        id: claimed_id,
        backoff_secs: Some(0),
    });
    assert!(matches!(
        failed,
        Response::Failed {
            state: TaskState::Dead,
            ..
        }
    ));
}

#[test]
fn dead_letter_admin_over_tcp() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);

    // Unknown queue lists empty without being created.
    let empty = client.request(&Request::ListDead {
        queue: "never-seen".into(),
    });
    assert!(matches!(empty, Response::DeadTasks { tasks, .. } if tasks.is_empty()));

    dead_letter(&mut client, "flaky");

    // list_dead shows the dead task with its attempts spent.
    let listed = client.request(&Request::ListDead {
        queue: "jobs".into(),
    });
    let dead_ids = match listed {
        Response::DeadTasks { tasks, .. } => tasks
            .iter()
            .map(|t| (t.id.clone(), t.attempts))
            .collect::<Vec<_>>(),
        other => panic!("unexpected response: {other:?}"),
    };
    assert_eq!(dead_ids, vec![("flaky".to_string(), 1)]);

    // Requeueing gives it a fresh budget: it claims again.
    let requeued = client.request(&Request::RequeueDead {
        queue: "jobs".into(),
        id: "flaky".into(),
    });
    assert!(matches!(requeued, Response::DeadRequeued { id, .. } if id == "flaky"));
    let claimed = client.request(&Request::Claim {
        queue: "jobs".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(claimed, Response::Claimed { task: Some(_), .. }));
    let failed = client.request(&Request::Fail {
        queue: "jobs".into(),
        id: "flaky".into(),
        backoff_secs: Some(0),
    });
    assert!(matches!(
        failed,
        Response::Failed {
            state: TaskState::Dead,
            ..
        }
    ));

    // Requeueing an unknown id is an error, not a silent no-op.
    let bad = client.request(&Request::RequeueDead {
        queue: "jobs".into(),
        id: "nope".into(),
    });
    assert!(matches!(bad, Response::Error { .. }));

    // Discard drops it; a second discard errors.
    let discarded = client.request(&Request::DiscardDead {
        queue: "jobs".into(),
        id: "flaky".into(),
    });
    assert!(matches!(discarded, Response::DeadDiscarded { id, .. } if id == "flaky"));
    let again = client.request(&Request::DiscardDead {
        queue: "jobs".into(),
        id: "flaky".into(),
    });
    assert!(matches!(again, Response::Error { .. }));

    // Purge dead-letter list, then purge the whole queue.
    dead_letter(&mut client, "doomed");
    let purged = client.request(&Request::PurgeDead {
        queue: "jobs".into(),
    });
    assert!(matches!(purged, Response::DeadPurged { count: 1, .. }));
    let purged_again = client.request(&Request::PurgeDead {
        queue: "jobs".into(),
    });
    assert!(matches!(
        purged_again,
        Response::DeadPurged { count: 0, .. }
    ));

    client.request(&Request::Enqueue {
        queue: "jobs".into(),
        task: task("live-1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    client.request(&Request::Enqueue {
        queue: "jobs".into(),
        task: task("live-2"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    dead_letter(&mut client, "doomed-2");
    let whole = client.request(&Request::PurgeQueue {
        queue: "jobs".into(),
    });
    assert!(matches!(
        whole,
        Response::QueuePurged {
            live: 2,
            dead: 1,
            ..
        }
    ));
    let status = client.request(&Request::Status {
        queue: "jobs".into(),
    });
    assert!(matches!(
        status,
        Response::Status {
            queued: 0,
            claimed: 0,
            dead: 0,
            ..
        }
    ));
}

#[test]
fn enqueue_many_and_claim_many_round_trip() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let resp = client.request(&Request::EnqueueMany {
        queue: "jobs".into(),
        tasks: vec![
            task("low").with_priority(Priority::Low),
            task("high").with_priority(Priority::High),
            task("mid").with_priority(Priority::Normal),
        ],
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(
        matches!(resp, Response::EnqueuedMany { ids, .. } if ids == vec!["low", "high", "mid"])
    );
    let resp = client.request(&Request::ClaimMany {
        queue: "jobs".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
        count: 2,
    });
    match resp {
        Response::ClaimedMany { tasks, .. } => {
            assert_eq!(tasks.len(), 2);
            assert_eq!(tasks[0].task.id, "high");
            assert_eq!(tasks[1].task.id, "mid");
        }
        other => panic!("unexpected response: {other:?}"),
    }
    let resp = client.request(&Request::Status {
        queue: "jobs".into(),
    });
    assert!(matches!(resp, Response::Status { queued: 1, .. }));
}

#[test]
fn enqueue_many_rejects_duplicate_batch_atomically() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    client.request(&Request::Enqueue {
        queue: "jobs".into(),
        task: task("a"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let resp = client.request(&Request::EnqueueMany {
        queue: "jobs".into(),
        tasks: vec![task("b"), task("a"), task("c")],
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(resp, Response::Error { .. }));
    let resp = client.request(&Request::Status {
        queue: "jobs".into(),
    });
    assert!(matches!(resp, Response::Status { queued: 1, .. }));
}

#[test]
fn expired_task_is_never_claimable_and_expire_drops_it() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    // expires_at=1 is long past: the task is born expired.
    client.request(&Request::Enqueue {
        queue: "jobs".into(),
        task: task("stale").with_expires_at(1),
        delay_secs: 0,
        ttl_secs: 0,
    });
    client.request(&Request::Enqueue {
        queue: "jobs".into(),
        task: task("fresh"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let resp = client.request(&Request::Claim {
        queue: "jobs".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    match resp {
        Response::Claimed { task: Some(c), .. } => assert_eq!(c.task.id, "fresh"),
        other => panic!("unexpected response: {other:?}"),
    }
    let resp = client.request(&Request::Expire {
        queue: "jobs".into(),
    });
    assert!(matches!(resp, Response::Expired { ids, .. } if ids == vec!["stale"]));
    let resp = client.request(&Request::Status {
        queue: "jobs".into(),
    });
    assert!(matches!(resp, Response::Status { queued: 0, .. }));
}

#[test]
fn ttl_secs_on_enqueue_expires_task_in_real_time() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    // A 2s TTL for the immediate claim: with a 1s TTL the enqueue and
    // the claim can straddle a second boundary (enqueue at second S,
    // expires_at = S+1, claim a millisecond later at S+1), and the
    // task is already expired — the same second-boundary flake PR #12
    // fixed for delayed tasks.
    client.request(&Request::Enqueue {
        queue: "jobs".into(),
        task: task("short-lived"),
        delay_secs: 0,
        ttl_secs: 2,
    });
    // Claimable right away: the TTL has not passed yet.
    let resp = client.request(&Request::Claim {
        queue: "jobs".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(resp, Response::Claimed { task: Some(_), .. }));
    // A fresh task with a 1s TTL is gone after the TTL passes.
    client.request(&Request::Enqueue {
        queue: "jobs".into(),
        task: task("short-lived-2"),
        delay_secs: 0,
        ttl_secs: 1,
    });
    std::thread::sleep(std::time::Duration::from_millis(1200));
    let resp = client.request(&Request::Claim {
        queue: "jobs".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(resp, Response::Claimed { task: None, .. }));
}

#[test]
fn scheduler_ticker_sweeps_expired_tasks_automatically() {
    let server = Server::in_memory();
    server.start_scheduler();
    let addr = start_server(server);
    let mut client = Client::connect(&addr);
    client.request(&Request::Enqueue {
        queue: "jobs".into(),
        task: task("stale").with_expires_at(1),
        delay_secs: 0,
        ttl_secs: 0,
    });
    // The 1s ticker sweeps without any expire request.
    std::thread::sleep(std::time::Duration::from_millis(2500));
    let resp = client.request(&Request::Status {
        queue: "jobs".into(),
    });
    assert!(matches!(resp, Response::Status { queued: 0, .. }));
}

#[test]
fn dependency_chain_over_tcp() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let dep = task("extract");
    let child = task("transform").with_depends_on(["extract"]);
    assert!(matches!(
        client.request(&Request::Enqueue {
            queue: "q".into(),
            task: dep,
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { id, .. } if id == "extract"
    ));
    assert!(matches!(
        client.request(&Request::Enqueue {
            queue: "q".into(),
            task: child,
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { id, .. } if id == "transform"
    ));
    // Status reports the dependent as waiting, not queued.
    match client.request(&Request::Status { queue: "q".into() }) {
        Response::Status {
            queued,
            waiting,
            dead,
            ..
        } => {
            assert_eq!(queued, 1);
            assert_eq!(waiting, 1);
            assert_eq!(dead, 0);
        }
        other => panic!("unexpected status: {other:?}"),
    }
    // Only the dependency is claimable.
    match client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    }) {
        Response::Claimed {
            task: Some(claimed),
            ..
        } => assert_eq!(claimed.task.id, "extract"),
        other => panic!("unexpected claim: {other:?}"),
    }
    match client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    }) {
        Response::Claimed { task: None, .. } => {}
        other => panic!("expected no claimable task, got: {other:?}"),
    }
    assert!(matches!(
        client.request(&Request::Ack {
            queue: "q".into(),
            id: "extract".into(),
            result: None,
        }),
        Response::Acked { .. }
    ));
    // The ack unblocks the dependent.
    match client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    }) {
        Response::Claimed {
            task: Some(claimed),
            ..
        } => assert_eq!(claimed.task.id, "transform"),
        other => panic!("unexpected claim: {other:?}"),
    }
}

#[test]
fn unknown_dependency_enqueue_is_an_error_response() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let child = task("child").with_depends_on(["ghost"]);
    match client.request(&Request::Enqueue {
        queue: "q".into(),
        task: child,
        delay_secs: 0,
        ttl_secs: 0,
    }) {
        Response::Error { message } => assert!(message.contains("ghost")),
        other => panic!("expected an error response, got: {other:?}"),
    }
    // The error does not close the connection or create the queue.
    assert!(matches!(client.request(&Request::Ping), Response::Pong));
    match client.request(&Request::Status { queue: "q".into() }) {
        Response::Status {
            queued, waiting, ..
        } => {
            assert_eq!(queued, 0);
            assert_eq!(waiting, 0);
        }
        other => panic!("unexpected status: {other:?}"),
    }
}

#[test]
fn enqueue_many_chain_over_tcp() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let chain = vec![
        task("extract"),
        task("transform").with_depends_on(["extract"]),
        task("load").with_depends_on(["transform"]),
    ];
    match client.request(&Request::EnqueueMany {
        queue: "q".into(),
        tasks: chain,
        delay_secs: 0,
        ttl_secs: 0,
    }) {
        Response::EnqueuedMany { ids, .. } => {
            assert_eq!(ids, vec!["extract", "transform", "load"]);
        }
        other => panic!("unexpected response: {other:?}"),
    }
    for expected in ["extract", "transform", "load"] {
        match client.request(&Request::Claim {
            queue: "q".into(),
            wait_secs: 0,
            visibility_timeout_secs: Some(30),
        }) {
            Response::Claimed {
                task: Some(claimed),
                ..
            } => assert_eq!(claimed.task.id, expected),
            other => panic!("unexpected claim: {other:?}"),
        }
        assert!(matches!(
            client.request(&Request::Ack {
                queue: "q".into(),
                id: expected.into(),
                result: None,
            }),
            Response::Acked { .. }
        ));
    }
}

/// Graceful shutdown: new work is rejected once draining, but the
/// in-flight task can still be acked and status reports the drain.
#[test]
fn shutdown_rejects_new_work_but_allows_ack_and_status() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    client.request(&Request::Enqueue {
        queue: "emails".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let claimed = client.request(&Request::Claim {
        queue: "emails".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(claimed, Response::Claimed { task: Some(_), .. }));

    let shutting_down = client.request(&Request::Shutdown);
    assert!(matches!(
        shutting_down,
        Response::ShuttingDown { in_flight: 0 }
    ));

    let rejected = client.request(&Request::Enqueue {
        queue: "emails".into(),
        task: task("t2"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(rejected, Response::Error { message } if message.contains("draining")));
    let rejected = client.request(&Request::Claim {
        queue: "emails".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(rejected, Response::Error { message } if message.contains("draining")));
    let rejected = client.request(&Request::Schedule {
        queue: "emails".into(),
        payload: serde_json::json!({"job": "x"}),
        priority: Priority::Normal,
        max_attempts: 3,
        retry_policy: None,
        interval_secs: 60,
    });
    assert!(matches!(rejected, Response::Error { message } if message.contains("draining")));

    // Status still works and reports the drain (in_flight excludes
    // the status request itself); the in-flight task is still ackable.
    let status = client.request(&Request::Status {
        queue: "emails".into(),
    });
    assert!(matches!(
        status,
        Response::Status {
            claimed: 1,
            draining: true,
            in_flight: 0,
            ..
        }
    ));
    let acked = client.request(&Request::Ack {
        queue: "emails".into(),
        id: "t1".into(),
        result: None,
    });
    assert!(matches!(acked, Response::Acked { .. }));
    // A second shutdown is idempotent, not an error.
    assert!(matches!(
        client.request(&Request::Shutdown),
        Response::ShuttingDown { .. }
    ));
}

/// The serve loop returns once the server has drained: no more
/// accepting, no hanging on the listener.
#[test]
fn serve_exits_when_drained() {
    let server = Server::in_memory();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || server.serve(listener).expect("serve"));
    let mut client = Client::connect(&addr);
    assert!(matches!(client.request(&Request::Ping), Response::Pong));
    client.request(&Request::Shutdown);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !handle.is_finished() {
        assert!(
            std::time::Instant::now() < deadline,
            "serve did not exit after drain"
        );
        thread::sleep(Duration::from_millis(50));
    }
    handle.join().expect("serve thread");
}

/// The drain waits for claimed tasks to be acked, not just for
/// requests to finish — otherwise a claimed task's ack would have
/// nowhere to go.
#[test]
fn serve_waits_for_claimed_tasks_before_exiting() {
    let server = Server::in_memory();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || server.serve(listener).expect("serve"));
    let mut client = Client::connect(&addr);
    client.request(&Request::Enqueue {
        queue: "emails".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let claimed = client.request(&Request::Claim {
        queue: "emails".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(claimed, Response::Claimed { task: Some(_), .. }));
    client.request(&Request::Shutdown);
    // The server must NOT exit while t1 is still claimed.
    thread::sleep(Duration::from_millis(500));
    assert!(
        !handle.is_finished(),
        "serve exited with a task still claimed"
    );
    client.request(&Request::Ack {
        queue: "emails".into(),
        id: "t1".into(),
        result: None,
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !handle.is_finished() {
        assert!(
            std::time::Instant::now() < deadline,
            "serve did not exit after the ack"
        );
        thread::sleep(Duration::from_millis(50));
    }
    handle.join().expect("serve thread");
}

/// The drain timeout forces the exit even with a task still claimed
/// (e.g. its worker died mid-task) — the task reappears after its
/// visibility timeout on the next server start.
#[test]
fn serve_exits_on_drain_timeout_with_claimed_task() {
    let server = Server::in_memory();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = thread::spawn(move || {
        server
            .serve_with_drain_timeout(listener, Duration::from_secs(1))
            .expect("serve")
    });
    let mut client = Client::connect(&addr);
    client.request(&Request::Enqueue {
        queue: "emails".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let claimed = client.request(&Request::Claim {
        queue: "emails".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(claimed, Response::Claimed { task: Some(_), .. }));
    client.request(&Request::Shutdown);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !handle.is_finished() {
        assert!(
            std::time::Instant::now() < deadline,
            "serve did not exit on the drain timeout"
        );
        thread::sleep(Duration::from_millis(50));
    }
    handle.join().expect("serve thread");
}

#[test]
fn set_max_depth_round_trip_and_enqueue_rejected_when_full() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let set = client.request(&Request::SetMaxDepth {
        queue: "q".into(),
        max_depth: Some(1),
    });
    assert!(matches!(
        set,
        Response::MaxDepthSet {
            queue,
            max_depth: Some(1)
        } if queue == "q"
    ));
    let enq = client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("a"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(enq, Response::Enqueued { .. }));
    // Second enqueue hits the cap: an error, and the connection
    // stays usable for the status check right after.
    let full = client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("b"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    match full {
        Response::Error { message } => assert!(
            message.contains("is full (limit 1 live tasks)"),
            "unexpected error: {message}"
        ),
        other => panic!("expected queue-full error, got {other:?}"),
    }
    match client.request(&Request::Status { queue: "q".into() }) {
        Response::Status {
            queued,
            max_depth: Some(1),
            ..
        } => assert_eq!(queued, 1),
        other => panic!("unexpected status: {other:?}"),
    }
}

#[test]
fn set_max_depth_none_clears_cap_and_batch_rejection_counts() {
    let server = Server::in_memory();
    let addr = start_server(server.clone());
    let mut client = Client::connect(&addr);
    client.request(&Request::SetMaxDepth {
        queue: "q".into(),
        max_depth: Some(1),
    });
    let batch = client.request(&Request::EnqueueMany {
        queue: "q".into(),
        tasks: vec![task("a"), task("b")],
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(batch, Response::Error { .. }));
    // One rejection was counted (the batch is one rejected enqueue).
    assert_eq!(server.metrics().snapshot().rejected, 1);
    // Clearing the cap lets the same batch land.
    let cleared = client.request(&Request::SetMaxDepth {
        queue: "q".into(),
        max_depth: None,
    });
    assert!(matches!(
        cleared,
        Response::MaxDepthSet {
            max_depth: None,
            ..
        }
    ));
    let batch = client.request(&Request::EnqueueMany {
        queue: "q".into(),
        tasks: vec![task("a"), task("b")],
        delay_secs: 0,
        ttl_secs: 0,
    });
    match batch {
        Response::EnqueuedMany { ids, .. } => assert_eq!(ids, vec!["a", "b"]),
        other => panic!("unexpected response: {other:?}"),
    }
    // No further rejections were counted.
    assert_eq!(server.metrics().snapshot().rejected, 1);
}

#[test]
fn server_metrics_count_aged_claims() {
    use rust_queue::AgingConfig;
    let server = Server::in_memory();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Aging: one boost per 60s, up to 2 steps.
    assert!(matches!(
        server.handle(Request::SetAging {
            queue: "q".into(),
            aging: AgingConfig::new(60, 2),
        }),
        Response::AgingSet { .. }
    ));
    // A zero-interval config is rejected, not stored.
    assert!(matches!(
        server.handle(Request::SetAging {
            queue: "q".into(),
            aging: Some(AgingConfig {
                boost_every_secs: 0,
                max_boosts: 2
            }),
        }),
        Response::Error { .. }
    ));
    // Old Low task (enqueued 1000s ago) and a fresh High task.
    let mut old_low = task("old-low").with_priority(Priority::Low);
    old_low.created_at = now - 1000;
    assert!(matches!(
        server.handle(Request::Enqueue {
            queue: "q".into(),
            task: old_low,
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { .. }
    ));
    assert!(matches!(
        server.handle(Request::Enqueue {
            queue: "q".into(),
            task: task("fresh-high").with_priority(Priority::High),
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { .. }
    ));
    // The aged Low task is claimed first, at effective High.
    let claimed = server.handle(Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    match claimed {
        Response::Claimed { task: Some(c), .. } => {
            assert_eq!(c.task.id, "old-low");
            assert_eq!(c.effective_priority, Priority::High);
        }
        other => panic!("expected an aged claim, got {other:?}"),
    }
    // The fresh High claim is not aged.
    let claimed = server.handle(Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    match claimed {
        Response::Claimed { task: Some(c), .. } => {
            assert_eq!(c.task.id, "fresh-high");
            assert_eq!(c.effective_priority, Priority::High);
        }
        other => panic!("expected a claim, got {other:?}"),
    }
    let snap = server.metrics().snapshot();
    assert_eq!(snap.claimed, 2);
    assert_eq!(snap.aged_claims, 1);
    // Status reports the config that produced the aging.
    match server.handle(Request::Status { queue: "q".into() }) {
        Response::Status { aging, .. } => {
            assert_eq!(aging, AgingConfig::new(60, 2));
        }
        other => panic!("expected status, got {other:?}"),
    }
}

#[test]
fn get_result_and_status_see_durable_state_after_restart() {
    let dir = std::env::temp_dir().join(format!("rq-result-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let server = Server::durable(&dir);
    assert!(matches!(
        server.handle(Request::Enqueue {
            queue: "reports".into(),
            task: Task::new("r1", "reports", serde_json::json!({"month": "2026-11"})),
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { .. }
    ));
    assert!(matches!(
        server.handle(Request::Claim {
            queue: "reports".into(),
            wait_secs: 0,
            visibility_timeout_secs: Some(30),
        }),
        Response::Claimed { task: Some(_), .. }
    ));
    assert!(matches!(
        server.handle(Request::Ack {
            queue: "reports".into(),
            id: "r1".into(),
            result: Some(serde_json::json!({"rows": 42})),
        }),
        Response::Acked {
            result_stored: true,
            ..
        }
    ));
    drop(server);

    // A fresh server on the same data dir: the read-only ops must
    // load the queue from disk instead of reporting an unloaded
    // queue as empty. (This caught a real bug: get_result returned
    // None after a restart because the queue was never loaded.)
    let server2 = Server::durable(&dir);
    match server2.handle(Request::GetResult {
        queue: "reports".into(),
        id: "r1".into(),
    }) {
        Response::TaskResult {
            result: Some(stored),
            ..
        } => {
            assert_eq!(stored.result, serde_json::json!({"rows": 42}));
            assert_eq!(stored.attempts, 1);
        }
        other => panic!("result did not survive restart: {other:?}"),
    }
    match server2.handle(Request::Status {
        queue: "reports".into(),
    }) {
        Response::Status {
            queued,
            claimed,
            dead,
            ..
        } => assert_eq!((queued, claimed, dead), (0, 0, 0)),
        other => panic!("unexpected status: {other:?}"),
    }
    // A never-seen queue still answers None — and the read must not
    // create its directory on disk.
    assert!(matches!(
        server2.handle(Request::GetResult {
            queue: "nope".into(),
            id: "r1".into(),
        }),
        Response::TaskResult { result: None, .. }
    ));
    assert!(!dir.join("nope").exists());
    assert!(matches!(
        server2.handle(Request::Status {
            queue: "nope".into(),
        }),
        Response::Status { queued: 0, .. }
    ));
    assert!(!dir.join("nope").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn extend_claim_renews_lease_over_tcp() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let claimed = client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    let first_deadline = match claimed {
        Response::Claimed { task: Some(c), .. } => c.claim_deadline,
        other => panic!("unexpected response: {other:?}"),
    };
    // Renew for 60s: the new deadline must be later than the old one
    // (measured from the server clock, not stacked — but with a 60s
    // extension over a 30s lease it is strictly later either way).
    let extended = client.request(&Request::ExtendClaim {
        queue: "q".into(),
        id: "t1".into(),
        extra_secs: 60,
    });
    let new_deadline = match extended {
        Response::ClaimExtended { claim_deadline, .. } => claim_deadline,
        other => panic!("unexpected response: {other:?}"),
    };
    assert!(new_deadline > first_deadline);
    // Still claimed: a second claim finds nothing to take.
    assert!(matches!(
        client.request(&Request::Claim {
            queue: "q".into(),
            wait_secs: 0,
            visibility_timeout_secs: Some(30),
        }),
        Response::Claimed { task: None, .. }
    ));
    // The ack still works after the extension.
    assert!(matches!(
        client.request(&Request::Ack {
            queue: "q".into(),
            id: "t1".into(),
            result: None,
        }),
        Response::Acked { .. }
    ));
    // Unknown id and a zero extension are both errors, not new
    // deadlines.
    assert!(matches!(
        client.request(&Request::ExtendClaim {
            queue: "q".into(),
            id: "nope".into(),
            extra_secs: 60,
        }),
        Response::Error { .. }
    ));
    client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("t2"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(
        client.request(&Request::ExtendClaim {
            queue: "q".into(),
            id: "t2".into(),
            extra_secs: 0,
        }),
        Response::Error { .. }
    ));
}

#[test]
fn pause_blocks_claims_over_the_wire() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let enq = client.request(&Request::Enqueue {
        queue: "emails".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(enq, Response::Enqueued { .. }));
    let paused = client.request(&Request::SetPaused {
        queue: "emails".into(),
        paused: true,
    });
    assert!(matches!(paused, Response::PausedSet { paused: true, .. }));
    // Nothing to claim while paused — but the status shows the queue
    // is paused, not empty.
    assert!(matches!(
        client.request(&Request::Claim {
            queue: "emails".into(),
            wait_secs: 0,
            visibility_timeout_secs: Some(30),
        }),
        Response::Claimed { task: None, .. }
    ));
    match client.request(&Request::Status {
        queue: "emails".into(),
    }) {
        Response::Status { queued, paused, .. } => {
            assert_eq!(queued, 1);
            assert!(paused);
        }
        other => panic!("unexpected response: {other:?}"),
    }
    // Enqueues still land while paused.
    let enq2 = client.request(&Request::Enqueue {
        queue: "emails".into(),
        task: task("t2"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(enq2, Response::Enqueued { .. }));
    // Resume: both tasks claim in order.
    assert!(matches!(
        client.request(&Request::SetPaused {
            queue: "emails".into(),
            paused: false,
        }),
        Response::PausedSet { paused: false, .. }
    ));
    match client.request(&Request::Claim {
        queue: "emails".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    }) {
        Response::Claimed {
            task: Some(claimed),
            ..
        } => assert_eq!(claimed.task.id, "t1"),
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn pause_changes_are_counted_in_metrics() {
    let server = Server::in_memory();
    server.handle(Request::SetPaused {
        queue: "q".into(),
        paused: true,
    });
    server.handle(Request::SetPaused {
        queue: "q".into(),
        paused: false,
    });
    assert_eq!(server.metrics().snapshot().pause_changes, 2);
    // An unknown queue can be paused too — the op creates it.
    let resp = server.handle(Request::Status {
        queue: "never-seen".into(),
    });
    assert!(matches!(resp, Response::Status { paused: false, .. }));
}

#[test]
fn ack_many_and_fail_many_over_the_wire() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for id in ["t1", "t2", "t3"] {
        let enq = client.request(&Request::Enqueue {
            queue: "emails".into(),
            task: task(id),
            delay_secs: 0,
            ttl_secs: 0,
        });
        assert!(matches!(enq, Response::Enqueued { .. }));
    }
    let claimed = client.request(&Request::ClaimMany {
        queue: "emails".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
        count: 3,
    });
    assert!(matches!(claimed, Response::ClaimedMany { tasks, .. } if tasks.len() == 3));
    // Ack two, one bad id: partial success, errors listed.
    match client.request(&Request::AckMany {
        queue: "emails".into(),
        ids: vec!["t1".into(), "nope".into(), "t2".into()],
    }) {
        Response::AckedMany { acked, errors, .. } => {
            assert_eq!(acked, vec!["t1".to_string(), "t2".to_string()]);
            assert_eq!(errors.len(), 1);
            assert_eq!(errors[0].id, "nope");
        }
        other => panic!("unexpected response: {other:?}"),
    }
    // Fail the last one with a bad id mixed in: retry, not dead.
    match client.request(&Request::FailMany {
        queue: "emails".into(),
        ids: vec!["t3".into(), "gone".into()],
    }) {
        Response::FailedMany { failed, errors, .. } => {
            assert_eq!(failed.len(), 1);
            assert_eq!(failed[0].id, "t3");
            assert_eq!(failed[0].state, TaskState::Queued);
            assert_eq!(errors.len(), 1);
            assert_eq!(errors[0].id, "gone");
        }
        other => panic!("unexpected response: {other:?}"),
    }
    // A batch with every id bad is a normal response, not an error.
    assert!(matches!(
        client.request(&Request::AckMany {
            queue: "emails".into(),
            ids: vec!["nope".into()],
        }),
        Response::AckedMany { acked, .. } if acked.is_empty()
    ));
}

#[test]
fn batch_ack_and_fail_stay_available_while_draining() {
    let server = Server::in_memory();
    server.handle(Request::Enqueue {
        queue: "q".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    server.handle(Request::Enqueue {
        queue: "q".into(),
        task: task("t2"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    server.handle(Request::ClaimMany {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
        count: 2,
    });
    server.handle(Request::Shutdown);
    // New work is rejected while draining, but batch ack/fail —
    // like single ack/fail — still work, so a worker finishing a
    // batch during a drain can complete it.
    assert!(matches!(
        server.handle(Request::AckMany {
            queue: "q".into(),
            ids: vec!["t1".into()],
        }),
        Response::AckedMany { acked, .. } if acked == vec!["t1".to_string()]
    ));
    assert!(matches!(
        server.handle(Request::FailMany {
            queue: "q".into(),
            ids: vec!["t2".into()],
        }),
        Response::FailedMany { failed, .. } if failed.len() == 1
    ));
    assert_eq!(server.metrics().snapshot().acked, 1);
    assert_eq!(server.metrics().snapshot().failed, 1);
}

#[test]
fn list_tasks_over_tcp_filters_and_paginates() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for id in ["a", "b", "c"] {
        assert!(matches!(
            client.request(&Request::Enqueue {
                queue: "q".into(),
                task: task(id),
                delay_secs: 0,
                ttl_secs: 0,
            }),
            Response::Enqueued { .. }
        ));
    }
    // One claim: "a" is first (same creation second, id tie-break).
    assert!(matches!(
        client.request(&Request::Claim {
            queue: "q".into(),
            wait_secs: 0,
            visibility_timeout_secs: Some(30),
        }),
        Response::Claimed { task: Some(_), .. }
    ));
    let list = |client: &mut Client, state: Option<TaskState>, limit: usize, offset: usize| {
        client.request(&Request::ListTasks {
            queue: "q".into(),
            state,
            label: None,
            limit,
            offset,
        })
    };
    match list(&mut client, None, 100, 0) {
        Response::TaskList { tasks, total, .. } => {
            assert_eq!(total, 3);
            assert_eq!(
                tasks.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
                vec!["a", "b", "c"]
            );
        }
        other => panic!("unexpected list response: {other:?}"),
    }
    match list(&mut client, Some(TaskState::Claimed), 100, 0) {
        Response::TaskList { tasks, total, .. } => {
            assert_eq!(total, 1);
            assert_eq!(tasks[0].id, "a");
        }
        other => panic!("unexpected list response: {other:?}"),
    }
    match list(&mut client, Some(TaskState::Queued), 100, 0) {
        Response::TaskList { tasks, total, .. } => {
            assert_eq!(total, 2);
            assert_eq!(
                tasks.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
                vec!["b", "c"]
            );
        }
        other => panic!("unexpected list response: {other:?}"),
    }
    match list(&mut client, None, 1, 1) {
        Response::TaskList { tasks, total, .. } => {
            assert_eq!(total, 3);
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].id, "b");
        }
        other => panic!("unexpected list response: {other:?}"),
    }
    // A Done filter finds nothing: acked tasks leave the queue.
    match list(&mut client, Some(TaskState::Done), 100, 0) {
        Response::TaskList { tasks, total, .. } => {
            assert_eq!(total, 0);
            assert!(tasks.is_empty());
        }
        other => panic!("unexpected list response: {other:?}"),
    }
}

#[test]
fn get_task_over_tcp_finds_live_and_dead_but_not_acked() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    // "doomed" is enqueued first on purpose: the claim takes the
    // oldest ready task, and the two enqueues can straddle a second
    // boundary — with "live" first, "live" would be the older task
    // and the claim would take it instead, failing the `Fail
    // doomed` below with "not claimed" (seen once on main CI after
    // the PR #23 merge; same second-boundary class as PR #12/#13/
    // #18/#22). Enqueued first, "doomed" is always claimed first:
    // strictly older by creation time, or tied and first by the id
    // tie-break.
    client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("doomed").with_max_attempts(1),
        delay_secs: 0,
        ttl_secs: 0,
    });
    client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("live"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    // The claim takes "doomed" first; one failure dead-letters it.
    assert!(matches!(
        client.request(&Request::Claim {
            queue: "q".into(),
            wait_secs: 0,
            visibility_timeout_secs: Some(30),
        }),
        Response::Claimed { task: Some(_), .. }
    ));
    assert!(matches!(
        client.request(&Request::Fail {
            queue: "q".into(),
            id: "doomed".into(),
            backoff_secs: Some(0),
        }),
        Response::Failed {
            state: TaskState::Dead,
            ..
        }
    ));
    match client.request(&Request::GetTask {
        queue: "q".into(),
        id: "doomed".into(),
    }) {
        Response::TaskFound { task: Some(t), .. } => assert_eq!(t.state, TaskState::Dead),
        other => panic!("unexpected get response: {other:?}"),
    }
    match client.request(&Request::GetTask {
        queue: "q".into(),
        id: "live".into(),
    }) {
        Response::TaskFound { task: Some(t), .. } => assert_eq!(t.state, TaskState::Queued),
        other => panic!("unexpected get response: {other:?}"),
    }
    assert!(matches!(
        client.request(&Request::GetTask {
            queue: "q".into(),
            id: "nope".into(),
        }),
        Response::TaskFound { task: None, .. }
    ));
    // Ack a task and it is gone from inspection too. The claim takes
    // the oldest ready task, which may be "live" (enqueued a second
    // earlier) rather than "done": claim until "done" is the one
    // held, acking anything else first. (The first version of this
    // test assumed the claim would take "done" — CI caught it: on a
    // slower runner the two enqueues straddle a second boundary, so
    // "live" wins the FIFO order.)
    client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("done"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    loop {
        let claimed = match client.request(&Request::Claim {
            queue: "q".into(),
            wait_secs: 0,
            visibility_timeout_secs: Some(30),
        }) {
            Response::Claimed { task: Some(c), .. } => c.task.id,
            other => panic!("unexpected claim response: {other:?}"),
        };
        assert!(matches!(
            client.request(&Request::Ack {
                queue: "q".into(),
                id: claimed.clone(),
                result: None,
            }),
            Response::Acked { .. }
        ));
        if claimed == "done" {
            break;
        }
    }
    assert!(matches!(
        client.request(&Request::GetTask {
            queue: "q".into(),
            id: "done".into(),
        }),
        Response::TaskFound { task: None, .. }
    ));
}

#[test]
fn list_and_get_on_unknown_queue_do_not_create_it() {
    let dir = std::env::temp_dir().join(format!("rq-listing-unknown-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let server = Server::durable(&dir);
    assert!(matches!(
        server.handle(Request::ListTasks {
            queue: "never-seen".into(),
            state: None,
            label: None,
            limit: 100,
            offset: 0,
        }),
        Response::TaskList {
            tasks,
            total: 0,
            ..
        } if tasks.is_empty()
    ));
    assert!(!dir.join("never-seen").exists());
    assert!(matches!(
        server.handle(Request::GetTask {
            queue: "never-seen".into(),
            id: "t1".into(),
        }),
        Response::TaskFound { task: None, .. }
    ));
    assert!(!dir.join("never-seen").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn list_tasks_sees_durable_state_after_restart() {
    let dir = std::env::temp_dir().join(format!("rq-listing-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let server = Server::durable(&dir);
    for id in ["x", "y"] {
        assert!(matches!(
            server.handle(Request::Enqueue {
                queue: "jobs".into(),
                task: Task::new(id, "jobs", serde_json::json!({"job": id})),
                delay_secs: 0,
                ttl_secs: 0,
            }),
            Response::Enqueued { .. }
        ));
    }
    drop(server);

    // A fresh server on the same data dir: the read-only list must
    // load the queue from disk instead of reporting an unloaded
    // queue as empty.
    let server2 = Server::durable(&dir);
    match server2.handle(Request::ListTasks {
        queue: "jobs".into(),
        state: None,
        label: None,
        limit: 100,
        offset: 0,
    }) {
        Response::TaskList { tasks, total, .. } => {
            assert_eq!(total, 2);
            assert_eq!(
                tasks.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
                vec!["x", "y"]
            );
        }
        other => panic!("list did not survive restart: {other:?}"),
    }
    match server2.handle(Request::GetTask {
        queue: "jobs".into(),
        id: "y".into(),
    }) {
        Response::TaskFound { task: Some(t), .. } => assert_eq!(t.state, TaskState::Queued),
        other => panic!("get did not survive restart: {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn queue_stats_over_tcp_reports_depth_totals_and_timing() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for id in ["t1", "t2"] {
        assert!(matches!(
            client.request(&Request::Enqueue {
                queue: "jobs".into(),
                task: Task::new(id, "jobs", serde_json::json!({"job": id})),
                delay_secs: 0,
                ttl_secs: 0,
            }),
            Response::Enqueued { .. }
        ));
    }
    // Claim t1 and ack it: one wait sample and one processing sample.
    let claimed = match client.request(&Request::Claim {
        queue: "jobs".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    }) {
        Response::Claimed {
            task: Some(task), ..
        } => task,
        other => panic!("claim failed: {other:?}"),
    };
    assert!(matches!(
        client.request(&Request::Ack {
            queue: "jobs".into(),
            id: claimed.task.id,
            result: None,
        }),
        Response::Acked { .. }
    ));

    match client.request(&Request::QueueStats {
        queue: "jobs".into(),
    }) {
        Response::QueueStats { stats, .. } => {
            assert_eq!(stats.queue, "jobs");
            assert_eq!(stats.queued, 1);
            assert_eq!(stats.claimed, 0);
            assert_eq!(stats.total_enqueued, 2);
            assert_eq!(stats.total_claimed, 1);
            assert_eq!(stats.total_acked, 1);
            // Enqueued and claimed within a second or two: both
            // samples were recorded, and the oldest queued task has
            // an age (its exact value depends on where the test
            // straddles a second boundary — see PR #12/#13/#18/#22
            // — so only bound it, never assert it exactly).
            assert_eq!(stats.wait.count, 1);
            assert_eq!(stats.processing.count, 1);
            assert!(stats.oldest_queued_age_secs.is_some_and(|age| age <= 5));
            assert_eq!(stats.oldest_claimed_age_secs, None);
        }
        other => panic!("stats failed: {other:?}"),
    }

    // An unknown queue answers all-zero stats, not an error — and
    // the stats check does not create it: a status right after still
    // reports zeros.
    match client.request(&Request::QueueStats {
        queue: "never-seen".into(),
    }) {
        Response::QueueStats { stats, .. } => {
            assert_eq!(stats.queue, "never-seen");
            assert_eq!((stats.queued, stats.total_enqueued), (0, 0));
            assert_eq!(stats.wait.count, 0);
        }
        other => panic!("unknown-queue stats failed: {other:?}"),
    }
}

#[test]
fn queue_stats_loads_durable_depth_but_resets_totals_on_restart() {
    let dir = std::env::temp_dir().join(format!("rq-stats-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let server = Server::durable(&dir);
    for id in ["x", "y"] {
        assert!(matches!(
            server.handle(Request::Enqueue {
                queue: "jobs".into(),
                task: Task::new(id, "jobs", serde_json::json!({"job": id})),
                delay_secs: 0,
                ttl_secs: 0,
            }),
            Response::Enqueued { .. }
        ));
    }
    drop(server);

    // A fresh server on the same data dir: live depth is real (the
    // queue loads from disk), but the lifetime totals are in-memory
    // since load — they reset to 0, as documented.
    let server2 = Server::durable(&dir);
    match server2.handle(Request::QueueStats {
        queue: "jobs".into(),
    }) {
        Response::QueueStats { stats, .. } => {
            assert_eq!(stats.queued, 2);
            assert_eq!(stats.total_enqueued, 0);
            assert_eq!(stats.total_claimed, 0);
        }
        other => panic!("stats did not survive restart: {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn set_rate_limit_round_trip_and_enqueue_rejected_when_empty() {
    use rust_queue::RateLimit;
    let server = Server::in_memory();
    let addr = start_server(server.clone());
    let mut client = Client::connect(&addr);
    // 0.1/s, burst 1: the bucket refills a tenth of a token per
    // second, so the second enqueue — milliseconds later — still
    // finds it empty even if the two enqueues straddle a second
    // boundary (the 1/s version flaked exactly that way on CI: a
    // straddle refilled the whole token).
    let set = client.request(&Request::SetRateLimit {
        queue: "q".into(),
        rate_limit: RateLimit::new(0.1, 1),
    });
    assert!(matches!(
        set,
        Response::RateLimitSet {
            queue,
            rate_limit: Some(_)
        } if queue == "q"
    ));
    let enq = client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("a"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(enq, Response::Enqueued { .. }));
    // The burst is spent: the next enqueue, milliseconds later, finds
    // an empty bucket — an error, and the connection stays usable.
    let limited = client.request(&Request::Enqueue {
        queue: "q".into(),
        task: task("b"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    match limited {
        Response::Error { message } => assert!(
            message.contains("is rate-limited (0.1/s)"),
            "unexpected error: {message}"
        ),
        other => panic!("expected rate-limited error, got {other:?}"),
    }
    // One rate-limited rejection was counted, under its own reason —
    // not as a capacity rejection.
    assert_eq!(server.metrics().snapshot().rate_limited, 1);
    assert_eq!(server.metrics().snapshot().rejected, 0);
    match client.request(&Request::Status { queue: "q".into() }) {
        Response::Status {
            queued,
            rate_limit: Some(_),
            ..
        } => assert_eq!(queued, 1),
        other => panic!("unexpected status: {other:?}"),
    }
}

#[test]
fn set_rate_limit_none_clears_limit_and_batch_rejection_counts() {
    use rust_queue::RateLimit;
    let server = Server::in_memory();
    let addr = start_server(server.clone());
    let mut client = Client::connect(&addr);
    client.request(&Request::SetRateLimit {
        queue: "q".into(),
        rate_limit: RateLimit::new(10.0, 2),
    });
    // A batch of 3 needs 3 tokens; the burst is 2 — rejected whole.
    let batch = client.request(&Request::EnqueueMany {
        queue: "q".into(),
        tasks: vec![task("a"), task("b"), task("c")],
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(batch, Response::Error { .. }));
    assert_eq!(server.metrics().snapshot().rate_limited, 1);
    // Clearing the limit lets the same batch land.
    let cleared = client.request(&Request::SetRateLimit {
        queue: "q".into(),
        rate_limit: None,
    });
    assert!(matches!(
        cleared,
        Response::RateLimitSet {
            rate_limit: None,
            ..
        }
    ));
    let batch = client.request(&Request::EnqueueMany {
        queue: "q".into(),
        tasks: vec![task("a"), task("b"), task("c")],
        delay_secs: 0,
        ttl_secs: 0,
    });
    match batch {
        Response::EnqueuedMany { ids, .. } => assert_eq!(ids, vec!["a", "b", "c"]),
        other => panic!("unexpected response: {other:?}"),
    }
    assert_eq!(server.metrics().snapshot().rate_limited, 1);
}

#[test]
fn set_rate_limit_invalid_config_rejected() {
    use rust_queue::RateLimit;
    let server = Server::in_memory();
    // A zero rate decoded from JSON bypasses RateLimit::new, so the
    // server must reject it — and leave the old limit in place.
    assert!(matches!(
        server.handle(Request::SetRateLimit {
            queue: "q".into(),
            rate_limit: Some(RateLimit {
                rate_per_sec: 0.0,
                burst: 5
            }),
        }),
        Response::Error { .. }
    ));
    assert!(matches!(
        server.handle(Request::SetRateLimit {
            queue: "q".into(),
            rate_limit: Some(RateLimit {
                rate_per_sec: 10.0,
                burst: 0
            }),
        }),
        Response::Error { .. }
    ));
    match server.handle(Request::Status { queue: "q".into() }) {
        Response::Status {
            rate_limit: None, ..
        } => {}
        other => panic!("rejected configs must not be stored: {other:?}"),
    }
}

#[test]
fn schedule_firings_are_rate_limited_and_stamped() {
    use rust_queue::RateLimit;
    let server = Server::in_memory();
    server.start_scheduler();
    let addr = start_server(server);
    let mut client = Client::connect(&addr);
    // 1/s with a burst of 1: the first firing spends the burst, the
    // next firing a second later refills exactly one token. Without
    // the ticker stamping created_at on fired tasks, the bucket's
    // clock would sit at 0 and every firing after the first would
    // be rejected and lost.
    client.request(&Request::SetRateLimit {
        queue: "ticks".into(),
        rate_limit: RateLimit::new(1.0, 1),
    });
    let scheduled = client.request(&Request::Schedule {
        queue: "ticks".into(),
        payload: serde_json::json!({"job": "tick"}),
        priority: Priority::Normal,
        max_attempts: 3,
        retry_policy: None,
        interval_secs: 1,
    });
    assert!(matches!(scheduled, Response::Scheduled { .. }));
    // Poll with a deadline, like the plain schedule test: a tick
    // delayed by load must not flake this, and a firing lost to the
    // limit is skipped, never backfilled, so the second admitted
    // task may be the third firing.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
    let mut queued = 0;
    while std::time::Instant::now() < deadline {
        let status = client.request(&Request::Status {
            queue: "ticks".into(),
        });
        queued = match status {
            Response::Status { queued, .. } => queued,
            other => panic!("unexpected status: {other:?}"),
        };
        if queued >= 2 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    assert!(queued >= 2, "expected >= 2 fired tasks, got {queued}");
    // The fired task carries a real firing time, not 0.
    let claimed = client.request(&Request::Claim {
        queue: "ticks".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    match claimed {
        Response::Claimed { task: Some(c), .. } => {
            assert!(c.task.id.starts_with("sched-1-"), "id: {}", c.task.id);
            assert!(c.task.created_at > 0, "fired task must be stamped");
        }
        other => panic!("expected a claimed fired task, got {other:?}"),
    }
}

#[test]
fn set_priority_reorders_claims_over_tcp() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for id in ["a", "b", "c"] {
        let enq = client.request(&Request::Enqueue {
            queue: "q".into(),
            task: task(id),
            delay_secs: 0,
            ttl_secs: 0,
        });
        assert!(matches!(enq, Response::Enqueued { .. }));
    }
    // All Normal: "a" would claim first — bump "c" to Critical.
    let resp = client.request(&Request::SetPriority {
        queue: "q".into(),
        id: "c".into(),
        priority: Priority::Critical,
    });
    match resp {
        Response::PrioritySet {
            priority,
            old_priority,
            ..
        } => {
            assert_eq!(old_priority, Priority::Normal);
            assert_eq!(priority, Priority::Critical);
        }
        other => panic!("unexpected response: {other:?}"),
    }
    let claimed = client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    let claimed_id = match claimed {
        Response::Claimed { task: Some(c), .. } => c.task.id,
        other => panic!("unexpected response: {other:?}"),
    };
    assert_eq!(claimed_id, "c");
    // A claimed task cannot move; an unknown id is an error too.
    assert!(matches!(
        client.request(&Request::SetPriority {
            queue: "q".into(),
            id: "c".into(),
            priority: Priority::Low,
        }),
        Response::Error { .. }
    ));
    assert!(matches!(
        client.request(&Request::SetPriority {
            queue: "q".into(),
            id: "nope".into(),
            priority: Priority::Low,
        }),
        Response::Error { .. }
    ));
}

/// Dump + import over the wire: a dump round-trips into another
/// queue (live tasks claimable in priority order, dead tasks back in
/// the dead-letter list), a second import of the same dump skips
/// everything as duplicates, and the import counters move.
#[test]
fn dump_and_import_round_trip_over_wire() {
    let server = Server::in_memory();
    let metrics = server.metrics();
    let addr = start_server(server);
    let mut client = Client::connect(&addr);
    let enqueue = |client: &mut Client, queue: &str, t: Task| {
        client.request(&Request::Enqueue {
            queue: queue.into(),
            task: t,
            delay_secs: 0,
            ttl_secs: 0,
        })
    };
    assert!(matches!(
        enqueue(&mut client, "src", task("a").with_priority(Priority::High)),
        Response::Enqueued { .. }
    ));
    assert!(matches!(
        enqueue(&mut client, "src", task("b")),
        Response::Enqueued { .. }
    ));
    // "c" is Critical so the claim picks it first, and one attempt
    // dead-letters it on the first fail.
    assert!(matches!(
        enqueue(
            &mut client,
            "src",
            task("c")
                .with_priority(Priority::Critical)
                .with_max_attempts(1)
        ),
        Response::Enqueued { .. }
    ));
    let claimed = client.request(&Request::Claim {
        queue: "src".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(claimed, Response::Claimed { task: Some(_), .. }));
    let failed = client.request(&Request::Fail {
        queue: "src".into(),
        id: "c".into(),
        backoff_secs: None,
    });
    assert!(matches!(
        failed,
        Response::Failed {
            state: TaskState::Dead,
            ..
        }
    ));

    let dumped = client.request(&Request::Dump {
        queue: "src".into(),
        limit: 100,
        offset: 0,
    });
    let tasks = match dumped {
        Response::Dumped { tasks, total, .. } => {
            assert_eq!(total, 3);
            tasks
        }
        other => panic!("unexpected response: {other:?}"),
    };
    let ids: Vec<&str> = tasks.iter().map(|t| t.id.as_str()).collect();
    assert_eq!(ids, vec!["a", "b", "c"]);
    assert_eq!(tasks[2].state, TaskState::Dead);

    let imported = client.request(&Request::Import {
        queue: "dst".into(),
        tasks: tasks.clone(),
    });
    match imported {
        Response::Imported {
            imported, skipped, ..
        } => {
            assert_eq!(imported, vec!["a", "b", "c"]);
            assert!(skipped.is_empty());
        }
        other => panic!("unexpected response: {other:?}"),
    }
    assert_eq!(metrics.snapshot().imported, 3);
    assert_eq!(metrics.snapshot().import_skipped, 0);

    // The restored queue behaves like the original: High outranks
    // Normal, and the dead task is back in the dead-letter list.
    let claimed = client.request(&Request::Claim {
        queue: "dst".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(matches!(claimed, Response::Claimed { task: Some(_), .. }));
    let dead = client.request(&Request::ListDead {
        queue: "dst".into(),
    });
    assert!(matches!(dead, Response::DeadTasks { tasks, .. } if tasks.len() == 1));

    // Importing the same dump again skips everything as duplicates.
    let again = client.request(&Request::Import {
        queue: "dst".into(),
        tasks,
    });
    match again {
        Response::Imported {
            imported, skipped, ..
        } => {
            assert!(imported.is_empty());
            assert_eq!(skipped.len(), 3);
        }
        other => panic!("unexpected response: {other:?}"),
    }
    assert_eq!(metrics.snapshot().imported, 3);
    assert_eq!(metrics.snapshot().import_skipped, 3);
}

#[test]
fn dump_unknown_queue_is_empty_and_import_creates_queue() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    let dumped = client.request(&Request::Dump {
        queue: "ghost".into(),
        limit: 100,
        offset: 0,
    });
    assert!(matches!(
        dumped,
        Response::Dumped {
            tasks,
            total: 0,
            ..
        } if tasks.is_empty()
    ));
    let imported = client.request(&Request::Import {
        queue: "ghost".into(),
        tasks: vec![task("t1")],
    });
    assert!(matches!(
        imported,
        Response::Imported {
            imported,
            skipped,
            ..
        } if imported == vec!["t1"] && skipped.is_empty()
    ));
    let status = client.request(&Request::Status {
        queue: "ghost".into(),
    });
    assert!(matches!(
        status,
        Response::Status {
            queued: 1,
            dead: 0,
            ..
        }
    ));
}

#[test]
fn dump_pages_through_limit_and_offset() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for id in ["a", "b", "c"] {
        assert!(matches!(
            client.request(&Request::Enqueue {
                queue: "q".into(),
                task: task(id),
                delay_secs: 0,
                ttl_secs: 0,
            }),
            Response::Enqueued { .. }
        ));
    }
    let page1 = client.request(&Request::Dump {
        queue: "q".into(),
        limit: 2,
        offset: 0,
    });
    match page1 {
        Response::Dumped { tasks, total, .. } => {
            assert_eq!(total, 3);
            assert_eq!(tasks.len(), 2);
            assert_eq!(tasks[0].id, "a");
        }
        other => panic!("unexpected response: {other:?}"),
    }
    let page2 = client.request(&Request::Dump {
        queue: "q".into(),
        limit: 2,
        offset: 2,
    });
    match page2 {
        Response::Dumped { tasks, total, .. } => {
            assert_eq!(total, 3);
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].id, "c");
        }
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn import_rejected_while_draining_dump_still_works() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    assert!(matches!(
        client.request(&Request::Enqueue {
            queue: "q".into(),
            task: task("t1"),
            delay_secs: 0,
            ttl_secs: 0,
        }),
        Response::Enqueued { .. }
    ));
    assert!(matches!(
        client.request(&Request::Shutdown),
        Response::ShuttingDown { .. }
    ));
    let rejected = client.request(&Request::Import {
        queue: "q".into(),
        tasks: vec![task("t2")],
    });
    assert!(matches!(rejected, Response::Error { message } if message.contains("draining")));
    // A dump is read-only, so it still works on a draining server.
    let dumped = client.request(&Request::Dump {
        queue: "q".into(),
        limit: 100,
        offset: 0,
    });
    assert!(matches!(dumped, Response::Dumped { total: 1, .. }));
}

#[test]
fn wire_auth_gate_rejects_unauthenticated_and_wrong_token() {
    let server = Server::in_memory().with_auth_token("secret");
    let metrics = server.metrics();
    let addr = start_server(server);

    // No authentication at all: the request is rejected and the
    // connection is closed — the client never learns whether the
    // queue exists.
    let mut raw = Client::connect(&addr);
    let resp = raw.request(&Request::Ping);
    assert!(
        matches!(&resp, Response::Error { message } if message.contains("authentication required")),
        "unexpected response: {resp:?}"
    );
    assert_eq!(raw.read_raw(), None);

    // Wrong token: one try, then the connection is closed.
    let mut raw = Client::connect(&addr);
    let resp = raw.request(&Request::Authenticate {
        token: "nope".into(),
    });
    assert!(
        matches!(&resp, Response::Error { message } if message == "authentication failed"),
        "unexpected response: {resp:?}"
    );
    assert_eq!(raw.read_raw(), None);

    // Right token: the connection authenticates and works normally.
    let mut raw = Client::connect(&addr);
    assert!(matches!(
        raw.request(&Request::Authenticate {
            token: "secret".into()
        }),
        Response::Authenticated
    ));
    assert!(matches!(raw.request(&Request::Ping), Response::Pong));
    let enqueued = raw.request(&Request::Enqueue {
        queue: "jobs".into(),
        task: task("j1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    assert!(matches!(enqueued, Response::Enqueued { .. }));

    // Both rejections counted; the successful auth is not a failure.
    assert_eq!(metrics.snapshot().auth_failures, 2);
}

#[test]
fn admin_requires_bearer_token_when_auth_is_set() {
    use std::io::Read;
    fn http(addr: &std::net::SocketAddr, path: &str, auth: Option<&str>) -> String {
        let mut stream = TcpStream::connect(addr).expect("connect admin");
        let mut req = format!("GET {path} HTTP/1.1\r\nHost: x\r\n");
        if let Some(token) = auth {
            req.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        req.push_str("\r\n");
        stream.write_all(req.as_bytes()).expect("write http");
        let mut out = String::new();
        stream.read_to_string(&mut out).expect("read http");
        out
    }

    let server = Server::in_memory().with_auth_token("secret");
    let metrics = server.metrics();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    thread::spawn(move || rust_queue::serve_admin(listener, server).expect("serve admin"));

    let no_auth = http(&addr, "/healthz", None);
    assert!(
        no_auth.starts_with("HTTP/1.1 401 Unauthorized\r\n"),
        "{no_auth}"
    );
    assert!(no_auth.contains(r#""error":"unauthorized""#));
    let wrong = http(&addr, "/healthz", Some("nope"));
    assert!(
        wrong.starts_with("HTTP/1.1 401 Unauthorized\r\n"),
        "{wrong}"
    );
    let ok = http(&addr, "/healthz", Some("secret"));
    assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
    assert!(ok.contains(r#""status":"ok""#));
    assert_eq!(metrics.snapshot().auth_failures, 2);

    // And a server without a token answers without any header.
    let plain = Server::in_memory();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    thread::spawn(move || rust_queue::serve_admin(listener, plain).expect("serve admin"));
    let health = http(&addr, "/healthz", None);
    assert!(health.starts_with("HTTP/1.1 200 OK\r\n"), "{health}");
}

#[test]
#[should_panic(expected = "auth token must not be empty")]
fn empty_auth_token_is_rejected() {
    let _ = Server::in_memory().with_auth_token("");
}

#[test]
fn cancel_over_the_wire() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for id in ["a", "b"] {
        let resp = client.request(&Request::Enqueue {
            queue: "q".into(),
            task: task(id),
            delay_secs: 0,
            ttl_secs: 0,
        });
        assert!(matches!(resp, Response::Enqueued { .. }), "got {resp:?}");
    }
    // Cancel a: the wire answer names the queue and the id.
    let resp = client.request(&Request::Cancel {
        queue: "q".into(),
        id: "a".into(),
    });
    assert!(
        matches!(resp, Response::Cancelled { ref queue, ref id } if queue == "q" && id == "a"),
        "got {resp:?}"
    );
    // The next claim skips the cancelled task.
    let resp = client.request(&Request::Claim {
        queue: "q".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(30),
    });
    assert!(
        matches!(resp, Response::Claimed { task: Some(ref t), .. } if t.task.id == "b"),
        "got {resp:?}"
    );
    // A claimed task cannot be cancelled, and an unknown id is an
    // error — both over the same connection, no reconnect needed.
    let resp = client.request(&Request::Cancel {
        queue: "q".into(),
        id: "b".into(),
    });
    assert!(
        matches!(resp, Response::Error { ref message } if message.contains("is not queued")),
        "got {resp:?}"
    );
    let resp = client.request(&Request::Cancel {
        queue: "q".into(),
        id: "nope".into(),
    });
    assert!(
        matches!(resp, Response::Error { ref message } if message.contains("not found")),
        "got {resp:?}"
    );
}

#[test]
fn cancel_stays_available_while_draining() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for id in ["t1", "t2"] {
        client.request(&Request::Enqueue {
            queue: "emails".into(),
            task: task(id),
            delay_secs: 0,
            ttl_secs: 0,
        });
    }
    assert!(matches!(
        client.request(&Request::Shutdown),
        Response::ShuttingDown { .. }
    ));
    // New work is rejected, but withdrawing queued work is a
    // removal, not new work — it still goes through mid-shutdown.
    let resp = client.request(&Request::Cancel {
        queue: "emails".into(),
        id: "t2".into(),
    });
    assert!(matches!(resp, Response::Cancelled { .. }), "got {resp:?}");
    let status = client.request(&Request::Status {
        queue: "emails".into(),
    });
    assert!(matches!(status, Response::Status { queued: 1, .. }));
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_secs()
}

#[test]
fn visibility_timeout_set_over_the_wire_and_reported_in_status() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    client.request(&Request::Enqueue {
        queue: "emails".into(),
        task: task("t1"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    // A fresh queue reports the 30 s default.
    match client.request(&Request::Status {
        queue: "emails".into(),
    }) {
        Response::Status {
            visibility_timeout_secs,
            ..
        } => assert_eq!(visibility_timeout_secs, 30),
        other => panic!("unexpected response: {other:?}"),
    }
    let set = client.request(&Request::SetVisibilityTimeout {
        queue: "emails".into(),
        secs: 300,
    });
    assert!(
        matches!(set, Response::VisibilityTimeoutSet { secs: 300, .. }),
        "got {set:?}"
    );
    match client.request(&Request::Status {
        queue: "emails".into(),
    }) {
        Response::Status {
            visibility_timeout_secs,
            ..
        } => assert_eq!(visibility_timeout_secs, 300),
        other => panic!("unexpected response: {other:?}"),
    }
    // A claim with no per-call timeout takes the queue's 300 s lease.
    let before = now_secs();
    match client.request(&Request::Claim {
        queue: "emails".into(),
        wait_secs: 0,
        visibility_timeout_secs: None,
    }) {
        Response::Claimed {
            task: Some(claimed),
            ..
        } => {
            assert_eq!(claimed.task.id, "t1");
            assert!(claimed.claim_deadline >= before + 300);
            assert!(claimed.claim_deadline <= before + 302);
        }
        other => panic!("unexpected response: {other:?}"),
    }
    // An explicit per-call timeout overrides the queue's for one claim.
    client.request(&Request::Enqueue {
        queue: "emails".into(),
        task: task("t2"),
        delay_secs: 0,
        ttl_secs: 0,
    });
    let before = now_secs();
    match client.request(&Request::Claim {
        queue: "emails".into(),
        wait_secs: 0,
        visibility_timeout_secs: Some(5),
    }) {
        Response::Claimed {
            task: Some(claimed),
            ..
        } => {
            assert_eq!(claimed.task.id, "t2");
            assert!(claimed.claim_deadline >= before + 5);
            assert!(claimed.claim_deadline <= before + 7);
        }
        other => panic!("unexpected response: {other:?}"),
    }
    // Out of range is an error and leaves the configured timeout alone.
    let bad = client.request(&Request::SetVisibilityTimeout {
        queue: "emails".into(),
        secs: 0,
    });
    assert!(matches!(bad, Response::Error { .. }), "got {bad:?}");
    match client.request(&Request::Status {
        queue: "emails".into(),
    }) {
        Response::Status {
            visibility_timeout_secs,
            ..
        } => assert_eq!(visibility_timeout_secs, 300),
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn visibility_timeout_claim_many_uses_queue_timeout() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for id in ["a", "b"] {
        client.request(&Request::Enqueue {
            queue: "emails".into(),
            task: task(id),
            delay_secs: 0,
            ttl_secs: 0,
        });
    }
    assert!(matches!(
        client.request(&Request::SetVisibilityTimeout {
            queue: "emails".into(),
            secs: 600,
        }),
        Response::VisibilityTimeoutSet { secs: 600, .. }
    ));
    let before = now_secs();
    match client.request(&Request::ClaimMany {
        queue: "emails".into(),
        wait_secs: 0,
        visibility_timeout_secs: None,
        count: 2,
    }) {
        Response::ClaimedMany { tasks, .. } => {
            assert_eq!(tasks.len(), 2);
            for claimed in &tasks {
                assert!(claimed.claim_deadline >= before + 600);
                assert!(claimed.claim_deadline <= before + 602);
            }
        }
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn list_tasks_label_filter_over_the_wire() {
    let addr = start_server(Server::in_memory());
    let mut client = Client::connect(&addr);
    for (id, labels) in [
        ("a", vec!["team-a", "fast"]),
        ("b", vec!["team-b"]),
        ("c", vec!["team-a"]),
    ] {
        let mut t = task(id);
        t.labels = labels.into_iter().map(str::to_string).collect();
        client.request(&Request::Enqueue {
            queue: "emails".into(),
            task: t,
            delay_secs: 0,
            ttl_secs: 0,
        });
    }
    // No label: all three.
    match client.request(&Request::ListTasks {
        queue: "emails".into(),
        state: None,
        label: None,
        limit: 100,
        offset: 0,
    }) {
        Response::TaskList { tasks, total, .. } => {
            assert_eq!(total, 3);
            assert_eq!(tasks.len(), 3);
        }
        other => panic!("unexpected response: {other:?}"),
    }
    // Label: only team-a, in enqueue order.
    match client.request(&Request::ListTasks {
        queue: "emails".into(),
        state: None,
        label: Some("team-a".to_string()),
        limit: 100,
        offset: 0,
    }) {
        Response::TaskList { tasks, total, .. } => {
            assert_eq!(total, 2);
            assert_eq!(
                tasks.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
                vec!["a", "c"]
            );
        }
        other => panic!("unexpected response: {other:?}"),
    }
}
