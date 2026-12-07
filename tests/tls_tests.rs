//! TLS integration tests: real servers on ephemeral ports, certs
//! minted in-process with rcgen (no openssl, no checked-in keys).
#![cfg(feature = "tls")]

use rust_queue::tls::{load_server_config, TlsClientConfig};
use rust_queue::{Client, HandlerError, Priority, Server, Task, Worker, WorkerConfig};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

/// A fresh self-signed cert + key, minted in-process.
struct TestCert {
    cert_pem: String,
    key_pem: String,
}

fn make_cert() -> TestCert {
    let key = rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("mint test cert");
    TestCert {
        cert_pem: key.cert.pem(),
        key_pem: key.signing_key.serialize_pem(),
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rq-tls-test-{name}-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn write_cert(dir: &std::path::Path, cert: &TestCert) -> (PathBuf, PathBuf) {
    let cert_path = dir.join("server.crt");
    let key_path = dir.join("server.key");
    std::fs::write(&cert_path, &cert.cert_pem).expect("write cert");
    std::fs::write(&key_path, &cert.key_pem).expect("write key");
    (cert_path, key_path)
}

/// Start a TLS server on an ephemeral port; returns its address
/// and a handle to its metrics.
fn start_tls_server(server: Server) -> (std::net::SocketAddr, Arc<rust_queue::Metrics>) {
    let metrics = server.metrics();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    thread::spawn(move || {
        let _ = server.serve(listener);
    });
    (addr, metrics)
}

fn task(id: &str) -> Task {
    Task::new(id, "q", serde_json::json!({"job": id}))
}

/// Poll a counter until it reaches `expected`: the server counts a
/// failed handshake on its own thread, a few ms after the client
/// sees the failure — asserting immediately would race it.
fn wait_for_counter(
    metrics: &Arc<rust_queue::Metrics>,
    get: impl Fn(&rust_queue::MetricsSnapshot) -> u64,
    expected: u64,
) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if get(&metrics.snapshot()) == expected {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "metric never reached {expected}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn tls_round_trip_enqueue_claim_ack() {
    let dir = temp_dir("round-trip");
    let cert = make_cert();
    let (cert_path, key_path) = write_cert(&dir, &cert);
    let server = Server::in_memory()
        .with_tls_files(&cert_path, &key_path)
        .expect("tls config");
    assert!(server.tls_enabled());
    let (addr, metrics) = start_tls_server(server);
    let addr_str = addr.to_string();

    let mut client =
        Client::connect_tls(&addr_str, &TlsClientConfig::new(&cert_path)).expect("tls connect");
    client.ping().expect("ping over tls");
    client.enqueue("q", task("t1")).expect("enqueue over tls");
    let claimed = client.claim("q", 30).expect("claim over tls");
    assert!(claimed.is_some(), "task claimable over tls");
    let claimed = claimed.unwrap();
    assert_eq!(claimed.task.id, "t1");
    client.ack("q", "t1").expect("ack over tls");

    assert_eq!(metrics.snapshot().tls_handshakes, 1);
    assert_eq!(metrics.snapshot().tls_handshake_failures, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tls_wrong_ca_rejected_at_connect() {
    let dir = temp_dir("wrong-ca");
    let cert = make_cert();
    let (cert_path, key_path) = write_cert(&dir, &cert);
    let other = make_cert();
    let other_cert_path = dir.join("other.crt");
    std::fs::write(&other_cert_path, &other.cert_pem).expect("write other cert");
    let server = Server::in_memory()
        .with_tls_files(&cert_path, &key_path)
        .expect("tls config");
    let (addr, metrics) = start_tls_server(server);

    // The client trusts the *other* cert: the handshake must fail
    // before any queue op is attempted.
    let err = Client::connect_tls(&addr.to_string(), &TlsClientConfig::new(&other_cert_path))
        .expect_err("wrong CA must fail");
    assert!(
        !err.to_string().is_empty(),
        "handshake error carries a message"
    );
    // The server saw the failed handshake too (its thread lags the
    // client's failure by a few ms, so wait for the count).
    assert_eq!(metrics.snapshot().tls_handshakes, 0);
    wait_for_counter(&metrics, |s| s.tls_handshake_failures, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tls_plain_client_to_tls_server_is_closed() {
    let dir = temp_dir("plain-client");
    let cert = make_cert();
    let (cert_path, key_path) = write_cert(&dir, &cert);
    let server = Server::in_memory()
        .with_tls_files(&cert_path, &key_path)
        .expect("tls config");
    let (addr, metrics) = start_tls_server(server);

    // A plain client writes NDJSON at a TLS port: the handshake
    // fails and the server closes the connection. rustls sends a
    // fatal alert first, so the client reads a few alert bytes —
    // never a JSON response — and then EOF.
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("timeout");
    stream.write_all(b"{\"op\":\"ping\"}\n").expect("write");
    stream.flush().expect("flush");
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    let mut line = String::new();
    let n = reader.read_line(&mut line).expect("read");
    assert!(n > 0, "server sends the TLS alert before closing");
    assert!(
        !line.starts_with('{'),
        "server must not answer NDJSON to a plain client, got {line:?}"
    );
    line.clear();
    let n = reader.read_line(&mut line).expect("read eof");
    assert_eq!(n, 0, "server closes the connection after the alert");
    assert_eq!(metrics.snapshot().tls_handshake_failures, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tls_client_to_plain_server_fails() {
    let dir = temp_dir("plain-server");
    let cert = make_cert();
    let (cert_path, _) = write_cert(&dir, &cert);
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    let server = Server::in_memory();
    thread::spawn(move || {
        let _ = server.serve(listener);
    });

    // The server speaks plain NDJSON: the TLS handshake gets a
    // JSON error line (or a close) instead of a ServerHello.
    let err = Client::connect_tls(&addr.to_string(), &TlsClientConfig::new(&cert_path))
        .expect_err("tls to a plain server must fail");
    assert!(
        !err.to_string().is_empty(),
        "handshake error carries a message"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tls_server_name_mismatch_rejected() {
    let dir = temp_dir("name-mismatch");
    let cert = make_cert();
    let (cert_path, key_path) = write_cert(&dir, &cert);
    let server = Server::in_memory()
        .with_tls_files(&cert_path, &key_path)
        .expect("tls config");
    let (addr, metrics) = start_tls_server(server);

    // The cert is for localhost; asking for example.com must fail
    // verification even though the CA is right.
    let err = Client::connect_tls(
        &addr.to_string(),
        &TlsClientConfig::new(&cert_path).with_server_name("example.com"),
    )
    .expect_err("name mismatch must fail");
    assert!(
        !err.to_string().is_empty(),
        "verification error carries a message"
    );
    wait_for_counter(&metrics, |s| s.tls_handshake_failures, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tls_with_auth_combined() {
    let dir = temp_dir("auth-combined");
    let cert = make_cert();
    let (cert_path, key_path) = write_cert(&dir, &cert);
    let server = Server::in_memory()
        .with_tls_files(&cert_path, &key_path)
        .expect("tls config")
        .with_auth_token("demo-token");
    let (addr, metrics) = start_tls_server(server);
    let addr_str = addr.to_string();
    let tls = TlsClientConfig::new(&cert_path);

    // Wrong token fails at connect, after a successful handshake.
    let err = Client::connect_tls_auth(&addr_str, &tls, "wrong-token")
        .expect_err("wrong token must fail");
    assert!(err.to_string().contains("authentication failed"));
    assert_eq!(metrics.snapshot().tls_handshakes, 1);
    assert_eq!(metrics.snapshot().auth_failures, 1);

    // Right token works end to end over TLS.
    let mut client =
        Client::connect_tls_auth(&addr_str, &tls, "demo-token").expect("tls + auth connect");
    client.ping().expect("ping over tls + auth");
    client.enqueue("q", task("t1")).expect("enqueue");
    let claimed = client.claim("q", 30).expect("claim").expect("claimable");
    assert_eq!(claimed.task.id, "t1");
    client.ack("q", "t1").expect("ack");
    assert_eq!(metrics.snapshot().tls_handshakes, 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tls_config_load_errors_are_specific() {
    let dir = temp_dir("load-errors");
    let missing = dir.join("nope.crt");
    let key_path = dir.join("key.pem");
    std::fs::write(&key_path, "not a key\n").expect("write key");
    assert!(matches!(
        load_server_config(&missing, &key_path),
        Err(rust_queue::TlsError::Read { .. })
    ));

    let first = make_cert();
    let second = make_cert();
    let cert_path = dir.join("server.crt");
    let other_key_path = dir.join("other.key");
    std::fs::write(&cert_path, &first.cert_pem).expect("write cert");
    std::fs::write(&other_key_path, &second.key_pem).expect("write other key");
    // Cert from one pair + key from another: rustls rejects it.
    assert!(matches!(
        load_server_config(&cert_path, &other_key_path),
        Err(rust_queue::TlsError::Rustls(_))
    ));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tls_worker_with_heartbeat_over_tls() {
    let dir = temp_dir("worker");
    let cert = make_cert();
    let (cert_path, key_path) = write_cert(&dir, &cert);
    let server = Server::in_memory()
        .with_tls_files(&cert_path, &key_path)
        .expect("tls config");
    let (addr, _metrics) = start_tls_server(server);
    let addr_str = addr.to_string();
    let tls = TlsClientConfig::new(&cert_path);

    // Seed one task over TLS, then run a worker over TLS with a
    // 1 s heartbeat: the heartbeat thread opens its own TLS
    // connection (exercising WorkerConfig.tls), and the worker
    // acks the task.
    let mut seeder = Client::connect_tls(&addr_str, &tls).expect("seeder connect");
    seeder
        .enqueue(
            "work",
            Task::new("slow", "work", serde_json::json!({"job": "slow"}))
                .with_priority(Priority::Normal),
        )
        .expect("seed");
    drop(seeder);

    let client = Client::connect_tls(&addr_str, &tls).expect("worker connect");
    let config = WorkerConfig {
        queue: "work".to_string(),
        max_tasks: Some(1),
        visibility_timeout_secs: 30,
        heartbeat_secs: Some(Duration::from_secs(1)),
        tls: Some(tls),
        ..WorkerConfig::default()
    };
    let mut worker = Worker::new(client, config);
    let stats = worker
        .run(|task: &Task| {
            assert_eq!(task.id, "slow");
            Ok::<(), HandlerError>(())
        })
        .expect("worker run");
    assert_eq!(stats.processed, 1);
    assert_eq!(stats.acked, 1);
    let _ = std::fs::remove_dir_all(&dir);
}
