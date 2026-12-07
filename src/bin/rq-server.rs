//! `rq-server` — the rust-queue TCP server.
//!
//! ```sh
//! rq-server                              # in-memory, 127.0.0.1:7878
//! rq-server --addr 127.0.0.1:9000         # in-memory, custom address
//! rq-server --data-dir ./data             # durable: queues survive restarts
//! rq-server --admin-addr 127.0.0.1:7879   # also serve /healthz, /metrics, /queues
//! rq-server --drain-timeout-secs 60       # wait up to 60 s for in-flight work on shutdown
//! rq-server --auth-token hunter2           # require the token on every wire connection
//!                                          # and every admin request (or set RQ_AUTH_TOKEN)
//! rq-server --tls-cert server.crt --tls-key server.key  # serve the wire protocol over TLS
//!                                          # (see docs/tls.md; admin HTTP stays plain)
//! ```
//!
//! Clients speak newline-delimited JSON (see `docs/wire-protocol.md`).
//! A `shutdown` request (wire op, or `POST /shutdown` on the admin
//! port) starts a graceful drain: no new work is accepted, in-flight
//! requests finish, then the server exits. Ctrl-C still stops the
//! server abruptly; in durable mode every mutation was already
//! `fsync`ed, so no queued task is lost.
//!
//! Authentication (see `docs/auth.md`) is a shared secret: with a
//! token set, wire clients authenticate first (`Client::connect_auth`,
//! `rq-worker --auth-token …`) and admin clients send
//! `Authorization: Bearer <token>`. The token is never logged.
//!
//! TLS (see `docs/tls.md`) encrypts the wire protocol: with
//! `--tls-cert/--tls-key` the server speaks TLS on the wire port
//! (clients use `Client::connect_tls` / `rq-worker --tls-ca …`);
//! the admin HTTP port stays plain HTTP.
use rust_queue::{serve_admin_addr, Server};
use std::env;
use std::process::ExitCode;
use std::time::Duration;

fn usage() -> String {
    "usage: rq-server [--addr <host:port>] [--data-dir <path>] [--admin-addr <host:port>] [--drain-timeout-secs <n>] [--auth-token <token>] [--tls-cert <path> --tls-key <path>]".to_string()
}

fn run() -> Result<(), String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut addr = "127.0.0.1:7878".to_string();
    let mut data_dir: Option<String> = None;
    let mut admin_addr: Option<String> = None;
    let mut drain_timeout_secs: u64 = 30;
    // The flag wins over the environment, so a one-off token does
    // not have to be exported into the shell. The token itself is
    // never printed anywhere.
    let mut auth_token: Option<String> = env::var("RQ_AUTH_TOKEN").ok();
    let mut tls_cert: Option<String> = None;
    let mut tls_key: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                i += 1;
                addr = args.get(i).ok_or("--addr needs a host:port")?.clone();
            }
            "--data-dir" => {
                i += 1;
                data_dir = Some(args.get(i).ok_or("--data-dir needs a path")?.clone());
            }
            "--admin-addr" => {
                i += 1;
                admin_addr = Some(args.get(i).ok_or("--admin-addr needs a host:port")?.clone());
            }
            "--drain-timeout-secs" => {
                i += 1;
                let v = args.get(i).ok_or("--drain-timeout-secs needs seconds")?;
                drain_timeout_secs = v
                    .parse()
                    .map_err(|_| "--drain-timeout-secs needs seconds")?;
            }
            "--auth-token" => {
                i += 1;
                auth_token = Some(args.get(i).ok_or("--auth-token needs a token")?.clone());
            }
            "--tls-cert" => {
                i += 1;
                tls_cert = Some(args.get(i).ok_or("--tls-cert needs a path")?.clone());
            }
            "--tls-key" => {
                i += 1;
                tls_key = Some(args.get(i).ok_or("--tls-key needs a path")?.clone());
            }
            "--help" | "-h" => {
                println!("{}", usage());
                return Ok(());
            }
            other => return Err(format!("unexpected argument: {other}\n{}", usage())),
        }
        i += 1;
    }
    let server = match &data_dir {
        Some(dir) => {
            eprintln!("rq-server: durable mode, data dir {dir}");
            Server::durable(dir)
        }
        None => {
            eprintln!("rq-server: in-memory mode (tasks vanish on exit)");
            Server::in_memory()
        }
    };
    let server = match auth_token {
        Some(token) if !token.is_empty() => {
            eprintln!("rq-server: auth enabled — wire + admin require a token");
            server.with_auth_token(token)
        }
        Some(_) => {
            return Err(
                "empty auth token: set a non-empty --auth-token or RQ_AUTH_TOKEN, or omit it for no auth"
                    .to_string(),
            );
        }
        None => server,
    };
    // TLS is a compile-time feature: a binary built without it has
    // no TLS code at all, so passing the flags there is an error,
    // not a silent plain server.
    #[cfg(feature = "tls")]
    let server = match (tls_cert, tls_key) {
        (Some(cert), Some(key)) => {
            eprintln!("rq-server: TLS enabled on the wire port (admin HTTP stays plain)");
            server
                .with_tls_files(std::path::Path::new(&cert), std::path::Path::new(&key))
                .map_err(|e| e.to_string())?
        }
        (None, None) => server,
        _ => {
            return Err("--tls-cert and --tls-key must be given together".to_string());
        }
    };
    #[cfg(not(feature = "tls"))]
    let server = match (tls_cert, tls_key) {
        (None, None) => server,
        _ => {
            return Err(
                "this build has no TLS support (rebuild with default features)".to_string(),
            );
        }
    };
    server.start_scheduler();
    if let Some(admin_addr) = admin_addr {
        let admin_server = server.clone();
        std::thread::spawn(move || {
            if let Err(e) = serve_admin_addr(admin_server, &admin_addr) {
                eprintln!("rq-server: admin server failed: {e}");
                std::process::exit(1);
            }
        });
    }
    server
        .serve_addr_with_drain_timeout(&addr, Duration::from_secs(drain_timeout_secs))
        .map_err(|e| e.to_string())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("rq-server: {e}");
            ExitCode::FAILURE
        }
    }
}
