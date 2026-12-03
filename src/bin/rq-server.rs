//! `rq-server` — the rust-queue TCP server.
//!
//! ```sh
//! rq-server                              # in-memory, 127.0.0.1:7878
//! rq-server --addr 127.0.0.1:9000         # in-memory, custom address
//! rq-server --data-dir ./data             # durable: queues survive restarts
//! rq-server --admin-addr 127.0.0.1:7879   # also serve /healthz, /metrics, /queues
//! ```
//!
//! Clients speak newline-delimited JSON (see `docs/wire-protocol.md`).
//! Ctrl-C stops the server; in durable mode every mutation was already
//! `fsync`ed, so no queued task is lost.
use rust_queue::{serve_admin_addr, Server};
use std::env;
use std::process::ExitCode;

fn usage() -> String {
    "usage: rq-server [--addr <host:port>] [--data-dir <path>] [--admin-addr <host:port>]"
        .to_string()
}

fn run() -> Result<(), String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut addr = "127.0.0.1:7878".to_string();
    let mut data_dir: Option<String> = None;
    let mut admin_addr: Option<String> = None;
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
    server.serve_addr(&addr).map_err(|e| e.to_string())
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
