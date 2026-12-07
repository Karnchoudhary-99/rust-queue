//! `rq-worker` — consume tasks from a rust-queue server.
//!
//! ```sh
//! rq-server &                                   # start a server first
//! rq-worker --queue emails --dry-run            # print payloads, ack them
//! rq-worker --queue emails --exec "python3 send_mail.py"
//! rq-worker --queue emails --exec "sh worker.sh" --max-tasks 10
//! ```
//!
//! With `--exec <command>`, each claimed task runs the command with
//! the task's payload available as environment variables:
//!
//! - `RQ_TASK_ID` — the task id
//! - `RQ_QUEUE` — the queue name
//! - `RQ_PAYLOAD` — the task payload as compact JSON
//!
//! Exit status 0 acks the task; anything else fails it (retry with
//! backoff, dead-letter after `max_attempts`). The command is split
//! on whitespace — no shell is involved, so quote arguments yourself
//! with a wrapper script if you need shell features.
//!
//! Without `--exec`, `--dry-run` prints each task's id and payload to
//! stdout and acks it. Exactly one of `--exec` / `--dry-run` is
//! required.
//!
//! Stopping: Ctrl-C / SIGTERM kills the process; a claimed-but-unacked
//! task reappears in the queue when its visibility timeout expires.
//! Use `--max-tasks N` for a bounded run (demos, one-shot jobs), or
//! `--stop-file <path>` for a graceful drain: `touch` the file and the
//! worker finishes its current task, acks/fails it, then exits
//! (removing the file before the next start).
//!
//! Long handlers: `--heartbeat-secs N` renews the claim every N
//! seconds while a task runs, so a handler slower than
//! `--visibility-timeout` keeps its lease instead of losing the task
//! to another worker mid-work. Pick N well under the timeout.
//!
//! Idle workers: `--long-poll-secs N` waits up to N seconds
//! server-side for a task instead of polling every `--poll-ms`, so an
//! idle worker makes one request per N seconds instead of two per
//! second. See `docs/long-polling.md`.
//!
//! Parallel handlers: `--concurrency N` runs N handler threads, each
//! with its own connection, so slow tasks overlap instead of queueing
//! behind each other (`--max-tasks` is a soft cap there: up to N-1
//! extra tasks may slip past it). A drain still finishes every
//! in-flight task. See `docs/concurrent-worker.md`.
//!
//! Protected servers: `--auth-token <token>` (or the `RQ_TOKEN`
//! environment variable) authenticates the worker — and its
//! heartbeat thread — against a server started with
//! `rq-server --auth-token …`. See `docs/auth.md`.
//!
//! TLS servers: `--tls-ca <path>` connects over TLS to a server
//! started with `rq-server --tls-cert … --tls-key …` (the CA file
//! is the server's CA, or its self-signed certificate;
//! `--tls-server-name <name>` when the certificate is not for
//! `localhost`). The heartbeat thread uses the same TLS settings.
//! See `docs/tls.md`.
use rust_queue::{Client, HandlerError, Task, Worker, WorkerConfig};
use std::env;
use std::process::{Command, ExitCode};
use std::time::Duration;

struct Args {
    addr: String,
    queue: String,
    exec: Option<Vec<String>>,
    dry_run: bool,
    max_tasks: Option<usize>,
    poll_ms: u64,
    visibility_timeout_secs: u64,
    backoff_secs: Option<u64>,
    stop_file: Option<String>,
    heartbeat_secs: Option<u64>,
    long_poll_secs: Option<u64>,
    concurrency: usize,
    auth_token: Option<String>,
    tls_ca: Option<String>,
    tls_server_name: Option<String>,
}

fn usage() -> String {
    "usage: rq-worker [--addr <host:port>] --queue <name> (--exec <cmd...> | --dry-run) [--max-tasks N] [--poll-ms 500] [--visibility-timeout 30] [--backoff N] [--stop-file <path>] [--heartbeat-secs N] [--long-poll-secs N] [--concurrency N] [--auth-token <token>] [--tls-ca <path>] [--tls-server-name <name>]\n  --backoff N overrides each task's retry policy with a fixed N-second delay; omit it to use the task policy\n  --stop-file <path> drains the worker gracefully when the file appears (current task finishes, then it exits)\n  --heartbeat-secs N renews the claim every N seconds while a task runs, so a slow handler keeps its lease; pick N well under --visibility-timeout\n  --long-poll-secs N waits up to N seconds server-side for a task instead of polling every --poll-ms (max 20); the worker does not sleep after an empty long-poll\n  --concurrency N runs N handler threads at once (default 1); each thread has its own connection, and a drain still finishes every in-flight task\n  --auth-token <token> authenticates against a protected server (or set RQ_TOKEN)\n  --tls-ca <path> connects over TLS, trusting this CA (or the server's self-signed cert); --tls-server-name <name> overrides the expected server name (default localhost)".to_string()
}

fn parse_args() -> Result<Args, String> {
    let raw: Vec<String> = env::args().skip(1).collect();
    let mut args = Args {
        addr: "127.0.0.1:7878".to_string(),
        queue: String::new(),
        exec: None,
        dry_run: false,
        max_tasks: None,
        poll_ms: 500,
        visibility_timeout_secs: 30,
        backoff_secs: None,
        stop_file: None,
        heartbeat_secs: None,
        long_poll_secs: None,
        concurrency: 1,
        // The flag wins over the environment, so a one-off token
        // does not have to be exported into the shell.
        auth_token: env::var("RQ_TOKEN").ok(),
        tls_ca: None,
        tls_server_name: None,
    };
    let mut i = 0;
    while i < raw.len() {
        match raw[i].as_str() {
            "--addr" => {
                i += 1;
                args.addr = raw.get(i).ok_or("--addr needs a host:port")?.clone();
            }
            "--queue" => {
                i += 1;
                args.queue = raw.get(i).ok_or("--queue needs a name")?.clone();
            }
            "--exec" => {
                i += 1;
                let cmd = raw.get(i).ok_or("--exec needs a command")?.clone();
                args.exec = Some(cmd.split_whitespace().map(str::to_string).collect());
            }
            "--dry-run" => args.dry_run = true,
            "--max-tasks" => {
                i += 1;
                let v = raw.get(i).ok_or("--max-tasks needs a number")?;
                args.max_tasks = Some(v.parse().map_err(|_| "--max-tasks needs a number")?);
            }
            "--poll-ms" => {
                i += 1;
                let v = raw.get(i).ok_or("--poll-ms needs a number")?;
                args.poll_ms = v.parse().map_err(|_| "--poll-ms needs a number")?;
            }
            "--visibility-timeout" => {
                i += 1;
                let v = raw.get(i).ok_or("--visibility-timeout needs seconds")?;
                args.visibility_timeout_secs = v
                    .parse()
                    .map_err(|_| "--visibility-timeout needs seconds")?;
            }
            "--backoff" => {
                i += 1;
                let v = raw.get(i).ok_or("--backoff needs seconds")?;
                args.backoff_secs = Some(v.parse().map_err(|_| "--backoff needs seconds")?);
            }
            "--stop-file" => {
                i += 1;
                args.stop_file = Some(raw.get(i).ok_or("--stop-file needs a path")?.clone());
            }
            "--heartbeat-secs" => {
                i += 1;
                let v = raw.get(i).ok_or("--heartbeat-secs needs seconds")?;
                args.heartbeat_secs =
                    Some(v.parse().map_err(|_| "--heartbeat-secs needs seconds")?);
            }
            "--long-poll-secs" => {
                i += 1;
                let v = raw.get(i).ok_or("--long-poll-secs needs seconds")?;
                let secs: u64 = v.parse().map_err(|_| "--long-poll-secs needs seconds")?;
                if secs > rust_queue::MAX_WAIT_SECS {
                    return Err(format!(
                        "--long-poll-secs must be 0..={}",
                        rust_queue::MAX_WAIT_SECS
                    ));
                }
                args.long_poll_secs = Some(secs);
            }
            "--concurrency" => {
                i += 1;
                let v = raw.get(i).ok_or("--concurrency needs a number")?;
                let n: usize = v.parse().map_err(|_| "--concurrency needs a number")?;
                if n == 0 || n > rust_queue::MAX_CONCURRENCY {
                    return Err(format!(
                        "--concurrency must be 1..={}",
                        rust_queue::MAX_CONCURRENCY
                    ));
                }
                args.concurrency = n;
            }
            "--auth-token" => {
                i += 1;
                args.auth_token = Some(raw.get(i).ok_or("--auth-token needs a token")?.clone());
            }
            "--tls-ca" => {
                i += 1;
                args.tls_ca = Some(raw.get(i).ok_or("--tls-ca needs a path")?.clone());
            }
            "--tls-server-name" => {
                i += 1;
                args.tls_server_name =
                    Some(raw.get(i).ok_or("--tls-server-name needs a name")?.clone());
            }
            "--help" | "-h" => {
                println!("{}", usage());
                std::process::exit(0);
            }
            other => return Err(format!("unexpected argument: {other}\n{}", usage())),
        }
        i += 1;
    }
    if args.queue.is_empty() {
        return Err(format!("--queue is required\n{}", usage()));
    }
    match (&args.exec, args.dry_run) {
        (Some(_), true) => {
            return Err("--exec and --dry-run are mutually exclusive".to_string());
        }
        (None, false) => {
            return Err("one of --exec <cmd...> or --dry-run is required".to_string());
        }
        _ => {}
    }
    Ok(args)
}

fn exec_handler(cmd: Vec<String>) -> impl Fn(&Task) -> Result<(), HandlerError> {
    move |task: &Task| {
        let payload = serde_json::to_string(&task.payload).unwrap_or_default();
        let status = Command::new(&cmd[0])
            .args(&cmd[1..])
            .env("RQ_TASK_ID", &task.id)
            .env("RQ_QUEUE", &task.queue)
            .env("RQ_PAYLOAD", payload)
            .status()
            .map_err(|e| HandlerError::retry(format!("spawn failed: {e}")))?;
        if status.success() {
            Ok(())
        } else {
            Err(HandlerError::retry(format!(
                "command exited with status {status}"
            )))
        }
    }
}

fn dry_run_handler(task: &Task) -> Result<(), HandlerError> {
    println!("task {} {}", task.id, task.payload);
    Ok(())
}

fn run() -> Result<(), String> {
    let args = parse_args()?;
    if let Some(hb) = args.heartbeat_secs {
        // A heartbeat at or above the visibility timeout renews too
        // late to help — warn instead of silently doing nothing
        // useful. (The worker itself only logs failed extensions.)
        if hb >= args.visibility_timeout_secs {
            eprintln!(
                "rq-worker: warning: --heartbeat-secs {hb} is >= --visibility-timeout {}; pick a heartbeat well under the timeout",
                args.visibility_timeout_secs
            );
        }
    }
    // TLS is a compile-time feature: a binary built without it has
    // no TLS code at all, so passing the flags there is an error,
    // not a silent plain connection.
    #[cfg(feature = "tls")]
    let tls: Option<rust_queue::TlsClientConfig> = match (&args.tls_ca, &args.tls_server_name) {
        (Some(ca), name) => {
            let mut config = rust_queue::TlsClientConfig::new(ca);
            if let Some(name) = name {
                config = config.with_server_name(name);
            }
            Some(config)
        }
        (None, Some(_)) => {
            return Err("--tls-server-name needs --tls-ca".to_string());
        }
        (None, None) => None,
    };
    #[cfg(not(feature = "tls"))]
    if args.tls_ca.is_some() || args.tls_server_name.is_some() {
        return Err("this build has no TLS support (rebuild with default features)".to_string());
    }
    #[cfg(feature = "tls")]
    let client = match (&tls, &args.auth_token) {
        (Some(tls), Some(token)) => {
            Client::connect_tls_auth(&args.addr, tls, token).map_err(|e| e.to_string())?
        }
        (Some(tls), None) => Client::connect_tls(&args.addr, tls).map_err(|e| e.to_string())?,
        (None, Some(token)) => {
            Client::connect_auth(&args.addr, token).map_err(|e| e.to_string())?
        }
        (None, None) => Client::connect(&args.addr).map_err(|e| e.to_string())?,
    };
    #[cfg(not(feature = "tls"))]
    let client = match &args.auth_token {
        Some(token) => Client::connect_auth(&args.addr, token).map_err(|e| e.to_string())?,
        None => Client::connect(&args.addr).map_err(|e| e.to_string())?,
    };
    let config = WorkerConfig {
        queue: args.queue.clone(),
        visibility_timeout_secs: args.visibility_timeout_secs,
        poll_interval: Duration::from_millis(args.poll_ms),
        backoff_secs: args.backoff_secs,
        max_tasks: args.max_tasks,
        stop_file: args.stop_file.map(std::path::PathBuf::from),
        heartbeat_secs: args.heartbeat_secs.map(Duration::from_secs),
        long_poll_secs: args.long_poll_secs.map(Duration::from_secs),
        concurrency: args.concurrency,
        auth_token: args.auth_token.clone(),
        #[cfg(feature = "tls")]
        tls,
        ..WorkerConfig::default()
    };
    let mode = match &args.exec {
        Some(cmd) => format!("exec {}", cmd.join(" ")),
        None => "dry-run".to_string(),
    };
    eprintln!(
        "rq-worker: queue={} addr={} mode={}",
        args.queue, args.addr, mode
    );
    let mut worker = Worker::new(client, config);
    // A concurrency above 1 needs an Fn handler (it runs on several
    // threads at once); exec_handler and dry_run_handler both are
    // Fn, so the same handlers work either way.
    let stats = if args.concurrency > 1 {
        match &args.exec {
            Some(cmd) => worker.run_concurrent(exec_handler(cmd.clone())),
            None => worker.run_concurrent(dry_run_handler),
        }
    } else {
        match &args.exec {
            Some(cmd) => worker.run(exec_handler(cmd.clone())),
            None => worker.run(dry_run_handler),
        }
    }
    .map_err(|e| e.to_string())?;
    eprintln!(
        "rq-worker: done — processed={} acked={} failed={} dead={} errors={} peak_in_flight={} drained={}",
        stats.processed, stats.acked, stats.failed, stats.dead, stats.errors, stats.peak_in_flight, stats.drained
    );
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("rq-worker: {e}");
            ExitCode::FAILURE
        }
    }
}
