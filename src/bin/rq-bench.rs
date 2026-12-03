//! `rq-bench` — throughput + latency benchmarks for rust-queue.
//!
//! ```sh
//! cargo run --release --bin rq-bench                 # full run, stdout table
//! cargo run --release --bin rq-bench -- --quick      # small N, for CI
//! cargo run --release --bin rq-bench -- --markdown docs/benchmarks.md
//! ```
//!
//! Scenarios (see `rust_queue::bench`): in-memory enqueue and
//! claim+ack, durable enqueue (one fsync per op), and TCP round-trips
//! against a real in-process server. Always run with `--release`:
//! debug numbers are dominated by unoptimized code and are not
//! comparable to the published table.
use rust_queue::bench::{
    bench_durable_enqueue, bench_mem_claim_ack, bench_mem_enqueue, bench_tcp_roundtrip,
    render_markdown, ScenarioResult,
};
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

fn usage() -> String {
    "usage: rq-bench [--quick] [--mem-ops N] [--durable-ops N] [--tcp-ops N] \
     [--skip-durable] [--skip-tcp] [--markdown <path>]"
        .to_string()
}

struct Args {
    mem_ops: usize,
    durable_ops: usize,
    tcp_ops: usize,
    skip_durable: bool,
    skip_tcp: bool,
    markdown: Option<PathBuf>,
}

fn parse_args(args: &[String]) -> Result<Args, String> {
    let mut out = Args {
        mem_ops: 10_000,
        durable_ops: 1_000,
        tcp_ops: 2_000,
        skip_durable: false,
        skip_tcp: false,
        markdown: None,
    };
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--quick" => {
                out.mem_ops = 200;
                out.durable_ops = 20;
                out.tcp_ops = 50;
            }
            "--mem-ops" => {
                i += 1;
                out.mem_ops = args
                    .get(i)
                    .ok_or("--mem-ops needs a number")?
                    .parse()
                    .map_err(|_| "--mem-ops needs a number".to_string())?;
            }
            "--durable-ops" => {
                i += 1;
                out.durable_ops = args
                    .get(i)
                    .ok_or("--durable-ops needs a number")?
                    .parse()
                    .map_err(|_| "--durable-ops needs a number".to_string())?;
            }
            "--tcp-ops" => {
                i += 1;
                out.tcp_ops = args
                    .get(i)
                    .ok_or("--tcp-ops needs a number")?
                    .parse()
                    .map_err(|_| "--tcp-ops needs a number".to_string())?;
            }
            "--skip-durable" => out.skip_durable = true,
            "--skip-tcp" => out.skip_tcp = true,
            "--markdown" => {
                i += 1;
                out.markdown = Some(PathBuf::from(args.get(i).ok_or("--markdown needs a path")?));
            }
            "--help" | "-h" => {
                println!("{}", usage());
                std::process::exit(0);
            }
            other => return Err(format!("unexpected argument: {other}\n{}", usage())),
        }
        i += 1;
    }
    Ok(out)
}

/// Best-effort environment line for the Markdown report: OS/arch,
/// rustc version (baked in at compile time), and CPU model on Linux.
fn env_info() -> String {
    let rustc = option_env!("RUSTC_VERSION").unwrap_or("rustc (unknown version)");
    let mut env = format!(
        "- OS: {} / {}\n- Toolchain: {}\n- Date: {}",
        std::env::consts::OS,
        std::env::consts::ARCH,
        rustc,
        today_iso(),
    );
    if let Ok(cpuinfo) = fs::read_to_string("/proc/cpuinfo") {
        if let Some(line) = cpuinfo
            .lines()
            .find(|l| l.starts_with("model name"))
            .and_then(|l| l.split(':').nth(1))
        {
            env.push_str(&format!("\n- CPU: {}", line.trim()));
        }
        if let Some(line) = cpuinfo
            .lines()
            .find(|l| l.starts_with("cpu cores"))
            .and_then(|l| l.split(':').nth(1))
        {
            env.push_str(&format!(" ({} cores)", line.trim()));
        }
    }
    env
}

/// Today's date in ISO form, without pulling in a date crate.
fn today_iso() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let days = secs / 86_400;
    // Civil-from-days (Howard Hinnant's algorithm), proleptic Gregorian.
    let z = days as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

fn run() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args = parse_args(&args)?;
    let mut results: Vec<ScenarioResult> = Vec::new();

    println!("mem enqueue ({} ops)...", args.mem_ops);
    results.push(bench_mem_enqueue(args.mem_ops));
    println!("mem claim+ack ({} ops)...", args.mem_ops);
    results.push(bench_mem_claim_ack(args.mem_ops));

    if !args.skip_durable {
        println!("durable enqueue ({} ops, fsync each)...", args.durable_ops);
        let dir = std::env::temp_dir().join(format!("rq-bench-{}", std::process::id()));
        let r = bench_durable_enqueue(args.durable_ops, dir.clone());
        let _ = fs::remove_dir_all(&dir);
        results.push(r.map_err(|e| e.to_string())?);
    }

    if !args.skip_tcp {
        println!("tcp round-trips ({} tasks)...", args.tcp_ops);
        results.push(bench_tcp_roundtrip(args.tcp_ops).map_err(|e| e.to_string())?);
    }

    let env = env_info();
    println!();
    println!("{env}");
    println!();
    println!("| Scenario | Ops | Ops/s | Mean | p50 | p95 | p99 | Notes |");
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |");
    for r in &results {
        println!("{}", r.markdown_row());
    }

    if let Some(path) = &args.markdown {
        let md = render_markdown(&results, &env);
        fs::write(path, md).map_err(|e| format!("writing {}: {e}", path.display()))?;
        println!("\nwrote {}", path.display());
    }
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("rq-bench: {e}");
            ExitCode::FAILURE
        }
    }
}
