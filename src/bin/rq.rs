//! `rq` — minimal CLI demo for rust-queue.
//!
//! ```sh
//! rq                          # in-memory demo: enqueue 3 tasks
//! rq claim                    # in-memory demo: enqueue, claim + ack one
//! rq --data-dir ./data        # durable demo: enqueue 3 tasks, survive restarts
//! rq --data-dir ./data claim  # claim + ack one from the durable queue
//! rq --data-dir ./data status # show queued / dead counts
//! rq --data-dir ./data checkpoint  # snapshot + truncate the journal
//! ```
use rust_queue::{PersistentQueue, Priority, Queue, Task};
use std::env;
use std::process::ExitCode;

fn demo_tasks() -> Vec<Task> {
    ["email-welcome", "resize-image", "send-invoice"]
        .iter()
        .enumerate()
        .map(|(i, payload)| {
            Task::new(
                format!("task-{i}"),
                "demo",
                serde_json::json!({"job": payload}),
            )
            .with_priority(if i == 2 {
                Priority::High
            } else {
                Priority::Normal
            })
        })
        .collect()
}

fn run() -> Result<(), String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut data_dir: Option<String> = None;
    let mut command: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => {
                i += 1;
                data_dir = Some(args.get(i).ok_or("--data-dir needs a path")?.clone());
            }
            other => {
                if command.is_some() {
                    return Err(format!("unexpected argument: {other}"));
                }
                command = Some(other.to_string());
            }
        }
        i += 1;
    }
    let now = 1_000_000;

    match data_dir {
        None => {
            let mut q = Queue::new("demo");
            for task in demo_tasks() {
                q.enqueue(task).map_err(|e| e.to_string())?;
            }
            println!("queued: {} tasks", q.len());
            if command.as_deref() == Some("claim") {
                claim_in_memory(&mut q, now);
            }
            Ok(())
        }
        Some(dir) => {
            let mut pq = PersistentQueue::open(&dir, "demo").map_err(|e| e.to_string())?;
            if pq.skipped_journal_lines() > 0 {
                println!(
                    "warning: skipped {} malformed journal line(s)",
                    pq.skipped_journal_lines()
                );
            }
            for task in demo_tasks() {
                match pq.enqueue(task) {
                    Ok(()) => {}
                    Err(rust_queue::persist::PersistError::Queue(
                        rust_queue::QueueError::Duplicate(_, _),
                    )) => {}
                    Err(e) => return Err(e.to_string()),
                }
            }
            println!("queued: {} tasks (durable, dir={dir})", pq.queue().len());
            match command.as_deref() {
                Some("claim") => {
                    let claimed = pq.claim(now, 30).map_err(|e| e.to_string())?;
                    if let Some(claimed) = claimed {
                        println!(
                            "claimed {} (deadline {})",
                            claimed.task.id, claimed.claim_deadline
                        );
                        pq.ack(&claimed.task.id).map_err(|e| e.to_string())?;
                        println!("acked; {} left", pq.queue().len());
                    } else {
                        println!("nothing to claim");
                    }
                }
                Some("status") => {
                    println!(
                        "status: {} queued, {} dead-lettered",
                        pq.queue().len(),
                        pq.queue().dead_len()
                    );
                }
                Some("checkpoint") => {
                    pq.checkpoint().map_err(|e| e.to_string())?;
                    println!("checkpoint written; journal truncated");
                }
                Some(other) => return Err(format!("unknown command: {other}")),
                None => {}
            }
            Ok(())
        }
    }
}

fn claim_in_memory(q: &mut Queue, now: u64) {
    if let Some(claimed) = q.claim(now, 30) {
        println!(
            "claimed {} (deadline {})",
            claimed.task.id, claimed.claim_deadline
        );
        q.ack(&claimed.task.id).expect("ack");
        println!("acked; {} left", q.len());
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("rq: {e}");
            ExitCode::FAILURE
        }
    }
}
