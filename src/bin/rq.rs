//! `rq` — minimal CLI demo for rust-queue.
use rust_queue::{Priority, Queue, Task};
use std::env;

fn main() {
    let args: Vec<String> = env::args().collect();
    let mut q = Queue::new("demo");
    let now = 1_000_000;
    for (i, payload) in ["email-welcome", "resize-image", "send-invoice"]
        .iter()
        .enumerate()
    {
        let task = Task::new(
            format!("task-{i}"),
            "demo",
            serde_json::json!({"job": payload}),
        )
        .with_priority(if i == 2 {
            Priority::High
        } else {
            Priority::Normal
        });
        q.enqueue(task).expect("enqueue");
    }
    println!("queued: {} tasks", q.len());
    if args.get(1).map(|s| s.as_str()) == Some("claim") {
        if let Some(claimed) = q.claim(now, 30) {
            println!(
                "claimed {} (deadline {})",
                claimed.task.id, claimed.claim_deadline
            );
            q.ack(&claimed.task.id).expect("ack");
            println!("acked; {} left", q.len());
        }
    }
}
