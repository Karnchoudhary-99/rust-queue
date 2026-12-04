use rust_queue::{Priority, Queue, Task, TaskState};

fn task(id: &str) -> Task {
    Task::new(id, "q", serde_json::json!({"n": 1}))
}

#[test]
fn enqueue_and_len() {
    let mut q = Queue::new("q");
    assert!(q.is_empty());
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("b")).unwrap();
    assert_eq!(q.len(), 2);
}

#[test]
fn duplicate_id_rejected() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    assert!(q.enqueue(task("a")).is_err());
}

#[test]
fn claim_highest_priority_first() {
    let mut q = Queue::new("q");
    q.enqueue(task("low").with_priority(Priority::Low)).unwrap();
    q.enqueue(task("high").with_priority(Priority::High))
        .unwrap();
    q.enqueue(task("crit").with_priority(Priority::Critical))
        .unwrap();
    let first = q.claim(100, 30).unwrap();
    assert_eq!(first.task.id, "crit");
    let second = q.claim(100, 30).unwrap();
    assert_eq!(second.task.id, "high");
}

#[test]
fn claim_fifo_within_priority() {
    let mut q = Queue::new("q");
    let mut a = task("a");
    a.created_at = 10;
    let mut b = task("b");
    b.created_at = 20;
    q.enqueue(b).unwrap();
    q.enqueue(a).unwrap();
    assert_eq!(q.claim(100, 30).unwrap().task.id, "a");
}

#[test]
fn delayed_task_not_claimable_until_ready() {
    let mut q = Queue::new("q");
    q.enqueue(task("later").with_delay(500)).unwrap();
    assert!(q.claim(100, 30).is_none());
    assert!(q.claim(500, 30).is_some());
}

#[test]
fn ack_removes_task() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    q.ack(&claimed.task.id).unwrap();
    assert!(q.is_empty());
    assert!(q.get("a").is_none());
}

#[test]
fn ack_unclaimed_errors() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    assert!(q.ack("a").is_err());
}

#[test]
fn expired_claim_returns_to_queue() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    let claimed = q.claim(100, 10).unwrap();
    assert_eq!(q.len(), 0);
    // Claim deadline is 110; at 111 the task is claimable again.
    assert!(q.claim(111, 30).is_some());
    assert_eq!(claimed.task.attempts, 1);
}

#[test]
fn fail_retries_with_backoff_then_dead_letters() {
    let mut q = Queue::new("q");
    let t = task("a").with_max_attempts(2);
    q.enqueue(t).unwrap();
    let c1 = q.claim(100, 30).unwrap();
    assert_eq!(q.fail(&c1.task.id, 100, 5).unwrap(), TaskState::Queued);
    assert!(q.claim(100, 30).is_none()); // in backoff until 105
    let c2 = q.claim(105, 30).unwrap();
    assert_eq!(q.fail(&c2.task.id, 105, 5).unwrap(), TaskState::Dead);
    assert_eq!(q.dead_len(), 1);
    assert!(q.is_empty());
}

#[test]
fn task_json_round_trip() {
    let t = task("a").with_priority(Priority::High);
    let s = serde_json::to_string(&t).unwrap();
    let back: Task = serde_json::from_str(&s).unwrap();
    assert_eq!(back.id, "a");
    assert_eq!(back.priority, Priority::High);
}

fn dead_lettered(q: &mut Queue, id: &str, max_attempts: u32) {
    let before = q.dead_len();
    q.enqueue(task(id).with_max_attempts(max_attempts)).unwrap();
    for attempt in 0..max_attempts {
        let now = 100 + u64::from(attempt) * 10;
        let claimed = q.claim(now, 30).unwrap();
        let _ = q.fail(&claimed.task.id, now, 0);
    }
    assert_eq!(q.dead_len(), before + 1);
}

#[test]
fn requeue_dead_restores_task_with_fresh_attempts() {
    let mut q = Queue::new("q");
    dead_lettered(&mut q, "a", 1);
    let back = q.requeue_dead("a").unwrap();
    assert_eq!(back.id, "a");
    assert_eq!(back.state, TaskState::Queued);
    assert_eq!(back.attempts, 0);
    assert_eq!(back.max_attempts, 1);
    assert_eq!(q.dead_len(), 0);
    assert_eq!(q.len(), 1);
    // Claimable again immediately, and failing once dead-letters it again.
    let claimed = q.claim(200, 30).unwrap();
    assert_eq!(claimed.task.id, "a");
    assert_eq!(q.fail(&claimed.task.id, 200, 0).unwrap(), TaskState::Dead);
}

#[test]
fn requeue_dead_unknown_id_errors() {
    let mut q = Queue::new("q");
    assert!(q.requeue_dead("nope").is_err());
}

#[test]
fn requeue_dead_refuses_when_live_task_reused_the_id() {
    let mut q = Queue::new("q");
    dead_lettered(&mut q, "a", 1);
    // A fresh task with the same id is allowed while "a" is dead.
    q.enqueue(task("a")).unwrap();
    assert!(q.requeue_dead("a").is_err());
    // The dead copy is untouched and still listed.
    assert_eq!(q.dead_len(), 1);
    assert_eq!(q.dead_tasks()[0].id, "a");
}

#[test]
fn discard_dead_removes_one_and_errors_on_unknown() {
    let mut q = Queue::new("q");
    dead_lettered(&mut q, "a", 1);
    dead_lettered(&mut q, "b", 1);
    assert_eq!(q.dead_len(), 2);
    let dropped = q.discard_dead("a").unwrap();
    assert_eq!(dropped.id, "a");
    assert_eq!(q.dead_len(), 1);
    assert_eq!(q.dead_tasks()[0].id, "b");
    assert!(q.discard_dead("a").is_err());
    assert!(q.discard_dead("nope").is_err());
}

#[test]
fn purge_dead_keeps_live_tasks() {
    let mut q = Queue::new("q");
    dead_lettered(&mut q, "a", 1);
    q.enqueue(task("live")).unwrap();
    assert_eq!(q.purge_dead(), 1);
    assert_eq!(q.dead_len(), 0);
    assert_eq!(q.len(), 1);
    assert_eq!(q.purge_dead(), 0);
}

#[test]
fn purge_clears_live_claimed_and_dead() {
    let mut q = Queue::new("q");
    dead_lettered(&mut q, "dead", 1);
    q.enqueue(task("queued")).unwrap();
    q.enqueue(task("claimed")).unwrap();
    q.claim(100, 30).unwrap();
    assert_eq!(q.purge(), (2, 1));
    assert!(q.is_empty());
    assert_eq!(q.dead_len(), 0);
    assert_eq!(q.purge(), (0, 0));
}
