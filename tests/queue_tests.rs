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
