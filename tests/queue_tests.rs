use rust_queue::{
    AgingConfig, EnqueueOutcome, Priority, Queue, QueueError, RateLimit, Snapshot, Task, TaskState,
    MAX_CLAIM_EXTENSION_SECS, MAX_STORED_RESULTS,
};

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
fn fail_with_policy_grows_exponential_delay() {
    use rust_queue::RetryPolicy;
    let mut q = Queue::new("q");
    let t = task("a")
        .with_max_attempts(10)
        .with_retry_policy(RetryPolicy::Exponential {
            base_secs: 5,
            factor: 2,
            max_secs: 60,
        });
    q.enqueue(t).unwrap();
    // Attempt 1 fails -> 5s; attempt 2 -> 10s; attempt 3 -> 20s.
    let mut now = 100;
    for expected_delay in [5u64, 10, 20] {
        let claimed = q.claim(now, 30).unwrap();
        assert_eq!(
            q.fail_with_policy(&claimed.task.id, now).unwrap(),
            TaskState::Queued
        );
        assert_eq!(q.get("a").unwrap().not_before, now + expected_delay);
        assert!(q.claim(now, 30).is_none());
        now += expected_delay;
    }
    // Attempt 4 -> 40s; attempt 5 would be 80s but caps at 60s.
    let claimed = q.claim(now, 30).unwrap();
    assert_eq!(
        q.fail_with_policy(&claimed.task.id, now).unwrap(),
        TaskState::Queued
    );
    assert_eq!(q.get("a").unwrap().not_before, now + 40);
    now += 40;
    let claimed = q.claim(now, 30).unwrap();
    assert_eq!(
        q.fail_with_policy(&claimed.task.id, now).unwrap(),
        TaskState::Queued
    );
    assert_eq!(q.get("a").unwrap().not_before, now + 60);
}

#[test]
fn fail_with_policy_uses_default_fixed_five() {
    let mut q = Queue::new("q");
    q.enqueue(task("a").with_max_attempts(2)).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    assert_eq!(
        q.fail_with_policy(&claimed.task.id, 100).unwrap(),
        TaskState::Queued
    );
    assert_eq!(q.get("a").unwrap().not_before, 105);
}

#[test]
fn fail_with_policy_jittered_delay_stays_in_bounds() {
    use rust_queue::RetryPolicy;
    let mut q = Queue::new("q");
    let t = task("a")
        .with_max_attempts(2)
        .with_retry_policy(RetryPolicy::Jittered {
            inner: Box::new(RetryPolicy::Fixed { delay_secs: 100 }),
        });
    q.enqueue(t).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    assert_eq!(
        q.fail_with_policy(&claimed.task.id, 100).unwrap(),
        TaskState::Queued
    );
    let not_before = q.get("a").unwrap().not_before;
    assert!((150..200).contains(&not_before), "got {not_before}");
}

#[test]
fn fail_with_policy_rejects_unknown_and_unclaimed() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    assert!(q.fail_with_policy("missing", 100).is_err());
    assert!(q.fail_with_policy("a", 100).is_err()); // not claimed yet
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

#[test]
fn expire_drops_only_expired_tasks() {
    let mut q = Queue::new("q");
    q.enqueue(task("stale").with_expires_at(100)).unwrap();
    q.enqueue(task("fresh").with_expires_at(500)).unwrap();
    q.enqueue(task("immortal")).unwrap();
    let mut dropped = q.expire(100);
    dropped.sort();
    assert_eq!(dropped, vec!["stale"]);
    assert_eq!(q.len(), 2);
    assert!(q.get("stale").is_none());
    assert!(q.expire(100).is_empty());
    assert_eq!(q.expire(500), vec!["fresh"]);
    assert_eq!(q.len(), 1);
}

#[test]
fn expire_drops_claimed_task_past_its_deadline() {
    let mut q = Queue::new("q");
    q.enqueue(task("a").with_expires_at(100)).unwrap();
    q.claim(50, 300).unwrap();
    assert_eq!(q.expire(100), vec!["a"]);
    assert!(q.ack("a").is_err());
}

#[test]
fn expire_leaves_dead_lettered_tasks_alone() {
    let mut q = Queue::new("q");
    dead_lettered(&mut q, "a", 1);
    // The dead copy keeps its expiry, but expire() must not touch it.
    assert!(q.expire(u64::MAX).is_empty());
    assert_eq!(q.dead_len(), 1);
}

#[test]
fn claim_skips_expired_task_for_fresh_one() {
    let mut q = Queue::new("q");
    q.enqueue(
        task("stale")
            .with_priority(Priority::Critical)
            .with_expires_at(100),
    )
    .unwrap();
    q.enqueue(task("fresh").with_priority(Priority::Low))
        .unwrap();
    let claimed = q.claim(200, 30).unwrap();
    assert_eq!(claimed.task.id, "fresh");
}

#[test]
fn enqueue_many_lands_all_or_none() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    let batch = vec![task("b"), task("c")];
    q.enqueue_many(batch).unwrap();
    assert_eq!(q.len(), 3);
    // One duplicate in the batch rejects the whole batch.
    let bad = vec![task("d"), task("a"), task("e")];
    assert!(q.enqueue_many(bad).is_err());
    assert_eq!(q.len(), 3);
    assert!(q.get("d").is_none());
    assert!(q.get("e").is_none());
    // A duplicate inside the batch itself also rejects it.
    let dup = vec![task("f"), task("f")];
    assert!(q.enqueue_many(dup).is_err());
    assert!(q.get("f").is_none());
}

#[test]
fn claim_many_takes_up_to_count_in_priority_order() {
    let mut q = Queue::new("q");
    q.enqueue(task("low").with_priority(Priority::Low)).unwrap();
    q.enqueue(task("high").with_priority(Priority::High))
        .unwrap();
    q.enqueue(task("mid").with_priority(Priority::Normal))
        .unwrap();
    let claimed = q.claim_many(100, 30, 2);
    assert_eq!(claimed.len(), 2);
    assert_eq!(claimed[0].task.id, "high");
    assert_eq!(claimed[1].task.id, "mid");
    assert_eq!(q.len(), 1);
    // Asking for more than available claims only what is there.
    let rest = q.claim_many(100, 30, 5);
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].task.id, "low");
    assert!(q.claim_many(100, 30, 3).is_empty());
    assert!(q.claim_many(100, 30, 0).is_empty());
}

#[test]
fn dependent_not_claimable_until_dependency_acked() {
    let mut q = Queue::new("q");
    q.enqueue(task("extract")).unwrap();
    q.enqueue(task("transform").with_depends_on(["extract"]))
        .unwrap();
    // The dependent waits even though it is the only other task.
    let first = q.claim(100, 30).unwrap();
    assert_eq!(first.task.id, "extract");
    assert!(q.claim(100, 30).is_none());
    q.ack("extract").unwrap();
    let second = q.claim(100, 30).unwrap();
    assert_eq!(second.task.id, "transform");
}

#[test]
fn priority_does_not_jump_dependency() {
    let mut q = Queue::new("q");
    q.enqueue(task("dep").with_priority(Priority::Low)).unwrap();
    q.enqueue(
        task("main")
            .with_priority(Priority::Critical)
            .with_depends_on(["dep"]),
    )
    .unwrap();
    // Critical priority does not help: the dependency runs first.
    assert_eq!(q.claim(100, 30).unwrap().task.id, "dep");
}

#[test]
fn waiting_len_counts_only_dep_blocked_tasks() {
    let mut q = Queue::new("q");
    q.enqueue(task("extract")).unwrap();
    q.enqueue(task("transform").with_depends_on(["extract"]))
        .unwrap();
    q.enqueue(task("free")).unwrap();
    assert_eq!(q.waiting_len(100), 1);
    assert_eq!(q.len(), 3);
    q.claim(100, 30).unwrap();
    q.ack("extract").unwrap();
    assert_eq!(q.waiting_len(100), 0);
}

#[test]
fn unknown_dependency_rejected() {
    let mut q = Queue::new("q");
    let err = q
        .enqueue(task("child").with_depends_on(["ghost"]))
        .unwrap_err();
    assert!(err.to_string().contains("ghost"));
    assert!(q.is_empty());
}

#[test]
fn dependency_cycle_rejected_in_batch() {
    let mut q = Queue::new("q");
    let cyclic = vec![
        task("a").with_depends_on(["b"]),
        task("b").with_depends_on(["a"]),
    ];
    let err = q.enqueue_many(cyclic).unwrap_err();
    assert!(err.to_string().contains("a -> b -> a"));
    assert!(q.is_empty());
    // A task depending on itself is a cycle too.
    let self_dep = vec![task("solo").with_depends_on(["solo"])];
    assert!(q.enqueue_many(self_dep).is_err());
    assert!(q.is_empty());
}

#[test]
fn batch_chain_enqueues_and_claims_in_order() {
    let mut q = Queue::new("q");
    // Dependencies may point at other tasks in the same batch, so a
    // whole chain lands in one atomic call.
    let chain = vec![
        task("extract"),
        task("transform").with_depends_on(["extract"]),
        task("load").with_depends_on(["transform"]),
    ];
    q.enqueue_many(chain).unwrap();
    assert_eq!(q.waiting_len(100), 2);
    for expected in ["extract", "transform", "load"] {
        let claimed = q.claim(100, 30).unwrap();
        assert_eq!(claimed.task.id, expected);
        q.ack(expected).unwrap();
    }
    assert!(q.is_empty());
}

#[test]
fn dead_dependency_blocks_until_discarded() {
    let mut q = Queue::new("q");
    q.enqueue(task("dep").with_max_attempts(1)).unwrap();
    q.enqueue(task("child").with_depends_on(["dep"])).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    assert_eq!(claimed.task.id, "dep");
    assert_eq!(q.fail("dep", 100, 0).unwrap(), TaskState::Dead);
    // Dead-lettered, not gone: the dependent still waits.
    assert!(q.claim(100, 30).is_none());
    assert_eq!(q.waiting_len(100), 1);
    q.discard_dead("dep").unwrap();
    // Discarding the dead dependency unblocks the dependent.
    assert_eq!(q.claim(100, 30).unwrap().task.id, "child");
}

#[test]
fn dead_dependency_unblocks_when_requeued_and_acked() {
    let mut q = Queue::new("q");
    q.enqueue(task("dep").with_max_attempts(1)).unwrap();
    q.enqueue(task("child").with_depends_on(["dep"])).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    assert_eq!(q.fail(&claimed.task.id, 100, 0).unwrap(), TaskState::Dead);
    assert!(q.claim(100, 30).is_none());
    q.requeue_dead("dep").unwrap();
    assert_eq!(q.claim(100, 30).unwrap().task.id, "dep");
    q.ack("dep").unwrap();
    assert_eq!(q.claim(100, 30).unwrap().task.id, "child");
}

#[test]
fn expired_dependency_unblocks_dependent() {
    let mut q = Queue::new("q");
    q.enqueue(task("dep").with_expires_at(100)).unwrap();
    q.enqueue(task("child").with_depends_on(["dep"])).unwrap();
    assert_eq!(q.waiting_len(50), 1);
    // The dependency itself is claimable before it expires.
    assert_eq!(q.claim(50, 30).unwrap().task.id, "dep");
    // Nobody acks it, so it expires; the sweep drops the stale claim
    // and the dependent unblocks.
    let expired = q.expire(200);
    assert_eq!(expired, vec!["dep".to_string()]);
    assert_eq!(q.claim(200, 30).unwrap().task.id, "child");
}

#[test]
fn idempotent_enqueue_returns_existing_id() {
    let mut q = Queue::new("q");
    let first = task("t1").with_idempotency_key("order-42");
    assert_eq!(
        q.enqueue_idempotent(first).unwrap(),
        EnqueueOutcome::Enqueued
    );
    // Same key, different id and payload: no second task is stored,
    // the producer gets the original id back.
    let retry = Task::new("t2", "q", serde_json::json!({"n": 2})).with_idempotency_key("order-42");
    assert_eq!(
        q.enqueue_idempotent(retry).unwrap(),
        EnqueueOutcome::Duplicate("t1".to_string())
    );
    assert_eq!(q.len(), 1);
    assert!(q.get("t2").is_none());
    assert_eq!(q.get("t1").unwrap().payload, serde_json::json!({"n": 1}));
}

#[test]
fn idempotency_key_released_after_ack() {
    let mut q = Queue::new("q");
    q.enqueue_idempotent(task("t1").with_idempotency_key("order-42"))
        .unwrap();
    let claimed = q.claim(100, 30).unwrap();
    q.ack(&claimed.task.id).unwrap();
    // The original is gone for good, so the key is free again.
    assert_eq!(
        q.enqueue_idempotent(task("t2").with_idempotency_key("order-42"))
            .unwrap(),
        EnqueueOutcome::Enqueued
    );
    assert_eq!(q.len(), 1);
}

#[test]
fn dead_lettered_task_still_holds_key_until_discarded() {
    let mut q = Queue::new("q");
    q.enqueue_idempotent(
        task("t1")
            .with_max_attempts(1)
            .with_idempotency_key("order-42"),
    )
    .unwrap();
    let claimed = q.claim(100, 30).unwrap();
    assert_eq!(q.fail(&claimed.task.id, 100, 0).unwrap(), TaskState::Dead);
    // Dead-lettered is not gone: a retry must not resurrect a second
    // copy while the operator decides requeue vs discard.
    assert_eq!(
        q.enqueue_idempotent(task("t2").with_idempotency_key("order-42"))
            .unwrap(),
        EnqueueOutcome::Duplicate("t1".to_string())
    );
    q.discard_dead("t1").unwrap();
    assert_eq!(
        q.enqueue_idempotent(task("t2").with_idempotency_key("order-42"))
            .unwrap(),
        EnqueueOutcome::Enqueued
    );
}

#[test]
fn expiry_releases_idempotency_key() {
    let mut q = Queue::new("q");
    q.enqueue_idempotent(
        task("t1")
            .with_expires_at(100)
            .with_idempotency_key("order-42"),
    )
    .unwrap();
    assert_eq!(q.expire(200), vec!["t1".to_string()]);
    assert_eq!(
        q.enqueue_idempotent(task("t2").with_idempotency_key("order-42"))
            .unwrap(),
        EnqueueOutcome::Enqueued
    );
}

#[test]
fn keyless_tasks_never_dedupe() {
    let mut q = Queue::new("q");
    assert_eq!(
        q.enqueue_idempotent(task("t1")).unwrap(),
        EnqueueOutcome::Enqueued
    );
    assert_eq!(
        q.enqueue_idempotent(task("t2")).unwrap(),
        EnqueueOutcome::Enqueued
    );
    assert_eq!(q.len(), 2);
}

#[test]
fn duplicate_id_under_different_key_still_rejected() {
    let mut q = Queue::new("q");
    q.enqueue_idempotent(task("t1").with_idempotency_key("k1"))
        .unwrap();
    // Same id, different key: this is an id collision, not a
    // producer retry — it must still be an error.
    assert!(q
        .enqueue_idempotent(task("t1").with_idempotency_key("k2"))
        .is_err());
    assert_eq!(q.len(), 1);
}

#[test]
fn purge_releases_idempotency_keys() {
    let mut q = Queue::new("q");
    q.enqueue_idempotent(task("t1").with_idempotency_key("order-42"))
        .unwrap();
    q.purge();
    assert_eq!(
        q.enqueue_idempotent(task("t2").with_idempotency_key("order-42"))
            .unwrap(),
        EnqueueOutcome::Enqueued
    );
}

#[test]
fn enqueue_rejected_when_queue_at_capacity() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(2));
    assert_eq!(q.max_depth(), Some(2));
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("b")).unwrap();
    let err = q.enqueue(task("c")).unwrap_err();
    assert!(matches!(
        err,
        QueueError::QueueFull { ref queue, limit: 2 } if queue == "q"
    ));
    assert_eq!(q.live_len(), 2);
    assert!(q.get("c").is_none());
}

#[test]
fn claimed_and_delayed_tasks_count_toward_capacity() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(2));
    q.enqueue(task("a")).unwrap();
    // Claimed tasks are still live: one claim does not free a slot.
    let claimed = q.claim(100, 30).unwrap();
    assert_eq!(claimed.task.id, "a");
    q.enqueue(task("b").with_delay(500)).unwrap();
    assert!(q.enqueue(task("c")).is_err());
    // Acking frees a slot; a delayed task still holds one.
    q.ack("a").unwrap();
    q.enqueue(task("c")).unwrap();
    assert_eq!(q.live_len(), 2);
}

#[test]
fn dead_lettered_tasks_do_not_count_toward_capacity() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(1));
    q.enqueue(task("a").with_max_attempts(1)).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    q.fail(&claimed.task.id, 100, 0).unwrap();
    assert_eq!(q.dead_len(), 1);
    // The dead task holds no live slot: a fresh enqueue fits.
    q.enqueue(task("b")).unwrap();
    assert_eq!(q.live_len(), 1);
}

#[test]
fn batch_rejected_whole_when_it_would_exceed_capacity() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(2));
    q.enqueue(task("a")).unwrap();
    assert!(q.enqueue_many(vec![task("b"), task("c")]).is_err());
    assert_eq!(q.live_len(), 1);
    assert!(q.get("b").is_none());
    assert!(q.get("c").is_none());
    // A batch that fits exactly lands.
    q.enqueue_many(vec![task("b")]).unwrap();
    assert_eq!(q.live_len(), 2);
}

#[test]
fn lowering_cap_below_live_count_blocks_new_enqueues_only() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("b")).unwrap();
    q.set_max_depth(Some(1));
    assert!(q.enqueue(task("c")).is_err());
    // Existing work is untouched: claims and acks still work.
    assert_eq!(q.claim(100, 30).unwrap().task.id, "a");
    q.ack("a").unwrap();
    assert_eq!(q.live_len(), 1);
    // Still at the cap (1 live of 1): no room yet.
    assert!(q.enqueue(task("c")).is_err());
    assert_eq!(q.claim(100, 30).unwrap().task.id, "b");
    q.ack("b").unwrap();
    q.enqueue(task("c")).unwrap();
}

#[test]
fn clearing_cap_allows_enqueues_again() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(1));
    q.enqueue(task("a")).unwrap();
    assert!(q.enqueue(task("b")).is_err());
    q.set_max_depth(None);
    assert_eq!(q.max_depth(), None);
    q.enqueue(task("b")).unwrap();
    assert_eq!(q.live_len(), 2);
}

#[test]
fn zero_cap_rejects_every_enqueue() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(0));
    assert!(q.enqueue(task("a")).is_err());
    assert!(q.is_empty());
}

#[test]
fn duplicate_id_error_wins_over_capacity() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(1));
    q.enqueue(task("a")).unwrap();
    // Same id again: a caller bug, reported as a duplicate — not
    // as backpressure.
    let err = q.enqueue(task("a")).unwrap_err();
    assert!(matches!(err, QueueError::Duplicate(_, _)));
}

#[test]
fn idempotent_duplicate_reported_even_when_queue_full() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(1));
    q.enqueue_idempotent(task("a").with_idempotency_key("order-42"))
        .unwrap();
    // A producer retry under the same key must not fail just
    // because the queue filled up after the first enqueue.
    assert_eq!(
        q.enqueue_idempotent(task("a2").with_idempotency_key("order-42"))
            .unwrap(),
        EnqueueOutcome::Duplicate("a".to_string())
    );
    // ...but a *new* key under the same cap is still rejected.
    assert!(matches!(
        q.enqueue_idempotent(task("b").with_idempotency_key("order-43"))
            .unwrap_err(),
        QueueError::QueueFull { .. }
    ));
}

#[test]
fn requeue_dead_rejected_when_queue_full() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(1));
    q.enqueue(task("a").with_max_attempts(1)).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    q.fail(&claimed.task.id, 100, 0).unwrap();
    assert_eq!(q.dead_len(), 1);
    // A live task took the freed slot, so the dead task cannot come back.
    q.enqueue(task("b")).unwrap();
    assert!(matches!(
        q.requeue_dead("a").unwrap_err(),
        QueueError::QueueFull { .. }
    ));
    assert_eq!(q.dead_len(), 1);
    // Once the live task is done, the requeue fits again.
    let claimed = q.claim(100, 30).unwrap();
    q.ack(&claimed.task.id).unwrap();
    q.requeue_dead("a").unwrap();
    assert_eq!(q.live_len(), 1);
}

#[test]
fn aging_off_by_default_strict_priority() {
    let mut q = Queue::new("q");
    let mut old_low = task("old-low").with_priority(Priority::Low);
    old_low.created_at = 0;
    q.enqueue(old_low).unwrap();
    q.enqueue(task("fresh-high").with_priority(Priority::High))
        .unwrap();
    // No aging config: the old low-priority task waits, however long.
    let claimed = q.claim(10_000, 30).unwrap();
    assert_eq!(claimed.task.id, "fresh-high");
    assert_eq!(claimed.effective_priority, Priority::High);
}

#[test]
fn aged_low_priority_outranks_fresh_high() {
    let mut q = Queue::new("q");
    q.set_aging(AgingConfig::new(60, 2)).unwrap();
    let mut old_low = task("old-low").with_priority(Priority::Low);
    old_low.created_at = 0;
    q.enqueue(old_low).unwrap();
    let mut fresh_high = task("fresh-high").with_priority(Priority::High);
    fresh_high.created_at = 1000;
    q.enqueue(fresh_high).unwrap();
    // At now=1000 the old task waited 1000s: 16 intervals, capped at
    // 2 boosts, so Low -> High — tied with the fresh High task, and
    // the older creation time wins the FIFO tie-break.
    let claimed = q.claim(1000, 30).unwrap();
    assert_eq!(claimed.task.id, "old-low");
    assert_eq!(claimed.effective_priority, Priority::High);
    assert_eq!(claimed.task.priority, Priority::Low);
    let second = q.claim(1000, 30).unwrap();
    assert_eq!(second.task.id, "fresh-high");
}

#[test]
fn aging_caps_at_critical_and_fifo_breaks_the_tie() {
    let mut q = Queue::new("q");
    q.set_aging(AgingConfig::new(60, 3)).unwrap();
    let mut old_low = task("old-low").with_priority(Priority::Low);
    old_low.created_at = 0;
    q.enqueue(old_low).unwrap();
    let mut fresh_crit = task("fresh-crit").with_priority(Priority::Critical);
    fresh_crit.created_at = 1000;
    q.enqueue(fresh_crit).unwrap();
    // Low + 3 boosts would overshoot Critical; the ladder tops out,
    // so both are Critical at claim time and the older task wins.
    let claimed = q.claim(1000, 30).unwrap();
    assert_eq!(claimed.task.id, "old-low");
    assert_eq!(claimed.effective_priority, Priority::Critical);
}

#[test]
fn aging_does_not_lift_delayed_tasks() {
    let mut q = Queue::new("q");
    q.set_aging(AgingConfig::new(60, 3)).unwrap();
    let mut delayed_low = task("delayed-low").with_priority(Priority::Low);
    delayed_low.created_at = 0;
    delayed_low.not_before = 2000;
    q.enqueue(delayed_low).unwrap();
    q.enqueue(task("ready-high").with_priority(Priority::High))
        .unwrap();
    // However old the delayed task is, it is not claimable yet.
    let claimed = q.claim(1000, 30).unwrap();
    assert_eq!(claimed.task.id, "ready-high");
    // Once its delay passes it is claimable — boosted to Critical.
    let claimed = q.claim(2000, 30).unwrap();
    assert_eq!(claimed.task.id, "delayed-low");
    assert_eq!(claimed.effective_priority, Priority::Critical);
}

#[test]
fn aging_counts_from_enqueue_time_not_config_time() {
    let mut q = Queue::new("q");
    let mut old = task("old").with_priority(Priority::Low);
    old.created_at = 0;
    q.enqueue(old).unwrap();
    // The config is only set at now=500, but the wait is measured
    // from enqueue: 600s at a 100s interval is 6 steps, capped at 3.
    q.set_aging(AgingConfig::new(100, 3)).unwrap();
    assert_eq!(
        q.effective_priority(q.get("old").unwrap(), 600),
        Priority::Critical
    );
}

#[test]
fn set_aging_rejects_zero_interval_and_clearing_turns_it_off() {
    let mut q = Queue::new("q");
    assert!(matches!(
        q.set_aging(Some(AgingConfig {
            boost_every_secs: 0,
            max_boosts: 2
        }))
        .unwrap_err(),
        QueueError::InvalidAging(_)
    ));
    assert_eq!(q.aging(), None);
    q.set_aging(AgingConfig::new(60, 1)).unwrap();
    assert!(q.aging().is_some());
    q.set_aging(None).unwrap();
    assert_eq!(q.aging(), None);
    let mut old = task("old").with_priority(Priority::Low);
    old.created_at = 0;
    q.enqueue(old).unwrap();
    assert_eq!(
        q.effective_priority(q.get("old").unwrap(), 10_000),
        Priority::Low
    );
}

#[test]
fn claim_many_respects_effective_priority() {
    let mut q = Queue::new("q");
    q.set_aging(AgingConfig::new(60, 2)).unwrap();
    let mut old_low = task("old-low").with_priority(Priority::Low);
    old_low.created_at = 0;
    q.enqueue(old_low).unwrap();
    let mut mid = task("mid").with_priority(Priority::Normal);
    mid.created_at = 900;
    q.enqueue(mid).unwrap();
    let mut fresh_high = task("fresh-high").with_priority(Priority::High);
    fresh_high.created_at = 1000;
    q.enqueue(fresh_high).unwrap();
    // Effective priorities at now=1000: old-low High (Low + 2
    // boosts), mid High (Normal + 1), fresh-high High (no wait).
    // All three tie at High; FIFO by created_at decides: old-low
    // (0), mid (900), fresh-high (1000).
    let claimed = q.claim_many(1000, 30, 3);
    let ids: Vec<&str> = claimed.iter().map(|c| c.task.id.as_str()).collect();
    assert_eq!(ids, vec!["old-low", "mid", "fresh-high"]);
}

#[test]
fn ack_with_result_stores_result_with_attempts_and_time() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    let claimed = q.claim(1000, 30).unwrap();
    assert_eq!(claimed.task.attempts, 1);
    q.ack_with_result("a", Some(serde_json::json!({"rows": 42})), 1000)
        .unwrap();
    assert_eq!(q.results_len(), 1);
    let stored = q.result("a").expect("result stored");
    assert_eq!(stored.id, "a");
    assert_eq!(stored.queue, "q");
    assert_eq!(stored.result, serde_json::json!({"rows": 42}));
    assert_eq!(stored.finished_at, 1000);
    assert_eq!(stored.attempts, 1);
    assert!(q.get("a").is_none());
}

#[test]
fn ack_without_result_stores_nothing() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.claim(1000, 30).unwrap();
    q.ack("a").unwrap();
    assert_eq!(q.results_len(), 0);
    assert!(q.result("a").is_none());
}

#[test]
fn ack_with_result_rejects_unclaimed_and_unknown() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    assert!(matches!(
        q.ack_with_result("a", Some(serde_json::json!(1)), 1000),
        Err(QueueError::NotClaimed(_))
    ));
    assert!(matches!(
        q.ack_with_result("nope", Some(serde_json::json!(1)), 1000),
        Err(QueueError::NotFound(_))
    ));
    assert!(q.result("nope").is_none());
}

#[test]
fn results_evict_oldest_past_the_cap() {
    let mut q = Queue::new("q");
    for i in 0..=MAX_STORED_RESULTS {
        let id = format!("t{i}");
        q.enqueue(task(&id)).unwrap();
        q.claim(1000, 30).unwrap();
        q.ack_with_result(&id, Some(serde_json::json!({"i": i})), 1000)
            .unwrap();
    }
    assert_eq!(q.results_len(), MAX_STORED_RESULTS);
    // The first stored result (t0) was evicted by the 101st.
    assert!(q.result("t0").is_none());
    let newest = q
        .result(&format!("t{MAX_STORED_RESULTS}"))
        .expect("newest kept");
    assert_eq!(newest.result, serde_json::json!({"i": MAX_STORED_RESULTS}));
    // Stored results come back oldest first, in insertion order.
    let ordered = q.stored_results();
    assert_eq!(ordered.len(), MAX_STORED_RESULTS);
    assert_eq!(ordered[0].id, "t1");
    assert_eq!(
        ordered[MAX_STORED_RESULTS - 1].id,
        format!("t{MAX_STORED_RESULTS}")
    );
}

#[test]
fn purge_drops_stored_results_too() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.claim(1000, 30).unwrap();
    q.ack_with_result("a", Some(serde_json::json!(true)), 1000)
        .unwrap();
    q.enqueue(task("b")).unwrap();
    let (live, dead) = q.purge();
    assert_eq!((live, dead), (1, 0));
    assert_eq!(q.results_len(), 0);
    assert!(q.result("a").is_none());
    assert!(q.stored_results().is_empty());
}

#[test]
fn re_enqueueing_an_id_drops_the_old_result() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.claim(1000, 30).unwrap();
    q.ack_with_result("a", Some(serde_json::json!({"run": 1})), 1000)
        .unwrap();
    assert!(q.result("a").is_some());
    // The id is reusable once the old task is acked — but the new
    // task has not finished yet, so polling must see null, never
    // the previous run's result.
    q.enqueue(task("a")).unwrap();
    assert!(q.result("a").is_none());
    assert_eq!(q.results_len(), 0);
    assert!(q.stored_results().is_empty());
    q.claim(1000, 30).unwrap();
    q.ack_with_result("a", Some(serde_json::json!({"run": 2})), 1001)
        .unwrap();
    assert_eq!(q.result("a").unwrap().result, serde_json::json!({"run": 2}));
}

#[test]
fn extend_claim_moves_deadline_from_now() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    let claimed = q.claim(1000, 30).unwrap();
    assert_eq!(claimed.claim_deadline, 1030);
    // 10s into the work, renew for 60s: the new deadline is measured
    // from now, not stacked on the old one.
    let deadline = q.extend_claim("a", 1010, 60).unwrap();
    assert_eq!(deadline, 1070);
    assert_eq!(q.get("a").unwrap().claim_deadline, 1070);
    // A second extension re-anchors again instead of stacking.
    assert_eq!(q.extend_claim("a", 1020, 60).unwrap(), 1080);
}

#[test]
fn extend_claim_rejects_bad_extensions() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.claim(1000, 30).unwrap();
    assert!(matches!(
        q.extend_claim("a", 1005, 0),
        Err(QueueError::InvalidExtension(_))
    ));
    assert!(matches!(
        q.extend_claim("a", 1005, MAX_CLAIM_EXTENSION_SECS + 1),
        Err(QueueError::InvalidExtension(_))
    ));
    // The max is accepted.
    assert_eq!(
        q.extend_claim("a", 1005, MAX_CLAIM_EXTENSION_SECS).unwrap(),
        1005 + MAX_CLAIM_EXTENSION_SECS
    );
}

#[test]
fn extend_claim_requires_a_live_claim() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("b")).unwrap();
    // Unknown id.
    assert!(matches!(
        q.extend_claim("nope", 1000, 30),
        Err(QueueError::NotFound(_))
    ));
    // Queued, never claimed.
    assert!(matches!(
        q.extend_claim("a", 1000, 30),
        Err(QueueError::NotClaimed(_))
    ));
    // Claimed, then acked.
    q.claim(1000, 30).unwrap();
    q.ack("a").unwrap();
    assert!(matches!(
        q.extend_claim("a", 1000, 30),
        Err(QueueError::NotFound(_))
    ));
    // Claimed, then lapsed: the lease is gone, so the old holder
    // cannot resurrect it — another worker may already hold it.
    let claimed = q.claim(1000, 30).unwrap();
    assert_eq!(claimed.task.id, "b");
    assert!(matches!(
        q.extend_claim("b", 1030, 30),
        Err(QueueError::NotClaimed(_))
    ));
    assert!(matches!(
        q.extend_claim("b", 2000, 30),
        Err(QueueError::NotClaimed(_))
    ));
}

#[test]
fn extend_claim_keeps_task_from_being_reclaimed() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("b")).unwrap();
    q.claim(1000, 30).unwrap();
    // Without an extension, "a" would be claimable again at 1030.
    // Extend at 1020 for 60s: a claim at 1050 must take "b", not "a".
    q.extend_claim("a", 1020, 60).unwrap();
    let next = q.claim(1050, 30).unwrap();
    assert_eq!(next.task.id, "b");
    // And at 1081 the extended lease has lapsed, so "a" is back.
    let again = q.claim(1081, 30).unwrap();
    assert_eq!(again.task.id, "a");
}

#[test]
fn paused_queue_hands_out_nothing_but_still_takes_enqueues() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.set_paused(true);
    assert!(q.is_paused());
    assert!(q.claim(1000, 30).is_none());
    assert!(q.claim_many(1000, 30, 5).is_empty());
    assert!(q.next_claimable(1000).is_none());
    // Producers keep submitting while paused: the work waits.
    q.enqueue(task("b")).unwrap();
    assert_eq!(q.len(), 2);
}

#[test]
fn in_flight_work_can_finish_while_paused() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("b")).unwrap();
    let first = q.claim(1000, 30).unwrap();
    let second = q.claim(1000, 30).unwrap();
    q.set_paused(true);
    // Both claimed tasks can still finish: ack one, fail the other.
    // A pause never strands in-flight work.
    q.ack(&first.task.id).unwrap();
    assert_eq!(q.fail(&second.task.id, 1000, 0).unwrap(), TaskState::Queued);
    // The failed task retries — but only once the queue resumes.
    assert!(q.claim(1000, 30).is_none());
    q.set_paused(false);
    assert!(q.claim(1000, 30).is_some());
}

#[test]
fn claimed_task_can_fail_while_paused() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    let claimed = q.claim(1000, 30).unwrap();
    q.set_paused(true);
    // A claimed task's lease can still be extended while paused,
    // so a worker mid-task is not cut off by the pause.
    let deadline = q.extend_claim(&claimed.task.id, 1010, 60).unwrap();
    assert_eq!(deadline, 1070);
    q.ack(&claimed.task.id).unwrap();
}

#[test]
fn resume_makes_queued_tasks_claimable_again() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.set_paused(true);
    assert!(q.claim(1000, 30).is_none());
    q.set_paused(false);
    assert!(!q.is_paused());
    let claimed = q.claim(1000, 30).unwrap();
    assert_eq!(claimed.task.id, "a");
    // Pausing an already-paused queue (or resuming a running one)
    // is a harmless no-op.
    q.set_paused(true);
    q.set_paused(true);
    assert!(q.is_paused());
    q.set_paused(false);
    q.set_paused(false);
    assert!(!q.is_paused());
}

#[test]
fn ack_many_acks_good_ids_and_reports_bad_ones() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("b")).unwrap();
    q.enqueue(task("c")).unwrap();
    q.claim(1000, 30).unwrap();
    q.claim(1000, 30).unwrap();
    // "c" is still queued (not claimed), "nope" never existed.
    let (acked, errors) = q.ack_many(
        &["a".to_string(), "c".to_string(), "nope".to_string()],
        1000,
    );
    assert_eq!(acked, vec!["a".to_string()]);
    assert_eq!(errors.len(), 2);
    assert!(errors[0].1.contains("not claimed"));
    assert!(errors[1].1.contains("not found"));
    // len counts queued tasks only: "c" is queued, "b" is claimed.
    assert_eq!(q.len(), 1);
    assert_eq!(q.get("b").unwrap().state, TaskState::Claimed);
}

#[test]
fn ack_many_duplicate_id_acks_once_and_errors_once() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.claim(1000, 30).unwrap();
    let (acked, errors) = q.ack_many(&["a".to_string(), "a".to_string()], 1000);
    assert_eq!(acked, vec!["a".to_string()]);
    assert_eq!(errors.len(), 1);
    assert!(errors[0].1.contains("not found"));
}

#[test]
fn fail_many_mixes_retries_and_dead_letters() {
    let mut q = Queue::new("q");
    q.enqueue(task("flaky")).unwrap();
    q.enqueue(task("doomed").with_max_attempts(1)).unwrap();
    q.claim(1000, 30).unwrap();
    q.claim(1000, 30).unwrap();
    let (failed, errors) = q.fail_many(
        &[
            "flaky".to_string(),
            "doomed".to_string(),
            "nope".to_string(),
        ],
        1000,
    );
    assert_eq!(errors.len(), 1);
    assert_eq!(failed.len(), 2);
    let flaky = failed.iter().find(|(id, _)| id == "flaky").unwrap();
    assert_eq!(flaky.1, TaskState::Queued);
    let doomed = failed.iter().find(|(id, _)| id == "doomed").unwrap();
    assert_eq!(doomed.1, TaskState::Dead);
    assert_eq!(q.dead_len(), 1);
}

#[test]
fn list_tasks_returns_all_oldest_first() {
    let mut q = Queue::new("q");
    let mut a = task("a");
    a.created_at = 30;
    let mut b = task("b");
    b.created_at = 10;
    let mut c = task("c");
    c.created_at = 20;
    q.enqueue(a).unwrap();
    q.enqueue(b).unwrap();
    q.enqueue(c).unwrap();
    let (page, total) = q.list_tasks(None, None, 10, 0);
    assert_eq!(total, 3);
    assert_eq!(
        page.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        vec!["b", "c", "a"]
    );
}

#[test]
fn list_tasks_filters_by_state() {
    let mut q = Queue::new("q");
    let mut queued = task("queued");
    queued.created_at = 20;
    q.enqueue(queued).unwrap();
    let mut claimed = task("claimed");
    claimed.created_at = 10;
    q.enqueue(claimed).unwrap();
    q.claim(100, 30).unwrap();
    dead_lettered(&mut q, "dead", 1);
    let (_, total) = q.list_tasks(None, None, 10, 0);
    assert_eq!(total, 3);
    let (page, total) = q.list_tasks(Some(TaskState::Queued), None, 10, 0);
    assert_eq!(total, 1);
    assert_eq!(page[0].id, "queued");
    let (page, total) = q.list_tasks(Some(TaskState::Claimed), None, 10, 0);
    assert_eq!(total, 1);
    assert_eq!(page[0].id, "claimed");
    let (page, total) = q.list_tasks(Some(TaskState::Dead), None, 10, 0);
    assert_eq!(total, 1);
    assert_eq!(page[0].id, "dead");
    // Acked tasks leave the queue, so a Done filter never matches.
    let (_, total) = q.list_tasks(Some(TaskState::Done), None, 10, 0);
    assert_eq!(total, 0);
}

#[test]
fn list_tasks_paginates() {
    let mut q = Queue::new("q");
    for i in 0..5 {
        let mut t = task(&format!("t{i}"));
        t.created_at = 10 + i as u64;
        q.enqueue(t).unwrap();
    }
    let (page, total) = q.list_tasks(None, None, 2, 0);
    assert_eq!(total, 5);
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].id, "t0");
    assert_eq!(page[1].id, "t1");
    let (page, total) = q.list_tasks(None, None, 2, 2);
    assert_eq!(total, 5);
    assert_eq!(
        page.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        vec!["t2", "t3"]
    );
    let (page, _) = q.list_tasks(None, None, 2, 4);
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].id, "t4");
    let (page, total) = q.list_tasks(None, None, 2, 5);
    assert_eq!(total, 5);
    assert!(page.is_empty());
}

#[test]
fn get_task_finds_live_and_dead_but_not_acked() {
    let mut q = Queue::new("q");
    q.enqueue(task("live")).unwrap();
    dead_lettered(&mut q, "dead", 1);
    q.enqueue(task("done")).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    // The claim above takes the oldest ready task; make sure the
    // acked one is "done" by claiming it explicitly if needed.
    if claimed.task.id != "done" {
        q.ack(&claimed.task.id).unwrap();
        let claimed = q.claim(100, 30).unwrap();
        assert_eq!(claimed.task.id, "done");
        q.ack(&claimed.task.id).unwrap();
    } else {
        q.ack(&claimed.task.id).unwrap();
    }
    let live = q.get_task("live").expect("live task found");
    assert_eq!(live.state, TaskState::Queued);
    let dead = q.get_task("dead").expect("dead task found");
    assert_eq!(dead.state, TaskState::Dead);
    assert!(q.get_task("done").is_none(), "acked tasks leave the queue");
    assert!(q.get_task("nope").is_none());
}

#[test]
fn stats_count_lifetime_totals_and_live_depth() {
    let mut q = Queue::new("q");
    let mut a = task("a");
    a.created_at = 100;
    let mut b = task("b");
    b.created_at = 110;
    let mut c = task("c");
    c.created_at = 120;
    q.enqueue(a).unwrap();
    q.enqueue(b).unwrap();
    q.enqueue(c).unwrap();
    // "a" is claimed at 200 (waited 100s) and acked at 215 (15s of work).
    let claimed = q.claim(200, 30).unwrap();
    assert_eq!(claimed.task.id, "a");
    q.ack_with_result(&claimed.task.id, None, 215).unwrap();
    // "b" is claimed at 220 (waited 110s) and fails into a retry.
    let claimed = q.claim(220, 30).unwrap();
    assert_eq!(claimed.task.id, "b");
    q.fail(&claimed.task.id, 225, 5).unwrap();

    let stats = q.stats(230);
    assert_eq!(stats.queue, "q");
    // Ready: "c" only — "b" is delayed until 230 (not_before 230 is
    // claimable at 230, so it counts as queued here, not delayed).
    assert_eq!((stats.queued, stats.claimed, stats.delayed), (2, 0, 0));
    assert_eq!(stats.dead, 0);
    assert_eq!(stats.total_enqueued, 3);
    assert_eq!(stats.total_claimed, 2);
    assert_eq!(stats.total_acked, 1);
    assert_eq!(stats.total_failed, 1);
    assert_eq!(stats.total_dead_lettered, 0);
    assert_eq!(stats.total_expired, 0);
    // Two first claims: waits 100 and 110.
    assert_eq!(stats.wait.count, 2);
    assert_eq!((stats.wait.min_secs, stats.wait.max_secs), (100, 110));
    assert_eq!(stats.wait.mean_secs(), 105.0);
    // One ack: 15s of processing.
    assert_eq!(stats.processing.count, 1);
    assert_eq!(stats.processing.mean_secs(), 15.0);
    // Oldest queued is "b" (created 110) at 230: 120s.
    assert_eq!(stats.oldest_queued_age_secs, Some(120));
    assert_eq!(stats.oldest_claimed_age_secs, None);
}

#[test]
fn stats_wait_samples_only_the_first_claim() {
    let mut q = Queue::new("q");
    let mut a = task("a");
    a.created_at = 100;
    q.enqueue(a).unwrap();
    // First claim at 200 (wait 100), lease lapses, re-claim at 250.
    let claimed = q.claim(200, 30).unwrap();
    assert_eq!(claimed.task.id, "a");
    // At 240 the claim has lapsed (deadline 230); the next claim
    // re-claims the same task — attempts is now 2, no new sample.
    let claimed = q.claim(240, 30).unwrap();
    assert_eq!(claimed.task.id, "a");
    assert_eq!(claimed.task.attempts, 2);
    let stats = q.stats(240);
    assert_eq!(stats.wait.count, 1);
    assert_eq!(stats.wait.mean_secs(), 100.0);
    assert_eq!(stats.total_claimed, 2);
}

#[test]
fn stats_processing_sample_comes_from_the_ack_clock() {
    let mut q = Queue::new("q");
    let mut a = task("a");
    a.created_at = 100;
    q.enqueue(a).unwrap();
    let claimed = q.claim(200, 30).unwrap();
    // The plain `ack` path carries no clock (now = 0): it acks but
    // records no processing sample rather than a bogus zero.
    q.ack(&claimed.task.id).unwrap();
    assert_eq!(q.stats(210).processing.count, 0);
    assert_eq!(q.stats(210).total_acked, 1);

    // The same task id re-enqueued, claimed, and acked with a clock.
    let mut b = task("a");
    b.created_at = 300;
    q.enqueue(b).unwrap();
    let claimed = q.claim(310, 30).unwrap();
    q.ack_with_result(&claimed.task.id, None, 325).unwrap();
    let stats = q.stats(330);
    assert_eq!(stats.processing.count, 1);
    assert_eq!(stats.processing.mean_secs(), 15.0);
}

#[test]
fn stats_batch_ack_records_processing_time_too() {
    let mut q = Queue::new("q");
    let mut a = task("a");
    a.created_at = 100;
    let mut b = task("b");
    b.created_at = 100;
    q.enqueue(a).unwrap();
    q.enqueue(b).unwrap();
    q.claim(200, 30).unwrap();
    q.claim(200, 30).unwrap();
    let (acked, errors) = q.ack_many(&["a".to_string(), "b".to_string()], 215);
    assert!(errors.is_empty());
    assert_eq!(acked.len(), 2);
    let stats = q.stats(220);
    assert_eq!(stats.processing.count, 2);
    assert_eq!(stats.processing.mean_secs(), 15.0);
    assert_eq!(stats.total_acked, 2);
}

#[test]
fn stats_dead_letter_and_expiry_totals() {
    let mut q = Queue::new("q");
    q.enqueue(task("doomed").with_max_attempts(1)).unwrap();
    let mut stale = task("stale");
    stale.created_at = 100;
    q.enqueue(stale.with_expires_at(150)).unwrap();
    let claimed = q.claim(200, 30).unwrap();
    // "stale" is expired, so the claim takes "doomed".
    assert_eq!(claimed.task.id, "doomed");
    q.fail(&claimed.task.id, 200, 0).unwrap();
    assert_eq!(q.dead_len(), 1);
    let expired = q.expire(200);
    assert_eq!(expired, vec!["stale".to_string()]);

    let stats = q.stats(200);
    assert_eq!(stats.total_failed, 1);
    assert_eq!(stats.total_dead_lettered, 1);
    assert_eq!(stats.total_expired, 1);
    assert_eq!(stats.dead, 1);
}

#[test]
fn stats_requeue_dead_counts_as_an_enqueue_and_purge_keeps_totals() {
    let mut q = Queue::new("q");
    q.enqueue(task("doomed").with_max_attempts(1)).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    q.fail(&claimed.task.id, 100, 0).unwrap();
    assert_eq!(q.stats(100).total_enqueued, 1);
    q.requeue_dead("doomed").unwrap();
    // The requeue is another entry into the live queue.
    assert_eq!(q.stats(100).total_enqueued, 2);
    let (live, dead) = q.purge();
    assert_eq!((live, dead), (1, 0));
    // Totals are history since load, not live depth: the purge
    // does not rewrite them.
    let stats = q.stats(100);
    assert_eq!(stats.total_enqueued, 2);
    assert_eq!(stats.total_dead_lettered, 1);
    assert_eq!((stats.queued, stats.dead), (0, 0));
}

#[test]
fn stats_oldest_claimed_age_uses_the_claim_start() {
    let mut q = Queue::new("q");
    let mut a = task("a");
    a.created_at = 100;
    let mut b = task("b");
    b.created_at = 100;
    q.enqueue(a).unwrap();
    q.enqueue(b).unwrap();
    q.claim(200, 30).unwrap();
    q.claim(210, 30).unwrap();
    let stats = q.stats(230);
    // Oldest claim started at 200: 30s held at 230.
    assert_eq!(stats.oldest_claimed_age_secs, Some(30));
    assert_eq!(stats.claimed, 2);
}

#[test]
fn stats_delayed_and_waiting_split_out_of_queued() {
    let mut q = Queue::new("q");
    let mut ready = task("ready");
    ready.created_at = 100;
    let mut delayed = task("delayed");
    delayed.created_at = 100;
    delayed.not_before = 500;
    let mut blocker = task("blocker");
    blocker.created_at = 100;
    let mut waiting = task("waiting");
    waiting.created_at = 100;
    waiting.depends_on = vec!["blocker".to_string()];
    q.enqueue(ready).unwrap();
    q.enqueue(delayed).unwrap();
    q.enqueue(blocker).unwrap();
    q.enqueue(waiting).unwrap();
    let stats = q.stats(200);
    // Ready: "ready" + "blocker" (a task with no deps of its own);
    // delayed: 1; waiting: 1.
    assert_eq!(stats.queued, 2);
    assert_eq!(stats.delayed, 1);
    assert_eq!(stats.waiting, 1);
    // Oldest queued age counts every Queued task, delayed included:
    // all were created at 100, so 100s at 200.
    assert_eq!(stats.oldest_queued_age_secs, Some(100));
}

#[test]
fn stats_idempotent_duplicate_does_not_count_as_enqueue() {
    let mut q = Queue::new("q");
    let first = task("a").with_idempotency_key("order-42");
    assert_eq!(
        q.enqueue_idempotent(first).unwrap(),
        EnqueueOutcome::Enqueued
    );
    let retry = task("b").with_idempotency_key("order-42");
    assert_eq!(
        q.enqueue_idempotent(retry).unwrap(),
        EnqueueOutcome::Duplicate("a".to_string())
    );
    assert_eq!(q.stats(100).total_enqueued, 1);
}

fn rated_task(id: &str, created_at: u64) -> Task {
    let mut t = task(id);
    t.created_at = created_at;
    t
}

#[test]
fn rate_limit_off_by_default() {
    let mut q = Queue::new("q");
    assert_eq!(q.rate_limit(), None);
    for i in 0..100 {
        q.enqueue(rated_task(&format!("t{i}"), 1000)).unwrap();
    }
    assert_eq!(q.len(), 100);
}

#[test]
fn rate_limit_admits_burst_then_rejects() {
    let mut q = Queue::new("q");
    q.set_rate_limit(RateLimit::new(1.0, 3)).unwrap();
    assert_eq!(q.rate_limit(), RateLimit::new(1.0, 3));
    for i in 0..3 {
        q.enqueue(rated_task(&format!("t{i}"), 1000)).unwrap();
    }
    // Burst spent at t=1000: the fourth enqueue at the same instant
    // is rejected with the rate error, and stores nothing.
    let err = q.enqueue(rated_task("t3", 1000)).unwrap_err();
    assert!(matches!(err, QueueError::RateLimited { .. }));
    assert_eq!(err.to_string(), "queue q is rate-limited (1/s)");
    assert_eq!(q.len(), 3);
}

#[test]
fn rate_limit_refills_over_time() {
    let mut q = Queue::new("q");
    q.set_rate_limit(RateLimit::new(1.0, 2)).unwrap();
    q.enqueue(rated_task("a", 1000)).unwrap();
    q.enqueue(rated_task("b", 1000)).unwrap();
    assert!(q.enqueue(rated_task("c", 1000)).is_err());
    // 1/s: one token back after 1s, two after 2s.
    q.enqueue(rated_task("c", 1001)).unwrap();
    assert!(q.enqueue(rated_task("d", 1001)).is_err());
    q.enqueue(rated_task("d", 1002)).unwrap();
    assert!(q.enqueue(rated_task("e", 1002)).is_err());
}

#[test]
fn rate_limit_batch_is_atomic() {
    let mut q = Queue::new("q");
    q.set_rate_limit(RateLimit::new(1.0, 3)).unwrap();
    // A batch of 4 needs 4 tokens; the burst is 3 — the whole batch
    // is rejected and nothing lands, even though 3 would have fit.
    let batch: Vec<Task> = (0..4).map(|i| rated_task(&format!("t{i}"), 1000)).collect();
    assert!(q.enqueue_many(batch).is_err());
    assert_eq!(q.len(), 0);
    // A batch of exactly the burst lands whole.
    let batch: Vec<Task> = (0..3).map(|i| rated_task(&format!("t{i}"), 1000)).collect();
    q.enqueue_many(batch).unwrap();
    assert_eq!(q.len(), 3);
}

#[test]
fn rate_limit_invalid_config_rejected_and_unchanged() {
    let mut q = Queue::new("q");
    q.set_rate_limit(RateLimit::new(5.0, 2)).unwrap();
    // Configs decoded from the wire bypass RateLimit::new, so the
    // queue must validate the fields itself.
    let bad = RateLimit {
        rate_per_sec: 0.0,
        burst: 2,
    };
    let err = q.set_rate_limit(Some(bad)).unwrap_err();
    assert!(matches!(err, QueueError::InvalidRateLimit(_)));
    // The rejected set left the old limit in place.
    assert_eq!(q.rate_limit(), RateLimit::new(5.0, 2));
    // Clearing reopens the queue immediately.
    q.set_rate_limit(None).unwrap();
    assert_eq!(q.rate_limit(), None);
    for i in 0..10 {
        q.enqueue(rated_task(&format!("t{i}"), 1000)).unwrap();
    }
}

#[test]
fn rate_limit_validation_errors_win() {
    let mut q = Queue::new("q");
    q.set_rate_limit(RateLimit::new(1.0, 1)).unwrap();
    q.enqueue(rated_task("a", 1000)).unwrap();
    // Duplicate id is a caller bug, not backpressure — it is
    // reported even though the bucket is empty.
    let dup = q.enqueue(rated_task("a", 1000)).unwrap_err();
    assert!(matches!(dup, QueueError::Duplicate(..)));
    // The cap wins over the rate limit: a full queue reports full,
    // not rate-limited.
    q.set_max_depth(Some(1));
    let full = q.enqueue(rated_task("b", 1000)).unwrap_err();
    assert!(matches!(full, QueueError::QueueFull { .. }));
}

#[test]
fn rate_limit_idempotent_duplicate_bypasses_the_bucket() {
    let mut q = Queue::new("q");
    q.set_rate_limit(RateLimit::new(1.0, 1)).unwrap();
    let first = rated_task("a", 1000).with_idempotency_key("order-42");
    assert_eq!(
        q.enqueue_idempotent(first).unwrap(),
        EnqueueOutcome::Enqueued
    );
    // The bucket is empty, but the retry under the same key still
    // gets the original id back — nothing new is stored.
    let retry = rated_task("b", 1000).with_idempotency_key("order-42");
    assert_eq!(
        q.enqueue_idempotent(retry).unwrap(),
        EnqueueOutcome::Duplicate("a".to_string())
    );
    // A *new* key under the same empty bucket is still rejected.
    let fresh = rated_task("c", 1000).with_idempotency_key("order-43");
    assert!(matches!(
        q.enqueue_idempotent(fresh).unwrap_err(),
        QueueError::RateLimited { .. }
    ));
}

#[test]
fn rate_limit_resetting_config_refills_burst() {
    let mut q = Queue::new("q");
    q.set_rate_limit(RateLimit::new(1.0, 2)).unwrap();
    q.enqueue(rated_task("a", 1000)).unwrap();
    q.enqueue(rated_task("b", 1000)).unwrap();
    assert!(q.enqueue(rated_task("c", 1000)).is_err());
    // Re-setting the same config is a fresh burst, not a penalty.
    q.set_rate_limit(RateLimit::new(1.0, 2)).unwrap();
    q.enqueue(rated_task("c", 1000)).unwrap();
    assert_eq!(q.len(), 3);
}

#[test]
fn rate_limit_survives_restore_with_full_burst() {
    // A snapshot restore carries the config; the bucket starts full.
    let q = Queue::restore(Snapshot {
        format_version: 1,
        queue: "q".to_string(),
        tasks: vec![rated_task("a", 1000)],
        dead: vec![],
        max_depth: None,
        aging: None,
        rate_limit: RateLimit::new(1.0, 1),
        results: vec![],
        paused: false,
        visibility_timeout_secs: 30,
    });
    assert_eq!(q.rate_limit(), RateLimit::new(1.0, 1));
    let mut q = q;
    q.enqueue(rated_task("b", 2000)).unwrap();
    assert!(q.enqueue(rated_task("c", 2000)).is_err());
}

#[test]
fn stats_report_rate_limit() {
    let mut q = Queue::new("q");
    assert_eq!(q.stats(100).rate_limit, None);
    q.set_rate_limit(RateLimit::new(10.0, 5)).unwrap();
    assert_eq!(q.stats(100).rate_limit, RateLimit::new(10.0, 5));
}

#[test]
fn set_priority_returns_old_priority_and_reorders_claims() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("b")).unwrap();
    q.enqueue(task("c")).unwrap();
    // All Normal: FIFO would claim "a" first.
    assert_eq!(
        q.set_priority("c", Priority::Critical).unwrap(),
        Priority::Normal
    );
    let first = q.claim(100, 30).unwrap();
    assert_eq!(first.task.id, "c");
    // Dropping "a" to Low leaves "b" ahead of it.
    assert_eq!(
        q.set_priority("a", Priority::Low).unwrap(),
        Priority::Normal
    );
    let second = q.claim(100, 30).unwrap();
    assert_eq!(second.task.id, "b");
    let third = q.claim(100, 30).unwrap();
    assert_eq!(third.task.id, "a");
}

#[test]
fn set_priority_rejects_claimed_unknown_and_dead_tasks() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("b")).unwrap();
    // Unknown id.
    assert!(matches!(
        q.set_priority("nope", Priority::High),
        Err(QueueError::NotFound(_))
    ));
    // Claimed: its order is already decided.
    q.claim(100, 30).unwrap();
    assert!(matches!(
        q.set_priority("a", Priority::High),
        Err(QueueError::NotQueued(_))
    ));
    // Acked: gone from the queue.
    q.ack("a").unwrap();
    assert!(matches!(
        q.set_priority("a", Priority::High),
        Err(QueueError::NotFound(_))
    ));
    // Dead-lettered: not live either — requeue first.
    let mut dead = Queue::new("q");
    dead.enqueue(task("d").with_max_attempts(1)).unwrap();
    dead.claim(100, 30).unwrap();
    dead.fail("d", 100, 0).unwrap();
    assert_eq!(dead.dead_len(), 1);
    assert!(matches!(
        dead.set_priority("d", Priority::High),
        Err(QueueError::NotFound(_))
    ));
    // A delayed task can still move: it is Queued, just not
    // claimable yet.
    q.enqueue(task("late").with_delay(200)).unwrap();
    assert_eq!(
        q.set_priority("late", Priority::High).unwrap(),
        Priority::Normal
    );
}

#[test]
fn set_priority_keeps_aging_wait_time() {
    let mut q = Queue::new("q");
    q.set_aging(Some(AgingConfig::new(60, 2).unwrap())).unwrap();
    q.enqueue(task("a").with_priority(Priority::Low)).unwrap();
    // Waited 120s: two boosts, Low -> High.
    assert_eq!(
        q.effective_priority(q.get("a").unwrap(), 120),
        Priority::High
    );
    q.set_priority("a", Priority::Normal).unwrap();
    // The base moved to Normal; the same two boosts still apply
    // from the original enqueue time, so the effective priority is
    // now Critical — the wait was not reset.
    assert_eq!(
        q.effective_priority(q.get("a").unwrap(), 120),
        Priority::Critical
    );
}

#[test]
fn dump_exports_live_and_dead_oldest_first() {
    let mut q = Queue::new("q");
    let mut a = task("a");
    a.created_at = 10;
    let mut b = task("b");
    b.created_at = 20;
    q.enqueue(a).unwrap();
    q.enqueue(b).unwrap();
    // Dead-letter "c" last: it is Critical so the claim picks it
    // (not the earlier Normal tasks), and created_at 30 keeps it
    // last in the dump's oldest-first order.
    let mut c = task("c").with_priority(Priority::Critical);
    c.created_at = 30;
    c.max_attempts = 1;
    q.enqueue(c).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    assert_eq!(claimed.task.id, "c");
    assert_eq!(q.fail("c", 100, 0).unwrap(), TaskState::Dead);
    let dump = q.dump();
    let ids: Vec<&str> = dump.iter().map(|t| t.id.as_str()).collect();
    assert_eq!(ids, vec!["a", "b", "c"]);
    assert_eq!(dump[2].state, TaskState::Dead);
    assert_eq!(dump[0].state, TaskState::Queued);
}

#[test]
fn import_restores_dump_round_trip() {
    let mut src = Queue::new("src");
    // Dead-letter "c" first, while the queue is empty, so the
    // helper's claim picks it (not the High-priority "a" below).
    dead_lettered(&mut src, "c", 1);
    let mut a = task("a").with_priority(Priority::High);
    a.created_at = 10;
    let mut b = task("b");
    b.created_at = 20;
    src.enqueue(a).unwrap();
    src.enqueue(b).unwrap();
    let dump = src.dump();

    let mut dst = Queue::new("dst");
    let outcome = dst.import_tasks(dump, 100);
    assert!(outcome.skipped.is_empty(), "{:?}", outcome.skipped);
    // Dump order is oldest-first by created_at: "c" was enqueued
    // first (created_at 0), then "a" (10), then "b" (20).
    assert_eq!(outcome.imported, vec!["c", "a", "b"]);
    // Every task was re-stamped with the destination queue's name.
    assert!(dst.tasks().all(|t| t.queue == "dst"));
    assert_eq!(dst.get_task("c").unwrap().state, TaskState::Dead);
    assert_eq!(dst.get_task("c").unwrap().attempts, 1);
    // The dead task can be requeued and the live ones claimed in
    // priority order, exactly as before the dump.
    assert_eq!(dst.claim(100, 30).unwrap().task.id, "a");
    dst.requeue_dead("c").unwrap();
    assert_eq!(dst.get_task("c").unwrap().state, TaskState::Queued);
}

#[test]
fn import_claimed_task_comes_back_queued() {
    let mut src = Queue::new("src");
    src.enqueue(task("a")).unwrap();
    let claimed = src.claim(100, 30).unwrap();
    assert_eq!(claimed.task.state, TaskState::Claimed);
    let dump = src.dump();
    assert_eq!(dump[0].state, TaskState::Claimed);

    let mut dst = Queue::new("dst");
    let outcome = dst.import_tasks(dump, 100);
    assert!(outcome.skipped.is_empty());
    let restored = dst.get_task("a").unwrap();
    assert_eq!(restored.state, TaskState::Queued);
    assert_eq!(restored.claim_deadline, 0);
    assert_eq!(dst.claim(100, 30).unwrap().task.id, "a");
}

#[test]
fn import_skips_duplicates_expired_done_and_repeats() {
    let mut q = Queue::new("q");
    q.enqueue(task("live")).unwrap();
    let mut expired = task("old");
    expired.expires_at = 50;
    let mut done = task("finished");
    done.state = TaskState::Done;
    let outcome = q.import_tasks(
        vec![task("live"), task("new"), expired, done, task("new")],
        100,
    );
    assert_eq!(outcome.imported, vec!["new"]);
    let skipped: Vec<&str> = outcome.skipped.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(skipped, vec!["live", "old", "finished", "new"]);
    assert!(outcome
        .skipped
        .iter()
        .any(|(_, reason)| reason.contains("already exists")));
    assert!(outcome
        .skipped
        .iter()
        .any(|(_, reason)| reason.contains("expired")));
    assert!(outcome
        .skipped
        .iter()
        .any(|(_, reason)| reason.contains("done tasks")));
}

#[test]
fn import_skips_unknown_dependency_and_stranded_dependent() {
    let mut q = Queue::new("q");
    q.enqueue(task("base")).unwrap();
    let outcome = q.import_tasks(
        vec![
            task("x").with_depends_on(["ghost"]),
            task("y").with_depends_on(["x"]),
            task("z").with_depends_on(["base"]),
        ],
        100,
    );
    assert_eq!(outcome.imported, vec!["z"]);
    let skipped: Vec<&str> = outcome.skipped.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(skipped, vec!["x", "y"]);
}

#[test]
fn import_breaks_dependency_cycle_without_dangling_deps() {
    let mut q = Queue::new("q");
    let outcome = q.import_tasks(
        vec![
            task("a").with_depends_on(["b"]),
            task("b").with_depends_on(["a"]),
            task("ok"),
        ],
        100,
    );
    // Both cycle members are skipped — the second loses its
    // dependency when the first is dropped — and the unrelated task
    // still lands.
    assert_eq!(outcome.imported, vec!["ok"]);
    let skipped: Vec<&str> = outcome.skipped.iter().map(|(id, _)| id.as_str()).collect();
    assert!(skipped.contains(&"a"));
    assert!(skipped.contains(&"b"));
    assert!(outcome
        .skipped
        .iter()
        .any(|(_, reason)| reason.contains("dependency cycle")));
    // A self-dependency is a cycle of one.
    let outcome = q.import_tasks(vec![task("self").with_depends_on(["self"])], 100);
    assert!(outcome.imported.is_empty());
    assert!(outcome
        .skipped
        .iter()
        .any(|(_, reason)| reason.contains("dependency cycle")));
}

#[test]
fn import_respects_capacity_cap_but_not_for_dead() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(2));
    let mut dead = task("dead");
    dead.state = TaskState::Dead;
    dead.attempts = 3;
    let outcome = q.import_tasks(vec![task("a"), task("b"), task("c"), dead], 100);
    assert_eq!(outcome.imported, vec!["a", "b", "dead"]);
    assert_eq!(outcome.skipped.len(), 1);
    assert_eq!(outcome.skipped[0].0, "c");
    assert!(outcome.skipped[0].1.contains("is full"));
}

#[test]
fn import_skips_held_idempotency_key() {
    let mut q = Queue::new("q");
    q.enqueue(task("orig").with_idempotency_key("order-42"))
        .unwrap();
    let outcome = q.import_tasks(
        vec![
            task("copy").with_idempotency_key("order-42"),
            task("first").with_idempotency_key("key-1"),
            task("second").with_idempotency_key("key-1"),
        ],
        100,
    );
    assert_eq!(outcome.imported, vec!["first"]);
    let skipped: Vec<&str> = outcome.skipped.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(skipped, vec!["copy", "second"]);
}

#[test]
fn import_drops_stored_result_for_reused_id() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    q.ack_with_result(&claimed.task.id, Some(serde_json::json!({"ok": true})), 100)
        .unwrap();
    assert!(q.result("a").is_some());
    let outcome = q.import_tasks(vec![task("a")], 100);
    assert_eq!(outcome.imported, vec!["a"]);
    // The new task has not finished yet: the old result is gone.
    assert!(q.result("a").is_none());
}

#[test]
fn dump_is_a_json_array_that_imports_back() {
    let mut src = Queue::new("src");
    src.enqueue(task("a").with_priority(Priority::Critical))
        .unwrap();
    src.enqueue(task("b")).unwrap();
    let json = serde_json::to_string(&src.dump()).unwrap();
    let tasks: Vec<Task> = serde_json::from_str(&json).unwrap();
    let mut dst = Queue::new("dst");
    let outcome = dst.import_tasks(tasks, 100);
    assert!(outcome.skipped.is_empty());
    assert_eq!(dst.claim(100, 30).unwrap().task.id, "a");
}

#[test]
fn cancel_removes_queued_task_and_counts_it() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("b")).unwrap();
    let cancelled = q.cancel("a").unwrap();
    assert_eq!(cancelled.id, "a");
    assert_eq!(q.len(), 1);
    assert!(q.get("a").is_none());
    // The cancelled task never runs: nothing is claimable but b.
    assert_eq!(q.claim(100, 30).unwrap().task.id, "b");
    assert_eq!(q.stats(100).total_cancelled, 1);
}

#[test]
fn cancel_delayed_and_dependency_blocked_tasks() {
    let mut q = Queue::new("q");
    q.enqueue(task("later").with_delay(500)).unwrap();
    // Delayed is still Queued — it was never claimed, so it can go.
    assert!(q.cancel("later").is_ok());
    assert_eq!(q.stats(100).total_cancelled, 1);
    // A task blocked on an unfinished dependency is Queued too.
    q.enqueue(task("dep")).unwrap();
    q.enqueue(task("child").with_depends_on(vec!["dep".to_string()]))
        .unwrap();
    assert!(q.cancel("child").is_ok());
    assert_eq!(q.len(), 1);
}

#[test]
fn cancel_rejects_claimed_unknown_and_dead_tasks() {
    let mut q = Queue::new("q");
    q.enqueue(task("a")).unwrap();
    q.enqueue(task("d").with_max_attempts(1)).unwrap();
    let claimed = q.claim(100, 30).unwrap();
    // Claimed: already being worked on — cancelling would strand
    // the worker, so it is NotQueued, not NotFound.
    assert!(matches!(
        q.cancel(&claimed.task.id),
        Err(QueueError::NotQueued(_))
    ));
    // Unknown id: nothing to cancel.
    assert!(matches!(q.cancel("nope"), Err(QueueError::NotFound(_))));
    // Dead-lettered: not in the live map — discard_dead owns it.
    let doomed = q.claim(100, 30).unwrap();
    assert_eq!(doomed.task.id, "d");
    assert_eq!(q.fail(&doomed.task.id, 100, 0).unwrap(), TaskState::Dead);
    assert!(matches!(q.cancel("d"), Err(QueueError::NotFound(_))));
    assert_eq!(q.stats(100).total_cancelled, 0);
}

#[test]
fn cancel_frees_capacity_and_id_can_be_reused() {
    let mut q = Queue::new("q");
    q.set_max_depth(Some(1));
    q.enqueue(task("a")).unwrap();
    assert!(q.enqueue(task("b")).is_err()); // full
    q.cancel("a").unwrap();
    q.enqueue(task("b")).unwrap();
    // The cancelled id is gone, so it can be enqueued again.
    q.set_max_depth(None);
    q.enqueue(task("a")).unwrap();
    assert_eq!(q.len(), 2);
}

#[test]
fn visibility_timeout_defaults_to_thirty_seconds() {
    let q = Queue::new("q");
    assert_eq!(
        q.visibility_timeout_secs(),
        rust_queue::queue::DEFAULT_VISIBILITY_TIMEOUT_SECS
    );
    assert_eq!(rust_queue::queue::DEFAULT_VISIBILITY_TIMEOUT_SECS, 30);
}

#[test]
fn set_visibility_timeout_accepts_the_full_range() {
    let mut q = Queue::new("q");
    q.set_visibility_timeout(1).unwrap();
    assert_eq!(q.visibility_timeout_secs(), 1);
    q.set_visibility_timeout(86_400).unwrap();
    assert_eq!(q.visibility_timeout_secs(), 86_400);
    q.set_visibility_timeout(300).unwrap();
    assert_eq!(q.visibility_timeout_secs(), 300);
}

#[test]
fn set_visibility_timeout_rejects_zero_and_over_a_day() {
    let mut q = Queue::new("q");
    for bad in [0, 86_401, u64::MAX] {
        let err = q.set_visibility_timeout(bad).unwrap_err();
        assert!(
            matches!(err, QueueError::InvalidVisibilityTimeout(_)),
            "expected InvalidVisibilityTimeout for {bad}, got {err}"
        );
    }
    // A rejected change leaves the previous timeout untouched.
    assert_eq!(q.visibility_timeout_secs(), 30);
}

#[test]
fn enqueue_rejects_invalid_labels() {
    let mut q = Queue::new("q");
    let too_many =
        Task::new("a", "q", serde_json::json!({})).with_labels((0..11).map(|i| format!("l{i}")));
    assert!(matches!(
        q.enqueue(too_many),
        Err(QueueError::InvalidLabels(_))
    ));
    let too_long =
        Task::new("b", "q", serde_json::json!({})).with_labels(["x".repeat(65).as_str()]);
    assert!(matches!(
        q.enqueue(too_long),
        Err(QueueError::InvalidLabels(_))
    ));
    // Nothing landed, and a valid labelled task still enqueues.
    assert!(q.is_empty());
    q.enqueue(Task::new("c", "q", serde_json::json!({})).with_labels(["team-a", "fast"]))
        .unwrap();
    assert_eq!(q.len(), 1);
    assert_eq!(
        q.get("c").unwrap().labels,
        vec!["fast".to_string(), "team-a".to_string()]
    );
}

#[test]
fn enqueue_many_rejects_the_whole_batch_on_bad_labels() {
    let mut q = Queue::new("q");
    let bad = Task::new("bad", "q", serde_json::json!({})).with_labels(["x".repeat(65).as_str()]);
    let err = q.enqueue_many(vec![task("a"), bad]).unwrap_err();
    assert!(matches!(err, QueueError::InvalidLabels(_)));
    assert!(q.is_empty());
}

#[test]
fn import_skips_invalid_labels_and_lands_the_rest() {
    let mut q = Queue::new("q");
    let good = Task::new("good", "q", serde_json::json!({})).with_labels(["team-a"]);
    let bad =
        Task::new("bad", "q", serde_json::json!({})).with_labels((0..11).map(|i| format!("l{i}")));
    let outcome = q.import_tasks(vec![good, bad], 100);
    assert_eq!(outcome.imported, vec!["good".to_string()]);
    assert_eq!(outcome.skipped.len(), 1);
    assert_eq!(outcome.skipped[0].0, "bad");
    assert!(
        outcome.skipped[0].1.contains("labels"),
        "got {:?}",
        outcome.skipped
    );
    assert_eq!(q.len(), 1);
}

#[test]
fn list_tasks_filters_by_label() {
    let mut q = Queue::new("q");
    q.enqueue(Task::new("a", "q", serde_json::json!({})).with_labels(["team-a", "fast"]))
        .unwrap();
    q.enqueue(Task::new("b", "q", serde_json::json!({})).with_labels(["team-b"]))
        .unwrap();
    q.enqueue(Task::new("c", "q", serde_json::json!({})).with_labels(["team-a"]))
        .unwrap();
    q.enqueue(Task::new("d", "q", serde_json::json!({})))
        .unwrap();
    // No label filter: everything.
    let (page, total) = q.list_tasks(None, None, 10, 0);
    assert_eq!(total, 4);
    assert_eq!(page.len(), 4);
    // Label filter: only the matching tasks, oldest first.
    let (page, total) = q.list_tasks(None, Some("team-a"), 10, 0);
    assert_eq!(total, 2);
    assert_eq!(
        page.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        vec!["a", "c"]
    );
    // Label + state compose: claimed tasks with the label.
    let claimed = q.claim(100, 30).unwrap();
    assert_eq!(claimed.task.id, "a");
    let (page, total) = q.list_tasks(Some(TaskState::Claimed), Some("team-a"), 10, 0);
    assert_eq!(total, 1);
    assert_eq!(page[0].id, "a");
    let (_, total) = q.list_tasks(Some(TaskState::Queued), Some("team-a"), 10, 0);
    assert_eq!(total, 1);
    // An unknown label lists empty, and pagination applies after
    // the filter, so the total is the filtered count.
    let (page, total) = q.list_tasks(None, Some("nope"), 10, 0);
    assert_eq!(total, 0);
    assert!(page.is_empty());
    let (page, total) = q.list_tasks(None, Some("team-a"), 1, 1);
    assert_eq!(total, 2);
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].id, "c");
}
