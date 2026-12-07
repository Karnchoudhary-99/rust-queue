//! Persistence tests: journal replay, torn-line tolerance, snapshots.
use rust_queue::persist::{replay, Journal, PersistentQueue, Record, Snapshot};
use rust_queue::{
    AgingConfig, EnqueueOutcome, Priority, Queue, QueueError, RateLimit, Task, TaskState,
};
use std::fs;
use std::path::PathBuf;

fn tmpdir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rq-persist-test-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn demo_task(id: &str) -> Task {
    Task::new(id, "demo", serde_json::json!({"job": id})).with_priority(Priority::High)
}

fn as_json(records: &[Record]) -> Vec<String> {
    records
        .iter()
        .map(|r| serde_json::to_string(r).unwrap())
        .collect()
}

#[test]
fn journal_append_and_replay_round_trips_all_record_types() {
    let dir = tmpdir("journal-roundtrip");
    let path = dir.join("journal.log");
    let records = vec![
        Record::Enqueued {
            task: demo_task("t1"),
        },
        Record::Claimed {
            id: "t1".into(),
            attempts: 1,
            claim_deadline: 1_000_030,
        },
        Record::Failed {
            id: "t1".into(),
            state: TaskState::Queued,
            not_before: 1_000_060,
        },
        Record::Acked {
            id: "t1".into(),
            result: None,
        },
        Record::PriorityChanged {
            id: "t1".into(),
            priority: Priority::Low,
        },
    ];
    let mut journal = Journal::open(&path).unwrap();
    for record in &records {
        journal.append(record).unwrap();
    }
    drop(journal);

    let replayed = replay(&path).unwrap();
    assert_eq!(replayed.skipped_lines, 0);
    assert_eq!(as_json(&replayed.records), as_json(&records));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn replay_skips_a_torn_final_line_and_keeps_earlier_records() {
    let dir = tmpdir("journal-torn");
    let path = dir.join("journal.log");
    let mut journal = Journal::open(&path).unwrap();
    journal
        .append(&Record::Enqueued {
            task: demo_task("t1"),
        })
        .unwrap();
    journal
        .append(&Record::Enqueued {
            task: demo_task("t2"),
        })
        .unwrap();
    drop(journal);
    // Simulate a crash mid-write: a partial JSON line with no newline,
    // appended after the two durable records.
    use std::io::Write;
    let mut f = fs::OpenOptions::new().append(true).open(&path).unwrap();
    f.write_all(b"{\"op\":\"enqueued\",\"task\":").unwrap();
    drop(f);

    let replayed = replay(&path).unwrap();
    assert_eq!(replayed.records.len(), 2);
    assert_eq!(replayed.skipped_lines, 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn replay_of_missing_journal_is_empty_and_blank_lines_are_ignored() {
    let dir = tmpdir("journal-missing");
    let replayed = replay(dir.join("nope.log")).unwrap();
    assert!(replayed.records.is_empty());
    assert_eq!(replayed.skipped_lines, 0);

    let path = dir.join("journal.log");
    fs::write(&path, "\n\n{\"op\":\"acked\",\"id\":\"t1\"}\n\n").unwrap();
    let replayed = replay(&path).unwrap();
    assert_eq!(replayed.records.len(), 1);
    assert_eq!(replayed.skipped_lines, 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn snapshot_round_trips_queue_state_and_leaves_no_temp_file() {
    let dir = tmpdir("snapshot");
    let mut q = Queue::new("demo");
    q.enqueue(demo_task("t1")).unwrap();
    q.enqueue(demo_task("t2").with_priority(Priority::Low))
        .unwrap();
    q.claim(1_000_000, 30).unwrap();
    q.fail("t1", 1_000_000, 10).unwrap();

    let path = dir.join("snapshot.json");
    Snapshot::from_queue(&q).write_to(&path).unwrap();
    assert!(!dir.join("snapshot.json.tmp").exists());

    let snap = Snapshot::read_from(&path).unwrap().expect("snapshot");
    assert_eq!(snap.format_version, 1);
    assert_eq!(snap.queue, "demo");
    assert_eq!(snap.tasks.len(), 2);
    let restored = Queue::restore(snap);
    assert_eq!(restored.len(), 2);
    assert!(!restored.is_paused());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn snapshot_read_of_missing_file_is_none() {
    let dir = tmpdir("snapshot-missing");
    assert!(Snapshot::read_from(dir.join("nope.json"))
        .unwrap()
        .is_none());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn durable_enqueue_claim_ack_survives_reopen() {
    let dir = tmpdir("pq-reopen");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.enqueue(demo_task("t2")).unwrap();
        let claimed = pq.claim(1_000_000, 30).unwrap().unwrap();
        assert_eq!(claimed.task.id, "t1"); // same priority: FIFO by creation
        pq.ack(&claimed.task.id).unwrap();
    } // "crash": drop without checkpoint
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().len(), 1);
    assert!(pq.queue().get("t1").is_none());
    assert!(pq.queue().get("t2").is_some());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn failed_task_retries_with_backoff_then_dead_letters_across_reopens() {
    let dir = tmpdir("pq-fail");
    let mut t1 = demo_task("t1");
    t1.max_attempts = 2;
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(t1).unwrap();
        let claimed = pq.claim(1_000, 30).unwrap().unwrap();
        let state = pq.fail(&claimed.task.id, 1_000, 60).unwrap();
        assert_eq!(state, TaskState::Queued);
    }
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert!(pq.claim(1_000, 30).unwrap().is_none()); // still backing off
    let claimed = pq.claim(1_061, 30).unwrap().unwrap();
    let state = pq.fail(&claimed.task.id, 1_061, 60).unwrap();
    assert_eq!(state, TaskState::Dead);
    drop(pq);
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().len(), 0);
    assert_eq!(pq.queue().dead_len(), 1);
    assert_eq!(pq.queue().dead_tasks()[0].id, "t1");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn fail_with_policy_delay_survives_reopen_and_replay() {
    use rust_queue::RetryPolicy;
    let dir = tmpdir("pq-policy");
    let mut t1 = demo_task("t1");
    t1.max_attempts = 3;
    t1.retry_policy = RetryPolicy::Exponential {
        base_secs: 10,
        factor: 2,
        max_secs: 0,
    };
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(t1).unwrap();
        let claimed = pq.claim(1_000, 30).unwrap().unwrap();
        let state = pq.fail_with_policy(&claimed.task.id, 1_000).unwrap();
        assert_eq!(state, TaskState::Queued);
    } // "crash": drop without checkpoint — journal must replay the delay
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert!(pq.claim(1_005, 30).unwrap().is_none()); // 10s backoff
    let claimed = pq.claim(1_011, 30).unwrap().unwrap();
    assert_eq!(claimed.task.attempts, 2);
    // Second failure: 10 * 2 = 20s, and the policy itself survived.
    assert_eq!(
        claimed.task.retry_policy,
        RetryPolicy::Exponential {
            base_secs: 10,
            factor: 2,
            max_secs: 0,
        }
    );
    let state = pq.fail_with_policy(&claimed.task.id, 1_011).unwrap();
    assert_eq!(state, TaskState::Queued);
    assert_eq!(pq.queue().get("t1").unwrap().not_before, 1_031);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn duplicate_enqueue_rejected_after_reopen() {
    let dir = tmpdir("pq-dup");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
    }
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    let err = pq.enqueue(demo_task("t1")).unwrap_err();
    assert!(matches!(
        err,
        rust_queue::persist::PersistError::Queue(QueueError::Duplicate(_, _))
    ));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn visibility_timeout_is_respected_across_reopen() {
    let dir = tmpdir("pq-visibility");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        let claimed = pq.claim(1_000, 30).unwrap().unwrap();
        assert_eq!(claimed.task.id, "t1");
    } // crash while claimed, no ack
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert!(pq.claim(1_010, 30).unwrap().is_none()); // still invisible
    let reclaimed = pq.claim(1_031, 30).unwrap().unwrap(); // deadline passed
    assert_eq!(reclaimed.task.id, "t1");
    assert_eq!(reclaimed.task.attempts, 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn checkpoint_loads_snapshot_only_and_journal_keeps_working() {
    let dir = tmpdir("pq-checkpoint");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.enqueue(demo_task("t2")).unwrap();
        pq.checkpoint().unwrap();
        assert_eq!(fs::metadata(dir.join("journal.log")).unwrap().len(), 0);
        assert!(dir.join("snapshot.json").exists());
    }
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        assert_eq!(pq.queue().len(), 2);
        pq.enqueue(demo_task("t3")).unwrap();
        assert!(fs::metadata(dir.join("journal.log")).unwrap().len() > 0);
    }
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().len(), 3);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn torn_journal_tail_is_reported_and_state_stays_intact() {
    let dir = tmpdir("pq-torn");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
    }
    use std::io::Write;
    let mut f = fs::OpenOptions::new()
        .append(true)
        .open(dir.join("journal.log"))
        .unwrap();
    f.write_all(b"{\"op\":\"enqueued\",\"task\":").unwrap();
    drop(f);
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.skipped_journal_lines(), 1);
    assert_eq!(pq.queue().len(), 1);
    assert!(pq.queue().get("t1").is_some());
    let _ = fs::remove_dir_all(&dir);
}

/// Drive a task to the dead-letter list, for the admin-op tests.
fn dead_letter(pq: &mut PersistentQueue, id: &str, now: u64) {
    let before = pq.queue().dead_len();
    let mut t = demo_task(id);
    t.max_attempts = 1;
    pq.enqueue(t).unwrap();
    let claimed = pq.claim(now, 30).unwrap().unwrap();
    assert_eq!(pq.fail(&claimed.task.id, now, 0).unwrap(), TaskState::Dead);
    assert_eq!(pq.queue().dead_len(), before + 1);
}

#[test]
fn journal_round_trips_dead_letter_admin_records() {
    let dir = tmpdir("journal-dead-admin");
    let path = dir.join("journal.log");
    let records = vec![
        Record::DeadRequeued {
            task: demo_task("t1"),
        },
        Record::DeadDiscarded { id: "t2".into() },
        Record::DeadPurged,
        Record::Purged,
    ];
    let mut journal = Journal::open(&path).unwrap();
    for record in &records {
        journal.append(record).unwrap();
    }
    drop(journal);
    let replayed = replay(&path).unwrap();
    assert_eq!(replayed.skipped_lines, 0);
    assert_eq!(as_json(&replayed.records), as_json(&records));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dead_letter_requeue_survives_reopen() {
    let dir = tmpdir("pq-requeue-dead");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        dead_letter(&mut pq, "t1", 1_000);
        let back = pq.requeue_dead("t1").unwrap();
        assert_eq!(back.attempts, 0);
        assert_eq!(back.state, TaskState::Queued);
    } // crash before checkpoint
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().dead_len(), 0);
    assert_eq!(pq.queue().len(), 1);
    let task = pq.queue().get("t1").unwrap();
    assert_eq!(task.attempts, 0);
    assert_eq!(task.state, TaskState::Queued);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dead_letter_discard_and_purges_survive_reopen() {
    let dir = tmpdir("pq-discard-purge");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        dead_letter(&mut pq, "t1", 1_000);
        dead_letter(&mut pq, "t2", 1_000);
        let dropped = pq.discard_dead("t1").unwrap();
        assert_eq!(dropped.id, "t1");
        assert_eq!(pq.purge_dead().unwrap(), 1);
        assert_eq!(pq.queue().dead_len(), 0);
        pq.enqueue(demo_task("live")).unwrap();
        assert_eq!(pq.purge().unwrap(), (1, 0));
    }
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().len(), 0);
    assert_eq!(pq.queue().dead_len(), 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn checkpoint_after_dead_letter_admin_loads_snapshot_only() {
    let dir = tmpdir("pq-dead-checkpoint");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        dead_letter(&mut pq, "t1", 1_000);
        pq.requeue_dead("t1").unwrap();
        pq.checkpoint().unwrap();
        assert_eq!(fs::metadata(dir.join("journal.log")).unwrap().len(), 0);
    }
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().len(), 1);
    assert_eq!(pq.queue().dead_len(), 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn expired_record_replays_and_survives_reopen() {
    let dir = tmpdir("pq-expire");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("stale").with_expires_at(100)).unwrap();
        pq.enqueue(demo_task("fresh").with_expires_at(500)).unwrap();
        pq.enqueue(demo_task("immortal")).unwrap();
        // Batch enqueue is journaled per task, and the sweep writes
        // one Expired record for the whole batch of removals.
        pq.enqueue_many(vec![demo_task("b1"), demo_task("b2")])
            .unwrap();
        let dropped = pq.expire(100).unwrap();
        assert_eq!(dropped, vec!["stale"]);
        assert_eq!(pq.queue().len(), 4);
        // An empty sweep writes nothing: the journal only grows on
        // real removals.
        let before = fs::metadata(dir.join("journal.log")).unwrap().len();
        assert!(pq.expire(100).unwrap().is_empty());
        assert_eq!(fs::metadata(dir.join("journal.log")).unwrap().len(), before);
    }
    // Reopen: the journal replays Enqueued x5 + Expired, so "stale"
    // stays gone and the rest survives.
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().len(), 4);
    assert!(pq.queue().get("stale").is_none());
    assert!(pq.queue().get("fresh").is_some());
    assert!(pq.queue().get("b1").is_some());
    // A stale id in an Expired record never breaks replay: hand-roll
    // a journal with an Expired id that was already acked.
    let path = dir.join("journal.log");
    let mut journal = Journal::open(&path).unwrap();
    journal
        .append(&Record::Expired {
            ids: vec!["gone-already".into()],
        })
        .unwrap();
    drop(journal);
    drop(pq);
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().len(), 4);
    assert_eq!(pq.skipped_journal_lines(), 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dependencies_survive_restart_via_journal() {
    let dir = tmpdir("deps-restart");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("extract")).unwrap();
        pq.enqueue(demo_task("transform").with_depends_on(["extract"]))
            .unwrap();
        assert_eq!(pq.queue().waiting_len(1_000_000), 1);
    }
    // Reopen with no checkpoint: the journal replays the chain, and
    // the dependent is still gated on its dependency.
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.skipped_journal_lines(), 0);
    assert_eq!(pq.queue().waiting_len(1_000_000), 1);
    let claimed = pq.claim(1_000_000, 30).unwrap().unwrap();
    assert_eq!(claimed.task.id, "extract");
    assert!(pq.claim(1_000_000, 30).unwrap().is_none());
    pq.ack("extract").unwrap();
    let claimed = pq.claim(1_000_000, 30).unwrap().unwrap();
    assert_eq!(claimed.task.id, "transform");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dependencies_survive_checkpoint_snapshot() {
    let dir = tmpdir("deps-checkpoint");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue_many(vec![
            demo_task("extract"),
            demo_task("transform").with_depends_on(["extract"]),
            demo_task("load").with_depends_on(["transform"]),
        ])
        .unwrap();
        pq.checkpoint().unwrap();
    }
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().waiting_len(1_000_000), 2);
    for expected in ["extract", "transform", "load"] {
        let claimed = pq.claim(1_000_000, 30).unwrap().unwrap();
        assert_eq!(claimed.task.id, expected);
        pq.ack(expected).unwrap();
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rejected_dependency_enqueue_leaves_journal_clean() {
    let dir = tmpdir("deps-rejected");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("good")).unwrap();
        // Unknown dependency: rejected before anything is journaled.
        let err = pq
            .enqueue(demo_task("bad").with_depends_on(["ghost"]))
            .unwrap_err();
        assert!(err.to_string().contains("ghost"));
        // A cyclic batch is rejected the same way.
        let err = pq
            .enqueue_many(vec![
                demo_task("a").with_depends_on(["b"]),
                demo_task("b").with_depends_on(["a"]),
            ])
            .unwrap_err();
        assert!(err.to_string().contains("cycle"));
    }
    // Reopening must not choke on a poisoned record: only the good
    // task is there, and no journal line was skipped.
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.skipped_journal_lines(), 0);
    assert_eq!(pq.queue().len(), 1);
    assert!(pq.queue().get("good").is_some());
    let claimed = pq.claim(1_000_000, 30).unwrap().unwrap();
    assert_eq!(claimed.task.id, "good");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn duplicate_idempotent_enqueue_writes_no_journal_record() {
    let dir = tmpdir("idem-no-journal-write");
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    let t1 = demo_task("t1").with_idempotency_key("order-42");
    assert_eq!(pq.enqueue_idempotent(t1).unwrap(), EnqueueOutcome::Enqueued);
    let t2 =
        Task::new("t2", "demo", serde_json::json!({"job": "t2"})).with_idempotency_key("order-42");
    assert_eq!(
        pq.enqueue_idempotent(t2).unwrap(),
        EnqueueOutcome::Duplicate("t1".into())
    );
    // Exactly one journal line: the duplicate stored nothing, so a
    // restart can never resurrect it as a second task.
    let journal = fs::read_to_string(dir.join("journal.log")).unwrap();
    assert_eq!(journal.lines().count(), 1);
    drop(pq);
    // Reopen: replay still sees one task, and the key still dedupes.
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().len(), 1);
    let t3 =
        Task::new("t3", "demo", serde_json::json!({"job": "t3"})).with_idempotency_key("order-42");
    assert_eq!(
        pq.enqueue_idempotent(t3).unwrap(),
        EnqueueOutcome::Duplicate("t1".into())
    );
    assert_eq!(pq.queue().len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn idempotency_key_survives_checkpoint() {
    let dir = tmpdir("idem-checkpoint");
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    pq.enqueue_idempotent(demo_task("t1").with_idempotency_key("order-42"))
        .unwrap();
    pq.checkpoint().unwrap();
    drop(pq);
    // Snapshot-only reopen: the key rides along in the task itself.
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    let t2 =
        Task::new("t2", "demo", serde_json::json!({"job": "t2"})).with_idempotency_key("order-42");
    assert_eq!(
        pq.enqueue_idempotent(t2).unwrap(),
        EnqueueOutcome::Duplicate("t1".into())
    );
    assert_eq!(pq.queue().len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cap_survives_restart_and_checkpoint() {
    let dir = tmpdir("cap-restart");
    let mut q = PersistentQueue::open(&dir, "demo").unwrap();
    q.enqueue(demo_task("t1")).unwrap();
    q.set_max_depth(Some(2)).unwrap();
    q.enqueue(demo_task("t2")).unwrap();
    assert!(q.enqueue(demo_task("t3")).is_err());
    // Restart: the cap is replayed from the journal, and the third
    // task was never journaled, so it stays gone.
    drop(q);
    let mut q = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(q.queue().max_depth(), Some(2));
    assert_eq!(q.queue().live_len(), 2);
    assert!(q.enqueue(demo_task("t3")).is_err());
    // Checkpoint folds the cap into the snapshot; the journal is
    // truncated, so the reopen below reads the snapshot only.
    q.checkpoint().unwrap();
    drop(q);
    let q = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(q.queue().max_depth(), Some(2));
    assert_eq!(q.queue().live_len(), 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rejected_enqueue_writes_no_journal_record() {
    let dir = tmpdir("cap-no-journal");
    let mut q = PersistentQueue::open(&dir, "demo").unwrap();
    q.set_max_depth(Some(1)).unwrap();
    q.enqueue(demo_task("t1")).unwrap();
    assert!(matches!(
        q.enqueue(demo_task("t2")).unwrap_err(),
        rust_queue::persist::PersistError::Queue(QueueError::QueueFull { .. })
    ));
    // The journal holds exactly the cap change + the one accepted
    // enqueue: a restart must not resurrect the rejected task.
    let journal = fs::read_to_string(dir.join("journal.log")).unwrap();
    assert_eq!(journal.lines().count(), 2);
    drop(q);
    let q = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(q.queue().live_len(), 1);
    assert!(q.queue().get("t2").is_none());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cap_replay_does_not_block_restoring_over_cap_tasks() {
    // A cap lowered below the live count must not stop a restart
    // from restoring the tasks that were already there.
    let dir = tmpdir("cap-replay-over");
    let mut q = PersistentQueue::open(&dir, "demo").unwrap();
    q.enqueue(demo_task("t1")).unwrap();
    q.enqueue(demo_task("t2")).unwrap();
    q.set_max_depth(Some(1)).unwrap();
    drop(q);
    let q = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(q.queue().max_depth(), Some(1));
    assert_eq!(q.queue().live_len(), 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn clearing_cap_is_journaled_too() {
    let dir = tmpdir("cap-clear");
    let mut q = PersistentQueue::open(&dir, "demo").unwrap();
    q.set_max_depth(Some(1)).unwrap();
    q.enqueue(demo_task("t1")).unwrap();
    assert!(q.enqueue(demo_task("t2")).is_err());
    q.set_max_depth(None).unwrap();
    q.enqueue(demo_task("t2")).unwrap();
    drop(q);
    let q = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(q.queue().max_depth(), None);
    assert_eq!(q.queue().live_len(), 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn aging_config_survives_journal_replay_and_changes_claim_order() {
    let dir = tmpdir("pq-aging-journal");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.set_aging(AgingConfig::new(60, 2)).unwrap();
        let mut old_low = Task::new("old-low", "demo", serde_json::json!({"job": "old"}))
            .with_priority(Priority::Low);
        old_low.created_at = 0;
        pq.enqueue(old_low).unwrap();
        let mut fresh_high = Task::new("fresh-high", "demo", serde_json::json!({"job": "fresh"}))
            .with_priority(Priority::High);
        fresh_high.created_at = 1000;
        pq.enqueue(fresh_high).unwrap();
    } // "crash": drop without checkpoint, journal only
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().aging(), AgingConfig::new(60, 2));
    // The replayed config ages the old Low task to High, so it wins
    // the FIFO tie-break against the fresh High task.
    let claimed = pq.claim(1000, 30).unwrap().unwrap();
    assert_eq!(claimed.task.id, "old-low");
    assert_eq!(claimed.effective_priority, Priority::High);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn aging_config_survives_checkpoint_snapshot() {
    let dir = tmpdir("pq-aging-checkpoint");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.set_aging(AgingConfig::new(120, 1)).unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.checkpoint().unwrap();
    }
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().aging(), AgingConfig::new(120, 1));
    assert_eq!(pq.queue().len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn aging_set_record_round_trips_through_journal_replay() {
    let dir = tmpdir("pq-aging-record");
    let path = dir.join("journal.log");
    let records = vec![
        Record::AgingSet {
            aging: AgingConfig::new(60, 2),
        },
        Record::Enqueued {
            task: demo_task("t1"),
        },
        Record::AgingSet { aging: None },
    ];
    {
        let mut journal = Journal::open(&path).unwrap();
        for r in &records {
            journal.append(r).unwrap();
        }
    }
    let replayed = replay(&path).unwrap();
    assert_eq!(replayed.records.len(), 3);
    let mut q = Queue::new("demo");
    for record in &replayed.records {
        q.apply_record(record).unwrap();
    }
    // The last record cleared aging again.
    assert_eq!(q.aging(), None);
    assert_eq!(q.len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn snapshot_without_aging_field_still_loads_as_no_aging() {
    // Snapshots written before aging existed carry no `aging` key;
    // the serde default must keep them loadable (aging off).
    let dir = tmpdir("pq-aging-old-snapshot");
    let path = dir.join("snapshot.json");
    fs::write(
        &path,
        r#"{"format_version":1,"queue":"demo","tasks":[],"dead":[],"max_depth":null}"#,
    )
    .unwrap();
    let snap = Snapshot::read_from(&path).unwrap().expect("snapshot");
    assert_eq!(snap.aging, None);
    assert_eq!(snap.max_depth, None);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn result_survives_restart_via_journal() {
    let dir = tmpdir("result-journal");
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    pq.enqueue(demo_task("t1")).unwrap();
    let claimed = pq.claim(1_000_000, 30).unwrap().expect("claimable");
    assert_eq!(claimed.task.attempts, 1);
    pq.ack_with_result("t1", Some(serde_json::json!({"rows": 7})), 1_000_005)
        .unwrap();
    drop(pq);
    let reopened = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(reopened.skipped_journal_lines(), 0);
    let stored = reopened
        .queue()
        .result("t1")
        .expect("result survived restart");
    assert_eq!(stored.result, serde_json::json!({"rows": 7}));
    assert_eq!(stored.finished_at, 1_000_005);
    assert_eq!(stored.attempts, 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn result_survives_checkpoint_snapshot() {
    let dir = tmpdir("result-snapshot");
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    pq.enqueue(demo_task("t1")).unwrap();
    pq.claim(1_000_000, 30).unwrap();
    pq.ack_with_result("t1", Some(serde_json::json!({"ok": true})), 1_000_005)
        .unwrap();
    pq.checkpoint().unwrap();
    // The journal is empty after the checkpoint, so the result must
    // come back from the snapshot alone.
    assert_eq!(fs::read_to_string(dir.join("journal.log")).unwrap(), "");
    drop(pq);
    let reopened = PersistentQueue::open(&dir, "demo").unwrap();
    let stored = reopened
        .queue()
        .result("t1")
        .expect("result survived checkpoint");
    assert_eq!(stored.result, serde_json::json!({"ok": true}));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn old_style_journal_ack_without_result_replays_as_plain_ack() {
    // A journal written before results existed carries no `result`
    // field on its ack record. Replaying it must still remove the
    // task and store nothing — never fail the open.
    let dir = tmpdir("result-old-journal");
    let task_json = serde_json::to_string(&demo_task("t1")).unwrap();
    let lines = format!(
        "{{\"op\":\"enqueued\",\"task\":{task_json}}}\n\
         {{\"op\":\"claimed\",\"id\":\"t1\",\"attempts\":1,\"claim_deadline\":1000030}}\n\
         {{\"op\":\"acked\",\"id\":\"t1\"}}\n"
    );
    fs::write(dir.join("journal.log"), lines).unwrap();
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.skipped_journal_lines(), 0);
    assert!(pq.queue().get("t1").is_none());
    assert!(pq.queue().result("t1").is_none());
    assert_eq!(pq.queue().results_len(), 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn extended_claim_survives_restart_via_journal() {
    let dir = tmpdir("pq-extend");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        let claimed = pq.claim(1_000, 30).unwrap().unwrap();
        assert_eq!(claimed.claim_deadline, 1_030);
        // 10s into the work, renew for 60s: the new deadline is 1070,
        // and that is what the journal must remember.
        assert_eq!(pq.extend_claim("t1", 1_010, 60).unwrap(), 1_070);
    } // crash while claimed, no ack
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    // Past the original deadline but before the extended one: the
    // task is still invisible, so the extension really was replayed.
    assert!(pq.claim(1_040, 30).unwrap().is_none());
    let reclaimed = pq.claim(1_071, 30).unwrap().unwrap();
    assert_eq!(reclaimed.task.id, "t1");
    assert_eq!(reclaimed.task.attempts, 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn extended_claim_survives_checkpoint() {
    let dir = tmpdir("pq-extend-checkpoint");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.claim(1_000, 30).unwrap().unwrap();
        pq.extend_claim("t1", 1_010, 60).unwrap();
        pq.checkpoint().unwrap();
    }
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert!(pq.claim(1_040, 30).unwrap().is_none());
    assert_eq!(pq.claim(1_071, 30).unwrap().unwrap().task.id, "t1");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rejected_extension_writes_no_journal_record() {
    let dir = tmpdir("pq-extend-rejected");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        // Never claimed: the extension is rejected, and the journal
        // must stay exactly as it was (one Enqueued line).
        assert!(pq.extend_claim("t1", 1_000, 30).is_err());
        let journal = fs::read_to_string(dir.join("journal.log")).unwrap();
        assert_eq!(journal.lines().count(), 1);
        assert!(journal.contains("\"enqueued\""));
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn paused_state_survives_journal_replay() {
    let dir = tmpdir("pq-paused-journal");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.set_paused(true).unwrap();
        // A restart must not silently resume the queue.
    } // "crash": drop without checkpoint, journal only
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert!(pq.queue().is_paused());
    assert!(pq.claim(1000, 30).unwrap().is_none());
    // The task waited, unclaimed — resume and it claims fine.
    pq.set_paused(false).unwrap();
    assert!(pq.claim(1000, 30).unwrap().is_some());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn priority_change_survives_journal_replay() {
    let dir = tmpdir("pq-priority-journal");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.enqueue(demo_task("t2")).unwrap();
        // Demote t1 below t2: a restart must keep the new order.
        assert_eq!(
            pq.set_priority("t1", Priority::Normal).unwrap(),
            Priority::High
        );
        // A rejected change journals nothing: a claimed task cannot
        // move, so the journal has no PriorityChanged for t2.
        let claimed = pq.claim(1000, 30).unwrap().expect("t2 claimable");
        assert_eq!(claimed.task.id, "t2");
        assert!(pq.set_priority("t2", Priority::Low).is_err());
    } // "crash": drop without checkpoint, journal only
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().get("t1").unwrap().priority, Priority::Normal);
    // t2's lease lapses at 1030; both are claimable again — t2
    // (High) still outranks the demoted t1, so the demotion
    // survived the replay (had t1 kept High, the id tie-break
    // would have picked t1 first).
    let claimed = pq.claim(1031, 30).unwrap().expect("t2 claimable");
    assert_eq!(claimed.task.id, "t2");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn priority_change_survives_checkpoint_snapshot() {
    let dir = tmpdir("pq-priority-checkpoint");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.set_priority("t1", Priority::Low).unwrap();
        pq.checkpoint().unwrap();
    }
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().get("t1").unwrap().priority, Priority::Low);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn paused_state_survives_checkpoint_snapshot() {
    let dir = tmpdir("pq-paused-checkpoint");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.set_paused(true).unwrap();
        pq.checkpoint().unwrap();
    }
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert!(pq.queue().is_paused());
    assert_eq!(pq.queue().len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn paused_set_record_round_trips_through_journal_replay() {
    let dir = tmpdir("pq-paused-record");
    let path = dir.join("journal.log");
    let records = vec![
        Record::PausedSet { paused: true },
        Record::Enqueued {
            task: demo_task("t1"),
        },
        Record::PausedSet { paused: false },
    ];
    {
        let mut journal = Journal::open(&path).unwrap();
        for r in &records {
            journal.append(r).unwrap();
        }
    }
    let replayed = replay(&path).unwrap();
    assert_eq!(replayed.skipped_lines, 0);
    assert_eq!(replayed.records.len(), 3);
    let mut q = Queue::new("demo");
    for record in &replayed.records {
        q.apply_record(record).unwrap();
    }
    assert!(!q.is_paused());
    assert_eq!(q.len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn batch_ack_survives_journal_replay() {
    let dir = tmpdir("pq-batch-ack-journal");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.enqueue(demo_task("t2")).unwrap();
        pq.enqueue(demo_task("t3")).unwrap();
        pq.claim_many(1000, 30, 3).unwrap();
        let (acked, errors) = pq
            .ack_many(
                &["t1".to_string(), "t2".to_string(), "nope".to_string()],
                1000,
            )
            .unwrap();
        assert_eq!(acked, vec!["t1".to_string(), "t2".to_string()]);
        assert_eq!(errors.len(), 1);
    } // "crash": drop without checkpoint, journal only
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    // Only t3 is left, still claimed (len counts queued tasks only).
    assert_eq!(pq.queue().len(), 0);
    let t3 = pq.queue().get("t3").expect("t3 survives");
    assert_eq!(t3.state, TaskState::Claimed);
    assert!(pq.queue().get("t1").is_none());
    assert!(pq.queue().get("t2").is_none());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn batch_fail_survives_journal_replay() {
    let dir = tmpdir("pq-batch-fail-journal");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.enqueue(demo_task("t2")).unwrap();
        pq.claim_many(1000, 30, 2).unwrap();
        let (failed, errors) = pq
            .fail_many(&["t1".to_string(), "t2".to_string()], 1000)
            .unwrap();
        assert_eq!(failed.len(), 2);
        assert!(errors.is_empty());
    } // "crash": drop without checkpoint, journal only
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    // Both tasks retry with the default fixed 5s backoff, so neither
    // is claimable at 1001, but both are back at 1005.
    assert!(pq.claim(1001, 30).unwrap().is_none());
    let claimed = pq.claim(1005, 30).unwrap().unwrap();
    assert!(claimed.task.id == "t1" || claimed.task.id == "t2");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rate_limit_survives_restart_and_checkpoint() {
    let dir = tmpdir("rate-limit-restart");
    let mut q = PersistentQueue::open(&dir, "demo").unwrap();
    q.set_rate_limit(RateLimit::new(1.0, 2)).unwrap();
    q.enqueue(demo_task("t1")).unwrap();
    q.enqueue(demo_task("t2")).unwrap();
    // Burst spent (all tasks stamp created_at 0, so no refill):
    // the third enqueue is rejected.
    assert!(matches!(
        q.enqueue(demo_task("t3")).unwrap_err(),
        rust_queue::persist::PersistError::Queue(QueueError::RateLimited { .. })
    ));
    // Restart: the limit is replayed from the journal, and the third
    // task was never journaled, so it stays gone. The bucket refills
    // on restart (burst 2), so the next two enqueues are admitted
    // again before the bucket empties.
    drop(q);
    let mut q = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(q.queue().rate_limit(), RateLimit::new(1.0, 2));
    assert_eq!(q.queue().live_len(), 2);
    q.enqueue(demo_task("t3")).unwrap();
    q.enqueue(demo_task("t4")).unwrap();
    assert!(q.enqueue(demo_task("t5")).is_err());
    // Checkpoint folds the limit into the snapshot; the journal is
    // truncated, so the reopen below reads the snapshot only.
    q.checkpoint().unwrap();
    drop(q);
    let q = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(q.queue().rate_limit(), RateLimit::new(1.0, 2));
    assert_eq!(q.queue().live_len(), 4);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rate_limited_enqueue_writes_no_journal_record() {
    let dir = tmpdir("rate-limit-no-journal");
    let mut q = PersistentQueue::open(&dir, "demo").unwrap();
    q.set_rate_limit(RateLimit::new(1.0, 1)).unwrap();
    q.enqueue(demo_task("t1")).unwrap();
    assert!(matches!(
        q.enqueue(demo_task("t2")).unwrap_err(),
        rust_queue::persist::PersistError::Queue(QueueError::RateLimited { .. })
    ));
    // The journal holds exactly the limit change + the one accepted
    // enqueue: a restart must not resurrect the rejected task.
    let journal = fs::read_to_string(dir.join("journal.log")).unwrap();
    assert_eq!(journal.lines().count(), 2);
    drop(q);
    let q = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(q.queue().live_len(), 1);
    assert!(q.queue().get("t2").is_none());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rate_limit_set_record_round_trips_through_journal_replay() {
    let dir = tmpdir("pq-rate-limit-record");
    let path = dir.join("journal.log");
    let records = vec![
        Record::RateLimitSet {
            rate_limit: RateLimit::new(5.0, 2),
        },
        Record::Enqueued {
            task: demo_task("t1"),
        },
        Record::RateLimitSet { rate_limit: None },
    ];
    {
        let mut journal = Journal::open(&path).unwrap();
        for r in &records {
            journal.append(r).unwrap();
        }
    }
    let replayed = replay(&path).unwrap();
    assert_eq!(replayed.records.len(), 3);
    let mut q = Queue::new("demo");
    for record in &replayed.records {
        q.apply_record(record).unwrap();
    }
    // The last record cleared the limit again.
    assert_eq!(q.rate_limit(), None);
    assert_eq!(q.len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn snapshot_without_rate_limit_field_still_loads_as_unlimited() {
    // Snapshots written before rate limiting existed carry no
    // `rate_limit` key; the serde default must keep them loadable
    // (unlimited).
    let dir = tmpdir("pq-rate-limit-old-snapshot");
    let path = dir.join("snapshot.json");
    fs::write(
        &path,
        r#"{"format_version":1,"queue":"demo","tasks":[],"dead":[],"max_depth":null,"aging":null}"#,
    )
    .unwrap();
    let snap = Snapshot::read_from(&path).unwrap().expect("snapshot");
    assert_eq!(snap.rate_limit, None);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn import_survives_journal_replay() {
    let dir = tmpdir("pq-import-journal");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("existing")).unwrap();
        // A dump from another queue: one live task, one dead one,
        // one duplicate of the task already here (skipped).
        let mut live = demo_task("imported-live");
        live.created_at = 10;
        let mut dead = demo_task("imported-dead");
        dead.state = TaskState::Dead;
        dead.attempts = 3;
        let outcome = pq
            .import_tasks(vec![live, dead, demo_task("existing")], 100)
            .unwrap();
        assert_eq!(outcome.imported, vec!["imported-live", "imported-dead"]);
        assert_eq!(outcome.skipped.len(), 1);
        assert_eq!(outcome.skipped[0].0, "existing");
    } // "crash": drop without checkpoint, journal only
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(
        pq.queue().get("imported-live").unwrap().state,
        TaskState::Queued
    );
    let dead = pq.queue().get_task("imported-dead").unwrap();
    assert_eq!(dead.state, TaskState::Dead);
    assert_eq!(dead.attempts, 3);
    assert_eq!(pq.queue().len(), 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn import_survives_checkpoint_snapshot() {
    let dir = tmpdir("pq-import-checkpoint");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        let mut dead = demo_task("imported-dead");
        dead.state = TaskState::Dead;
        dead.attempts = 2;
        let outcome = pq
            .import_tasks(vec![demo_task("imported-live"), dead], 100)
            .unwrap();
        assert_eq!(outcome.imported.len(), 2);
        pq.checkpoint().unwrap();
    }
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert!(pq.queue().get("imported-live").is_some());
    assert_eq!(
        pq.queue().get_task("imported-dead").unwrap().state,
        TaskState::Dead
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn import_of_nothing_journals_nothing() {
    let dir = tmpdir("pq-import-empty");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        // Every task is a duplicate: nothing lands, so the journal
        // gains no Imported record — a restart replays exactly the
        // same state.
        let outcome = pq.import_tasks(vec![demo_task("t1")], 100).unwrap();
        assert!(outcome.imported.is_empty());
        assert_eq!(outcome.skipped.len(), 1);
        let journal = fs::read_to_string(dir.join("journal.log")).unwrap();
        assert!(!journal.contains("\"imported\""), "{journal}");
    }
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cancelled_task_stays_cancelled_across_reopen() {
    let dir = tmpdir("pq-cancel");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.enqueue(demo_task("t2")).unwrap();
        let cancelled = pq.cancel("t1").unwrap();
        assert_eq!(cancelled.id, "t1");
        // A claimed task cannot be cancelled, and the rejection
        // journals nothing — the task is still there after reopen.
        let claimed = pq.claim(1_000_000, 30).unwrap().unwrap();
        assert_eq!(claimed.task.id, "t2");
        assert!(pq.cancel("t2").is_err());
    } // "crash": drop without checkpoint
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    // len() counts Queued tasks only, and t2 is claimed — so check
    // presence directly instead of the count.
    assert!(pq.queue().get("t1").is_none());
    assert!(pq.queue().get("t2").is_some());
    assert_eq!(pq.queue().get("t2").unwrap().state, TaskState::Claimed);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn visibility_timeout_survives_journal_replay() {
    let dir = tmpdir("pq-vistimeout-journal");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.set_visibility_timeout(300).unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
    } // "crash": drop without checkpoint, journal only
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().visibility_timeout_secs(), 300);
    assert_eq!(pq.queue().len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn visibility_timeout_survives_checkpoint_snapshot() {
    let dir = tmpdir("pq-vistimeout-checkpoint");
    {
        let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
        pq.set_visibility_timeout(600).unwrap();
        pq.enqueue(demo_task("t1")).unwrap();
        pq.checkpoint().unwrap();
    }
    let pq = PersistentQueue::open(&dir, "demo").unwrap();
    assert_eq!(pq.queue().visibility_timeout_secs(), 600);
    assert_eq!(pq.queue().len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn visibility_timeout_rejection_journals_nothing() {
    let dir = tmpdir("pq-vistimeout-reject");
    let mut pq = PersistentQueue::open(&dir, "demo").unwrap();
    pq.set_visibility_timeout(120).unwrap();
    assert!(pq.set_visibility_timeout(0).is_err());
    assert!(pq.set_visibility_timeout(86_401).is_err());
    assert_eq!(pq.queue().visibility_timeout_secs(), 120);
    let journal = fs::read_to_string(dir.join("journal.log")).unwrap();
    assert_eq!(journal.lines().count(), 1);
    assert!(journal.contains("visibility_timeout_set"));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn snapshot_without_visibility_timeout_defaults_to_thirty() {
    // Snapshots written before the timeout existed carry no field:
    // they must still load, with the historical 30 s behaviour.
    let dir = tmpdir("pq-vistimeout-oldsnap");
    let path = dir.join("snapshot.json");
    fs::write(
        &path,
        r#"{"format_version":1,"queue":"demo","tasks":[],"dead":[],"max_depth":null,"aging":null,"rate_limit":null,"results":[],"paused":false}"#,
    )
    .unwrap();
    let snap = Snapshot::read_from(&path).unwrap().unwrap();
    assert_eq!(snap.visibility_timeout_secs, 30);
    let q = Queue::restore(snap);
    assert_eq!(q.visibility_timeout_secs(), 30);
    let _ = fs::remove_dir_all(&dir);
}
