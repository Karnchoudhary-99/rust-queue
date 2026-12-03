//! Persistence tests: journal replay, torn-line tolerance, snapshots.
use rust_queue::persist::{replay, Journal, Record, Snapshot};
use rust_queue::{Priority, Queue, Task, TaskState};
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
        Record::Acked { id: "t1".into() },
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
    let restored = Queue::restore(snap.queue, snap.tasks, snap.dead);
    assert_eq!(restored.len(), 2);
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
