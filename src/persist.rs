//! Durable persistence: an append-only journal of mutation records,
//! plus point-in-time snapshots.
//!
//! Layout inside a data directory (one queue per directory):
//!
//! - `journal.log` — one JSON object per line, each a [`Record`].
//!   Every mutation is appended and `fsync`ed *before* it is applied
//!   in memory, so a crash can only lose the very last record — and a
//!   torn final line is skipped on replay.
//! - `snapshot.json` — a full copy of the queue, written atomically
//!   (temp file + rename) by [`PersistentQueue::checkpoint`], after which
//!   the journal is truncated.

use crate::aging::AgingConfig;
use crate::queue::{
    BatchAcked, BatchFailed, ClaimedTask, EnqueueOutcome, Queue, QueueError,
    MAX_CLAIM_EXTENSION_SECS,
};
use crate::rate_limit::RateLimit;
use crate::result::TaskResult;
use crate::task::{Priority, Task, TaskState};
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

/// One durable mutation, stored as a single JSON line in the journal.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Record {
    /// A task was enqueued.
    Enqueued { task: Task },
    /// A task was claimed; `attempts` is the new attempt count.
    Claimed {
        id: String,
        attempts: u32,
        claim_deadline: u64,
    },
    /// A claimed task's visibility timeout was extended; `claim_deadline`
    /// is the new deadline. Replay sets the deadline — the task must
    /// still be claimed at that point in the journal (an extension
    /// followed by an ack replays in order, so this never resurrects
    /// a finished task).
    ClaimExtended { id: String, claim_deadline: u64 },
    /// A claimed task was acknowledged (removed). `result` is the
    /// return value the worker handed back, if any — it is stored
    /// alongside the ack so a restart replays the same stored result.
    /// Journal lines written before results existed carry no `result`
    /// field; they still decode (`None`) and replay as plain acks.
    Acked {
        id: String,
        #[serde(default)]
        result: Option<TaskResult>,
    },
    /// A claimed task failed; `state` is the state it moved to
    /// (`Queued` for a retry, `Dead` for dead-lettering) and
    /// `not_before` is its new earliest-claim time.
    Failed {
        id: String,
        state: TaskState,
        not_before: u64,
    },
    /// A dead-lettered task was requeued. `task` is the reset copy
    /// (state `Queued`, attempts 0 — see
    /// [`Task::reset_for_requeue`](crate::task::Task::reset_for_requeue)).
    /// Replay removes it from the dead list and inserts it live.
    DeadRequeued { task: Task },
    /// One dead-lettered task was discarded permanently.
    DeadDiscarded { id: String },
    /// One queued task was cancelled (see
    /// [`Queue::cancel`](crate::queue::Queue::cancel)). Replay
    /// removes it from the live tasks; the task was queued when the
    /// record was written, so replay finds it there.
    Cancelled { id: String },
    /// The whole dead-letter list was purged.
    DeadPurged,
    /// Tasks whose TTL passed were dropped by an expiry sweep.
    /// `ids` is what [`Queue::expire`](crate::queue::Queue::expire)
    /// returned. Replay removes each id from the live tasks (a
    /// claimed task past its deadline is dropped too); ids already
    /// gone — acked between sweep and replay — are skipped, so a
    /// replay never fails on a stale expiry.
    Expired { ids: Vec<String> },
    /// The whole queue was purged (live + dead tasks dropped).
    Purged,
    /// The live-task cap changed (see
    /// [`Queue::set_max_depth`](crate::queue::Queue::set_max_depth)).
    /// `None` clears the cap. Replay just sets the field — a cap
    /// change never drops or resurrects tasks.
    MaxDepthSet { limit: Option<usize> },
    /// The priority-aging config changed (see
    /// [`Queue::set_aging`](crate::queue::Queue::set_aging)).
    /// `None` turns aging off. Replay just sets the field — a config
    /// change never drops or resurrects tasks, and waiting tasks
    /// start earning boosts from their enqueue time.
    AgingSet { aging: Option<AgingConfig> },
    /// The intake rate limit changed (see
    /// [`Queue::set_rate_limit`](crate::queue::Queue::set_rate_limit)).
    /// `None` turns limiting off. Replay just sets the config and
    /// refills the bucket to a full burst — the bucket itself is
    /// in-memory, so a restart refills it too.
    RateLimitSet { rate_limit: Option<RateLimit> },
    /// The queue was paused (`true`) or resumed (`false`) — see
    /// [`Queue::set_paused`](crate::queue::Queue::set_paused)).
    /// Replay just sets the flag: pausing never drops tasks and
    /// resuming never replays claims, so the queued tasks are
    /// claimable again exactly as they were.
    PausedSet { paused: bool },
    /// The per-queue visibility timeout changed (see
    /// [`Queue::set_visibility_timeout`](crate::queue::Queue::set_visibility_timeout)).
    /// Replay just sets the field — a timeout change never drops
    /// or resurrects tasks, and tasks already claimed keep the
    /// deadline they were claimed with.
    VisibilityTimeoutSet { secs: u64 },
    /// A queued task's priority changed (see
    /// [`Queue::set_priority`](crate::queue::Queue::set_priority)).
    /// Replay just sets the field — the task's `created_at` is
    /// untouched, so aging boosts keep accruing from its enqueue
    /// time, and the new priority takes effect on the next claim.
    PriorityChanged { id: String, priority: Priority },
    /// Tasks were imported by a dump restore (see
    /// [`Queue::import_tasks`](crate::queue::Queue::import_tasks)).
    /// `tasks` holds only the tasks that actually landed, already
    /// normalized (claimed back to `Queued`, stamped with this
    /// queue's name) — skipped tasks are not journaled at all, so
    /// replay inserts the record as-is and agrees with the live
    /// import exactly.
    Imported { tasks: Vec<Task> },
}

/// What can go wrong while reading or writing durable state.
#[derive(Debug, thiserror::Error)]
pub enum PersistError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt snapshot: {0}")]
    CorruptSnapshot(#[from] serde_json::Error),
    #[error("queue error: {0}")]
    Queue(#[from] crate::queue::QueueError),
}

/// Append-only journal file.
pub struct Journal {
    path: PathBuf,
    writer: BufWriter<File>,
}

impl Journal {
    /// Open (creating if needed) the journal at `path`, in append mode.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, PersistError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            path,
            writer: BufWriter::new(file),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Append one record and fsync, so it survives a process crash.
    pub fn append(&mut self, record: &Record) -> Result<(), PersistError> {
        let mut line = serde_json::to_string(record).expect("record is serializable");
        line.push('\n');
        self.writer.write_all(line.as_bytes())?;
        self.writer.flush()?;
        self.writer.get_ref().sync_all()?;
        Ok(())
    }

    /// Truncate the journal to empty (used after a checkpoint snapshot).
    /// The writer buffer is always empty here — `append` flushes and
    /// fsyncs every record — but flush explicitly so the truncate can
    /// never resurrect buffered bytes.
    pub fn truncate(&mut self) -> Result<(), PersistError> {
        self.writer.flush()?;
        self.writer.get_ref().sync_all()?;
        let file = File::create(&self.path)?;
        file.sync_all()?;
        drop(file);
        let file = OpenOptions::new().append(true).open(&self.path)?;
        self.writer = BufWriter::new(file);
        Ok(())
    }
}

/// The result of replaying a journal file.
#[derive(Debug, Default)]
pub struct Replay {
    /// Records that parsed and replay in file order.
    pub records: Vec<Record>,
    /// Lines that could not be parsed (blank lines excluded).
    /// A torn final line from a crash mid-write lands here.
    pub skipped_lines: usize,
}

/// Read every record from a journal file, in order.
/// Malformed lines are counted in `skipped_lines` and skipped — a crash
/// while appending can tear the last line, and that must not lose the
/// records that were already durable.
pub fn replay(path: impl AsRef<Path>) -> Result<Replay, PersistError> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok(Replay::default());
    }
    let file = File::open(path)?;
    let mut out = Replay::default();
    for line in BufReader::new(file).lines() {
        let line = line?;
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str::<Record>(line) {
            Ok(record) => out.records.push(record),
            Err(_) => out.skipped_lines += 1,
        }
    }
    Ok(out)
}

/// A queue whose every mutation is journaled before it is applied.
///
/// Open with [`PersistentQueue::open`]: the snapshot (if any) is loaded,
/// then the journal is replayed on top. Dropping the value is a "crash":
/// reopening the same directory restores the exact state, minus at most
/// a torn final journal line.
pub struct PersistentQueue {
    queue: Queue,
    journal: Journal,
    snapshot_path: PathBuf,
    /// Journal lines skipped as malformed during the last open.
    skipped_journal_lines: usize,
}

impl PersistentQueue {
    /// Open (or create) the durable queue in `dir`, named `name`.
    /// A snapshot in the directory wins over `name` — it is the truth
    /// about what the queue was called.
    pub fn open(dir: impl AsRef<Path>, name: &str) -> Result<Self, PersistError> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir)?;
        let snapshot_path = dir.join("snapshot.json");
        let journal_path = dir.join("journal.log");
        let mut queue = match Snapshot::read_from(&snapshot_path)? {
            Some(snap) => Queue::restore(snap),
            None => Queue::new(name),
        };
        let Replay {
            records,
            skipped_lines,
        } = replay(&journal_path)?;
        for record in &records {
            queue.apply_record(record)?;
        }
        let journal = Journal::open(journal_path)?;
        Ok(Self {
            queue,
            journal,
            snapshot_path,
            skipped_journal_lines: skipped_lines,
        })
    }

    /// The in-memory queue (read-only view).
    pub fn queue(&self) -> &Queue {
        &self.queue
    }

    /// Malformed journal lines skipped when this queue was opened.
    pub fn skipped_journal_lines(&self) -> usize {
        self.skipped_journal_lines
    }

    /// Enqueue a task; the record is fsynced before the task is visible.
    /// Dependencies are validated *before* journaling: a rejected
    /// enqueue (unknown dependency, cycle, duplicate) must not leave
    /// a journal record that a replay would choke on. The capacity
    /// cap is checked before journaling too, for the same reason: a
    /// rejected enqueue must leave no trace a restart could resurrect.
    /// The rate-limit bucket is checked before journaling as well —
    /// a rate-limited enqueue writes nothing, and the bucket's clock
    /// is the task's `created_at` (stamped by the server on intake).
    pub fn enqueue(&mut self, task: Task) -> Result<(), PersistError> {
        self.queue.validate_tasks(std::slice::from_ref(&task))?;
        self.queue.check_capacity(1)?;
        self.queue.check_rate_limit(1, task.created_at)?;
        self.journal
            .append(&Record::Enqueued { task: task.clone() })?;
        Ok(self.queue.enqueue(task)?)
    }

    /// Idempotent enqueue (see
    /// [`Queue::enqueue_idempotent`](crate::queue::Queue::enqueue_idempotent)).
    /// A duplicate writes nothing to the journal: the original
    /// `Enqueued` record is already durable, and replaying it
    /// reproduces the same key lookup, so a restart can never turn a
    /// duplicate into a second task.
    pub fn enqueue_idempotent(&mut self, task: Task) -> Result<EnqueueOutcome, PersistError> {
        if let Some(key) = task.idempotency_key.clone() {
            if let Some(existing) = self.queue.find_by_idempotency_key(&key) {
                return Ok(EnqueueOutcome::Duplicate(existing.id.clone()));
            }
        }
        self.queue.validate_tasks(std::slice::from_ref(&task))?;
        self.queue.check_capacity(1)?;
        self.queue.check_rate_limit(1, task.created_at)?;
        self.journal
            .append(&Record::Enqueued { task: task.clone() })?;
        self.queue.enqueue(task)?;
        Ok(EnqueueOutcome::Enqueued)
    }

    /// Claim the highest-priority ready task, journaling the claim first.
    pub fn claim(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
    ) -> Result<Option<ClaimedTask>, PersistError> {
        // Expired claims return deterministically; requeueing is not a
        // journaled mutation, so it is safe to run before the peek.
        self.queue.requeue_expired(now);
        let Some(next) = self.queue.next_claimable(now) else {
            return Ok(None);
        };
        let record = Record::Claimed {
            id: next.id.clone(),
            attempts: next.attempts + 1,
            claim_deadline: now + visibility_timeout_secs,
        };
        // A journal failure must not apply the claim: the task stays queued.
        self.journal.append(&record)?;
        Ok(self.queue.claim(now, visibility_timeout_secs))
    }

    /// Extend a claimed task's visibility timeout, journaling the
    /// new deadline first. Validation runs before anything is
    /// journaled (mirroring [`PersistentQueue::claim`]): a rejected
    /// extension leaves no record a replay would choke on, and a
    /// journal failure leaves the in-memory deadline untouched.
    pub fn extend_claim(
        &mut self,
        id: &str,
        now: u64,
        extra_secs: u64,
    ) -> Result<u64, PersistError> {
        if extra_secs == 0 || extra_secs > MAX_CLAIM_EXTENSION_SECS {
            return Err(QueueError::InvalidExtension(format!(
                "extra_secs must be in 1..={MAX_CLAIM_EXTENSION_SECS}, got {extra_secs}"
            ))
            .into());
        }
        let task = self
            .queue
            .get(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Claimed || task.claim_deadline <= now {
            return Err(QueueError::NotClaimed(id.into()).into());
        }
        let deadline = now + extra_secs;
        self.journal.append(&Record::ClaimExtended {
            id: id.into(),
            claim_deadline: deadline,
        })?;
        Ok(self.queue.extend_claim(id, now, extra_secs)?)
    }

    /// Acknowledge a claimed task, journaling the ack first. No
    /// result is stored — use [`PersistentQueue::ack_with_result`]
    /// when the worker produced a return value.
    pub fn ack(&mut self, id: &str) -> Result<Task, PersistError> {
        self.ack_with_result(id, None, 0)
    }

    /// Acknowledge a claimed task with its result, journaling the ack
    /// (with the result) before it is applied in memory, so a crash
    /// can never lose a stored result — and a restart replays the
    /// same result with the same `finished_at` and `attempts`. The
    /// journal record is written even when the queue is already at
    /// its result cap: replay applies the same eviction, so memory
    /// and journal agree.
    pub fn ack_with_result(
        &mut self,
        id: &str,
        result: Option<serde_json::Value>,
        now: u64,
    ) -> Result<Task, PersistError> {
        let task = self
            .queue
            .get(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Claimed {
            return Err(QueueError::NotClaimed(id.into()).into());
        }
        let stored = result.map(|value| {
            TaskResult::new(
                task.id.clone(),
                task.queue.clone(),
                value,
                now,
                task.attempts,
            )
        });
        self.journal.append(&Record::Acked {
            id: id.into(),
            result: stored.clone(),
        })?;
        Ok(self
            .queue
            .ack_with_result(id, stored.map(|r| r.result), now)?)
    }

    /// Fail a claimed task (retry with backoff, or dead-letter),
    /// journaling the outcome first.
    pub fn fail(
        &mut self,
        id: &str,
        now: u64,
        backoff_secs: u64,
    ) -> Result<TaskState, PersistError> {
        let task = self
            .queue
            .get(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Claimed {
            return Err(QueueError::NotClaimed(id.into()).into());
        }
        let (state, not_before) = if task.attempts >= task.max_attempts {
            (TaskState::Dead, 0)
        } else {
            (TaskState::Queued, now + backoff_secs)
        };
        self.journal.append(&Record::Failed {
            id: id.into(),
            state,
            not_before,
        })?;
        Ok(self.queue.fail(id, now, backoff_secs)?)
    }

    /// Acknowledge several claimed tasks, journaling each ack first.
    /// Like [`PersistentQueue::claim_many`], each ack is its own
    /// durable record: a journal failure part-way through leaves
    /// the earlier acks applied and returns the error — the caller
    /// sees a partial batch, not a silent loss. Bad ids (unknown,
    /// or not claimed) are reported in `errors` and never journaled,
    /// so a rejected ack leaves no record a replay would choke on.
    /// No result is stored for any task. `now` is the ack time, so
    /// batch acks record processing samples like single acks do.
    pub fn ack_many(&mut self, ids: &[String], now: u64) -> Result<BatchAcked, PersistError> {
        let mut acked = Vec::new();
        let mut errors = Vec::new();
        for id in ids {
            let task = match self.queue.get(id) {
                Some(task) if task.state == TaskState::Claimed => task,
                Some(_) => {
                    errors.push((id.clone(), QueueError::NotClaimed(id.clone()).to_string()));
                    continue;
                }
                None => {
                    errors.push((id.clone(), QueueError::NotFound(id.clone()).to_string()));
                    continue;
                }
            };
            let _ = task;
            self.journal.append(&Record::Acked {
                id: id.clone(),
                result: None,
            })?;
            acked.push(self.queue.ack_with_result(id, None, now)?.id);
        }
        Ok((acked, errors))
    }

    /// Fail several claimed tasks with each task's own retry policy,
    /// journaling each outcome first. Same partial-batch rule as
    /// [`PersistentQueue::ack_many`]: a journal failure part-way
    /// through leaves the earlier failures applied and returns the
    /// error; bad ids are reported, never journaled.
    pub fn fail_many(&mut self, ids: &[String], now: u64) -> Result<BatchFailed, PersistError> {
        let mut failed = Vec::new();
        let mut errors = Vec::new();
        for id in ids {
            let task = match self.queue.get(id) {
                Some(task) if task.state == TaskState::Claimed => task,
                Some(_) => {
                    errors.push((id.clone(), QueueError::NotClaimed(id.clone()).to_string()));
                    continue;
                }
                None => {
                    errors.push((id.clone(), QueueError::NotFound(id.clone()).to_string()));
                    continue;
                }
            };
            let backoff_secs = task
                .retry_policy
                .delay_for_attempt(task.attempts, crate::retry::seed_for(&task.id));
            let (state, not_before) = if task.attempts >= task.max_attempts {
                (TaskState::Dead, 0)
            } else {
                (TaskState::Queued, now + backoff_secs)
            };
            self.journal.append(&Record::Failed {
                id: id.clone(),
                state,
                not_before,
            })?;
            let state = self.queue.fail_with_policy(id, now)?;
            failed.push((id.clone(), state));
        }
        Ok((failed, errors))
    }
    /// backoff, journaling the outcome first. The journaled
    /// `not_before` is the computed delay, so a replay reproduces
    /// the exact retry timing without re-evaluating the policy.
    pub fn fail_with_policy(&mut self, id: &str, now: u64) -> Result<TaskState, PersistError> {
        let task = self
            .queue
            .get(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Claimed {
            return Err(QueueError::NotClaimed(id.into()).into());
        }
        let backoff_secs = task
            .retry_policy
            .delay_for_attempt(task.attempts, crate::retry::seed_for(&task.id));
        let (state, not_before) = if task.attempts >= task.max_attempts {
            (TaskState::Dead, 0)
        } else {
            (TaskState::Queued, now + backoff_secs)
        };
        self.journal.append(&Record::Failed {
            id: id.into(),
            state,
            not_before,
        })?;
        Ok(self.queue.fail(id, now, backoff_secs)?)
    }

    /// Requeue a dead-lettered task with a fresh retry budget,
    /// journaling the reset copy first. A journal failure leaves the
    /// dead list untouched. The capacity cap is checked before
    /// journaling: a requeue into a full queue is rejected, not
    /// recorded.
    pub fn requeue_dead(&mut self, id: &str) -> Result<Task, PersistError> {
        let dead = self
            .queue
            .dead_tasks()
            .iter()
            .find(|t| t.id == id)
            .cloned()
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if self.queue.get(id).is_some() {
            return Err(QueueError::Duplicate(id.into(), self.queue.name().into()).into());
        }
        self.queue.check_capacity(1)?;
        let reset = dead.reset_for_requeue();
        self.journal.append(&Record::DeadRequeued { task: reset })?;
        Ok(self.queue.requeue_dead(id)?)
    }

    /// Discard one dead-lettered task permanently, journaling first.
    pub fn discard_dead(&mut self, id: &str) -> Result<Task, PersistError> {
        if self.queue.dead_tasks().iter().all(|t| t.id != id) {
            return Err(QueueError::NotFound(id.into()).into());
        }
        self.journal
            .append(&Record::DeadDiscarded { id: id.into() })?;
        Ok(self.queue.discard_dead(id)?)
    }

    /// Cancel one queued task permanently, journaling first so the
    /// cancellation survives a restart (and is captured by the next
    /// checkpoint's snapshot — the task is simply absent from it).
    /// An unknown id, or a claimed task, is rejected before anything
    /// is journaled, so a rejected cancel leaves no record a replay
    /// would choke on. Returns the cancelled task.
    pub fn cancel(&mut self, id: &str) -> Result<Task, PersistError> {
        let task = self
            .queue
            .get(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Queued {
            // A claimed task is already being worked on; a
            // dead-lettered task is not in the live map at all, so it
            // hit NotFound above.
            return Err(QueueError::NotQueued(id.into()).into());
        }
        self.journal.append(&Record::Cancelled { id: id.into() })?;
        Ok(self.queue.cancel(id)?)
    }

    /// Purge the whole dead-letter list, journaling first.
    pub fn purge_dead(&mut self) -> Result<usize, PersistError> {
        self.journal.append(&Record::DeadPurged)?;
        Ok(self.queue.purge_dead())
    }

    /// Enqueue several tasks at once, journaling each one before it
    /// is visible (same per-record fsync as a single enqueue). The
    /// batch is validated up front, so a duplicate rejects the whole
    /// batch before anything is journaled. The capacity cap is
    /// checked up front too, so a batch that would overflow the queue
    /// journals nothing.
    pub fn enqueue_many(&mut self, tasks: Vec<Task>) -> Result<(), PersistError> {
        self.queue.validate_tasks(&tasks)?;
        self.queue.check_capacity(tasks.len())?;
        let now = tasks.iter().map(|t| t.created_at).max().unwrap_or(0);
        self.queue.check_rate_limit(tasks.len(), now)?;
        for task in &tasks {
            self.journal
                .append(&Record::Enqueued { task: task.clone() })?;
        }
        Ok(self.queue.enqueue_many(tasks)?)
    }

    /// Claim up to `count` ready tasks, journaling each claim first.
    /// A journal failure part-way through leaves the earlier claims
    /// applied (each claim is its own durable record) and returns the
    /// error — the caller sees a partial batch, not a silent loss.
    pub fn claim_many(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
        count: usize,
    ) -> Result<Vec<ClaimedTask>, PersistError> {
        let mut out = Vec::new();
        for _ in 0..count {
            self.queue.requeue_expired(now);
            let Some(next) = self.queue.next_claimable(now) else {
                break;
            };
            let record = Record::Claimed {
                id: next.id.clone(),
                attempts: next.attempts + 1,
                claim_deadline: now + visibility_timeout_secs,
            };
            self.journal.append(&record)?;
            out.push(
                self.queue
                    .claim(now, visibility_timeout_secs)
                    .expect("peeked task is still claimable"),
            );
        }
        Ok(out)
    }

    /// Drop every task whose TTL has passed, journaling the ids first.
    /// An empty sweep writes nothing to the journal.
    pub fn expire(&mut self, now: u64) -> Result<Vec<String>, PersistError> {
        let ids: Vec<String> = self
            .queue
            .tasks()
            .filter(|t| t.is_expired(now))
            .map(|t| t.id.clone())
            .collect();
        if ids.is_empty() {
            return Ok(ids);
        }
        self.journal.append(&Record::Expired { ids: ids.clone() })?;
        Ok(self.queue.expire(now))
    }

    /// Purge the whole queue (live + dead tasks), journaling first.
    pub fn purge(&mut self) -> Result<(usize, usize), PersistError> {
        self.journal.append(&Record::Purged)?;
        Ok(self.queue.purge())
    }

    /// Set the live-task cap, journaling the change first so it
    /// survives a restart (and is captured by the next checkpoint's
    /// snapshot). Any limit is accepted — including one below the
    /// current live count, which only blocks new enqueues until the
    /// queue drains back under it.
    pub fn set_max_depth(&mut self, limit: Option<usize>) -> Result<(), PersistError> {
        self.journal.append(&Record::MaxDepthSet { limit })?;
        self.queue.set_max_depth(limit);
        Ok(())
    }

    /// Set the priority-aging config, journaling the change first so
    /// it survives a restart (and is captured by the next checkpoint's
    /// snapshot). A zero-interval config is rejected before anything
    /// is journaled, so a rejected change leaves no record a replay
    /// would choke on.
    pub fn set_aging(&mut self, aging: Option<AgingConfig>) -> Result<(), PersistError> {
        if let Some(cfg) = aging {
            if cfg.boost_every_secs == 0 {
                return Err(QueueError::InvalidAging(
                    "boost_every_secs must be greater than 0".to_string(),
                )
                .into());
            }
        }
        self.journal.append(&Record::AgingSet { aging })?;
        self.queue.set_aging(aging)?;
        Ok(())
    }

    /// Set the intake rate limit, journaling the change first so it
    /// survives a restart (and is captured by the next checkpoint's
    /// snapshot). An invalid config is rejected before anything is
    /// journaled, so a rejected change leaves no record a replay
    /// would choke on. Setting a limit refills the bucket to a full
    /// burst — the bucket itself is in-memory, so a restart refills
    /// it too.
    pub fn set_rate_limit(&mut self, rate_limit: Option<RateLimit>) -> Result<(), PersistError> {
        if let Some(cfg) = rate_limit {
            if !cfg.is_valid() {
                return Err(QueueError::InvalidRateLimit(format!(
                    "rate_per_sec must be finite and > 0 and burst >= 1, got {}/s burst {}",
                    cfg.rate_per_sec, cfg.burst
                ))
                .into());
            }
        }
        self.journal.append(&Record::RateLimitSet { rate_limit })?;
        self.queue.set_rate_limit(rate_limit)?;
        Ok(())
    }

    /// Pause (`true`) or resume (`false`) the queue, journaling the
    /// change first so it survives a restart (and is captured by the
    /// next checkpoint's snapshot). Pausing is idempotent, so
    /// replaying a duplicate `PausedSet` is harmless — the flag is
    /// just set again.
    pub fn set_paused(&mut self, paused: bool) -> Result<(), PersistError> {
        self.journal.append(&Record::PausedSet { paused })?;
        self.queue.set_paused(paused);
        Ok(())
    }

    /// Set the per-queue visibility timeout, journaling the change
    /// first so it survives a restart (and is captured by the next
    /// checkpoint's snapshot). An out-of-range timeout is rejected
    /// before anything is journaled, so a rejected change leaves
    /// no record a replay would choke on.
    pub fn set_visibility_timeout(&mut self, secs: u64) -> Result<(), PersistError> {
        if !(crate::queue::MIN_VISIBILITY_TIMEOUT_SECS..=crate::queue::MAX_VISIBILITY_TIMEOUT_SECS)
            .contains(&secs)
        {
            return Err(QueueError::InvalidVisibilityTimeout(format!(
                "visibility_timeout_secs must be {}..={}, got {secs}",
                crate::queue::MIN_VISIBILITY_TIMEOUT_SECS,
                crate::queue::MAX_VISIBILITY_TIMEOUT_SECS
            ))
            .into());
        }
        self.journal
            .append(&Record::VisibilityTimeoutSet { secs })?;
        self.queue.set_visibility_timeout(secs)?;
        Ok(())
    }

    /// Change a queued task's priority, journaling the change first
    /// so it survives a restart (and is captured by the next
    /// checkpoint's snapshot — the priority rides on the task
    /// itself, so no snapshot field is needed). An unknown id, or a
    /// claimed task, is rejected before anything is journaled, so a
    /// rejected change leaves no record a replay would choke on.
    /// Returns the task's old priority.
    pub fn set_priority(&mut self, id: &str, priority: Priority) -> Result<Priority, PersistError> {
        let task = self
            .queue
            .get(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Queued {
            // A claimed task's order is already decided; a
            // dead-lettered task is not in the live map at all, so it
            // hit NotFound above.
            return Err(QueueError::NotQueued(id.into()).into());
        }
        self.journal.append(&Record::PriorityChanged {
            id: id.into(),
            priority,
        })?;
        Ok(self.queue.set_priority(id, priority)?)
    }

    /// Restore tasks from a dump (see
    /// [`Queue::import_tasks`](crate::queue::Queue::import_tasks)).
    /// The landing set is planned first, then journaled as one
    /// [`Record::Imported`] record, then applied — so a restart
    /// replays exactly the tasks that landed, and a skipped task
    /// leaves no record at all. An import that lands nothing
    /// journals nothing. The queue is created (with its directory)
    /// when the import lands its first task.
    pub fn import_tasks(
        &mut self,
        tasks: Vec<Task>,
        now: u64,
    ) -> Result<crate::queue::ImportOutcome, PersistError> {
        let (landing, skipped) = self.queue.import_plan(&tasks, now);
        if !landing.is_empty() {
            self.journal.append(&Record::Imported {
                tasks: landing.clone(),
            })?;
        }
        let imported = self.queue.insert_planned(landing);
        Ok(crate::queue::ImportOutcome { imported, skipped })
    }

    /// Write a snapshot of the full queue state and truncate the journal.
    /// After a checkpoint, reopening loads the snapshot only.
    pub fn checkpoint(&mut self) -> Result<(), PersistError> {
        Snapshot::from_queue(&self.queue).write_to(&self.snapshot_path)?;
        self.journal.truncate()?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub format_version: u32,
    pub queue: String,
    pub tasks: Vec<Task>,
    pub dead: Vec<Task>,
    /// Live-task cap at checkpoint time. Defaults to `None` for
    /// snapshots written before caps existed, so old snapshots
    /// still load.
    #[serde(default)]
    pub max_depth: Option<usize>,
    /// Priority-aging config at checkpoint time. Defaults to `None`
    /// for snapshots written before aging existed, so old snapshots
    /// still load.
    #[serde(default)]
    pub aging: Option<AgingConfig>,
    /// Intake rate limit at checkpoint time. Defaults to `None` for
    /// snapshots written before rate limiting existed, so old
    /// snapshots still load unlimited. The bucket itself is not
    /// snapshotted: a restore starts with a full burst.
    #[serde(default)]
    pub rate_limit: Option<RateLimit>,
    /// Stored task results at checkpoint time, oldest first.
    /// Defaults to empty for snapshots written before results
    /// existed, so old snapshots still load.
    #[serde(default)]
    pub results: Vec<TaskResult>,
    /// Whether the queue was paused at checkpoint time. Defaults
    /// to `false` for snapshots written before pause existed, so
    /// old snapshots still load unpaused.
    #[serde(default)]
    pub paused: bool,
    /// Per-queue visibility timeout at checkpoint time. Defaults
    /// to [`DEFAULT_VISIBILITY_TIMEOUT_SECS`](crate::queue::DEFAULT_VISIBILITY_TIMEOUT_SECS)
    /// for snapshots written before the timeout existed, so old
    /// snapshots still load with the historical 30 s behaviour.
    #[serde(default = "default_visibility_timeout_secs")]
    pub visibility_timeout_secs: u64,
}

/// Default for [`Snapshot::visibility_timeout_secs`]: the
/// historical 30 s claim lease.
fn default_visibility_timeout_secs() -> u64 {
    crate::queue::DEFAULT_VISIBILITY_TIMEOUT_SECS
}

impl Snapshot {
    pub fn from_queue(queue: &Queue) -> Self {
        Self {
            format_version: 1,
            queue: queue.name().to_string(),
            tasks: queue.tasks().cloned().collect(),
            dead: queue.dead_tasks().to_vec(),
            max_depth: queue.max_depth(),
            aging: queue.aging(),
            rate_limit: queue.rate_limit(),
            results: queue.stored_results(),
            paused: queue.is_paused(),
            visibility_timeout_secs: queue.visibility_timeout_secs(),
        }
    }

    /// Write atomically: temp file in the same directory, then rename.
    pub fn write_to(&self, path: impl AsRef<Path>) -> Result<(), PersistError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("json.tmp");
        let data = serde_json::to_string_pretty(self).expect("snapshot is serializable");
        fs::write(&tmp, data)?;
        fs::rename(&tmp, path)?;
        Ok(())
    }

    /// Read a snapshot back. Returns `Ok(None)` when no snapshot exists.
    pub fn read_from(path: impl AsRef<Path>) -> Result<Option<Self>, PersistError> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(None);
        }
        let data = fs::read_to_string(path)?;
        Ok(Some(serde_json::from_str(&data)?))
    }
}
