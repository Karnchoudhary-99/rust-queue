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

use crate::queue::Queue;
use crate::task::{Task, TaskState};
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
    /// A claimed task was acknowledged (removed).
    Acked { id: String },
    /// A claimed task failed; `state` is the state it moved to
    /// (`Queued` for a retry, `Dead` for dead-lettering) and
    /// `not_before` is its new earliest-claim time.
    Failed {
        id: String,
        state: TaskState,
        not_before: u64,
    },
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
    pub fn truncate(&mut self) -> Result<(), PersistError> {
        drop(std::mem::replace(
            &mut self.writer,
            BufWriter::new(File::create(&self.path)?),
        ));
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

/// A full point-in-time copy of a queue, for snapshots.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub format_version: u32,
    pub queue: String,
    pub tasks: Vec<Task>,
    pub dead: Vec<Task>,
}

impl Snapshot {
    pub fn from_queue(queue: &Queue) -> Self {
        Self {
            format_version: 1,
            queue: queue.name().to_string(),
            tasks: queue.tasks().cloned().collect(),
            dead: queue.dead_tasks().to_vec(),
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
