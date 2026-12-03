# Persistence design

Durable state lives in one directory per queue:

```
data/
  snapshot.json   # full queue state, written atomically on checkpoint
  journal.log     # append-only log of mutations since the snapshot
```

## Journal

Every mutation is one JSON line, one of four records:

| Record | Meaning |
| ------ | ------- |
| `{"op":"enqueued","task":{...}}` | task added |
| `{"op":"claimed","id","attempts","claim_deadline"}` | task claimed |
| `{"op":"acked","id"}` | claimed task acknowledged (removed) |
| `{"op":"failed","id","state","not_before"}` | claim failed; `state` is `Queued` (retry) or `Dead` (dead-lettered) |

Write order is **journal first, then memory**: a mutation is appended
and `fsync`ed before it is applied in memory. If the journal write
fails, the mutation never happens, so disk and memory cannot diverge.

## Recovery

`PersistentQueue::open` loads the snapshot (if any), then replays the
journal through `Queue::apply_record`. A crash can only lose the very
last record, and only if the process died mid-write: a torn final line
fails to parse and is skipped (counted in `skipped_journal_lines`),
while every earlier record replays. Expired claims need no journal
entry — requeueing is deterministic from the claim deadline, so a
claim that was in flight at crash time simply becomes visible again
after its visibility timeout.

## Checkpoints

`checkpoint()` writes `snapshot.json` atomically (temp file in the same
directory + rename) and then truncates `journal.log`. After a
checkpoint, reopening loads the snapshot only. Checkpointing is cheap
enough to run periodically; the journal stays small.

## Limitations (honest)

- **One queue per directory, one process per directory.** There is no
  file locking: two processes opening the same directory will interleave
  journal writes and corrupt the log.
- **fsync per record.** Every mutation pays a disk sync. That is the
  right default for a queue (a lost task is worse than a slow enqueue),
  but throughput is bounded by disk sync latency; batching is future work.
- **No compaction besides checkpoint.** A long-running queue that never
  checkpoints replays the whole journal on every open.
- Snapshot format is versioned (`format_version`); version 1 is the only
  version today.
