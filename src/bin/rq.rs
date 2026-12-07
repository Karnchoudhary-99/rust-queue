//! `rq` — minimal CLI demo for rust-queue.
//!
//! ```sh
//! rq                          # in-memory demo: enqueue 3 tasks
//! rq claim                    # in-memory demo: enqueue, claim + ack one
//! rq --data-dir ./data        # durable demo: enqueue 3 tasks, survive restarts
//! rq --data-dir ./data claim  # claim + ack one from the durable queue
//! rq --data-dir ./data status # show queued / dead counts
//! rq --data-dir ./data checkpoint  # snapshot + truncate the journal
//! rq --data-dir ./data dead   # list dead-lettered tasks
//! rq --data-dir ./data requeue <id>  # requeue a dead task (fresh attempts)
//! rq --data-dir ./data discard <id>  # drop one dead task permanently
//! rq --data-dir ./data cancel <id>   # cancel a queued task permanently
//!                                    # (it never runs; a claimed task
//!                                    # cannot be cancelled)
//! rq --data-dir ./data purge-dead    # drop all dead-lettered tasks
//! rq --data-dir ./data purge         # drop every task in the queue
//! rq --data-dir ./data expire       # drop tasks whose TTL has passed
//! rq --data-dir ./data capacity     # show the live-task cap
//! rq --data-dir ./data capacity 100 # cap the queue at 100 live tasks
//! rq --data-dir ./data capacity none # clear the cap (unlimited)
//! rq --data-dir ./data aging        # show the priority-aging config
//! rq --data-dir ./data aging 60:2   # +1 priority every 60s waited, up to 2 boosts
//! rq --data-dir ./data aging none   # turn aging off
//! rq --data-dir ./data rate-limit        # show the intake rate limit
//! rq --data-dir ./data rate-limit 10:5   # 10 tasks/s, bursts of up to 5
//! rq --data-dir ./data rate-limit none   # turn rate limiting off
//! rq --data-dir ./data visibility        # show the per-queue visibility timeout
//! rq --data-dir ./data visibility 300    # claims without an explicit timeout
//!                                    # get a 300s lease (1s..=24h)
//! rq --data-dir ./data extend <id>:<extra_secs>  # renew a claimed task's lease
//! rq --data-dir ./data priority <id>:<level>  # reprioritize a queued task
//!                                    # (low | normal | high | critical)
//! rq --data-dir ./data result <id>  # show a finished task's stored result
//! rq --data-dir ./data pause   # pause the queue: claims stop, enqueues still land
//! rq --data-dir ./data resume  # resume the queue: queued tasks are claimable again
//! rq --data-dir ./data ack-many <id1,id2>   # ack several claimed tasks at once
//! rq --data-dir ./data fail-many <id1,id2>  # fail several claimed tasks at once
//! rq --data-dir ./data tasks               # list tasks, oldest first
//! rq --data-dir ./data tasks queued         # list only queued tasks
//! rq --data-dir ./data tasks --limit 2 --offset 2  # page through them
//! rq --data-dir ./data tasks --label team-a # list only tasks labelled team-a
//! rq --data-dir ./data inspect <id>        # show one task as JSON
//! rq --data-dir ./data dump               # print every task as a JSON array
//! rq --data-dir ./data restore backup.json # import a dump back into the queue
//! rq heartbeat                       # in-memory demo: a 12s job keeps its
//!                                    # 5s lease alive by extending it
//! rq longpoll                        # wire demo: claim with wait_secs=10 on
//!                                    # an empty queue; a producer enqueues a
//!                                    # task 1.5s later and the claim returns
//!                                    # it instead of answering empty
//! rq claim-any                       # wire demo: one claim across two queues
//!                                    # — the empty urgent queue is skipped,
//!                                    # then a task in urgent wins over one
//!                                    # already waiting in default
//! rq auth                            # wire demo: no token / wrong token /
//!                                    # right token against a protected server
//! rq tls                             # wire demo: plain client / wrong CA /
//!                                    # right CA against a TLS server (mints
//!                                    # a self-signed cert with openssl)
//! rq reprioritize                    # in-memory demo: a Normal task bumped
//!                                    # to Critical jumps the queue — and a
//!                                    # claimed task cannot move
//! rq cancel-demo                     # in-memory demo: a queued task is
//!                                    # cancelled and never runs — and a
//!                                    # claimed task cannot be cancelled
//! rq chain                           # in-memory demo: extract -> transform -> load
//! rq retry exponential:5:2:300       # in-memory demo: fail one task repeatedly,
//!                                    # printing the growing retry delay
//! rq idem order-42                   # in-memory demo: enqueue the same logical
//!                                    # work twice under one idempotency key —
//!                                    # the retry returns the original id
//!                                    # and stores nothing new
//! ```
use rust_queue::{
    AgingConfig, PersistentQueue, Priority, Queue, QueueStore, RateLimit, RetryPolicy, Task,
    TaskState,
};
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
    let mut command_arg: Option<String> = None;
    let mut limit: usize = 100;
    let mut offset: usize = 0;
    let mut label: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => {
                i += 1;
                data_dir = Some(args.get(i).ok_or("--data-dir needs a path")?.clone());
            }
            "--limit" => {
                i += 1;
                limit = args
                    .get(i)
                    .ok_or("--limit needs a number")?
                    .parse()
                    .map_err(|_| "--limit needs a number".to_string())?;
            }
            "--offset" => {
                i += 1;
                offset = args
                    .get(i)
                    .ok_or("--offset needs a number")?
                    .parse()
                    .map_err(|_| "--offset needs a number".to_string())?;
            }
            "--label" => {
                i += 1;
                label = Some(args.get(i).ok_or("--label needs a label")?.clone());
            }
            other => {
                if command.is_none() {
                    command = Some(other.to_string());
                } else if command_arg.is_none() {
                    command_arg = Some(other.to_string());
                } else {
                    return Err(format!("unexpected argument: {other}"));
                }
            }
        }
        i += 1;
    }
    let now = 1_000_000;

    // The chain demo runs on a fresh in-memory queue: three tasks where
    // each step depends on the previous one.
    if command.as_deref() == Some("chain") {
        return chain_demo(now);
    }

    // The retry demo runs on a fresh in-memory queue: one task with
    // the given retry policy, failed until it dead-letters, printing
    // each computed delay so the policy is visible.
    if command.as_deref() == Some("retry") {
        let spec = command_arg
            .as_deref()
            .ok_or("retry needs a policy spec, e.g. rq retry exponential:5:2:300")?;
        return retry_demo(now, RetryPolicy::parse(spec).map_err(|e| e.to_string())?);
    }

    // The idempotency demo runs on a fresh in-memory queue: the same
    // logical work is enqueued twice under one key (a producer retry
    // after a dropped response), then once more after the original is
    // acked, showing when the key frees up again.
    if command.as_deref() == Some("idem") {
        let key = command_arg.as_deref().unwrap_or("order-42").to_string();
        return idem_demo(now, &key);
    }

    // The heartbeat demo runs on a fresh in-memory queue: one task
    // claimed with a 5s lease, then 12s of simulated work where the
    // lease is renewed every 2s — plus the contrast: a second task
    // claimed and never extended is claimable again once its lease
    // lapses.
    if command.as_deref() == Some("heartbeat") {
        return heartbeat_demo(now);
    }

    // The long-poll demo runs against a real server on an ephemeral
    // port: the claim waits server-side, and a producer thread
    // enqueues one task 1.5s later — the claim returns it instead of
    // answering empty.
    if command.as_deref() == Some("longpoll") {
        return longpoll_demo();
    }

    // The multi-queue claim demo runs against a real server on an
    // ephemeral port: one claim_any call serves two queues in order.
    if command.as_deref() == Some("claim-any") {
        return claim_any_demo();
    }

    // The auth demo runs against a real protected server on an
    // ephemeral port: a raw connection that skips authentication, a
    // typed client with the wrong token, and one with the right
    // token — showing each outcome in turn.
    if command.as_deref() == Some("auth") {
        return auth_demo();
    }

    // The TLS demo runs against a real TLS server on an ephemeral
    // port: a plain client, a TLS client with the wrong CA, and one
    // with the right CA — showing each outcome in turn. The
    // self-signed certificate is minted with `openssl` into a temp
    // dir (deleted afterwards); tests mint theirs with rcgen.
    #[cfg(feature = "tls")]
    if command.as_deref() == Some("tls") {
        return tls_demo();
    }

    // The reprioritize demo runs on a fresh in-memory queue: three
    // Normal tasks, then the last one is bumped to Critical and
    // claimed first — plus the guard: a claimed task cannot move.
    if command.as_deref() == Some("reprioritize") {
        return reprioritize_demo(now);
    }

    // The cancel demo runs on a fresh in-memory queue: three tasks,
    // the middle one cancelled before any claim — plus the guard: a
    // claimed task cannot be cancelled.
    if command.as_deref() == Some("cancel-demo") {
        return cancel_demo(now);
    }

    // The concurrent-worker demo runs against a real server on an
    // ephemeral port: 8 tasks with a 200 ms handler, first with 1
    // thread (sequential, ~1.6 s) then with 4 threads (~0.4 s) — the
    // wall clock shows the overlap, and peak_in_flight reports it.
    if command.as_deref() == Some("concurrent") {
        return concurrent_demo();
    }

    match data_dir {
        None => {
            let mut q = Queue::new("demo");
            for task in demo_tasks() {
                q.enqueue(task).map_err(|e| e.to_string())?;
            }
            // A dump must be pure JSON on stdout (it is redirected
            // into a file), so the seeding line goes to stderr for
            // that command; every other command keeps it on stdout.
            if command.as_deref() == Some("dump") {
                eprintln!("queued: {} tasks", q.len());
            } else {
                println!("queued: {} tasks", q.len());
            }
            match command.as_deref() {
                None => Ok(()),
                Some("claim") => {
                    claim_in_memory(&mut q, now);
                    Ok(())
                }
                Some(cmd) => run_admin(
                    &mut q,
                    cmd,
                    command_arg.as_deref(),
                    now,
                    limit,
                    offset,
                    label.as_deref(),
                ),
            }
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
                    // Seeding is best-effort demo data: a queue at its
                    // capacity cap is a valid state, not a failure —
                    // the admin command below must still run.
                    Err(rust_queue::persist::PersistError::Queue(
                        rust_queue::QueueError::QueueFull { limit, .. },
                    )) => {
                        println!("note: queue is full (cap {limit}); demo tasks not seeded");
                        break;
                    }
                    Err(e) => return Err(e.to_string()),
                }
            }
            if command.as_deref() == Some("dump") {
                eprintln!("queued: {} tasks (durable, dir={dir})", pq.queue().len());
            } else {
                println!("queued: {} tasks (durable, dir={dir})", pq.queue().len());
            }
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
                    Ok(())
                }
                Some("status") => {
                    println!(
                        "status: {} queued, {} dead-lettered{}",
                        pq.queue().len(),
                        pq.queue().dead_len(),
                        if pq.queue().is_paused() {
                            " (paused)"
                        } else {
                            ""
                        }
                    );
                    Ok(())
                }
                Some("checkpoint") => {
                    pq.checkpoint().map_err(|e| e.to_string())?;
                    println!("checkpoint written; journal truncated");
                    Ok(())
                }
                Some(cmd) => run_admin(
                    &mut pq,
                    cmd,
                    command_arg.as_deref(),
                    now,
                    limit,
                    offset,
                    label.as_deref(),
                ),
                None => Ok(()),
            }
        }
    }
}

/// Dead-letter admin commands, shared by the in-memory and durable
/// modes: both backends implement [`QueueStore`], so one match covers
/// both. Unknown commands are an error; unknown task ids are an error
/// from the store.
fn run_admin(
    store: &mut dyn QueueStore,
    command: &str,
    arg: Option<&str>,
    now: u64,
    limit: usize,
    offset: usize,
    label: Option<&str>,
) -> Result<(), String> {
    match command {
        "stats" => {
            // `rq stats` prints live depth, lifetime totals, and
            // wait / processing timing for the queue. Works on the
            // in-memory demo and on `--data-dir` durable queues;
            // totals count what happened since this process loaded
            // the queue (a restart resets them — see
            // docs/queue-stats.md).
            let stats = store.stats(now);
            println!(
                "{}: {} queued, {} claimed, {} delayed, {} waiting, {} dead, {} result(s) stored{}",
                stats.queue,
                stats.queued,
                stats.claimed,
                stats.delayed,
                stats.waiting,
                stats.dead,
                stats.results_stored,
                if stats.paused { " (paused)" } else { "" }
            );
            println!(
                "lifetime: {} enqueued, {} claimed, {} acked, {} failed, {} dead-lettered, {} expired",
                stats.total_enqueued,
                stats.total_claimed,
                stats.total_acked,
                stats.total_failed,
                stats.total_dead_lettered,
                stats.total_expired
            );
            println!(
                "wait: {} sample(s), mean {:.1}s, min {}s, max {}s",
                stats.wait.count,
                stats.wait.mean_secs(),
                stats.wait.min_secs,
                stats.wait.max_secs
            );
            println!(
                "processing: {} sample(s), mean {:.1}s, min {}s, max {}s",
                stats.processing.count,
                stats.processing.mean_secs(),
                stats.processing.min_secs,
                stats.processing.max_secs
            );
            match stats.oldest_queued_age_secs {
                Some(age) => println!("oldest queued task: {age}s old"),
                None => println!("oldest queued task: none"),
            }
            match stats.oldest_claimed_age_secs {
                Some(age) => println!("oldest claimed task: held {age}s"),
                None => println!("oldest claimed task: none"),
            }
            Ok(())
        }
        "tasks" => {
            // `rq tasks [state] [--limit n] [--offset n]` lists tasks
            // oldest first; the optional state is queued | claimed |
            // done | dead (no state = every task). A Done filter is
            // always empty — acked tasks leave the queue.
            let state = match arg {
                None | Some("all") => None,
                Some("queued") => Some(TaskState::Queued),
                Some("claimed") => Some(TaskState::Claimed),
                Some("done") => Some(TaskState::Done),
                Some("dead") => Some(TaskState::Dead),
                Some(other) => {
                    return Err(format!(
                        "tasks needs a state: queued | claimed | done | dead, got {other}"
                    ));
                }
            };
            let (page, total) = store.list_tasks(state, label, limit, offset);
            if page.is_empty() {
                println!("no tasks (total {total})");
            } else {
                println!("showing {} of {total} task(s)", page.len(),);
                for task in &page {
                    println!(
                        "{} {:?} {:?} labels=[{}] attempts={}/{} created_at={} payload={}",
                        task.id,
                        task.state,
                        task.priority,
                        task.labels.join(","),
                        task.attempts,
                        task.max_attempts,
                        task.created_at,
                        task.payload
                    );
                }
            }
            Ok(())
        }
        "inspect" => {
            let id = arg.ok_or("inspect needs a task id")?;
            match store.get_task(id) {
                Some(task) => {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&task).map_err(|e| e.to_string())?
                    );
                    Ok(())
                }
                None => {
                    println!("no task with id {id}");
                    Ok(())
                }
            }
        }
        "dead" => {
            let dead = store.dead_tasks();
            if dead.is_empty() {
                println!("no dead-lettered tasks");
            } else {
                for task in &dead {
                    println!(
                        "{} attempts={}/{} payload={}",
                        task.id, task.attempts, task.max_attempts, task.payload
                    );
                }
            }
            Ok(())
        }
        "requeue" => {
            let id = arg.ok_or("requeue needs a task id")?;
            let task = store.requeue_dead(id).map_err(|e| e.to_string())?;
            println!(
                "requeued {} (attempts reset to 0, {} max)",
                task.id, task.max_attempts
            );
            Ok(())
        }
        "discard" => {
            let id = arg.ok_or("discard needs a task id")?;
            let task = store.discard_dead(id).map_err(|e| e.to_string())?;
            println!("discarded dead task {}", task.id);
            Ok(())
        }
        "cancel" => {
            // `rq cancel <id>` withdraws a queued task permanently:
            // it never runs. A claimed task cannot be cancelled (its
            // worker holds the lease); a dead task is discarded with
            // `discard` instead. In durable mode the cancellation is
            // journaled, so it survives restarts.
            let id = arg.ok_or("cancel needs a task id")?;
            let task = store.cancel(id).map_err(|e| e.to_string())?;
            println!("cancelled task {}", task.id);
            Ok(())
        }
        "purge-dead" => {
            let n = store.purge_dead().map_err(|e| e.to_string())?;
            println!("purged {n} dead-lettered task(s)");
            Ok(())
        }
        "purge" => {
            let (live, dead) = store.purge().map_err(|e| e.to_string())?;
            println!("purged {live} live and {dead} dead task(s)");
            Ok(())
        }
        "pause" => {
            // `rq pause` stops new claims: workers get nothing new,
            // but enqueues still land and in-flight work can still
            // finish. A set pause is journaled in durable mode, so
            // it survives restarts.
            store.set_paused(true).map_err(|e| e.to_string())?;
            println!("queue paused (claims blocked, enqueues still accepted)");
            Ok(())
        }
        "resume" => {
            // `rq resume` makes the queued tasks claimable again
            // immediately; nothing was lost while paused.
            store.set_paused(false).map_err(|e| e.to_string())?;
            println!("queue resumed ({} queued)", store.counts(now).0);
            Ok(())
        }
        "ack-many" => {
            // `rq ack-many <id1,id2,...>` acks several claimed
            // tasks at once; bad ids are reported, not fatal — the
            // rest of the batch still lands.
            let spec =
                arg.ok_or("ack-many needs a comma-separated id list, e.g. rq ack-many t1,t2")?;
            let ids: Vec<String> = spec.split(',').map(str::to_string).collect();
            let (acked, errors) = store.ack_many(&ids, now).map_err(|e| e.to_string())?;
            println!("acked {} task(s): {}", acked.len(), acked.join(", "));
            for (id, message) in &errors {
                println!("error: {id}: {message}");
            }
            Ok(())
        }
        "fail-many" => {
            // `rq fail-many <id1,id2,...>` fails several claimed
            // tasks at once, each with its own retry policy.
            let spec =
                arg.ok_or("fail-many needs a comma-separated id list, e.g. rq fail-many t1,t2")?;
            let ids: Vec<String> = spec.split(',').map(str::to_string).collect();
            let (failed, errors) = store.fail_many(&ids, now).map_err(|e| e.to_string())?;
            for (id, state) in &failed {
                println!("failed {id} -> {state:?}");
            }
            for (id, message) in &errors {
                println!("error: {id}: {message}");
            }
            Ok(())
        }
        "extend" => {
            // `rq extend <id>:<extra_secs>` renews a claimed task's
            // lease; the new deadline is now + extra_secs. This uses
            // the real wall clock, not the demo `now`: a lease lives
            // on the server's clock, and the demo clock (1_000_000)
            // would set a deadline decades in the past.
            let spec = arg.ok_or("extend needs '<id>:<extra_secs>', e.g. rq extend t1:60")?;
            let (id, secs) = spec
                .split_once(':')
                .ok_or_else(|| format!("extend needs '<id>:<extra_secs>', got {spec}"))?;
            let extra_secs: u64 = secs
                .parse()
                .map_err(|_| format!("extend needs '<id>:<extra_secs>', got {spec}"))?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let deadline = store
                .extend_claim(id, now, extra_secs)
                .map_err(|e| e.to_string())?;
            println!("extended {id} (new deadline {deadline})");
            Ok(())
        }
        "priority" => {
            // `rq priority <id>:<level>` changes a queued task's
            // priority (low | normal | high | critical). The new
            // priority takes effect on the next claim; a claimed
            // task cannot move. A set priority is journaled in
            // durable mode, so it survives restarts.
            let spec = arg.ok_or("priority needs '<id>:<level>', e.g. rq priority t2:critical")?;
            let (id, level) = spec
                .split_once(':')
                .ok_or_else(|| format!("priority needs '<id>:<level>', got {spec}"))?;
            let priority = parse_priority(level).ok_or_else(|| {
                format!("priority needs low | normal | high | critical, got {level}")
            })?;
            let old = store
                .set_priority(id, priority)
                .map_err(|e| e.to_string())?;
            println!("{id}: {old:?} -> {priority:?}");
            Ok(())
        }
        "result" => {
            let id = arg.ok_or("result needs a task id")?;
            match store.result(id) {
                Some(stored) => {
                    println!(
                        "{} finished at {} after {} attempt(s): {}",
                        stored.id,
                        stored.finished_at,
                        stored.attempts,
                        serde_json::to_string_pretty(&stored.result).map_err(|e| e.to_string())?
                    );
                    Ok(())
                }
                None => {
                    println!("no result stored for {id}");
                    Ok(())
                }
            }
        }
        "expire" => {
            let ids = store.expire(now).map_err(|e| e.to_string())?;
            if ids.is_empty() {
                println!("no expired tasks");
            } else {
                println!("expired {} task(s): {}", ids.len(), ids.join(", "));
            }
            Ok(())
        }
        "capacity" => {
            // `rq capacity` prints the cap; `rq capacity <n>` sets
            // it; `rq capacity none` clears it. A set cap is
            // journaled in durable mode, so it survives restarts.
            match arg {
                None => {
                    let (queued, claimed, delayed, waiting, _) = store.counts(now);
                    match store.max_depth() {
                        Some(limit) => println!(
                            "max depth: {limit} live tasks ({} live now)",
                            queued + claimed + delayed + waiting
                        ),
                        None => println!("max depth: unlimited"),
                    }
                    Ok(())
                }
                Some("none") => {
                    store.set_max_depth(None).map_err(|e| e.to_string())?;
                    println!("max depth cleared (unlimited)");
                    Ok(())
                }
                Some(n) => {
                    let limit: usize = n
                        .parse()
                        .map_err(|_| format!("capacity needs a number or 'none', got {n}"))?;
                    store
                        .set_max_depth(Some(limit))
                        .map_err(|e| e.to_string())?;
                    println!("max depth set to {limit} live tasks");
                    Ok(())
                }
            }
        }
        "aging" => {
            // `rq aging` prints the config; `rq aging
            // <boost_secs>:<max_boosts>` sets it; `rq aging none`
            // clears it. A set config is journaled in durable mode,
            // so it survives restarts.
            match arg {
                None => {
                    match store.aging() {
                        Some(cfg) => println!(
                            "aging: +1 priority every {}s, up to {} boost(s)",
                            cfg.boost_every_secs, cfg.max_boosts
                        ),
                        None => println!("aging: off"),
                    }
                    Ok(())
                }
                Some("none") => {
                    store.set_aging(None).map_err(|e| e.to_string())?;
                    println!("aging off");
                    Ok(())
                }
                Some(spec) => {
                    let (boost, max) = spec.split_once(':').ok_or_else(|| {
                        format!("aging needs '<boost_secs>:<max_boosts>' or 'none', got {spec}")
                    })?;
                    let boost_secs: u64 = boost.parse().map_err(|_| {
                        format!("aging needs '<boost_secs>:<max_boosts>', got {spec}")
                    })?;
                    let max_boosts: u32 = max.parse().map_err(|_| {
                        format!("aging needs '<boost_secs>:<max_boosts>', got {spec}")
                    })?;
                    let cfg = AgingConfig::new(boost_secs, max_boosts).ok_or_else(|| {
                        "aging needs boost_every_secs > 0, e.g. rq aging 60:2".to_string()
                    })?;
                    store.set_aging(Some(cfg)).map_err(|e| e.to_string())?;
                    println!("aging: +1 priority every {boost_secs}s, up to {max_boosts} boost(s)");
                    Ok(())
                }
            }
        }
        "rate-limit" => {
            // `rq rate-limit` prints the limit; `rq rate-limit
            // <rate>:<burst>` sets it; `rq rate-limit none` clears
            // it. A set limit is journaled in durable mode, so it
            // survives restarts (the bucket itself refills on
            // restart — see docs/rate-limiting.md).
            match arg {
                None => {
                    match store.rate_limit() {
                        Some(cfg) => {
                            println!("rate limit: {}/s, burst {}", cfg.rate_per_sec, cfg.burst)
                        }
                        None => println!("rate limit: off"),
                    }
                    Ok(())
                }
                Some("none") => {
                    store.set_rate_limit(None).map_err(|e| e.to_string())?;
                    println!("rate limit off");
                    Ok(())
                }
                Some(spec) => {
                    let (rate, burst) = spec.split_once(':').ok_or_else(|| {
                        format!("rate-limit needs '<rate_per_sec>:<burst>' or 'none', got {spec}")
                    })?;
                    let rate_per_sec: f64 = rate.parse().map_err(|_| {
                        format!("rate-limit needs '<rate_per_sec>:<burst>', got {spec}")
                    })?;
                    let burst: u32 = burst.parse().map_err(|_| {
                        format!("rate-limit needs '<rate_per_sec>:<burst>', got {spec}")
                    })?;
                    let cfg = RateLimit::new(rate_per_sec, burst).ok_or_else(|| {
                        "rate-limit needs rate_per_sec > 0 and burst >= 1, e.g. rq rate-limit 10:5"
                            .to_string()
                    })?;
                    store.set_rate_limit(Some(cfg)).map_err(|e| e.to_string())?;
                    println!("rate limit: {rate_per_sec}/s, burst {burst}");
                    Ok(())
                }
            }
        }
        "visibility" => {
            // `rq visibility` prints the per-queue timeout; `rq
            // visibility <secs>` sets it (1..=86400). A set timeout
            // is journaled in durable mode, so it survives restarts,
            // and applies to claims that carry no explicit per-call
            // timeout — see docs/visibility-timeout.md.
            match arg {
                None => {
                    println!("visibility timeout: {}s", store.visibility_timeout_secs());
                    Ok(())
                }
                Some(spec) => {
                    let secs: u64 = spec.parse().map_err(|_| {
                        format!("visibility needs '<secs>' (1..=86400), got {spec}")
                    })?;
                    store
                        .set_visibility_timeout(secs)
                        .map_err(|e| e.to_string())?;
                    println!("visibility timeout: {secs}s");
                    Ok(())
                }
            }
        }
        "dump" => {
            // `rq dump` prints every task in the queue — live and
            // dead-lettered, oldest first — as a JSON array on
            // stdout, so `rq dump > backup.json` is the backup and
            // `rq restore backup.json` is the restore. Works on the
            // in-memory demo and on `--data-dir` durable queues.
            let tasks = store.dump();
            println!(
                "{}",
                serde_json::to_string_pretty(&tasks).map_err(|e| e.to_string())?
            );
            Ok(())
        }
        "restore" => {
            // `rq restore <file>` reads a JSON array of tasks (as
            // written by `rq dump`) and imports it: live tasks land
            // live, dead-lettered tasks land back dead. Skips are
            // reported, not fatal — restoring a dump into a queue
            // that already holds some of its tasks imports the rest.
            // In durable mode the import is journaled, so it
            // survives restarts.
            let path = arg.ok_or("restore needs a dump file, e.g. rq restore backup.json")?;
            let data = std::fs::read_to_string(path)
                .map_err(|e| format!("restore cannot read {path}: {e}"))?;
            let tasks: Vec<Task> = serde_json::from_str(&data).map_err(|e| {
                format!("restore cannot parse {path} as a JSON array of tasks: {e}")
            })?;
            let outcome = store.import_tasks(tasks, now).map_err(|e| e.to_string())?;
            println!(
                "imported {} task(s), skipped {}",
                outcome.imported.len(),
                outcome.skipped.len()
            );
            for (id, message) in &outcome.skipped {
                println!("skipped {id}: {message}");
            }
            Ok(())
        }
        other => Err(format!("unknown command: {other}")),
    }
}

fn retry_demo(mut now: u64, policy: RetryPolicy) -> Result<(), String> {
    let mut q = Queue::new("retry-demo");
    let task = Task::new("flaky", "retry-demo", serde_json::json!({"job": "flaky"}))
        .with_max_attempts(5)
        .with_retry_policy(policy.clone());
    q.enqueue(task).map_err(|e| e.to_string())?;
    println!("policy: {policy}");
    loop {
        let Some(claimed) = q.claim(now, 30) else {
            // Still in backoff: jump to the next claimable instant.
            now = q.get("flaky").map(|t| t.not_before).unwrap_or(now + 1);
            continue;
        };
        let state = q
            .fail_with_policy(&claimed.task.id, now)
            .map_err(|e| e.to_string())?;
        let t = q.get("flaky");
        match state {
            rust_queue::TaskState::Queued => {
                let not_before = t.map(|t| t.not_before).unwrap_or(now);
                println!(
                    "attempt {} failed: next claimable at {} (delay {}s)",
                    claimed.task.attempts,
                    not_before,
                    not_before - now
                );
                now = not_before;
            }
            rust_queue::TaskState::Dead => {
                println!(
                    "attempt {} failed: dead-lettered after {} attempts",
                    claimed.task.attempts, claimed.task.attempts
                );
                break;
            }
            _ => break,
        }
    }
    Ok(())
}

fn parse_priority(level: &str) -> Option<Priority> {
    match level.to_ascii_lowercase().as_str() {
        "low" => Some(Priority::Low),
        "normal" => Some(Priority::Normal),
        "high" => Some(Priority::High),
        "critical" => Some(Priority::Critical),
        _ => None,
    }
}

fn reprioritize_demo(now: u64) -> Result<(), String> {
    let mut q = Queue::new("reprioritize-demo");
    for (i, job) in ["alpha", "beta", "gamma"].iter().enumerate() {
        q.enqueue(Task::new(
            format!("task-{i}"),
            "reprioritize-demo",
            serde_json::json!({"job": job}),
        ))
        .map_err(|e| e.to_string())?;
    }
    println!("queued task-0, task-1, task-2 — all Normal, FIFO order");
    let old = q
        .set_priority("task-2", Priority::Critical)
        .map_err(|e| e.to_string())?;
    println!("task-2: {old:?} -> Critical");
    let claimed = q.claim(now, 30).expect("task claimable");
    println!("claimed {} first (was last in line)", claimed.task.id);
    // A claimed task cannot move: its order is already decided, and
    // its worker holds the lease.
    match q.set_priority("task-2", Priority::Low) {
        Ok(_) => println!("task-2 moved (unexpected)"),
        Err(e) => println!("task-2 cannot move while claimed: {e}"),
    }
    q.ack("task-2").map_err(|e| e.to_string())?;
    let claimed = q.claim(now, 30).expect("task claimable");
    println!(
        "next claim is {} (FIFO among the remaining Normals)",
        claimed.task.id
    );
    Ok(())
}

fn cancel_demo(now: u64) -> Result<(), String> {
    let mut q = Queue::new("cancel-demo");
    for (i, job) in ["alpha", "beta", "gamma"].iter().enumerate() {
        q.enqueue(Task::new(
            format!("task-{i}"),
            "cancel-demo",
            serde_json::json!({"job": job}),
        ))
        .map_err(|e| e.to_string())?;
    }
    println!("queued task-0, task-1, task-2");
    let cancelled = q.cancel("task-1").map_err(|e| e.to_string())?;
    println!("cancelled {} (it never runs)", cancelled.id);
    let claimed = q.claim(now, 30).expect("task claimable");
    println!("claimed {} first", claimed.task.id);
    // A claimed task cannot be cancelled: its worker holds the
    // lease, and withdrawing it would strand the work.
    match q.cancel(&claimed.task.id) {
        Ok(_) => println!("{} cancelled (unexpected)", claimed.task.id),
        Err(e) => println!("{} cannot be cancelled while claimed: {e}", claimed.task.id),
    }
    q.ack(&claimed.task.id).map_err(|e| e.to_string())?;
    let claimed = q.claim(now, 30).expect("task claimable");
    println!("next claim is {} (task-1 never appears)", claimed.task.id);
    Ok(())
}

fn longpoll_demo() -> Result<(), String> {
    // The waiting happens in Server::handle, so the demo runs a real
    // server on an ephemeral port and talks to it over the wire —
    // an in-memory queue alone could not show the wait.
    let server = rust_queue::Server::in_memory();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    std::thread::spawn(move || {
        let _ = server.serve(listener);
    });
    // A producer enqueues one task 1.5s from now, on its own
    // connection: the waiting claim must not block it.
    let producer_addr = addr;
    let producer = std::thread::spawn(move || -> Result<(), String> {
        std::thread::sleep(std::time::Duration::from_millis(1500));
        let mut client =
            rust_queue::Client::connect(&producer_addr.to_string()).map_err(|e| e.to_string())?;
        client
            .enqueue(
                "longpoll-demo",
                Task::new(
                    "late-task",
                    "longpoll-demo",
                    serde_json::json!({"job": "late"}),
                ),
            )
            .map_err(|e| e.to_string())?;
        println!("producer: enqueued late-task at +1.5s");
        Ok(())
    });
    let mut client = rust_queue::Client::connect(&addr.to_string()).map_err(|e| e.to_string())?;
    println!("claiming with wait_secs=10 on an empty queue ...");
    let start = std::time::Instant::now();
    let claimed = client
        .claim_wait("longpoll-demo", 30, 10)
        .map_err(|e| e.to_string())?;
    match claimed {
        Some(c) => println!(
            "claimed {} after {:.1}s — the server waited for it instead of answering empty",
            c.task.id,
            start.elapsed().as_secs_f32()
        ),
        None => println!("nothing arrived in 10s (unexpected in this demo)"),
    }
    producer
        .join()
        .map_err(|e| format!("producer thread panicked: {e:?}"))??;
    Ok(())
}

fn claim_any_demo() -> Result<(), String> {
    // One worker serving two queues: urgent work must jump the
    // default queue, but the worker should not poll each queue in
    // turn. The server tries the queues in the order given and
    // returns the first task it finds, naming the queue it came
    // from — so the worker acks against the right queue.
    let server = rust_queue::Server::in_memory();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    std::thread::spawn(move || {
        let _ = server.serve(listener);
    });
    let mut client = rust_queue::Client::connect(&addr.to_string()).map_err(|e| e.to_string())?;
    client
        .enqueue(
            "default",
            Task::new(
                "default-task",
                "default",
                serde_json::json!({"job": "nightly-report"}),
            ),
        )
        .map_err(|e| e.to_string())?;
    println!("seeded: default-task in 'default', 'urgent' is empty");
    // The empty urgent queue is skipped; the claim comes from default.
    match client
        .claim_any(&["urgent", "default"], 30)
        .map_err(|e| e.to_string())?
    {
        Some((queue, claimed)) => println!(
            "claimed {} from '{queue}' — the empty urgent queue was skipped",
            claimed.task.id
        ),
        None => println!("nothing to claim (unexpected in this demo)"),
    }
    client
        .enqueue(
            "urgent",
            Task::new(
                "urgent-task",
                "urgent",
                serde_json::json!({"job": "page-oncall"}),
            ),
        )
        .map_err(|e| e.to_string())?;
    println!("seeded: urgent-task in 'urgent'");
    // Now urgent has work: the same call serves urgent first.
    match client
        .claim_any(&["urgent", "default"], 30)
        .map_err(|e| e.to_string())?
    {
        Some((queue, claimed)) => println!(
            "claimed {} from '{queue}' — order wins over arrival time",
            claimed.task.id
        ),
        None => println!("nothing to claim (unexpected in this demo)"),
    }
    // Both queues are empty now.
    match client
        .claim_any(&["urgent", "default"], 30)
        .map_err(|e| e.to_string())?
    {
        Some((queue, claimed)) => println!(
            "claimed {} from '{queue}' (unexpected in this demo)",
            claimed.task.id
        ),
        None => println!("nothing to claim — both queues are empty"),
    }
    Ok(())
}

fn concurrent_demo() -> Result<(), String> {
    // The overlap only shows against a real server: each handler
    // thread needs its own connection, and an in-memory queue has
    // no connections at all.
    let server = rust_queue::Server::in_memory();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    std::thread::spawn(move || {
        let _ = server.serve(listener);
    });
    let seed = |addr: std::net::SocketAddr| -> Result<(), String> {
        let mut producer =
            rust_queue::Client::connect(&addr.to_string()).map_err(|e| e.to_string())?;
        for i in 0..8 {
            producer
                .enqueue(
                    "concurrent-demo",
                    Task::new(
                        format!("task-{i}"),
                        "concurrent-demo",
                        serde_json::json!({"job": i}),
                    ),
                )
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    };
    println!("8 tasks per run; each handler sleeps 200 ms");
    for concurrency in [1usize, 4] {
        seed(addr)?;
        let config = rust_queue::WorkerConfig {
            queue: "concurrent-demo".to_string(),
            concurrency,
            poll_interval: std::time::Duration::from_millis(10),
            max_tasks: Some(8),
            ..rust_queue::WorkerConfig::default()
        };
        let client = rust_queue::Client::connect(&addr.to_string()).map_err(|e| e.to_string())?;
        let mut worker = rust_queue::Worker::new(client, config);
        let start = std::time::Instant::now();
        let stats = worker
            .run_concurrent(|_: &rust_queue::Task| {
                std::thread::sleep(std::time::Duration::from_millis(200));
                Ok(())
            })
            .map_err(|e| e.to_string())?;
        println!(
            "concurrency {concurrency}: processed={} acked={} peak_in_flight={} in {:.2}s",
            stats.processed,
            stats.acked,
            stats.peak_in_flight,
            start.elapsed().as_secs_f32()
        );
    }
    Ok(())
}

fn auth_demo() -> Result<(), String> {
    use std::io::{BufRead, BufReader, Write};
    // One token guards the server; the demo token is printed by the
    // demo itself, so this is a tour of the mechanism, not a secret.
    let server = rust_queue::Server::in_memory().with_auth_token("demo-token");
    let metrics = server.metrics();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    std::thread::spawn(move || {
        let _ = server.serve(listener);
    });
    let addr_str = addr.to_string();

    // 1. A raw connection that skips authentication: the server
    // answers an error and closes the connection.
    let mut stream = std::net::TcpStream::connect(addr).map_err(|e| e.to_string())?;
    stream
        .write_all(b"{\"op\":\"ping\"}\n")
        .map_err(|e| e.to_string())?;
    let mut reader = BufReader::new(stream.try_clone().map_err(|e| e.to_string())?);
    let mut line = String::new();
    reader.read_line(&mut line).map_err(|e| e.to_string())?;
    println!("no token: {}", line.trim());
    line.clear();
    let closed = reader.read_line(&mut line).map_err(|e| e.to_string())?;
    println!(
        "no token: connection {}",
        if closed == 0 {
            "closed"
        } else {
            "still open (unexpected)"
        }
    );

    // 2. The typed client with the wrong token fails at connect,
    // before any queue op is attempted.
    match rust_queue::Client::connect_auth(&addr_str, "wrong-token") {
        Ok(_) => println!("wrong token: authenticated (unexpected)"),
        Err(e) => println!("wrong token: {e}"),
    }

    // 3. The right token works end to end.
    let mut client =
        rust_queue::Client::connect_auth(&addr_str, "demo-token").map_err(|e| e.to_string())?;
    client.ping().map_err(|e| e.to_string())?;
    println!("right token: ping ok");
    client
        .enqueue(
            "auth-demo",
            Task::new("t1", "auth-demo", serde_json::json!({"job": "secret"})),
        )
        .map_err(|e| e.to_string())?;
    let claimed = client
        .claim("auth-demo", 30)
        .map_err(|e| e.to_string())?
        .expect("task claimable");
    client
        .ack("auth-demo", &claimed.task.id)
        .map_err(|e| e.to_string())?;
    println!("right token: enqueue -> claim -> ack ok");
    println!(
        "auth failures counted: {}",
        metrics.snapshot().auth_failures
    );
    Ok(())
}

#[cfg(feature = "tls")]
fn tls_demo() -> Result<(), String> {
    use rust_queue::TlsClientConfig;
    // Mint a self-signed cert for localhost with openssl (a demo
    // convenience — the server and client never see a real secret
    // here; the temp dir is deleted at the end). A second cert
    // plays the wrong CA.
    let dir = std::env::temp_dir().join(format!("rq-tls-demo-{}", std::process::id()));
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let cleanup = |dir: &std::path::Path| {
        let _ = std::fs::remove_dir_all(dir);
    };
    let mint = |name: &str| -> Result<(std::path::PathBuf, std::path::PathBuf), String> {
        let cert = dir.join(format!("{name}.crt"));
        let key = dir.join(format!("{name}.key"));
        let status = std::process::Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                // A plain `openssl req -x509` cert is a CA cert
                // (CA:TRUE), and rustls refuses to use a CA cert as
                // an end-entity leaf — so pin the extensions: a
                // non-CA leaf for localhost, usable for a TLS
                // server. (The same extensions are in docs/tls.md.)
                "-addext",
                "basicConstraints=critical,CA:FALSE",
                "-addext",
                "keyUsage=digitalSignature,keyEncipherment",
                "-addext",
                "subjectAltName=DNS:localhost,IP:127.0.0.1",
                "-keyout",
                key.to_str().ok_or("non-utf8 temp path")?,
                "-out",
                cert.to_str().ok_or("non-utf8 temp path")?,
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map_err(|e| format!("openssl is required for the tls demo: {e}"))?;
        if !status.success() {
            return Err("openssl req failed — is openssl installed?".to_string());
        }
        Ok((cert, key))
    };
    let demo = (|| -> Result<(), String> {
        let (cert, key) = mint("server")?;
        let (wrong_cert, _) = mint("wrong")?;
        let server = rust_queue::Server::in_memory()
            .with_tls_files(&cert, &key)
            .map_err(|e| e.to_string())?;
        let metrics = server.metrics();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
        let addr = listener.local_addr().map_err(|e| e.to_string())?;
        std::thread::spawn(move || {
            let _ = server.serve(listener);
        });
        let addr_str = addr.to_string();

        // 1. A plain client on a TLS port: the handshake fails and
        // the server closes the connection.
        match rust_queue::Client::connect(&addr_str) {
            Ok(mut client) => match client.ping() {
                Ok(()) => println!("plain client: ping ok (unexpected)"),
                Err(e) => println!("plain client: {e}"),
            },
            Err(e) => println!("plain client: {e}"),
        }

        // 2. A TLS client trusting the wrong CA: fails at connect.
        let wrong_ca = TlsClientConfig::new(&wrong_cert);
        match rust_queue::Client::connect_tls(&addr_str, &wrong_ca) {
            Ok(_) => println!("wrong CA: connected (unexpected)"),
            Err(e) => println!("wrong CA: {e}"),
        }

        // 3. A TLS client trusting the server's cert: works end
        // to end.
        let ca = TlsClientConfig::new(&cert);
        let mut client =
            rust_queue::Client::connect_tls(&addr_str, &ca).map_err(|e| e.to_string())?;
        client.ping().map_err(|e| e.to_string())?;
        println!("right CA: ping ok");
        client
            .enqueue(
                "tls-demo",
                Task::new("t1", "tls-demo", serde_json::json!({"job": "secret"})),
            )
            .map_err(|e| e.to_string())?;
        let claimed = client
            .claim("tls-demo", 30)
            .map_err(|e| e.to_string())?
            .expect("task claimable");
        client
            .ack("tls-demo", &claimed.task.id)
            .map_err(|e| e.to_string())?;
        println!("right CA: enqueue -> claim -> ack ok");
        let snapshot = metrics.snapshot();
        println!(
            "tls handshakes: {}, handshake failures: {}",
            snapshot.tls_handshakes, snapshot.tls_handshake_failures
        );
        Ok(())
    })();
    cleanup(&dir);
    demo
}

fn heartbeat_demo(now: u64) -> Result<(), String> {
    let mut q = Queue::new("heartbeat-demo");
    q.enqueue(Task::new(
        "slow",
        "heartbeat-demo",
        serde_json::json!({"job": "slow"}),
    ))
    .map_err(|e| e.to_string())?;
    let claimed = q.claim(now, 5).expect("task claimable");
    println!(
        "claimed slow (deadline {} — 5s lease)",
        claimed.claim_deadline
    );
    // 12s of work in 2s steps, renewing the 5s lease each step: the
    // claim never lapses, so no other worker can take the task.
    let mut t = now;
    while t < now + 12 {
        t += 2;
        let deadline = q.extend_claim("slow", t, 5).map_err(|e| e.to_string())?;
        println!("t+{:>2}: extended, new deadline {}", t - now, deadline);
    }
    q.ack("slow").map_err(|e| e.to_string())?;
    println!("acked slow after 12s of work; the claim never lapsed");
    // Contrast: a second task claimed with the same 5s lease and
    // never extended is claimable again once its deadline passes.
    q.enqueue(Task::new(
        "fast",
        "heartbeat-demo",
        serde_json::json!({"job": "fast"}),
    ))
    .map_err(|e| e.to_string())?;
    let claimed = q.claim(now, 5).expect("task claimable");
    println!(
        "claimed fast (deadline {} — no heartbeat this time)",
        claimed.claim_deadline
    );
    let retaken = q.claim(now + 6, 5).expect("lease lapsed, task is back");
    println!(
        "t+6: {} reclaimed by another worker (its lease had lapsed)",
        retaken.task.id
    );
    Ok(())
}

fn idem_demo(now: u64, key: &str) -> Result<(), String> {
    use rust_queue::EnqueueOutcome;
    let mut q = Queue::new("idem-demo");
    let first = Task::new("charge-1", "idem-demo", serde_json::json!({"order": key}))
        .with_idempotency_key(key);
    match q.enqueue_idempotent(first).map_err(|e| e.to_string())? {
        EnqueueOutcome::Enqueued => println!("enqueued charge-1 (key {key})"),
        EnqueueOutcome::Duplicate(id) => println!("duplicate of {id}"),
    }
    // The producer never saw the first response, so it retries with a
    // fresh task id but the same key: no second charge is stored.
    let retry = Task::new("charge-2", "idem-demo", serde_json::json!({"order": key}))
        .with_idempotency_key(key);
    match q.enqueue_idempotent(retry).map_err(|e| e.to_string())? {
        EnqueueOutcome::Enqueued => println!("enqueued charge-2 (key {key})"),
        EnqueueOutcome::Duplicate(id) => {
            println!("duplicate of {id} (nothing stored, {} queued)", q.len())
        }
    }
    let claimed = q.claim(now, 30).expect("task claimable");
    q.ack(&claimed.task.id).map_err(|e| e.to_string())?;
    println!("acked {}; key released", claimed.task.id);
    let again = Task::new("charge-3", "idem-demo", serde_json::json!({"order": key}))
        .with_idempotency_key(key);
    match q.enqueue_idempotent(again).map_err(|e| e.to_string())? {
        EnqueueOutcome::Enqueued => println!("enqueued charge-3 (key {key} reused after ack)"),
        EnqueueOutcome::Duplicate(id) => println!("duplicate of {id}"),
    }
    Ok(())
}

fn chain_demo(now: u64) -> Result<(), String> {
    let mut q = Queue::new("pipeline");
    q.enqueue_many(vec![
        Task::new("extract", "pipeline", serde_json::json!({"job": "extract"})),
        Task::new(
            "transform",
            "pipeline",
            serde_json::json!({"job": "transform"}),
        )
        .with_depends_on(["extract"]),
        Task::new("load", "pipeline", serde_json::json!({"job": "load"}))
            .with_depends_on(["transform"]),
    ])
    .map_err(|e| e.to_string())?;
    println!(
        "queued: 3 tasks, {} waiting on dependencies",
        q.waiting_len(now)
    );
    while let Some(claimed) = q.claim(now, 30) {
        println!(
            "claimed {} (deadline {})",
            claimed.task.id, claimed.claim_deadline
        );
        q.ack(&claimed.task.id).map_err(|e| e.to_string())?;
        println!("acked; {} left, {} waiting", q.len(), q.waiting_len(now));
    }
    Ok(())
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
