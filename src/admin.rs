//! Admin HTTP endpoint: a tiny std-only HTTP/1.1 server on a second
//! port, for health checks, Prometheus metrics, and queue listings.
//!
//! Endpoints:
//!
//! - `GET /healthz` — `{"status":"ok","draining":false}`, for load
//!   balancers. `draining` turns true once a shutdown was requested,
//!   so a balancer can stop sending traffic before the process exits.
//! - `POST /shutdown` — start a graceful shutdown (same as the
//!   `shutdown` wire op): `{"status":"shutting_down","in_flight":N}`.
//! - `GET /metrics` — Prometheus text: operation counters plus one
//!   gauge set per loaded queue.
//! - `GET /queues` — JSON array of `{queue, queued, claimed,
//!   delayed, waiting, dead, paused}` for every loaded queue.
//! - `GET /queues/<name>/stats` — JSON [`QueueStats`] for one loaded
//!   queue (live depth, lifetime totals, wait / processing timing);
//!   404 when the queue was never loaded. See
//!   `docs/queue-stats.md`.
//!
//! REST control plane (see `docs/rest-api.md`) — the same operations
//! as the TCP wire protocol, over plain HTTP + JSON:
//!
//! - `POST /queues/<name>/tasks` — enqueue one task (201, or 200
//!   for an idempotency-key duplicate).
//! - `POST /queues/<name>/tasks/batch` — enqueue several tasks at
//!   once, atomically (201).
//! - `GET /queues/<name>/tasks?state=&limit=&offset=` — list tasks,
//!   oldest first.
//! - `GET /queues/<name>/tasks/<id>` — fetch one task (404 when
//!   unknown or already acked).
//! - `DELETE /queues/<name>/tasks/<id>` — cancel a queued task
//!   permanently (404 when unknown or already acked, 409 when
//!   claimed).
//! - `POST /queues/<name>/claim` — claim the highest-priority ready
//!   task (`{"visibility_timeout_secs":30,"wait_secs":0}`); 200 with
//!   `"task": null` when nothing is ready.
//! - `POST /queues/<name>/tasks/<id>/ack` — acknowledge a claimed
//!   task; optional `{"result": …}` body stores the return value.
//! - `POST /queues/<name>/tasks/<id>/fail` — fail a claimed task
//!   (retry or dead-letter); optional `{"backoff_secs": N}`.
//! - `POST /queues/<name>/tasks/<id>/extend-claim` — renew a
//!   claim's visibility timeout (`{"extra_secs": N}`, 1..=86400).
//! - `GET /queues/<name>/tasks/<id>/result` — fetch a stored task
//!   result (`null` when there is none).
//!
//! REST queue management:
//!
//! - `POST /queues/<name>/pause` / `/resume` — pause or resume a
//!   queue (200 with `{"queue","paused":bool}`).
//! - `POST /queues/<name>/rate-limit` — set or clear the intake rate
//!   limit (`{"rate_limit": {"rate_per_sec":10,"burst":20}}` or
//!   `{"rate_limit": null}`).
//! - `POST /queues/<name>/tasks/<id>/priority` — change a queued
//!   task's priority (`{"priority": "High"}`).
//! - `GET /queues/<name>/dead` — list dead-lettered tasks.
//! - `POST /queues/<name>/dead/<id>/requeue` — requeue a dead task
//!   with a fresh retry budget.
//! - `DELETE /queues/<name>/dead/<id>` — discard one dead task.
//! - `DELETE /queues/<name>/dead` — purge all dead-lettered tasks.
//! - `POST /queues/<name>/max-depth` — set or clear the live-task
//!   cap (`{"max_depth": 100}` or `{"max_depth": null}`).
//!
//! Anything else is 404; non-GET methods are 405. This is an
//! operator endpoint, not a public API: bind it to localhost (the
//! default), and set a token (`rq-server --auth-token …`, see
//! `docs/auth.md`) if it ever leaves the box — with a token set,
//! every endpoint here requires `Authorization: Bearer <token>`.
use crate::protocol::{Request, Response};
use crate::retry::RetryPolicy;
use crate::server::Server;
use crate::task::{Priority, Task};
use serde::Deserialize;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

/// Cap on the request head (request line + headers): an admin client
/// that sends more than this is broken, and the connection is closed.
const MAX_HEAD_BYTES: usize = 8192;

/// Cap on a JSON request body: the admin API takes small control
/// payloads (one task, one config), never bulk data. Anything bigger
/// is answered 413 so a stray client cannot grow the server.
const MAX_BODY_BYTES: usize = 1_048_576;

/// One `?key=value&key=value` query string, parsed leniently: unknown
/// keys are ignored, a bad value falls back to the default (an
/// operator typo must never 500 a listing).
#[derive(Debug, Default, PartialEq)]
struct Query {
    /// `state=Queued|Claimed|Done|Dead` filter for task listings.
    state: Option<crate::task::TaskState>,
    /// `limit=N` page size for task listings.
    limit: Option<usize>,
    /// `offset=N` page start for task listings.
    offset: usize,
}

/// Parse `a=1&b=2` (no leading `?`). Values are percent-decoded;
/// `+` stays a literal plus — task ids are not form-encoded.
fn parse_query(raw: &str) -> Query {
    let mut q = Query::default();
    for pair in raw.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        let v = pct_decode(v);
        match k {
            "state" => {
                q.state = serde_json::from_value(serde_json::Value::String(v)).ok();
            }
            "limit" => q.limit = v.parse().ok(),
            "offset" => q.offset = v.parse().unwrap_or(0),
            _ => {}
        }
    }
    q
}

/// Decode `%XX` escapes; a malformed escape is left as-is rather than
/// failing the whole request.
fn pct_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push(((hi << 4) | lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Pure routing: method + path in, `(status, content-type, body)` out.
/// No sockets involved, so tests drive it directly.
///
/// `body` is the raw request body ("" when there is none); POST
/// endpoints parse it as JSON and answer 400 on malformed input.
/// The query string (`?state=…&limit=…`) is split off the path here.
pub fn route(method: &str, path: &str, body: &str, server: &Server) -> (u16, &'static str, String) {
    let (path, query) = match path.split_once('?') {
        Some((p, q)) => (p, parse_query(q)),
        None => (path, Query::default()),
    };
    let body_json: Option<serde_json::Value> = if body.is_empty() {
        None
    } else {
        match serde_json::from_str(body) {
            Ok(v) => Some(v),
            Err(_) => {
                return (
                    400,
                    "application/json",
                    r#"{"error":"malformed JSON body"}"#.to_string(),
                );
            }
        }
    };
    route_parsed(method, path, query, body_json, server)
}

/// Map a wire [`Response::Error`](crate::protocol::Response::Error)
/// message to the closest HTTP status: not-found → 404, wrong-state
/// and duplicate → 409, full / rate-limited → 429, draining → 503,
/// validation → 400.
fn error_status(message: &str) -> u16 {
    if message.contains("not found") {
        404
    } else if message.contains("is not claimed")
        || message.contains("is not queued")
        || message.contains("already exists")
    {
        409
    } else if message.contains("is full") || message.contains("rate-limited") {
        429
    } else if message.contains("draining") {
        503
    } else {
        400
    }
}

fn error_json(message: &str) -> String {
    serde_json::json!({"error": message}).to_string()
}

fn route_parsed(
    method: &str,
    path: &str,
    query: Query,
    body: Option<serde_json::Value>,
    server: &Server,
) -> (u16, &'static str, String) {
    // REST control-plane endpoints live under /queues/<name>/…; when
    // the path is not a REST shape, fall through to the read-only
    // endpoints below.
    if let Some(rest) = rest_route(method, path, &query, body.as_ref(), server) {
        return rest;
    }
    if method == "POST" && path == "/shutdown" {
        let in_flight = server.request_shutdown();
        return (
            200,
            "application/json",
            format!("{{\"status\":\"shutting_down\",\"in_flight\":{in_flight}}}"),
        );
    }
    if method != "GET" {
        return (
            405,
            "application/json",
            r#"{"error":"method not allowed"}"#.to_string(),
        );
    }
    match path {
        "/healthz" => (
            200,
            "application/json",
            format!(
                "{{\"status\":\"ok\",\"draining\":{}}}",
                server.is_draining()
            ),
        ),
        "/metrics" => {
            let queues: Vec<(String, crate::store::QueueCounts)> = server
                .queue_names()
                .iter()
                .filter_map(|name| server.counts_for(name).map(|c| (name.clone(), c)))
                .collect();
            let refs: Vec<(&str, usize, usize, usize, usize, usize)> = queues
                .iter()
                .map(|(name, (q, c, d, w, dead))| (name.as_str(), *q, *c, *d, *w, *dead))
                .collect();
            (
                200,
                "text/plain; version=0.0.4",
                server.metrics().snapshot().render_with_queues(&refs),
            )
        }
        "/queues" => {
            let queues: Vec<serde_json::Value> = server
                .queue_names()
                .iter()
                .filter_map(|name| {
                    server
                        .counts_for(name)
                        .map(|(queued, claimed, delayed, waiting, dead)| {
                            serde_json::json!({
                                "queue": name,
                                "queued": queued,
                                "claimed": claimed,
                                "delayed": delayed,
                                "waiting": waiting,
                                "dead": dead,
                                "paused": server.paused_for(name).unwrap_or(false),
                            })
                        })
                })
                .collect();
            (
                200,
                "application/json",
                serde_json::to_string(&queues).expect("queues are serializable"),
            )
        }
        // One queue's stats. Only loaded queues answer: like
        // `/queues`, this endpoint never creates (or loads from
        // disk) a queue — the wire `queue_stats` op is the one that
        // loads a durable queue.
        path if path.starts_with("/queues/") && path.ends_with("/stats") => {
            let name = &path["/queues/".len()..path.len() - "/stats".len()];
            match server.stats_for(name) {
                Some(stats) => (
                    200,
                    "application/json",
                    serde_json::to_string(&stats).expect("stats are serializable"),
                ),
                None => (
                    404,
                    "application/json",
                    r#"{"error":"queue not found"}"#.to_string(),
                ),
            }
        }
        _ => (
            404,
            "application/json",
            r#"{"error":"not found"}"#.to_string(),
        ),
    }
}

/// REST control-plane dispatch. Returns `Some` when the path is a
/// REST shape (even for a wrong method — that is 405, not 404), so
/// the read-only endpoints below only see non-REST paths.
fn rest_route(
    method: &str,
    path: &str,
    query: &Query,
    body: Option<&serde_json::Value>,
    server: &Server,
) -> Option<(u16, &'static str, String)> {
    let segments: Vec<String> = path
        .split('/')
        .filter(|s| !s.is_empty())
        .map(pct_decode)
        .collect();
    if segments.len() < 2 || segments[0] != "queues" {
        return None;
    }
    let name = segments[1].as_str();
    // `/queues/<name>/tasks` — enqueue (POST) / list (GET).
    if segments.len() == 3 && segments[2] == "tasks" {
        return Some(match method {
            "POST" => rest_enqueue(name, body, server),
            "GET" => rest_list_tasks(name, query, server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/tasks/batch` — enqueue many at once (POST).
    // This must come before the `/tasks/<id>` arm below, or "batch"
    // would be read as a task id.
    if segments.len() == 4 && segments[2] == "tasks" && segments[3] == "batch" {
        return Some(match method {
            "POST" => rest_enqueue_many(name, body, server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/tasks/<id>` — fetch one task (GET) or cancel
    // it (DELETE).
    if segments.len() == 4 && segments[2] == "tasks" {
        return Some(match method {
            "GET" => rest_get_task(name, segments[3].as_str(), server),
            "DELETE" => rest_cancel_task(name, segments[3].as_str(), server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/claim` — claim one task (POST).
    if segments.len() == 3 && segments[2] == "claim" {
        return Some(match method {
            "POST" => rest_claim(name, body, server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/tasks/<id>/ack` — acknowledge a claimed task
    // (POST). `fail`, `priority`, `extend-claim` and `result` live
    // on the same shape; see below.
    if segments.len() == 5 && segments[2] == "tasks" && segments[4] == "ack" {
        return Some(match method {
            "POST" => rest_ack(name, segments[3].as_str(), body, server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/tasks/<id>/fail` — fail a claimed task (POST).
    if segments.len() == 5 && segments[2] == "tasks" && segments[4] == "fail" {
        return Some(match method {
            "POST" => rest_fail(name, segments[3].as_str(), body, server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/tasks/<id>/extend-claim` — renew a lease
    // (POST). `/result` on the same shape fetches a stored result
    // (GET); see below.
    if segments.len() == 5 && segments[2] == "tasks" && segments[4] == "extend-claim" {
        return Some(match method {
            "POST" => rest_extend_claim(name, segments[3].as_str(), body, server),
            _ => method_not_allowed(),
        });
    }
    if segments.len() == 5 && segments[2] == "tasks" && segments[4] == "result" {
        return Some(match method {
            "GET" => rest_get_result(name, segments[3].as_str(), server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/pause` / `/resume` — pause or resume intake
    // (POST).
    if segments.len() == 3 && (segments[2] == "pause" || segments[2] == "resume") {
        return Some(match method {
            "POST" => rest_set_paused(name, segments[2] == "pause", server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/rate-limit` — set or clear the intake rate
    // limit (POST).
    if segments.len() == 3 && segments[2] == "rate-limit" {
        return Some(match method {
            "POST" => rest_set_rate_limit(name, body, server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/tasks/<id>/priority` — change a queued task's
    // priority (POST).
    if segments.len() == 5 && segments[2] == "tasks" && segments[4] == "priority" {
        return Some(match method {
            "POST" => rest_set_priority(name, segments[3].as_str(), body, server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/dead` — list dead-lettered tasks (GET) or purge
    // them all (DELETE).
    if segments.len() == 3 && segments[2] == "dead" {
        return Some(match method {
            "GET" => rest_list_dead(name, server),
            "DELETE" => rest_purge_dead(name, server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/dead/<id>/requeue` — requeue one dead task
    // (POST).
    if segments.len() == 5 && segments[2] == "dead" && segments[4] == "requeue" {
        return Some(match method {
            "POST" => rest_requeue_dead(name, segments[3].as_str(), server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/dead/<id>` — discard one dead task (DELETE).
    if segments.len() == 4 && segments[2] == "dead" {
        return Some(match method {
            "DELETE" => rest_discard_dead(name, segments[3].as_str(), server),
            _ => method_not_allowed(),
        });
    }
    // `/queues/<name>/max-depth` — set or clear the live-task cap
    // (POST).
    if segments.len() == 3 && segments[2] == "max-depth" {
        return Some(match method {
            "POST" => rest_set_max_depth(name, body, server),
            _ => method_not_allowed(),
        });
    }
    let _ = (query, body);
    None
}

fn method_not_allowed() -> (u16, &'static str, String) {
    (
        405,
        "application/json",
        r#"{"error":"method not allowed"}"#.to_string(),
    )
}

/// `POST /queues/<name>/tasks` — enqueue one task. The body is the
/// task: `id` + `payload` are required; `priority` (`Low`/`Normal`/
/// `High`/`Critical`), `delay_secs`, `ttl_secs`, `max_attempts`,
/// `depends_on`, `idempotency_key` and `retry_policy` are optional.
/// Answers 201 with `{"queue","id","duplicate":false}`; an
/// idempotency-key duplicate answers 200 with `duplicate:true` and
/// the original id; validation problems are 400, a full or
/// rate-limited queue 429.
#[derive(Deserialize)]
struct EnqueueBody {
    id: String,
    payload: serde_json::Value,
    #[serde(default)]
    priority: Priority,
    #[serde(default)]
    delay_secs: u64,
    #[serde(default)]
    ttl_secs: u64,
    #[serde(default = "default_max_attempts")]
    max_attempts: u32,
    #[serde(default)]
    depends_on: Vec<String>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    retry_policy: Option<RetryPolicy>,
}

fn default_max_attempts() -> u32 {
    3
}

fn rest_enqueue(
    queue: &str,
    body: Option<&serde_json::Value>,
    server: &Server,
) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    let Some(body) = body else {
        return (400, JSON, error_json("request body required"));
    };
    let parsed: Result<EnqueueBody, _> = serde_json::from_value(body.clone());
    let Ok(b) = parsed else {
        return (400, JSON, error_json("invalid enqueue body"));
    };
    if b.id.trim().is_empty() {
        return (400, JSON, error_json("task id must not be empty"));
    }
    let mut task = Task::new(b.id, queue, b.payload)
        .with_priority(b.priority)
        .with_max_attempts(b.max_attempts);
    if let Some(policy) = b.retry_policy {
        task = task.with_retry_policy(policy);
    }
    if !b.depends_on.is_empty() {
        task = task.with_depends_on(b.depends_on);
    }
    if let Some(key) = b.idempotency_key {
        task = task.with_idempotency_key(key);
    }
    match server.handle(Request::Enqueue {
        queue: queue.to_string(),
        task,
        delay_secs: b.delay_secs,
        ttl_secs: b.ttl_secs,
    }) {
        Response::Enqueued {
            queue,
            id,
            duplicate,
        } => (
            if duplicate { 200 } else { 201 },
            JSON,
            serde_json::json!({"queue": queue, "id": id, "duplicate": duplicate}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (500, JSON, error_json("unexpected response from enqueue")),
    }
}

/// `GET /queues/<name>/tasks?state=&limit=&offset=` — list tasks,
/// oldest first. `state` filters by lifecycle (`Queued`/`Claimed`/
/// `Done`/`Dead`); `limit` defaults to 100, `offset` to 0. Answers
/// 200 with `{"queue","tasks","total"}`; an unknown queue lists
/// empty, like the wire `list_tasks` op.
fn rest_list_tasks(name: &str, query: &Query, server: &Server) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    match server.handle(Request::ListTasks {
        queue: name.to_string(),
        state: query.state,
        limit: query.limit.unwrap_or(100),
        offset: query.offset,
    }) {
        Response::TaskList {
            queue,
            tasks,
            total,
        } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "tasks": tasks, "total": total}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (500, JSON, error_json("unexpected response from list")),
    }
}

/// `GET /queues/<name>/tasks/<id>` — fetch one task, live or
/// dead-lettered. Answers 200 with the task JSON, or 404 when the id
/// is unknown (or was already acked).
fn rest_get_task(name: &str, id: &str, server: &Server) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    match server.handle(Request::GetTask {
        queue: name.to_string(),
        id: id.to_string(),
    }) {
        Response::TaskFound {
            task: Some(task), ..
        } => (
            200,
            JSON,
            serde_json::to_string(&task).expect("task is serializable"),
        ),
        Response::TaskFound { task: None, .. } => (404, JSON, error_json("task not found")),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (500, JSON, error_json("unexpected response from get task")),
    }
}

/// `POST /queues/<name>/claim` — claim the highest-priority ready
/// task. Body (all optional): `{"visibility_timeout_secs": 30,
/// "wait_secs": 0}` — `wait_secs` long-polls up to 20s for a task to
/// appear, like the wire claim. Answers 200 with
/// `{"queue","task": <claimed task or null>}`; no ready task is a
/// 200 with `task: null`, not an error.
#[derive(Deserialize)]
struct ClaimBody {
    /// Omitted means the queue's configured timeout (see
    /// [`Request::SetVisibilityTimeout`]).
    #[serde(default)]
    visibility_timeout_secs: Option<u64>,
    #[serde(default)]
    wait_secs: u64,
}

impl Default for ClaimBody {
    fn default() -> Self {
        Self {
            visibility_timeout_secs: None,
            wait_secs: 0,
        }
    }
}

fn default_visibility_timeout() -> u64 {
    30
}

fn rest_claim(
    queue: &str,
    body: Option<&serde_json::Value>,
    server: &Server,
) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    let claim = match body {
        Some(b) => match serde_json::from_value::<ClaimBody>(b.clone()) {
            Ok(c) => c,
            Err(_) => return (400, JSON, error_json("invalid claim body")),
        },
        None => ClaimBody::default(),
    };
    match server.handle(Request::Claim {
        queue: queue.to_string(),
        visibility_timeout_secs: claim.visibility_timeout_secs,
        wait_secs: claim.wait_secs,
    }) {
        Response::Claimed { queue, task } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "task": task}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (500, JSON, error_json("unexpected response from claim")),
    }
}

/// `POST /queues/<name>/tasks/<id>/ack` — acknowledge a claimed
/// task (it is done and removed). Body is optional: `{"result":
/// <any JSON>}` stores the worker's return value for the producer
/// to fetch later (see `…/result`); without it, nothing is stored.
/// Answers 200 with `{"queue","id","result_stored"}`; an unknown id
/// is 404, a task that is not claimed is 409.
fn rest_ack(
    queue: &str,
    id: &str,
    body: Option<&serde_json::Value>,
    server: &Server,
) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    let result = body.and_then(|b| b.get("result").cloned());
    match server.handle(Request::Ack {
        queue: queue.to_string(),
        id: id.to_string(),
        result,
    }) {
        Response::Acked {
            queue,
            id,
            result_stored,
        } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "id": id, "result_stored": result_stored})
                .to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (500, JSON, error_json("unexpected response from ack")),
    }
}

/// `POST /queues/<name>/tasks/<id>/fail` — fail a claimed task:
/// it retries after its retry policy (or the explicit
/// `{"backoff_secs": N}` override), or is dead-lettered once
/// `max_attempts` is reached. Answers 200 with
/// `{"queue","id","state"}` where `state` is `Queued` (retry) or
/// `Dead` (dead-lettered); unknown id is 404, a task that is not
/// claimed is 409.
fn rest_fail(
    queue: &str,
    id: &str,
    body: Option<&serde_json::Value>,
    server: &Server,
) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    let backoff_secs = body.and_then(|b| b.get("backoff_secs").and_then(|v| v.as_u64()));
    match server.handle(Request::Fail {
        queue: queue.to_string(),
        id: id.to_string(),
        backoff_secs,
    }) {
        Response::Failed { queue, id, state } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "id": id, "state": state}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (500, JSON, error_json("unexpected response from fail")),
    }
}

/// `POST /queues/<name>/tasks/<id>/extend-claim` — renew a claimed
/// task's visibility timeout. Body: `{"extra_secs": N}` (required,
/// 1..=86400). Answers 200 with `{"queue","id","claim_deadline"}`
/// (the new deadline, epoch seconds); a task that is not claimed is
/// 409, an out-of-range `extra_secs` is 400.
fn rest_extend_claim(
    queue: &str,
    id: &str,
    body: Option<&serde_json::Value>,
    server: &Server,
) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    let extra_secs = body.and_then(|b| b.get("extra_secs").and_then(|v| v.as_u64()));
    let Some(extra_secs) = extra_secs else {
        return (400, JSON, error_json("extra_secs is required"));
    };
    match server.handle(Request::ExtendClaim {
        queue: queue.to_string(),
        id: id.to_string(),
        extra_secs,
    }) {
        Response::ClaimExtended {
            queue,
            id,
            claim_deadline,
        } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "id": id, "claim_deadline": claim_deadline})
                .to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (
            500,
            JSON,
            error_json("unexpected response from extend-claim"),
        ),
    }
}

/// `GET /queues/<name>/tasks/<id>/result` — fetch the result a
/// worker stored when it acked the task. Answers 200 with
/// `{"queue","id","result": …}`; `result` is `null` when the task
/// was never acked with a result, was acked without one, or its
/// result was already evicted — the three cases are
/// indistinguishable by design.
fn rest_get_result(name: &str, id: &str, server: &Server) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    match server.handle(Request::GetResult {
        queue: name.to_string(),
        id: id.to_string(),
    }) {
        Response::TaskResult { queue, id, result } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "id": id, "result": result}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (500, JSON, error_json("unexpected response from get result")),
    }
}

/// `POST /queues/<name>/tasks/batch` — enqueue several tasks at
/// once, atomically (all or none). Body: `{"tasks": [<task>, …],
/// "delay_secs": 0, "ttl_secs": 0}` where each task has the same
/// fields as a single enqueue except `delay_secs`/`ttl_secs`, which
/// apply to the whole batch. Answers 201 with
/// `{"queue","ids":[…]}`; an empty task list is 400, a bad task
/// (duplicate id, unknown dependency, full queue) fails the whole
/// batch with the matching status.
#[derive(Deserialize)]
struct BatchTaskBody {
    id: String,
    payload: serde_json::Value,
    #[serde(default)]
    priority: Priority,
    #[serde(default = "default_max_attempts")]
    max_attempts: u32,
    #[serde(default)]
    depends_on: Vec<String>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    retry_policy: Option<RetryPolicy>,
}

#[derive(Deserialize)]
struct BatchEnqueueBody {
    tasks: Vec<BatchTaskBody>,
    #[serde(default)]
    delay_secs: u64,
    #[serde(default)]
    ttl_secs: u64,
}

fn rest_enqueue_many(
    queue: &str,
    body: Option<&serde_json::Value>,
    server: &Server,
) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    let Some(body) = body else {
        return (400, JSON, error_json("request body required"));
    };
    let parsed: Result<BatchEnqueueBody, _> = serde_json::from_value(body.clone());
    let Ok(b) = parsed else {
        return (400, JSON, error_json("invalid batch enqueue body"));
    };
    if b.tasks.is_empty() {
        return (400, JSON, error_json("tasks must not be empty"));
    }
    if b.tasks.iter().any(|t| t.id.trim().is_empty()) {
        return (400, JSON, error_json("task id must not be empty"));
    }
    let tasks: Vec<Task> = b
        .tasks
        .into_iter()
        .map(|t| {
            let mut task = Task::new(t.id, queue, t.payload)
                .with_priority(t.priority)
                .with_max_attempts(t.max_attempts);
            if let Some(policy) = t.retry_policy {
                task = task.with_retry_policy(policy);
            }
            if !t.depends_on.is_empty() {
                task = task.with_depends_on(t.depends_on);
            }
            if let Some(key) = t.idempotency_key {
                task = task.with_idempotency_key(key);
            }
            task
        })
        .collect();
    match server.handle(Request::EnqueueMany {
        queue: queue.to_string(),
        tasks,
        delay_secs: b.delay_secs,
        ttl_secs: b.ttl_secs,
    }) {
        Response::EnqueuedMany { queue, ids } => (
            201,
            JSON,
            serde_json::json!({"queue": queue, "ids": ids}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (
            500,
            JSON,
            error_json("unexpected response from batch enqueue"),
        ),
    }
}

/// `POST /queues/<name>/pause` / `POST /queues/<name>/resume` —
/// pause a queue (no task can be claimed while paused; enqueues
/// still land) or resume it. Answers 200 with
/// `{"queue","paused":bool}`. Pausing an unknown queue creates it
/// (paused, empty), like the wire `set_paused` op.
fn rest_set_paused(queue: &str, paused: bool, server: &Server) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    match server.handle(Request::SetPaused {
        queue: queue.to_string(),
        paused,
    }) {
        Response::PausedSet { queue, paused } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "paused": paused}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (500, JSON, error_json("unexpected response from set paused")),
    }
}

/// `POST /queues/<name>/rate-limit` — set or clear a queue's intake
/// rate limit. Body: `{"rate_limit": {"rate_per_sec": 10.0,
/// "burst": 20}}` to set, `{"rate_limit": null}` (or `{}`) to clear.
/// Answers 200 with `{"queue","rate_limit": … or null}`; an invalid
/// config (rate <= 0, non-finite, burst 0) is 400. The limit is
/// durable in durable mode, like the wire `set_rate_limit` op.
#[derive(Deserialize)]
struct RateLimitBody {
    #[serde(default)]
    rate_limit: Option<crate::rate_limit::RateLimit>,
}

fn rest_set_rate_limit(
    queue: &str,
    body: Option<&serde_json::Value>,
    server: &Server,
) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    let limit = match body {
        Some(b) => match serde_json::from_value::<RateLimitBody>(b.clone()) {
            Ok(parsed) => parsed.rate_limit,
            Err(_) => return (400, JSON, error_json("invalid rate-limit body")),
        },
        None => None,
    };
    match server.handle(Request::SetRateLimit {
        queue: queue.to_string(),
        rate_limit: limit,
    }) {
        Response::RateLimitSet { queue, rate_limit } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "rate_limit": rate_limit}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (
            500,
            JSON,
            error_json("unexpected response from set rate-limit"),
        ),
    }
}

/// `POST /queues/<name>/tasks/<id>/priority` — change a queued
/// task's priority. Body: `{"priority": "High"}` (required, one of
/// `Low`/`Normal`/`High`/`Critical`). Answers 200 with
/// `{"queue","id","priority","old_priority"}`; an unknown id is 404,
/// a claimed task is 409 (only queued tasks can be reprioritized).
fn rest_set_priority(
    queue: &str,
    id: &str,
    body: Option<&serde_json::Value>,
    server: &Server,
) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    let priority = body.and_then(|b| {
        b.get("priority")
            .and_then(|v| serde_json::from_value::<Priority>(v.clone()).ok())
    });
    let Some(priority) = priority else {
        return (400, JSON, error_json("priority is required"));
    };
    match server.handle(Request::SetPriority {
        queue: queue.to_string(),
        id: id.to_string(),
        priority,
    }) {
        Response::PrioritySet {
            queue,
            id,
            priority,
            old_priority,
        } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "id": id, "priority": priority, "old_priority": old_priority}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (
            500,
            JSON,
            error_json("unexpected response from set priority"),
        ),
    }
}

/// `GET /queues/<name>/dead` — list dead-lettered tasks, oldest
/// first. Answers 200 with `{"queue","tasks":[…]}`; an unknown queue
/// lists empty.
fn rest_list_dead(name: &str, server: &Server) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    match server.handle(Request::ListDead {
        queue: name.to_string(),
    }) {
        Response::DeadTasks { queue, tasks } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "tasks": tasks}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (500, JSON, error_json("unexpected response from list dead")),
    }
}

/// `POST /queues/<name>/dead/<id>/requeue` — requeue a dead-lettered
/// task with a fresh retry budget. Answers 200 with
/// `{"queue","id"}`; an unknown id is 404, a live task with that id
/// is 409 (it exists, it just is not dead-lettered).
fn rest_requeue_dead(name: &str, id: &str, server: &Server) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    match server.handle(Request::RequeueDead {
        queue: name.to_string(),
        id: id.to_string(),
    }) {
        Response::DeadRequeued { queue, id } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "id": id}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (
            500,
            JSON,
            error_json("unexpected response from requeue dead"),
        ),
    }
}

/// `DELETE /queues/<name>/tasks/<id>` — cancel a queued task
/// permanently (it never runs). Answers 200 with
/// `{"queue","id"}`; an unknown id is 404, a claimed task is 409
/// (see [`error_status`]).
fn rest_cancel_task(name: &str, id: &str, server: &Server) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    match server.handle(Request::Cancel {
        queue: name.to_string(),
        id: id.to_string(),
    }) {
        Response::Cancelled { queue, id } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "id": id}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (
            500,
            JSON,
            error_json("unexpected response from cancel task"),
        ),
    }
}

/// `DELETE /queues/<name>/dead/<id>` — discard one dead-lettered
/// task permanently. Answers 200 with `{"queue","id"}`; an unknown
/// id is 404.
fn rest_discard_dead(name: &str, id: &str, server: &Server) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    match server.handle(Request::DiscardDead {
        queue: name.to_string(),
        id: id.to_string(),
    }) {
        Response::DeadDiscarded { queue, id } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "id": id}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (
            500,
            JSON,
            error_json("unexpected response from discard dead"),
        ),
    }
}

/// `DELETE /queues/<name>/dead` — drop every dead-lettered task.
/// Answers 200 with `{"queue","count"}`. Irreversible, like the
/// wire `purge_dead` op.
fn rest_purge_dead(name: &str, server: &Server) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    match server.handle(Request::PurgeDead {
        queue: name.to_string(),
    }) {
        Response::DeadPurged { queue, count } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "count": count}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (500, JSON, error_json("unexpected response from purge dead")),
    }
}

/// `POST /queues/<name>/max-depth` — set or clear a queue's
/// live-task cap. Body: `{"max_depth": 100}` to set, `{"max_depth":
/// null}` (or `{}`) to clear. Answers 200 with
/// `{"queue","max_depth": … or null}`. Enqueues past the cap are
/// rejected with 429; the cap is durable in durable mode, like the
/// wire `set_max_depth` op.
#[derive(Deserialize)]
struct MaxDepthBody {
    #[serde(default)]
    max_depth: Option<usize>,
}

fn rest_set_max_depth(
    queue: &str,
    body: Option<&serde_json::Value>,
    server: &Server,
) -> (u16, &'static str, String) {
    const JSON: &str = "application/json";
    let max_depth = match body {
        Some(b) => match serde_json::from_value::<MaxDepthBody>(b.clone()) {
            Ok(parsed) => parsed.max_depth,
            Err(_) => return (400, JSON, error_json("invalid max-depth body")),
        },
        None => None,
    };
    match server.handle(Request::SetMaxDepth {
        queue: queue.to_string(),
        max_depth,
    }) {
        Response::MaxDepthSet { queue, max_depth } => (
            200,
            JSON,
            serde_json::json!({"queue": queue, "max_depth": max_depth}).to_string(),
        ),
        Response::Error { message } => (error_status(&message), JSON, error_json(&message)),
        _ => (
            500,
            JSON,
            error_json("unexpected response from set max-depth"),
        ),
    }
}

/// Serve the admin endpoint on an already-bound listener forever.
/// Each connection gets its own thread.
pub fn serve_admin(listener: TcpListener, server: Server) -> std::io::Result<()> {
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let server = server.clone();
                std::thread::spawn(move || serve_conn(stream, &server));
            }
            Err(e) => eprintln!("rq-server: admin accept error: {e}"),
        }
    }
    Ok(())
}

/// Bind `addr` and serve the admin endpoint forever.
pub fn serve_admin_addr(server: Server, addr: &str) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    eprintln!("rq-server: admin listening on {}", listener.local_addr()?);
    serve_admin(listener, server)
}

/// One admin connection: read the request head, route, write the
/// response, close. HTTP/1.0-style: no keep-alive.
fn serve_conn(mut stream: TcpStream, server: &Server) {
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(5)));
    let Ok(reader_stream) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(reader_stream);
    let mut head = Vec::new();
    let n = match (&mut reader)
        .take(MAX_HEAD_BYTES as u64 + 1)
        .read_until(b'\n', &mut head)
    {
        Ok(n) => n,
        Err(_) => return,
    };
    if n == 0 || head.len() > MAX_HEAD_BYTES {
        return;
    }
    let request_line = String::from_utf8_lossy(&head);
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(path)) = (parts.next(), parts.next()) else {
        return;
    };
    // Drain headers until the blank line (bounded by the reader),
    // remembering Content-Length so a body can be read afterwards,
    // and the Authorization header for the auth check below.
    // Header names are case-insensitive.
    let mut content_length: usize = 0;
    let mut auth_header: Option<String> = None;
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => return,
            Ok(_) => {
                if line == "\r\n" || line == "\n" {
                    break;
                }
                if let Some(v) = line.strip_prefix("Content-Length:") {
                    content_length = v.trim().parse().unwrap_or(0);
                } else if let Some(v) = line.strip_prefix("content-length:") {
                    content_length = v.trim().parse().unwrap_or(0);
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.trim().eq_ignore_ascii_case("authorization") {
                        auth_header = Some(value.trim().to_string());
                    }
                }
            }
            Err(_) => return,
        }
    }
    // On a protected server every admin request must carry
    // `Authorization: Bearer <token>` — including /healthz and
    // /metrics, so a misconfigured load balancer fails loudly
    // instead of silently scraping an unguarded endpoint. Checked
    // before the body is read, so an unauthorized client never gets
    // the server to do work for it.
    if server.requires_auth() {
        let ok = auth_header
            .as_deref()
            .and_then(crate::auth::bearer_token)
            .map(|token| server.authenticate(token))
            .unwrap_or(false);
        if !ok {
            server.metrics().inc_auth_failures();
            let body = r#"{"error":"unauthorized"}"#;
            let response = format!(
                "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
            return;
        }
    }
    // Read the body, if any. Over the cap the request is rejected
    // with 413 before a byte of it is routed.
    if content_length > MAX_BODY_BYTES {
        let body = r#"{"error":"request body too large"}"#;
        let response = format!(
            "HTTP/1.1 413 Content Too Large\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.flush();
        return;
    }
    let mut body_bytes = vec![0u8; content_length];
    if content_length > 0 && reader.read_exact(&mut body_bytes).is_err() {
        return;
    }
    let body = String::from_utf8_lossy(&body_bytes);
    let (status, content_type, body) = route(method, path, &body, server);
    let reason = match status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Content Too Large",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        _ => "OK",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::Request;
    use crate::task::Task;

    fn seeded_server() -> Server {
        let server = Server::in_memory();
        server.handle(Request::Enqueue {
            queue: "emails".into(),
            task: Task::new("t1", "emails", serde_json::json!({"to": "a@b.c"})),
            delay_secs: 0,
            ttl_secs: 0,
        });
        server.handle(Request::Enqueue {
            queue: "emails".into(),
            task: Task::new("t2", "emails", serde_json::json!({"to": "d@e.f"})),
            delay_secs: 0,
            ttl_secs: 0,
        });
        server.handle(Request::Claim {
            queue: "emails".into(),
            visibility_timeout_secs: Some(30),
            wait_secs: 0,
        });
        server.handle(Request::Ack {
            queue: "nope".into(),
            id: "nope".into(),
            result: None,
        });
        server
    }

    #[test]
    fn healthz_is_ok_json() {
        let server = Server::in_memory();
        let (status, content_type, body) = route("GET", "/healthz", "", &server);
        assert_eq!(status, 200);
        assert_eq!(content_type, "application/json");
        assert_eq!(body, r#"{"status":"ok","draining":false}"#);
    }

    #[test]
    fn post_shutdown_starts_draining_and_healthz_reports_it() {
        let server = Server::in_memory();
        let (status, _, body) = route("POST", "/shutdown", "", &server);
        assert_eq!(status, 200);
        assert_eq!(body, r#"{"status":"shutting_down","in_flight":0}"#);
        assert!(server.is_draining());
        let (_, _, body) = route("GET", "/healthz", "", &server);
        assert_eq!(body, r#"{"status":"ok","draining":true}"#);
        // A second shutdown is idempotent, not an error.
        let (status, _, _) = route("POST", "/shutdown", "", &server);
        assert_eq!(status, 200);
    }

    #[test]
    fn metrics_reflects_handled_requests_and_queue_gauges() {
        let server = seeded_server();
        let (status, content_type, body) = route("GET", "/metrics", "", &server);
        assert_eq!(status, 200);
        assert!(content_type.starts_with("text/plain"));
        assert!(body.contains("rust_queue_enqueued_total 2\n"));
        assert!(body.contains("rust_queue_claimed_total 1\n"));
        assert!(body.contains("rust_queue_errors_total 1\n"));
        assert!(body.contains("rust_queue_queued{queue=\"emails\"} 1\n"));
        assert!(body.contains("rust_queue_claimed{queue=\"emails\"} 1\n"));
    }

    #[test]
    fn queues_lists_loaded_queues_as_json() {
        let server = seeded_server();
        let (status, _, body) = route("GET", "/queues", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        let queues = parsed.as_array().unwrap();
        // Two queues are loaded: "emails" plus "nope", which the failed
        // ack in the seed created (ack on an unknown queue creates it).
        assert_eq!(queues.len(), 2);
        let emails = queues
            .iter()
            .find(|q| q["queue"] == "emails")
            .expect("emails queue listed");
        assert_eq!(emails["queued"], 1);
        assert_eq!(emails["claimed"], 1);
        assert_eq!(emails["paused"], false);
    }

    #[test]
    fn queue_stats_endpoint_reports_depth_and_totals() {
        let server = seeded_server();
        let (status, _, body) = route("GET", "/queues/emails/stats", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["queue"], "emails");
        // Seeded: 2 enqueued, 1 claimed, 1 left queued.
        assert_eq!(parsed["queued"], 1);
        assert_eq!(parsed["claimed"], 1);
        assert_eq!(parsed["total_enqueued"], 2);
        assert_eq!(parsed["total_claimed"], 1);
        assert_eq!(parsed["wait"]["count"], 1);
        assert!(parsed["oldest_claimed_age_secs"].is_number());
    }

    #[test]
    fn queue_stats_endpoint_404s_for_unknown_queue() {
        let server = Server::in_memory();
        assert_eq!(route("GET", "/queues/nope/stats", "", &server).0, 404);
    }

    #[test]
    fn queues_reports_paused_flag() {
        let server = seeded_server();
        server.handle(Request::SetPaused {
            queue: "emails".into(),
            paused: true,
        });
        let (_, _, body) = route("GET", "/queues", "", &server);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        let emails = parsed
            .as_array()
            .unwrap()
            .iter()
            .find(|q| q["queue"] == "emails")
            .expect("emails queue listed");
        assert_eq!(emails["paused"], true);
    }

    #[test]
    fn unknown_path_is_404_and_post_is_405() {
        let server = Server::in_memory();
        assert_eq!(route("GET", "/nope", "", &server).0, 404);
        assert_eq!(route("POST", "/healthz", "", &server).0, 405);
    }

    #[test]
    fn query_parses_state_limit_offset() {
        let q = parse_query("state=Queued&limit=10&offset=20");
        assert_eq!(q.state, Some(crate::task::TaskState::Queued));
        assert_eq!(q.limit, Some(10));
        assert_eq!(q.offset, 20);
    }

    #[test]
    fn query_ignores_unknown_keys_and_bad_values() {
        // Unknown keys and unparseable values fall back to defaults
        // instead of erroring — a typo must never break a listing.
        let q = parse_query("bogus=1&limit=abc&offset=-5&state=Nope");
        assert_eq!(q.state, None);
        assert_eq!(q.limit, None);
        assert_eq!(q.offset, 0);
        assert_eq!(parse_query(""), Query::default());
    }

    #[test]
    fn pct_decode_handles_escapes_and_malformed_input() {
        assert_eq!(pct_decode("a%20b%2Fc"), "a b/c");
        assert_eq!(pct_decode("100%"), "100%");
        assert_eq!(pct_decode("%zz"), "%zz");
        assert_eq!(pct_decode("plain"), "plain");
    }

    #[test]
    fn malformed_json_body_is_400() {
        let server = Server::in_memory();
        let (status, _, body) = route("POST", "/shutdown", "{not json", &server);
        assert_eq!(status, 400);
        assert!(body.contains("malformed JSON body"));
        // And a well-formed body is accepted (shutdown ignores it).
        let (status, _, _) = route("POST", "/shutdown", r#"{"x":1}"#, &server);
        assert_eq!(status, 200);
    }

    #[test]
    fn rest_enqueue_returns_201_and_lists_tasks() {
        let server = Server::in_memory();
        let (status, _, body) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t1","payload":{"to":"a@b.c"},"priority":"High"}"#,
            &server,
        );
        assert_eq!(status, 201);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["queue"], "emails");
        assert_eq!(parsed["id"], "t1");
        assert_eq!(parsed["duplicate"], false);

        // Same idempotency key twice: the second enqueue is a 200
        // duplicate that returns the original id.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t2","payload":{},"idempotency_key":"k1"}"#,
            &server,
        );
        assert_eq!(status, 201);
        let (status, _, body) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t3","payload":{},"idempotency_key":"k1"}"#,
            &server,
        );
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["duplicate"], true);
        assert_eq!(parsed["id"], "t2");

        // Listing sees both live tasks, oldest first.
        let (status, _, body) = route("GET", "/queues/emails/tasks", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["total"], 2);
        assert_eq!(parsed["tasks"][0]["id"], "t1");
        assert_eq!(parsed["tasks"][0]["priority"], "High");
        // A state filter narrows the page.
        let (status, _, body) = route("GET", "/queues/emails/tasks?state=Dead", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["total"], 0);
        // Pagination: limit=1 returns one task, total stays 2.
        let (status, _, body) = route("GET", "/queues/emails/tasks?limit=1&offset=1", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["total"], 2);
        assert_eq!(parsed["tasks"].as_array().unwrap().len(), 1);
        assert_eq!(parsed["tasks"][0]["id"], "t2");
    }

    #[test]
    fn rest_enqueue_rejects_bad_bodies() {
        let server = Server::in_memory();
        // No body at all.
        let (status, _, _) = route("POST", "/queues/emails/tasks", "", &server);
        assert_eq!(status, 400);
        // Missing required fields.
        let (status, _, body) = route("POST", "/queues/emails/tasks", r#"{"payload":{}}"#, &server);
        assert_eq!(status, 400);
        assert!(body.contains("invalid enqueue body"));
        // Empty id.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"  ","payload":{}}"#,
            &server,
        );
        assert_eq!(status, 400);
        // Unknown priority value.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t1","payload":{},"priority":"Urgent"}"#,
            &server,
        );
        assert_eq!(status, 400);
        // Wrong method on a REST shape is 405, not 404.
        let (status, _, _) = route("DELETE", "/queues/emails/tasks", "", &server);
        assert_eq!(status, 405);
        // Listing an unknown queue is an empty page, not a 404.
        let (status, _, body) = route("GET", "/queues/nope/tasks", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["total"], 0);
    }

    #[test]
    fn rest_get_task_returns_task_or_404() {
        let server = Server::in_memory();
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t1","payload":{"to":"a@b.c"}}"#,
            &server,
        );
        assert_eq!(status, 201);
        let (status, _, body) = route("GET", "/queues/emails/tasks/t1", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["id"], "t1");
        assert_eq!(parsed["payload"]["to"], "a@b.c");
        assert_eq!(parsed["state"], "Queued");
        // Unknown id and unknown queue are both 404.
        let (status, _, _) = route("GET", "/queues/emails/tasks/nope", "", &server);
        assert_eq!(status, 404);
        let (status, _, _) = route("GET", "/queues/nope/tasks/t1", "", &server);
        assert_eq!(status, 404);
        // Wrong method on the item shape is 405.
        let (status, _, _) = route("POST", "/queues/emails/tasks/t1", "", &server);
        assert_eq!(status, 405);
    }

    #[test]
    fn rest_claim_claims_highest_priority_first() {
        let server = Server::in_memory();
        for (id, prio) in [("low", "Low"), ("high", "High")] {
            let body = format!(r#"{{"id":"{id}","payload":{{}},"priority":"{prio}"}}"#);
            let (status, _, _) = route("POST", "/queues/emails/tasks", &body, &server);
            assert_eq!(status, 201);
        }
        // Highest priority first, even though it was enqueued second.
        // The claimed task is nested: {"task": {"task": {...},
        // "claim_deadline": …, "effective_priority": …}} — the same
        // shape as the wire `Claimed` response.
        let (status, _, body) = route("POST", "/queues/emails/claim", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["task"]["task"]["id"], "high");
        assert_eq!(parsed["task"]["task"]["state"], "Claimed");
        assert!(parsed["task"]["claim_deadline"].is_number());
        assert_eq!(parsed["task"]["effective_priority"], "High");
        // Second claim takes the remaining task.
        let (status, _, body) = route(
            "POST",
            "/queues/emails/claim",
            r#"{"visibility_timeout_secs": 60}"#,
            &server,
        );
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["task"]["task"]["id"], "low");
        // Nothing left: 200 with task null, not an error.
        let (status, _, body) = route("POST", "/queues/emails/claim", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert!(parsed["task"].is_null());
        // Bad body is 400.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/claim",
            r#"{"visibility_timeout_secs": "soon"}"#,
            &server,
        );
        assert_eq!(status, 400);
        // GET on the claim shape is 405.
        let (status, _, _) = route("GET", "/queues/emails/claim", "", &server);
        assert_eq!(status, 405);
    }

    #[test]
    fn rest_ack_acks_claimed_task_and_stores_result() {
        let server = Server::in_memory();
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t1","payload":{}}"#,
            &server,
        );
        assert_eq!(status, 201);
        // Acking a merely queued task is a 409 (not claimed).
        let (status, _, body) = route("POST", "/queues/emails/tasks/t1/ack", "", &server);
        assert_eq!(status, 409);
        assert!(body.contains("is not claimed"));
        // Claim it, then ack with a result.
        let (status, _, _) = route("POST", "/queues/emails/claim", "", &server);
        assert_eq!(status, 200);
        let (status, _, body) = route(
            "POST",
            "/queues/emails/tasks/t1/ack",
            r#"{"result": {"rows_written": 42}}"#,
            &server,
        );
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["id"], "t1");
        assert_eq!(parsed["result_stored"], true);
        // A second ack finds nothing: the task is gone.
        let (status, _, _) = route("POST", "/queues/emails/tasks/t1/ack", "", &server);
        assert_eq!(status, 404);
        // Acking an unknown id is 404 too.
        let (status, _, _) = route("POST", "/queues/emails/tasks/nope/ack", "", &server);
        assert_eq!(status, 404);
    }

    #[test]
    fn rest_fail_retries_then_dead_letters() {
        let server = Server::in_memory();
        // max_attempts 1: a single failure dead-letters.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t1","payload":{},"max_attempts":1}"#,
            &server,
        );
        assert_eq!(status, 201);
        let (status, _, _) = route("POST", "/queues/emails/claim", "", &server);
        assert_eq!(status, 200);
        let (status, _, body) = route("POST", "/queues/emails/tasks/t1/fail", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["state"], "Dead");
        // A dead task cannot be failed again: it left the live queue,
        // so it is simply not found.
        let (status, _, _) = route("POST", "/queues/emails/tasks/t1/fail", "", &server);
        assert_eq!(status, 404);
        // With max_attempts 2 the first failure retries (Queued).
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t2","payload":{},"max_attempts":2}"#,
            &server,
        );
        assert_eq!(status, 201);
        let (status, _, _) = route("POST", "/queues/emails/claim", "", &server);
        assert_eq!(status, 200);
        let (status, _, body) = route(
            "POST",
            "/queues/emails/tasks/t2/fail",
            r#"{"backoff_secs": 0}"#,
            &server,
        );
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["state"], "Queued");
        // Unknown id is 404.
        let (status, _, _) = route("POST", "/queues/emails/tasks/nope/fail", "", &server);
        assert_eq!(status, 404);
    }

    #[test]
    fn rest_extend_claim_and_get_result() {
        let server = Server::in_memory();
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t1","payload":{}}"#,
            &server,
        );
        assert_eq!(status, 201);
        // Extending a merely queued task is a 409.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks/t1/extend-claim",
            r#"{"extra_secs": 60}"#,
            &server,
        );
        assert_eq!(status, 409);
        // Missing extra_secs is a 400.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks/t1/extend-claim",
            r#"{}"#,
            &server,
        );
        assert_eq!(status, 400);
        let (status, _, body) = route("POST", "/queues/emails/claim", "", &server);
        assert_eq!(status, 200);
        let claimed: serde_json::Value = serde_json::from_str(&body).unwrap();
        let first_deadline = claimed["task"]["claim_deadline"].as_u64().unwrap();
        // Extend the lease; the new deadline moves forward.
        let (status, _, body) = route(
            "POST",
            "/queues/emails/tasks/t1/extend-claim",
            r#"{"extra_secs": 3600}"#,
            &server,
        );
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert!(parsed["claim_deadline"].as_u64().unwrap() > first_deadline);
        // No result yet: null.
        let (status, _, body) = route("GET", "/queues/emails/tasks/t1/result", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert!(parsed["result"].is_null());
        // Ack with a result, then fetch it.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks/t1/ack",
            r#"{"result": {"rows_written": 42}}"#,
            &server,
        );
        assert_eq!(status, 200);
        let (status, _, body) = route("GET", "/queues/emails/tasks/t1/result", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["result"]["result"]["rows_written"], 42);
        assert_eq!(parsed["result"]["id"], "t1");
    }

    #[test]
    fn rest_batch_enqueue_is_atomic() {
        let server = Server::in_memory();
        let (status, _, body) = route(
            "POST",
            "/queues/emails/tasks/batch",
            r#"{"tasks": [{"id":"b1","payload":{}},{"id":"b2","payload":{},"priority":"High"}]}"#,
            &server,
        );
        assert_eq!(status, 201);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["ids"], serde_json::json!(["b1", "b2"]));
        // A batch with a duplicate id fails as a whole: nothing new
        // lands (all or none).
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks/batch",
            r#"{"tasks": [{"id":"b1","payload":{}},{"id":"b3","payload":{}}]}"#,
            &server,
        );
        assert_eq!(status, 409);
        let (status, _, body) = route("GET", "/queues/emails/tasks", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["total"], 2);
        // Empty task list is 400; missing body is 400.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks/batch",
            r#"{"tasks": []}"#,
            &server,
        );
        assert_eq!(status, 400);
        let (status, _, _) = route("POST", "/queues/emails/tasks/batch", "", &server);
        assert_eq!(status, 400);
        // GET on the batch shape is 405.
        let (status, _, _) = route("GET", "/queues/emails/tasks/batch", "", &server);
        assert_eq!(status, 405);
    }

    #[test]
    fn rest_task_flow_over_a_real_socket() {
        use std::io::Read;
        let server = seeded_server();
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        std::thread::spawn(move || serve_admin(listener, server).expect("serve"));

        // Small helper: one request per connection (the admin server
        // is HTTP/1.0-style), returns (status, body).
        fn http(addr: std::net::SocketAddr, req: &str) -> (u16, String) {
            let mut stream = TcpStream::connect(addr).expect("connect");
            stream.write_all(req.as_bytes()).expect("write");
            let mut out = String::new();
            stream.read_to_string(&mut out).expect("read");
            let (head, body) = out.split_once("\r\n\r\n").expect("head/body split");
            let status: u16 = head
                .split_whitespace()
                .nth(1)
                .expect("status")
                .parse()
                .expect("status number");
            (status, body.to_string())
        }

        // Enqueue over HTTP with a real JSON body.
        let body = r#"{"id":"http1","payload":{"to":"x@y.z"},"priority":"High"}"#;
        let req = format!(
            "POST /queues/emails/tasks HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let (status, resp_body) = http(addr, &req);
        assert_eq!(status, 201);
        assert!(resp_body.contains(r#""id":"http1""#));
        // List over HTTP.
        let (status, resp_body) =
            http(addr, "GET /queues/emails/tasks HTTP/1.1\r\nHost: x\r\n\r\n");
        assert_eq!(status, 200);
        assert!(resp_body.contains("http1"));
        // Claim over HTTP, then ack with a result.
        let (status, resp_body) = http(
            addr,
            "POST /queues/emails/claim HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n",
        );
        assert_eq!(status, 200);
        assert!(resp_body.contains("http1"));
        let body = r#"{"result": {"sent": true}}"#;
        let req = format!(
            "POST /queues/emails/tasks/http1/ack HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let (status, resp_body) = http(addr, &req);
        assert_eq!(status, 200);
        assert!(resp_body.contains(r#""result_stored":true"#));
        // Fetch the stored result.
        let (status, resp_body) = http(
            addr,
            "GET /queues/emails/tasks/http1/result HTTP/1.1\r\nHost: x\r\n\r\n",
        );
        assert_eq!(status, 200);
        assert!(resp_body.contains(r#""sent":true"#));
        // An over-long body is 413 before routing: the server
        // answers from the Content-Length header alone, so the body
        // itself is never sent (writing it after the server closed
        // would reset the connection).
        let req = format!(
            "POST /queues/emails/tasks HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n",
            MAX_BODY_BYTES + 1
        );
        let (status, _) = http(addr, &req);
        assert_eq!(status, 413);
    }

    #[test]
    fn rest_pause_and_resume() {
        let server = Server::in_memory();
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t1","payload":{}}"#,
            &server,
        );
        assert_eq!(status, 201);
        // Pause: claims return nothing, the task stays queued.
        let (status, _, body) = route("POST", "/queues/emails/pause", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["paused"], true);
        let (status, _, body) = route("POST", "/queues/emails/claim", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert!(parsed["task"].is_null());
        // Resume: the claim works again.
        let (status, _, body) = route("POST", "/queues/emails/resume", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["paused"], false);
        let (status, _, body) = route("POST", "/queues/emails/claim", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["task"]["task"]["id"], "t1");
        // Wrong method on the pause shape is 405.
        let (status, _, _) = route("GET", "/queues/emails/pause", "", &server);
        assert_eq!(status, 405);
    }

    #[test]
    fn rest_rate_limit_set_clear_and_reject() {
        let server = Server::in_memory();
        // Set a limit: the second enqueue in the same second is
        // rate-limited (429) once the burst of 1 is spent.
        let (status, _, body) = route(
            "POST",
            "/queues/emails/rate-limit",
            r#"{"rate_limit": {"rate_per_sec": 1.0, "burst": 1}}"#,
            &server,
        );
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["rate_limit"]["rate_per_sec"], 1.0);
        assert_eq!(parsed["rate_limit"]["burst"], 1);
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t1","payload":{}}"#,
            &server,
        );
        assert_eq!(status, 201);
        let (status, _, body) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t2","payload":{}}"#,
            &server,
        );
        assert_eq!(status, 429);
        assert!(body.contains("rate-limited"));
        // Clear the limit: enqueues flow again.
        let (status, _, body) = route(
            "POST",
            "/queues/emails/rate-limit",
            r#"{"rate_limit": null}"#,
            &server,
        );
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert!(parsed["rate_limit"].is_null());
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t2","payload":{}}"#,
            &server,
        );
        assert_eq!(status, 201);
        // Invalid configs are 400 (zero rate, zero burst).
        let (status, _, _) = route(
            "POST",
            "/queues/emails/rate-limit",
            r#"{"rate_limit": {"rate_per_sec": 0.0, "burst": 1}}"#,
            &server,
        );
        assert_eq!(status, 400);
        let (status, _, _) = route(
            "POST",
            "/queues/emails/rate-limit",
            r#"{"rate_limit": {"rate_per_sec": 1.0, "burst": 0}}"#,
            &server,
        );
        assert_eq!(status, 400);
    }

    #[test]
    fn rest_set_priority_moves_task_to_the_front() {
        let server = Server::in_memory();
        for id in ["t1", "t2"] {
            let body = format!(r#"{{"id":"{id}","payload":{{}}}}"#);
            let (status, _, _) = route("POST", "/queues/emails/tasks", &body, &server);
            assert_eq!(status, 201);
        }
        // Bump t2 to Critical: it claims first.
        let (status, _, body) = route(
            "POST",
            "/queues/emails/tasks/t2/priority",
            r#"{"priority": "Critical"}"#,
            &server,
        );
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["priority"], "Critical");
        assert_eq!(parsed["old_priority"], "Normal");
        let (status, _, body) = route("POST", "/queues/emails/claim", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["task"]["task"]["id"], "t2");
        // A claimed task cannot be reprioritized (409).
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks/t2/priority",
            r#"{"priority": "Low"}"#,
            &server,
        );
        assert_eq!(status, 409);
        // Unknown id is 404; missing/invalid priority is 400.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks/nope/priority",
            r#"{"priority": "High"}"#,
            &server,
        );
        assert_eq!(status, 404);
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks/t1/priority",
            r#"{"priority": "Urgent"}"#,
            &server,
        );
        assert_eq!(status, 400);
        let (status, _, _) = route("POST", "/queues/emails/tasks/t1/priority", r#"{}"#, &server);
        assert_eq!(status, 400);
    }

    #[test]
    fn rest_dead_letter_endpoints() {
        let server = Server::in_memory();
        // Two tasks that dead-letter on first failure.
        for id in ["d1", "d2"] {
            let body = format!(r#"{{"id":"{id}","payload":{{}},"max_attempts":1}}"#);
            let (status, _, _) = route("POST", "/queues/emails/tasks", &body, &server);
            assert_eq!(status, 201);
            let (status, _, _) = route("POST", "/queues/emails/claim", "", &server);
            assert_eq!(status, 200);
            let (status, _, _) = route(
                "POST",
                &format!("/queues/emails/tasks/{id}/fail"),
                "",
                &server,
            );
            assert_eq!(status, 200);
        }
        // List dead: both, oldest first.
        let (status, _, body) = route("GET", "/queues/emails/dead", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["tasks"].as_array().unwrap().len(), 2);
        assert_eq!(parsed["tasks"][0]["id"], "d1");
        // Requeue d1: it is queued again with attempts reset.
        let (status, _, _) = route("POST", "/queues/emails/dead/d1/requeue", "", &server);
        assert_eq!(status, 200);
        let (status, _, body) = route("GET", "/queues/emails/tasks/d1", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["state"], "Queued");
        assert_eq!(parsed["attempts"], 0);
        let (status, _, body) = route("POST", "/queues/emails/claim", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["task"]["task"]["id"], "d1");
        // Requeueing a live task is a 409: the id exists, it just is
        // not dead-lettered. (An id that never existed is 404.)
        let (status, _, _) = route("POST", "/queues/emails/dead/d1/requeue", "", &server);
        assert_eq!(status, 409);
        let (status, _, _) = route("POST", "/queues/emails/dead/nope/requeue", "", &server);
        assert_eq!(status, 404);
        let (status, _, body) = route("DELETE", "/queues/emails/dead/d2", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["id"], "d2");
        // The dead list is empty now; purging it drops 0.
        let (status, _, body) = route("DELETE", "/queues/emails/dead", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["count"], 0);
        // Wrong methods are 405.
        let (status, _, _) = route("POST", "/queues/emails/dead", "", &server);
        assert_eq!(status, 405);
        let (status, _, _) = route("GET", "/queues/emails/dead/d1", "", &server);
        assert_eq!(status, 405);
    }

    #[test]
    fn rest_max_depth_caps_enqueues() {
        let server = Server::in_memory();
        let (status, _, body) = route(
            "POST",
            "/queues/emails/max-depth",
            r#"{"max_depth": 1}"#,
            &server,
        );
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["max_depth"], 1);
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t1","payload":{}}"#,
            &server,
        );
        assert_eq!(status, 201);
        // The second enqueue hits the cap: 429.
        let (status, _, body) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t2","payload":{}}"#,
            &server,
        );
        assert_eq!(status, 429);
        assert!(body.contains("is full"));
        // Clear the cap: enqueues flow again.
        let (status, _, body) = route(
            "POST",
            "/queues/emails/max-depth",
            r#"{"max_depth": null}"#,
            &server,
        );
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert!(parsed["max_depth"].is_null());
        let (status, _, _) = route(
            "POST",
            "/queues/emails/tasks",
            r#"{"id":"t2","payload":{}}"#,
            &server,
        );
        assert_eq!(status, 201);
        // A non-number body is 400.
        let (status, _, _) = route(
            "POST",
            "/queues/emails/max-depth",
            r#"{"max_depth": "many"}"#,
            &server,
        );
        assert_eq!(status, 400);
    }

    #[test]
    fn rest_queue_mgmt_flow_over_a_real_socket() {
        use std::io::Read;
        let server = seeded_server();
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        std::thread::spawn(move || serve_admin(listener, server).expect("serve"));

        fn http(addr: std::net::SocketAddr, req: &str) -> (u16, String) {
            let mut stream = TcpStream::connect(addr).expect("connect");
            stream.write_all(req.as_bytes()).expect("write");
            let mut out = String::new();
            stream.read_to_string(&mut out).expect("read");
            let (head, body) = out.split_once("\r\n\r\n").expect("head/body split");
            let status: u16 = head
                .split_whitespace()
                .nth(1)
                .expect("status")
                .parse()
                .expect("status number");
            (status, body.to_string())
        }

        fn post(addr: std::net::SocketAddr, path: &str, body: &str) -> (u16, String) {
            let req = format!(
                "POST {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            http(addr, &req)
        }

        // Pause the seeded queue, verify claims stop, resume, verify
        // they work — all over real HTTP.
        let (status, _) = post(addr, "/queues/emails/pause", "");
        assert_eq!(status, 200);
        let (status, resp) = http(addr, "GET /queues HTTP/1.1\r\nHost: x\r\n\r\n");
        assert_eq!(status, 200);
        assert!(resp.contains(r#""paused":true"#));
        let (status, resp) = post(addr, "/queues/emails/claim", "");
        assert_eq!(status, 200);
        assert!(resp.contains(r#""task":null"#));
        let (status, _) = post(addr, "/queues/emails/resume", "");
        assert_eq!(status, 200);
        // Set a rate limit and a max depth, then clear both.
        let (status, resp) = post(
            addr,
            "/queues/emails/rate-limit",
            r#"{"rate_limit": {"rate_per_sec": 5.0, "burst": 10}}"#,
        );
        assert_eq!(status, 200);
        assert!(resp.contains(r#""rate_per_sec":5.0"#));
        let (status, resp) = post(addr, "/queues/emails/max-depth", r#"{"max_depth": 50}"#);
        assert_eq!(status, 200);
        assert!(resp.contains(r#""max_depth":50"#));
        let (status, _) = post(addr, "/queues/emails/rate-limit", r#"{"rate_limit": null}"#);
        assert_eq!(status, 200);
        let (status, _) = post(addr, "/queues/emails/max-depth", r#"{"max_depth": null}"#);
        assert_eq!(status, 200);
        // Dead-letter list over HTTP is empty for the seeded queue.
        let (status, resp) = http(addr, "GET /queues/emails/dead HTTP/1.1\r\nHost: x\r\n\r\n");
        assert_eq!(status, 200);
        assert!(resp.contains(r#""tasks":[]"#));
    }

    #[test]
    fn delete_task_cancels_queued_task() {
        let server = seeded_server();
        // t2 is queued (t1 was claimed by the seed); cancelling it
        // answers 200 and the task is gone for good.
        let (status, _, body) = route("DELETE", "/queues/emails/tasks/t2", "", &server);
        assert_eq!(status, 200);
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["queue"], "emails");
        assert_eq!(parsed["id"], "t2");
        let (status, _, _) = route("GET", "/queues/emails/tasks/t2", "", &server);
        assert_eq!(status, 404);
        // Unknown id: 404. Claimed task (t1): 409 — it is being
        // worked on, so it cannot be withdrawn.
        let (status, _, _) = route("DELETE", "/queues/emails/tasks/nope", "", &server);
        assert_eq!(status, 404);
        let (status, _, _) = route("DELETE", "/queues/emails/tasks/t1", "", &server);
        assert_eq!(status, 409);
        // The claimed task is untouched: it can still be acked.
        let (status, _, _) = route("POST", "/queues/emails/tasks/t1/ack", "", &server);
        assert_eq!(status, 200);
    }

    #[test]
    fn admin_serves_over_a_real_socket() {
        use std::io::Read;
        let server = seeded_server();
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        std::thread::spawn(move || serve_admin(listener, server).expect("serve"));
        let mut stream = TcpStream::connect(addr).expect("connect");
        stream
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
            .expect("write");
        let mut out = String::new();
        stream.read_to_string(&mut out).expect("read");
        assert!(out.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(out.contains(r#""status":"ok""#));
        assert!(out.contains(r#""draining":false"#));
    }
}
