//! The wire protocol: newline-delimited JSON (NDJSON) over TCP.
//!
//! One request per line, one response per line. A client sends a JSON
//! object tagged by `op`; the server answers with a JSON object tagged
//! the same way. No length prefix, no binary framing — the protocol is
//! debuggable with `nc` and scriptable with `jq`.
//!
//! Example exchange:
//!
//! ```text
//! -> {"op":"enqueue","queue":"emails","task":{"id":"t1","queue":"emails","payload":{"to":"a@b.c"},"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"created_at":0}}
//! <- {"op":"enqueued","queue":"emails","id":"t1"}
//! -> {"op":"claim","queue":"emails","visibility_timeout_secs":30}
//! <- {"op":"claimed","queue":"emails","task":{"task":{...},"claim_deadline":...}}
//! -> {"op":"ack","queue":"emails","id":"t1"}
//! <- {"op":"acked","queue":"emails","id":"t1"}
//! ```
//!
//! Errors never close the connection (except an over-long line, see
//! [`MAX_LINE_BYTES`]): a bad request yields
//! `{"op":"error","message":"..."}` and the next line is read normally.
use crate::queue::ClaimedTask;
use crate::task::{Task, TaskState};
use serde::{Deserialize, Serialize};

/// Maximum bytes in one request line (1 MiB). Longer lines are rejected
/// with an error and the connection is closed — a client sending more
/// than this is either broken or hostile, and the server must not grow
/// an unbounded buffer for one line.
pub const MAX_LINE_BYTES: usize = 1_048_576;

/// A client request: one JSON object per line.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    /// Liveness check; answered by [`Response::Pong`].
    Ping,
    /// Enqueue `task` in `queue`, creating the queue if needed.
    /// The server stamps `created_at` with the current time when the
    /// client left it at 0. When `delay_secs` is non-zero the task is
    /// not claimable until `now + delay_secs` (the server sets
    /// `not_before`); it overrides any `not_before` on the task.
    Enqueue {
        queue: String,
        task: Task,
        #[serde(default)]
        delay_secs: u64,
    },
    /// Claim the highest-priority ready task. `None` when the queue is
    /// empty or every task is claimed/delayed.
    Claim {
        queue: String,
        #[serde(default = "default_visibility_timeout")]
        visibility_timeout_secs: u64,
    },
    /// Acknowledge a claimed task (it is done and removed).
    Ack { queue: String, id: String },
    /// Fail a claimed task: retry with backoff, or dead-letter it once
    /// `max_attempts` is reached.
    Fail {
        queue: String,
        id: String,
        #[serde(default = "default_backoff")]
        backoff_secs: u64,
    },
    /// Queue depth and dead-letter counts.
    Status { queue: String },
}

fn default_visibility_timeout() -> u64 {
    30
}

fn default_backoff() -> u64 {
    5
}

/// A server response: one JSON object per line.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Response {
    Pong,
    Enqueued {
        queue: String,
        id: String,
    },
    Claimed {
        queue: String,
        task: Option<ClaimedTask>,
    },
    Acked {
        queue: String,
        id: String,
    },
    Failed {
        queue: String,
        id: String,
        state: TaskState,
    },
    Status {
        queue: String,
        queued: usize,
        claimed: usize,
        /// Queued tasks whose `not_before` is still in the future.
        /// Defaults to 0 for responses from older servers.
        #[serde(default)]
        delayed: usize,
        dead: usize,
    },
    Error {
        message: String,
    },
}

/// Serialize a request as one NDJSON line (without the trailing newline).
pub fn encode_request(req: &Request) -> String {
    serde_json::to_string(req).expect("request is serializable")
}

/// Serialize a response as one NDJSON line (without the trailing newline).
pub fn encode_response(resp: &Response) -> String {
    serde_json::to_string(resp).expect("response is serializable")
}

/// Parse one request line. The trailing newline (if present) is ignored.
pub fn decode_request(line: &str) -> Result<Request, String> {
    serde_json::from_str(line.trim_end()).map_err(|e| e.to_string())
}

/// Parse one response line.
pub fn decode_response(line: &str) -> Result<Response, String> {
    serde_json::from_str(line.trim_end()).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::Priority;

    fn sample_task() -> Task {
        Task::new("t1", "emails", serde_json::json!({"to": "a@b.c"}))
            .with_priority(Priority::High)
            .with_max_attempts(2)
    }

    #[test]
    fn request_round_trip_all_variants() {
        let requests = [
            Request::Ping,
            Request::Enqueue {
                queue: "emails".into(),
                task: sample_task(),
                delay_secs: 60,
            },
            Request::Claim {
                queue: "emails".into(),
                visibility_timeout_secs: 60,
            },
            Request::Ack {
                queue: "emails".into(),
                id: "t1".into(),
            },
            Request::Fail {
                queue: "emails".into(),
                id: "t1".into(),
                backoff_secs: 10,
            },
            Request::Status {
                queue: "emails".into(),
            },
        ];
        for req in requests {
            let line = encode_request(&req);
            assert!(!line.contains('\n'));
            let back = decode_request(&line).expect("round-trip");
            assert_eq!(encode_request(&back), line);
        }
    }

    #[test]
    fn enqueue_delay_defaults_to_zero() {
        let req = decode_request(
            r#"{"op":"enqueue","queue":"q","task":{"id":"t1","queue":"q","payload":null,"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"created_at":0}}"#,
        )
        .unwrap();
        match req {
            Request::Enqueue { delay_secs, .. } => assert_eq!(delay_secs, 0),
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn claim_and_fail_use_defaults_when_omitted() {
        let req = decode_request(r#"{"op":"claim","queue":"q"}"#).unwrap();
        match req {
            Request::Claim {
                visibility_timeout_secs,
                ..
            } => assert_eq!(visibility_timeout_secs, 30),
            other => panic!("unexpected variant: {other:?}"),
        }
        let req = decode_request(r#"{"op":"fail","queue":"q","id":"t1"}"#).unwrap();
        match req {
            Request::Fail { backoff_secs, .. } => assert_eq!(backoff_secs, 5),
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn response_round_trip_all_variants() {
        let responses = [
            Response::Pong,
            Response::Enqueued {
                queue: "q".into(),
                id: "t1".into(),
            },
            Response::Claimed {
                queue: "q".into(),
                task: Some(ClaimedTask {
                    task: sample_task(),
                    claim_deadline: 1234,
                }),
            },
            Response::Claimed {
                queue: "q".into(),
                task: None,
            },
            Response::Acked {
                queue: "q".into(),
                id: "t1".into(),
            },
            Response::Failed {
                queue: "q".into(),
                id: "t1".into(),
                state: TaskState::Dead,
            },
            Response::Status {
                queue: "q".into(),
                queued: 2,
                claimed: 1,
                delayed: 1,
                dead: 0,
            },
            Response::Error {
                message: "boom".into(),
            },
        ];
        for resp in responses {
            let line = encode_response(&resp);
            assert!(!line.contains('\n'));
            let back = decode_response(&line).expect("round-trip");
            assert_eq!(encode_response(&back), line);
        }
    }

    #[test]
    fn decode_rejects_garbage_and_wrong_op() {
        assert!(decode_request("not json").is_err());
        assert!(decode_request(r#"{"op":"explode","queue":"q"}"#).is_err());
        assert!(decode_request("").is_err());
    }

    #[test]
    fn decode_tolerates_trailing_newline() {
        let req = decode_request("{\"op\":\"ping\"}\n").unwrap();
        assert!(matches!(req, Request::Ping));
    }
}
