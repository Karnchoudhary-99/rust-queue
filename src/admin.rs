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
//! Anything else is 404; non-GET methods are 405. This is an
//! operator endpoint, not a public API: bind it to localhost (the
//! default) and put auth in front of it if it ever leaves the box.
use crate::server::Server;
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
pub fn route(
    method: &str,
    path: &str,
    body: &str,
    server: &Server,
) -> (u16, &'static str, String) {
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
    // `query` / `body` are only used by the REST endpoints below;
    // the read-only endpoints predate them.
    let _ = (&query, &body);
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
    // remembering Content-Length so a body can be read afterwards.
    let mut content_length: usize = 0;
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
            }
            Err(_) => return,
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
    if content_length > 0 {
        if reader.read_exact(&mut body_bytes).is_err() {
            return;
        }
    }
    let body = String::from_utf8_lossy(&body_bytes);
    let (status, content_type, body) = route(method, path, &body, server);
    let reason = match status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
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
            visibility_timeout_secs: 30,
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
