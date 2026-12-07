# Authentication — shared-secret bearer token

One token guards a server: set it once, and every wire connection
must authenticate first, and every admin HTTP request must carry
`Authorization: Bearer <token>`. No token set means no auth — the
server behaves exactly as before, so existing deployments, demos,
and tests keep working unchanged.

```sh
# Server: flag wins, environment is the fallback.
rq-server --auth-token hunter2
RQ_AUTH_TOKEN=hunter2 rq-server

# Typed client and worker.
rq-worker --queue emails --dry-run --auth-token hunter2
RQ_TOKEN=hunter2 rq-worker --queue emails --dry-run
```

## Wire protocol

On a protected server, `authenticate` must be the **first** request
on a connection:

```json
-> {"op":"authenticate","token":"hunter2"}
<- {"op":"authenticated"}
```

Anything else first is answered with an error and the connection is
closed:

```json
-> {"op":"ping"}
<- {"op":"error","message":"authentication required: send {\"op\":\"authenticate\",\"token\":\"...\"} first"}
```

A wrong token gets one try per connection, then the connection is
closed:

```json
-> {"op":"authenticate","token":"nope"}
<- {"op":"error","message":"authentication failed"}
```

The typed client does this for you — `Client::connect_auth(addr,
token)` authenticates immediately after connecting, so a wrong token
fails at connect, before any queue op is attempted. `Client::authenticate`
does the same on an already-open connection. On a server with no
token configured, any token authenticates (auth is off, so there is
nothing to check against).

Try it: `cargo run --bin rq -- auth` runs a protected server on an
ephemeral port and shows all three outcomes (no token / wrong token
/ right token).

## Admin HTTP

With a token set, **every** admin endpoint requires the header —
including `/healthz` and `/metrics`, so a misconfigured load
balancer or scraper fails loudly instead of silently scraping an
unguarded endpoint:

```sh
curl -H "Authorization: Bearer hunter2" http://127.0.0.1:7879/healthz
curl http://127.0.0.1:7879/healthz   # -> 401 {"error":"unauthorized"}
```

The check happens before the body is read, so an unauthorized
client never gets the server to do work for it. The scheme match is
case-insensitive (`Bearer` / `bearer`); anything else — a bare
token, `Basic …` — is not a token.

## Workers and heartbeats

A worker's main client is connected by its launcher
(`rq-worker --auth-token …` connects with `Client::connect_auth`
and hands the same token to `WorkerConfig.auth_token`), and the
heartbeat thread authenticates its own connection with that token —
without it, extensions on a protected server would be rejected and
a long handler would lose its claim mid-work. If you construct a
`Worker` yourself, set `WorkerConfig.auth_token` and connect the
main client with `Client::connect_auth`.

## Metrics

`rust_queue_auth_failures_total` counts every failed authentication:
wrong tokens on the wire, requests on an unauthenticated connection,
and bad or missing `Authorization` headers on the admin port. A
spike here is someone (or something) guessing — alert on it. See
[metrics.md](metrics.md).

## What this is — and is not

- **One token, all access.** There are no per-queue or read-only
  scopes. It stops casual access and mistakes on a shared box; it
  does not give different clients different powers.
- **The token travels in cleartext unless TLS is on.** TLS on the
  wire protocol encrypts the token (and the payloads) — see
  [tls.md](tls.md). Without TLS, bind the server to localhost (the
  default) and put a reverse proxy with TLS in front of it if it
  ever leaves the box. The admin port stays plain HTTP either way.
- **Comparison is constant-time in content**, so an attacker cannot
  learn the token byte by byte from response timing. Length is not
  hidden — a token's length is not treated as a secret here.
- **The token is never logged**, by the server, the worker, or the
  client. It lives in the process memory of the server and its
  clients only. Rotate it by restarting the server (and its
  clients) with the new token.
- **An empty token is rejected** at startup (`rq-server` errors
  out; `Server::with_auth_token("")` panics): auth that accepts an
  empty secret is auth in name only.
- **The token is not durable state.** It is process configuration,
  not queue state: it is never written to the journal or a
  snapshot, and a restart with a different token changes who can
  connect, not what is queued.
