# TLS on the wire protocol

The wire protocol is NDJSON over TCP. With TLS, the same NDJSON runs
inside a TLS 1.2+ session (rustls, ring) — so the shared-secret token
from [auth.md](auth.md) no longer travels in cleartext, and neither
do task payloads.

## Quick start

Mint a self-signed certificate (demo only — see below for real
deployments). Note the extensions: a plain `openssl req -x509`
cert is a CA cert (`CA:TRUE`), and rustls refuses to use a CA
cert as an end-entity leaf, so the cert must be a non-CA leaf for
`localhost`:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
  -subj "/CN=localhost" \
  -addext "basicConstraints=critical,CA:FALSE" \
  -addext "keyUsage=digitalSignature,keyEncipherment" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" \
  -keyout server.key -out server.crt
rq-server --tls-cert server.crt --tls-key server.key
```

Connect a client, trusting that certificate as its own root:

```sh
rq-worker --queue emails --dry-run --tls-ca server.crt
```

Or in Rust:

```rust
use rust_queue::{Client, Server, TlsClientConfig};
use std::path::Path;
let server = Server::in_memory()
    .with_tls_files(Path::new("server.crt"), Path::new("server.key"))?;
let mut client = Client::connect_tls(
    "127.0.0.1:7878",
    &TlsClientConfig::new("server.crt"),
)?;
```

Try `cargo run --bin rq -- tls` for a tour: a plain client, a
client with the wrong CA, and one with the right CA.

## Server

`rq-server --tls-cert <path> --tls-key <path>` — both flags together
or neither; one alone is an error. The files are PEM: the cert file
holds the leaf certificate first, then any intermediates; the key
file holds one private key (PKCS#8, PKCS#1, or SEC 1). A missing file,
an unparseable file, or a key that does not match the certificate
fails at startup — the server never silently serves plain TCP when
TLS was asked for.

`Server::with_tls_config(rustls::ServerConfig)` takes a pre-built
config; `Server::with_tls_files(cert, key)` loads one from files.
`Server::tls_enabled()` reports whether TLS is on.

The handshake runs explicitly when a connection arrives, with a
10 s timeout: a plain-TCP client gets its connection closed after a
failed handshake (rustls sends a fatal alert first) and never
reaches a queue op. The two protocols are never mixed on one port —
a plain client on a TLS port and a TLS client on a plain port both
fail closed.

## Client

`Client::connect_tls(addr, &TlsClientConfig)` /
`connect_timeout_tls` / `connect_tls_auth` /
`connect_timeout_tls_auth` — the TLS versions of the plain
constructors. `TlsClientConfig::new(ca_path)` trusts the CA file and
expects a server named `localhost`;
`.with_server_name(name)` expects another name (SNI + verification).

The client trusts exactly the CA file it is given: a CA bundle, or
the server's own self-signed certificate (a self-signed cert is its
own root). There is deliberately no `--insecure` / skip-verification
mode: a queue that silently accepts any certificate would train
operators to ignore the one check that makes TLS worth having.

The handshake runs at connect time, so a wrong CA, an expired
certificate, a name mismatch, or a plain-TCP server fails at
`connect_tls`, before any queue op is attempted.

## Worker

`rq-worker --tls-ca <path> [--tls-server-name <name>]` connects over
TLS; `WorkerConfig.tls` carries the same settings for the heartbeat
thread's own connection, so claim extensions keep working on a TLS
server (and `--auth-token` still authenticates both connections —
see [auth.md](auth.md) for the combination).

## What TLS covers — and does not

- **Wire protocol only.** The admin HTTP port (`--admin-addr`)
  stays plain HTTP: bind it to localhost, or put a proxy in front
  of it. The token check on admin requests still applies.
- **No mTLS.** The server never verifies client certificates.
  Authentication is still the shared secret ([auth.md](auth.md)),
  now carried inside the encrypted session.
- **TLS 1.2+ only** (rustls default). TLS 1.0/1.1 are not offered.
- **No certificate reload.** Rotate a certificate by restarting the
  server (and its clients) with the new files — same as rotating
  the auth token.
- **No system roots.** The client trusts only the CA file it is
  given. For a real deployment, mint a CA, sign the server cert
  with it, and hand clients the CA file — do not hand out the
  server's private key.

## Certificates for a real deployment

A self-signed certificate is fine for localhost demos. Beyond the
box, mint a CA and sign the server certificate with it:

```sh
# CA (keep ca.key offline, ideally)
openssl req -x509 -newkey rsa:4096 -nodes -days 3650 \
  -subj "/CN=rust-queue CA" -keyout ca.key -out ca.crt
# Server cert, signed by the CA
openssl req -newkey rsa:2048 -nodes -subj "/CN=queue.internal" \
  -keyout server.key -out server.csr
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key \
  -CAcreateserial -days 365 -out server.crt
```

Start the server with `server.crt` / `server.key`; give clients
`ca.crt` as `--tls-ca` (and `--tls-server-name queue.internal` if
the cert is not for `localhost`). Never copy `ca.key` or
`server.key` to a client.

## Metrics

`rust_queue_tls_handshakes_total` — handshakes completed.
`rust_queue_tls_handshake_failures_total` — handshakes that failed
before any request was served (plain client, wrong CA, expired
cert). A spike is a misconfigured client — or a probe. See
[metrics.md](metrics.md).

## Building without TLS

TLS is a default feature, not a hard dependency:
`cargo test --no-default-features` builds the std-only crate
(serde only), and `rq-server --tls-cert …` on such a build errors
instead of serving plain. CI runs both builds.
