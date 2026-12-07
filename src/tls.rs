//! TLS for the wire protocol (feature `tls`, on by default).
//!
//! The wire protocol is NDJSON over TCP. With TLS, the same NDJSON
//! runs inside a TLS 1.2+ session: `rq-server --tls-cert cert.pem
//! --tls-key key.pem` serves TLS, and `Client::connect_tls` /
//! `rq-worker --tls-ca ca.pem` connect to it. The admin HTTP port
//! stays plain HTTP — bind it to localhost, or put a proxy in
//! front of it (see `docs/tls.md`).
//!
//! Design notes, for operators and for the next reader:
//!
//! - rustls only, no OpenSSL: the crate stays pure Rust and the
//!   TLS dependency is opt-out (`--no-default-features`), not
//!   hard-wired. The server never verifies client certificates
//!   (no mTLS yet) — authentication is still the shared secret in
//!   `docs/auth.md`, now carried inside the encrypted session.
//! - The client trusts exactly the CA file it is given: a CA
//!   bundle, or the server's own self-signed certificate (a
//!   self-signed cert is its own root). There is deliberately no
//!   `--insecure` / skip-verification mode: a queue that silently
//!   accepts any certificate would train operators to ignore the
//!   one check that makes TLS worth having.
//! - A TLS stream is one object that is both read and written, and
//!   rustls' `StreamOwned` does not clone — but the server's
//!   connection loop and the client's `Client` both hold a reader
//!   and a writer half. [`SharedStream`] solves that with an
//!   `Arc<Mutex<...>>`: each `Read` / `Write` call takes the lock
//!   for its own duration only, never across a blocking read, so a
//!   read cannot starve a write.
//! - The handshake is run explicitly at connect time (server and
//!   client both), with a 10 s timeout, so a peer that speaks the
//!   wrong protocol fails fast with a clear error instead of
//!   hanging the first request. Handshake failures are counted in
//!   [`Metrics`](crate::metrics::Metrics) (`tls_handshake_failures`).

use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thiserror::Error;

/// How long a TLS handshake may take before the peer is given up
/// on: a peer that never answers must not hold a thread forever.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Errors loading TLS material or building a TLS config. Paths are
/// kept in the message so a typo in `--tls-cert` points at the file
/// that failed, not at rustls internals.
#[derive(Debug, Error)]
pub enum TlsError {
    /// The file could not be opened or read.
    #[error("cannot read {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// The PEM file held no certificates at all.
    #[error("no certificates in {path}")]
    NoCertificates { path: PathBuf },
    /// A PEM block in the file was not a parseable certificate.
    #[error("invalid certificate in {0}: {1}")]
    InvalidCertificate(PathBuf, String),
    /// The PEM file held no private key at all.
    #[error("no private key in {path}")]
    NoPrivateKey { path: PathBuf },
    /// A PEM block in the file was not a parseable private key.
    #[error("invalid private key in {0}: {1}")]
    InvalidPrivateKey(PathBuf, String),
    /// The configured server name is not a valid DNS name / IP.
    #[error("invalid server name {0:?}: {1}")]
    InvalidServerName(String, String),
    /// rustls rejected the config or the key/cert pair (e.g. the
    /// key does not match the certificate).
    #[error("tls error: {0}")]
    Rustls(#[from] rustls::Error),
}

/// Load a server TLS config from a PEM certificate chain and a PEM
/// private key (PKCS#8, PKCS#1, or SEC 1 — whatever
/// `rustls-pemfile` recognises). The chain's first certificate is
/// the leaf; intermediates follow it in the same file.
pub fn load_server_config(
    cert_path: &Path,
    key_path: &Path,
) -> Result<rustls::ServerConfig, TlsError> {
    let certs = load_certs(cert_path)?;
    if certs.is_empty() {
        return Err(TlsError::NoCertificates {
            path: cert_path.to_path_buf(),
        });
    }
    let key = load_private_key(key_path)?;
    rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(TlsError::Rustls)
}

/// Client-side TLS settings: which CA to trust, and which server
/// name to verify. `Clone` so
/// [`WorkerConfig`](crate::worker::WorkerConfig) can carry it for
/// its heartbeat thread's own connection.
#[derive(Debug, Clone)]
pub struct TlsClientConfig {
    /// PEM file with the CA certificate(s) to trust — a CA bundle,
    /// or the server's own self-signed certificate.
    pub ca_path: PathBuf,
    /// Expected server name (SNI + certificate verification).
    /// Defaults to `"localhost"`.
    pub server_name: String,
}

impl TlsClientConfig {
    /// Trust `ca_path`, expecting a server named `"localhost"`.
    pub fn new(ca_path: impl Into<PathBuf>) -> Self {
        Self {
            ca_path: ca_path.into(),
            server_name: "localhost".to_string(),
        }
    }

    /// Expect a server with this name instead of `"localhost"`.
    pub fn with_server_name(mut self, name: impl Into<String>) -> Self {
        self.server_name = name.into();
        self
    }

    /// Build the rustls client config: every certificate in the CA
    /// file becomes a trust anchor.
    pub fn load(&self) -> Result<Arc<rustls::ClientConfig>, TlsError> {
        let certs = load_certs(&self.ca_path)?;
        if certs.is_empty() {
            return Err(TlsError::NoCertificates {
                path: self.ca_path.clone(),
            });
        }
        let mut roots = rustls::RootCertStore::empty();
        for cert in certs {
            roots
                .add(cert)
                .map_err(|e| TlsError::InvalidCertificate(self.ca_path.clone(), e.to_string()))?;
        }
        Ok(Arc::new(
            rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        ))
    }

    /// The server name to verify, parsed once so a typo fails at
    /// connect time with this config's name in the message.
    pub fn server_name(&self) -> Result<rustls::pki_types::ServerName<'static>, TlsError> {
        rustls::pki_types::ServerName::try_from(self.server_name.clone())
            .map_err(|e| TlsError::InvalidServerName(self.server_name.clone(), e.to_string()))
    }
}

fn load_certs(path: &Path) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>, TlsError> {
    let file = File::open(path).map_err(|e| TlsError::Read {
        path: path.to_path_buf(),
        source: e,
    })?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| TlsError::InvalidCertificate(path.to_path_buf(), e.to_string()))
}

fn load_private_key(path: &Path) -> Result<rustls::pki_types::PrivateKeyDer<'static>, TlsError> {
    let file = File::open(path).map_err(|e| TlsError::Read {
        path: path.to_path_buf(),
        source: e,
    })?;
    let mut reader = BufReader::new(file);
    match rustls_pemfile::private_key(&mut reader) {
        Ok(Some(key)) => Ok(key),
        Ok(None) => Err(TlsError::NoPrivateKey {
            path: path.to_path_buf(),
        }),
        Err(e) => Err(TlsError::InvalidPrivateKey(
            path.to_path_buf(),
            e.to_string(),
        )),
    }
}

/// The seam between rustls' two connection kinds: a TLS stream is
/// a `Read` + `Write` object that first needs a handshake. Both
/// `StreamOwned<ServerConnection, TcpStream>` and
/// `StreamOwned<ClientConnection, TcpStream>` implement it, so the
/// shared-stream wrapper below works for both sides of a
/// connection without duplicating the code.
pub trait TlsStream: Read + Write {
    /// True while the handshake is still in progress.
    fn is_handshaking(&mut self) -> bool;
    /// Drive the handshake one step (read/write as needed).
    /// Returns `(bytes_read, bytes_written)`.
    fn complete_io(&mut self) -> io::Result<(usize, usize)>;
}

impl TlsStream for rustls::StreamOwned<rustls::server::ServerConnection, TcpStream> {
    fn is_handshaking(&mut self) -> bool {
        self.conn.is_handshaking()
    }

    fn complete_io(&mut self) -> io::Result<(usize, usize)> {
        // `conn` and `sock` are disjoint fields: the handshake
        // reads and writes on the same socket.
        self.conn.complete_io(&mut self.sock)
    }
}

impl TlsStream for rustls::StreamOwned<rustls::client::ClientConnection, TcpStream> {
    fn is_handshaking(&mut self) -> bool {
        self.conn.is_handshaking()
    }

    fn complete_io(&mut self) -> io::Result<(usize, usize)> {
        self.conn.complete_io(&mut self.sock)
    }
}

/// One TLS stream shared between a reader and a writer half.
/// See the module docs for why the halves share one stream behind
/// a mutex instead of cloning it.
pub struct SharedStream<S: TlsStream> {
    inner: Arc<Mutex<S>>,
    /// A second handle to the same socket, kept so timeouts and
    /// Nagle can still be set after the stream is wrapped: the
    /// socket inside the stream is owned by it.
    sock: TcpStream,
}

/// A TLS stream on the server side of a connection.
pub type ServerTlsStream =
    SharedStream<rustls::StreamOwned<rustls::server::ServerConnection, TcpStream>>;
/// A TLS stream on the client side of a connection.
pub type ClientTlsStream =
    SharedStream<rustls::StreamOwned<rustls::client::ClientConnection, TcpStream>>;

impl<S: TlsStream> SharedStream<S> {
    /// Wrap an already-built TLS stream. `sock` must be a second
    /// handle to the same socket (cloned before the stream was
    /// built) — it is how timeouts and Nagle are set on the
    /// connection afterwards.
    pub fn new(stream: S, sock: TcpStream) -> Self {
        Self {
            inner: Arc::new(Mutex::new(stream)),
            sock,
        }
    }

    /// Run the TLS handshake now, so a peer speaking the wrong
    /// protocol fails here with a clear error instead of on the
    /// first request. The read timeout is set for the handshake
    /// only, then cleared — the server's connection loop and the
    /// client's request timeouts manage reads after that.
    pub fn handshake(&self, timeout: Duration) -> io::Result<()> {
        self.sock.set_read_timeout(Some(timeout))?;
        let result = self.handshake_inner();
        let _ = self.sock.set_read_timeout(None);
        result
    }

    fn handshake_inner(&self) -> io::Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("tls stream lock poisoned"))?;
        while guard.is_handshaking() {
            guard.complete_io()?;
        }
        Ok(())
    }

    /// Set the socket read timeout (also used by
    /// [`Client`](crate::client::Client) for per-call timeouts:
    /// timeouts are socket-level, so one handle covers both
    /// halves).
    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.sock.set_read_timeout(timeout)
    }

    /// Set the socket write timeout.
    pub fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.sock.set_write_timeout(timeout)
    }

    /// Disable Nagle on the socket (one small NDJSON line each
    /// way, same reasoning as the plain path).
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.sock.set_nodelay(nodelay)
    }
}

impl<S: TlsStream> Clone for SharedStream<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            // The socket was cloned from a live socket at
            // construction, so this cannot fail in practice; a
            // clone here only duplicates the handle.
            sock: self.sock.try_clone().expect("clone tls socket handle"),
        }
    }
}

impl<S: TlsStream> std::fmt::Debug for SharedStream<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedStream").finish_non_exhaustive()
    }
}

impl<S: TlsStream> Read for SharedStream<S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("tls stream lock poisoned"))?;
        guard.read(buf)
    }
}

impl<S: TlsStream> Write for SharedStream<S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("tls stream lock poisoned"))?;
        guard.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("tls stream lock poisoned"))?;
        guard.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fresh self-signed cert + key, minted in-process (rcgen).
    fn make_cert() -> (String, String) {
        let key =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("mint test cert");
        (key.cert.pem(), key.signing_key.serialize_pem())
    }

    fn write_temp(dir: &std::path::Path, name: &str, contents: &str) -> PathBuf {
        let path = dir.join(name);
        let mut file = File::create(&path).expect("create temp file");
        file.write_all(contents.as_bytes())
            .expect("write temp file");
        path
    }

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("rq-tls-unit-{name}-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        dir
    }

    #[test]
    fn load_server_config_accepts_matching_pair() {
        let dir = temp_dir("pair");
        let (cert, key) = make_cert();
        let cert_path = write_temp(&dir, "server.crt", &cert);
        let key_path = write_temp(&dir, "server.key", &key);
        assert!(load_server_config(&cert_path, &key_path).is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_server_config_rejects_mismatched_key() {
        let dir = temp_dir("mismatch");
        let (cert, _) = make_cert();
        let (_, other_key) = make_cert();
        let cert_path = write_temp(&dir, "server.crt", &cert);
        let key_path = write_temp(&dir, "other.key", &other_key);
        assert!(matches!(
            load_server_config(&cert_path, &key_path),
            Err(TlsError::Rustls(_))
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_server_config_rejects_missing_and_empty_files() {
        let dir = temp_dir("missing");
        let missing = dir.join("nope.crt");
        let empty = write_temp(&dir, "empty.crt", "");
        let garbage = write_temp(&dir, "garbage.crt", "not a pem file\n");
        let key = write_temp(
            &dir,
            "key.pem",
            "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
        );
        assert!(matches!(
            load_server_config(&missing, &key),
            Err(TlsError::Read { .. })
        ));
        assert!(matches!(
            load_server_config(&empty, &key),
            Err(TlsError::NoCertificates { .. })
        ));
        assert!(matches!(
            load_server_config(&garbage, &key),
            Err(TlsError::NoCertificates { .. })
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_server_config_rejects_cert_without_key() {
        let dir = temp_dir("nokey");
        let (cert, _) = make_cert();
        let cert_path = write_temp(&dir, "server.crt", &cert);
        let key_path = write_temp(&dir, "empty.key", "");
        assert!(matches!(
            load_server_config(&cert_path, &key_path),
            Err(TlsError::NoPrivateKey { .. })
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn client_config_trusts_given_ca_and_rejects_bad_name() {
        let dir = temp_dir("client");
        let (cert, _) = make_cert();
        let ca_path = write_temp(&dir, "ca.crt", &cert);
        assert!(TlsClientConfig::new(&ca_path).load().is_ok());
        assert!(matches!(
            TlsClientConfig::new(&ca_path)
                .with_server_name("not a host name !")
                .server_name(),
            Err(TlsError::InvalidServerName(..))
        ));
        assert!(matches!(
            TlsClientConfig::new(dir.join("nope.crt")).load(),
            Err(TlsError::Read { .. })
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
