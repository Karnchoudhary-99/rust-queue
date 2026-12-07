//! Shared-secret authentication for the wire protocol and the admin
//! HTTP endpoint.
//!
//! One bearer token guards a server: `rq-server --auth-token <token>`
//! (or the `RQ_AUTH_TOKEN` environment variable). When a token is
//! set, every wire connection must authenticate first
//! (`{"op":"authenticate","token":"…"}`) and every admin HTTP request
//! must carry `Authorization: Bearer <token>`; without it the server
//! answers nothing. When no token is set, the server behaves exactly
//! as before — authentication is opt-in, so existing deployments and
//! demos keep working unchanged.
//!
//! This is a shared secret, not a capability system: one token, all
//! access, no per-queue or read-only scopes. It stops casual access
//! and mistakes on a shared box; it is **not** a substitute for TLS
//! (the token travels in cleartext on the wire unless TLS is on —
//! see `docs/tls.md` for native TLS) or for network isolation.
//! Bind the server to localhost and use TLS if it ever leaves the
//! box — see `docs/tls.md`.
//!
//! Token comparison is constant-time in the token's *content* (a
//! wrong token takes the same time as a right one), so an attacker
//! cannot learn the token byte by byte from response timing. Length
//! is not hidden — a token's length is not treated as a secret here.

/// Compare two tokens without leaking their content through timing:
/// every byte is compared and the differences are OR-accumulated, so
/// the loop always runs to the end. A length mismatch returns false
/// at once (length is not a secret worth hiding).
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

/// Pull the token out of an `Authorization: Bearer <token>` header
/// value. The scheme match is case-insensitive (`Bearer` /
/// `bearer`); anything else — a bare token, `Basic …`, an empty
/// value — is `None`, never a token.
pub fn bearer_token(header: &str) -> Option<&str> {
    let header = header.trim();
    let mut parts = header.splitn(2, ' ');
    let scheme = parts.next()?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = parts.next().unwrap_or("").trim();
    if token.is_empty() {
        None
    } else {
        Some(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_eq_matches_exactly() {
        assert!(constant_time_eq("hunter2", "hunter2"));
        assert!(constant_time_eq("", ""));
        assert!(!constant_time_eq("hunter2", "hunter3"));
        assert!(!constant_time_eq("hunter2", "hunter"));
        assert!(!constant_time_eq("hunter", "hunter2"));
        assert!(!constant_time_eq("", "x"));
    }

    #[test]
    fn bearer_token_parses_bearer_scheme_only() {
        assert_eq!(bearer_token("Bearer hunter2"), Some("hunter2"));
        assert_eq!(bearer_token("bearer hunter2"), Some("hunter2"));
        assert_eq!(bearer_token("BEARER hunter2"), Some("hunter2"));
        assert_eq!(bearer_token("  Bearer hunter2  "), Some("hunter2"));
        assert_eq!(bearer_token("Bearer  hunter2"), Some("hunter2"));
        assert_eq!(bearer_token("Basic hunter2"), None);
        assert_eq!(bearer_token("hunter2"), None);
        assert_eq!(bearer_token("Bearer "), None);
        assert_eq!(bearer_token("Bearer"), None);
        assert_eq!(bearer_token(""), None);
    }
}
