//! HMAC signing (Svix-style) and SSRF protection for endpoint URLs.
//!
//! Signed content is `"{timestamp}.{body}"`, header is `X-Signature: v1=<hex>`,
//! plus `X-Timestamp`. Receivers recompute and compare in constant time.
//!
//! [SDLC: Verification] Known residual risk: DNS-rebinding TOCTOU between
//! the resolve-check here and the connect in reqwest (docs/SDLC.md §9).

use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::net::IpAddr;
use url::Url;

type HmacSha256 = Hmac<Sha256>;

pub fn sign(secret: &str, timestamp: &str, body: &[u8]) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

pub fn verify(secret: &str, timestamp: &str, body: &[u8], signature_hex: &str) -> bool {
    use subtle::ConstantTimeEq;
    let expected = sign(secret, timestamp, body);
    expected.as_bytes().ct_eq(signature_hex.as_bytes()).into()
}

fn ip_is_blocked(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local() // 169.254.0.0/16 — cloud metadata lives here
                || v4.is_unspecified()
                || v4.is_multicast()
                || v4.is_broadcast()
                || v4.is_documentation()
        }
        IpAddr::V6(v6) => {
            // ::ffff:10.0.0.1 must not sneak past the v4 checks
            if let Some(v4) = v6.to_ipv4_mapped() {
                return ip_is_blocked(IpAddr::V4(v4));
            }
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || v6.is_unique_local()
                || v6.is_unicast_link_local()
        }
    }
}

/// Synchronous check used on redirect targets etc. (no DNS).
pub fn host_is_blocked(host: &str) -> bool {
    let h = host.trim_end_matches('.').to_ascii_lowercase();
    if h == "localhost"
        || h.ends_with(".localhost")
        || h.ends_with(".local")
        || h.ends_with(".internal")
    {
        return true;
    }
    match h.parse::<IpAddr>() {
        Ok(ip) => ip_is_blocked(ip),
        Err(_) => false,
    }
}

/// Full validation for endpoint registration and each delivery attempt:
/// scheme, credentials-in-URL, literal IPs, localhost names, and every IP the
/// hostname resolves to. Note this cannot fully defeat DNS-rebinding TOCTOU
/// (the HTTP client resolves again) — it stops the simple, common cases.
pub async fn validate_endpoint_url(raw: &str, allow_private: bool) -> Result<Url, String> {
    let url = Url::parse(raw).map_err(|e| format!("invalid URL: {e}"))?;
    match url.scheme() {
        "http" | "https" => {}
        s => return Err(format!("unsupported scheme {s:?} (http/https only)")),
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("credentials in URL are not allowed".into());
    }
    let host = url
        .host_str()
        .ok_or_else(|| "URL has no host".to_string())?;
    if allow_private {
        return Ok(url);
    }
    if host_is_blocked(host) {
        return Err(format!("host {host:?} is not a public address (SSRF protection; set ALLOW_PRIVATE_ENDPOINTS=1 for local dev)"));
    }
    if host.parse::<IpAddr>().is_err() {
        let port = url.port_or_known_default().unwrap_or(443);
        let addrs = tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| format!("cannot resolve host {host:?}: {e}"))?;
        for addr in addrs {
            if ip_is_blocked(addr.ip()) {
                return Err(format!(
                    "host {host:?} resolves to a non-public address {} (SSRF protection)",
                    addr.ip()
                ));
            }
        }
    }
    Ok(url)
}

/// Random endpoint secret when the client doesn't provide one.
pub fn generate_secret() -> String {
    use rand::RngCore;
    let mut buf = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_test_vector() {
        // Independently computed (Python): hmac_sha256(b"secret", b'1700000000.{"a":1}')
        let body = br#"{"a":1}"#;
        let sig = sign("secret", "1700000000", body);
        assert_eq!(
            sig,
            "49f24e537407743fa4a0242bb63b94b9a47ee99cbbe071ccd8a22550ae411686"
        );
        assert!(verify("secret", "1700000000", body, &sig));
        assert!(!verify("wrong", "1700000000", body, &sig));
        assert!(!verify("secret", "1700000001", body, &sig));
    }

    #[test]
    fn blocked_hosts() {
        for h in [
            "127.0.0.1",
            "10.0.0.5",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "0.0.0.0",
            "localhost",
            "api.localhost",
            "service.internal",
            "::1",
            "fe80::1",
            "fd00::1",
            "::ffff:10.0.0.1",
        ] {
            assert!(host_is_blocked(h), "{h}");
        }
        for h in ["example.com", "hooks.example.com", "93.184.216.34"] {
            assert!(!host_is_blocked(h), "{h}");
        }
    }
}
