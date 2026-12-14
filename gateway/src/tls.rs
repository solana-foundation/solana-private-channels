//! TLS on the public listener, from the PEM text in `TLS_CERT` and `TLS_KEY`.

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{NamedGroup, ServerConfig, ServerConnection};
use std::sync::Arc;
use tokio_rustls::TlsAcceptor;

/// The key exchange group a completed handshake used, from a fixed set so the label cannot
/// grow. `none` is a resumed TLS 1.2 session, which skips key exchange.
pub fn key_exchange_group(conn: &ServerConnection) -> &'static str {
    match conn
        .negotiated_key_exchange_group()
        .map(|group| group.name())
    {
        Some(NamedGroup::X25519MLKEM768) => "X25519MLKEM768",
        Some(NamedGroup::X25519) => "X25519",
        Some(NamedGroup::secp256r1) => "secp256r1",
        Some(NamedGroup::secp384r1) => "secp384r1",
        Some(_) => "other",
        None => "none",
    }
}

/// Builds the public listener's acceptor. Both values blank means plain HTTP (`None`). One
/// without the other, a PEM that does not parse, or a key that does not match the certificate
/// is an error, so a broken setting never falls back to plain HTTP. The aws-lc-rs provider is
/// passed in rather than taken from the process default, so the post-quantum hybrid
/// (X25519MLKEM768) is always offered.
pub fn acceptor(cert: Option<&str>, key: Option<&str>) -> Result<Option<TlsAcceptor>, String> {
    let cert = cert.map(str::trim).filter(|value| !value.is_empty());
    let key = key.map(str::trim).filter(|value| !value.is_empty());
    let (cert, key) = match (cert, key) {
        (None, None) => return Ok(None),
        (Some(cert), Some(key)) => (cert, key),
        _ => {
            return Err("TLS_CERT and TLS_KEY must be set together, or both left blank".to_string())
        }
    };

    let chain = CertificateDer::pem_slice_iter(cert.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("TLS_CERT is not a PEM certificate chain: {e}"))?;
    if chain.is_empty() {
        return Err("TLS_CERT holds no PEM certificate".to_string());
    }
    // The parse error is not echoed: it could quote part of the key.
    let key = PrivateKeyDer::from_pem_slice(key.as_bytes()).map_err(|_| {
        "TLS_KEY is not an unencrypted PEM private key (PKCS#8, PKCS#1 or SEC1)".to_string()
    })?;

    let mut config = ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| format!("TLS setup failed: {e}"))?
    .with_no_client_auth()
    .with_single_cert(chain, key)
    .map_err(|e| format!("TLS_CERT and TLS_KEY are not a usable pair: {e}"))?;
    // HTTP/1.1 only, like the plain listener.
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Some(TlsAcceptor::from(Arc::new(config))))
}
