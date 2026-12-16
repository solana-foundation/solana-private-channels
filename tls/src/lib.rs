//! TLS on the public listeners of gateway and auth, from the PEM files named by
//! `TLS_CERT_FILE` and `TLS_KEY_FILE`.

use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::{NamedGroup, ServerConfig, ServerConnection, SupportedProtocolVersion};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, Weak};
use std::time::Duration;
use tokio_rustls::TlsAcceptor;
use tracing::{info, warn};

/// How often the files are re-read.
pub const RELOAD_INTERVAL: Duration = Duration::from_secs(30);

/// Builds the listener's acceptor and starts re-reading the files every `reload_every`, so a
/// renewed pair is served to new connections without a restart. Both paths blank means plain
/// HTTP (`None`). One without the other, a file that cannot be read, a PEM that does not parse,
/// or a key that does not match the certificate is an error, so a broken setting never falls
/// back to plain HTTP. The aws-lc-rs provider is passed in rather than taken from the process
/// default, so the post-quantum hybrid (X25519MLKEM768) is always offered. With `hybrid_only`,
/// it is the only key exchange accepted, over TLS 1.3, so a classic-only client is refused.
pub fn acceptor(
    cert_file: Option<&str>,
    key_file: Option<&str>,
    reload_every: Duration,
    hybrid_only: bool,
) -> Result<Option<TlsAcceptor>, String> {
    let cert_file = cert_file.map(str::trim).filter(|value| !value.is_empty());
    let key_file = key_file.map(str::trim).filter(|value| !value.is_empty());
    let (cert_file, key_file) = match (cert_file, key_file) {
        (None, None) => return Ok(None),
        (Some(cert_file), Some(key_file)) => (PathBuf::from(cert_file), PathBuf::from(key_file)),
        _ => {
            return Err(
                "TLS_CERT_FILE and TLS_KEY_FILE must be set together, or both left blank"
                    .to_string(),
            )
        }
    };

    let provider = Arc::new(client_provider(hybrid_only));
    let files = read_files(&cert_file, &key_file)?;
    let current = Arc::new(CurrentPair(RwLock::new(Arc::new(certified_key(
        &files, &provider,
    )?))));

    // X25519MLKEM768 exists only in TLS 1.3.
    let versions: &[&SupportedProtocolVersion] = if hybrid_only {
        &[&rustls::version::TLS13]
    } else {
        rustls::DEFAULT_VERSIONS
    };
    let mut config = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(versions)
        .map_err(|e| format!("TLS setup failed: {e}"))?
        .with_no_client_auth()
        .with_cert_resolver(current.clone());
    // HTTP/1.1 only, like the plain listener.
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    tokio::spawn(reload(
        cert_file,
        key_file,
        files,
        Arc::downgrade(&current),
        provider,
        reload_every,
    ));
    Ok(Some(TlsAcceptor::from(Arc::new(config))))
}

/// Re-reads both files every `reload_every` until the acceptor is dropped. A change is tried
/// once two reads in a row agree, so a pair caught between its two writes is never used. A
/// pair that does not load is refused with one warning, and the current one stays.
async fn reload(
    cert_file: PathBuf,
    key_file: PathBuf,
    mut applied: PemFiles,
    current: Weak<CurrentPair>,
    provider: Arc<CryptoProvider>,
    reload_every: Duration,
) {
    let mut last_read: Option<PemFiles> = None;
    let mut refused: Option<PemFiles> = None;
    let mut unreadable = false;
    loop {
        tokio::time::sleep(reload_every).await;
        let Some(current) = current.upgrade() else {
            return;
        };
        let read = match read_files(&cert_file, &key_file) {
            Ok(read) => {
                unreadable = false;
                read
            }
            Err(e) => {
                if !unreadable {
                    warn!("TLS reload skipped, keeping the current certificate: {e}");
                }
                unreadable = true;
                continue;
            }
        };
        if read == applied {
            last_read = None;
            continue;
        }
        if last_read.as_ref() != Some(&read) {
            // Changed since the last read: wait one more, in case the other file is mid-write.
            last_read = Some(read);
            continue;
        }
        if refused.as_ref() == Some(&read) {
            continue;
        }
        match certified_key(&read, &provider) {
            Ok(certified) => {
                *current.0.write().unwrap() = Arc::new(certified);
                info!("TLS certificate reloaded from {}", cert_file.display());
                applied = read;
                last_read = None;
            }
            Err(e) => {
                warn!("TLS reload refused, keeping the current certificate: {e}");
                refused = Some(read);
            }
        }
    }
}

/// The aws-lc-rs provider, which prefers X25519MLKEM768 and still offers classic groups.
/// With `hybrid_only`, X25519MLKEM768 is its only key exchange. Used for outgoing rustls
/// connections (installed as the process default) and by `acceptor`.
pub fn client_provider(hybrid_only: bool) -> CryptoProvider {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    if hybrid_only {
        provider.kx_groups = vec![rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768];
    }
    provider
}

/// The key exchange group a completed handshake used, from a fixed set so a label or report
/// cannot grow. `none` is a resumed TLS 1.2 session, which skips key exchange.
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

/// The pair every new handshake gets, swapped in place when the files change.
#[derive(Debug)]
struct CurrentPair(RwLock<Arc<CertifiedKey>>);

impl ResolvesServerCert for CurrentPair {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(&self.0.read().unwrap()))
    }
}

/// The raw contents of both files, compared between reads to spot a change.
#[derive(PartialEq)]
struct PemFiles {
    cert: Vec<u8>,
    key: Vec<u8>,
}

fn read_files(cert_file: &Path, key_file: &Path) -> Result<PemFiles, String> {
    let cert = std::fs::read(cert_file)
        .map_err(|e| format!("cannot read TLS_CERT_FILE {}: {e}", cert_file.display()))?;
    let key = std::fs::read(key_file)
        .map_err(|e| format!("cannot read TLS_KEY_FILE {}: {e}", key_file.display()))?;
    Ok(PemFiles { cert, key })
}

fn certified_key(files: &PemFiles, provider: &CryptoProvider) -> Result<CertifiedKey, String> {
    let chain = CertificateDer::pem_slice_iter(&files.cert)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("TLS_CERT_FILE is not a PEM certificate chain: {e}"))?;
    if chain.is_empty() {
        return Err("TLS_CERT_FILE holds no PEM certificate".to_string());
    }
    // The parse error is not echoed: it could quote part of the key.
    let key = PrivateKeyDer::from_pem_slice(&files.key).map_err(|_| {
        "TLS_KEY_FILE is not an unencrypted PEM private key (PKCS#8, PKCS#1 or SEC1)".to_string()
    })?;
    CertifiedKey::from_der(chain, key, provider)
        .map_err(|e| format!("TLS_CERT_FILE and TLS_KEY_FILE are not a usable pair: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;
    use tokio::net::{TcpListener, TcpStream};

    /// Self-signed, not a CA, for localhost and 127.0.0.1, valid until 2126.
    const TEST_TLS_CERT: &str = "-----BEGIN CERTIFICATE-----
MIIBmzCCAUKgAwIBAgIULNFgLp7DBci7gda0hLZbbQzV/4QwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIxMDE3MDQxNFoYDzIxMjYxMTE2
MTcwNDE0WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQ3EYTEcIJrHGL09ADOxTf1R4G2f2BO4QkmBXbmQOPbu24XbdWVDmBH
XwV51g/RJ4288JaTFsJE7JmsvrfRwhiBo3AwbjAaBgNVHREEEzARgglsb2NhbGhv
c3SHBH8AAAEwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYDVR0lBAww
CgYIKwYBBQUHAwEwHQYDVR0OBBYEFJsTQzEJx1X+Taq8DHwNfMar0PfNMAoGCCqG
SM49BAMCA0cAMEQCICsnKYfJ384GC3Ll45C6kjFs/8GDmT1KgtYz5OQJ4dPZAiAd
Ok/H1sDupi2FlvRoHEF5IL58hr/hwm3hBqJ0+pglKw==
-----END CERTIFICATE-----
";

    /// The key of `TEST_TLS_CERT`.
    const TEST_TLS_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgHFtDOYyIPImXgCGX
8RO2dRjjFnv8KGnQ1JCpVcjTEdqhRANCAAQ3EYTEcIJrHGL09ADOxTf1R4G2f2BO
4QkmBXbmQOPbu24XbdWVDmBHXwV51g/RJ4288JaTFsJE7JmsvrfRwhiB
-----END PRIVATE KEY-----
";

    /// A second self-signed certificate for localhost and 127.0.0.1, the renewal.
    const OTHER_TLS_CERT: &str = "-----BEGIN CERTIFICATE-----
MIIBvzCCAWWgAwIBAgIUbOS60EKobh+ZfW1UbrdOeZ0e9lowCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIxNDE3NTE0NVoYDzIxMjYxMTIw
MTc1MTQ1WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAASWZQgmhEX0rLvF9b6hdVVrrUXRNRvIURqAdqHoUn989ulgvEtbTqh0
tNwMJXdQzCd7dukZs/Gd0cLFzpMABr0Ao4GSMIGPMB0GA1UdDgQWBBQMfGEptptv
ZC5xufwby5MDX90HxzAfBgNVHSMEGDAWgBQMfGEptptvZC5xufwby5MDX90HxzAa
BgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEwDAYDVR0TAQH/BAIwADAOBgNVHQ8B
Af8EBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwEwCgYIKoZIzj0EAwIDSAAwRQIh
APtLHoHpcPWOofmpOHU2S9EFls31qAX9Tkx9ngmPlHn5AiBUsIUjcP/T1ejMaor2
ZvTSqvv/niUMxDP7POOVU4lLWw==
-----END CERTIFICATE-----
";

    /// The key of `OTHER_TLS_CERT`, which does not belong to `TEST_TLS_CERT`.
    const OTHER_TLS_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgpNxy9Mj64eACzYkM
7qTBi6j+hKMSsLJg/XLlyYEeomahRANCAASWZQgmhEX0rLvF9b6hdVVrrUXRNRvI
URqAdqHoUn989ulgvEtbTqh0tNwMJXdQzCd7dukZs/Gd0cLFzpMABr0A
-----END PRIVATE KEY-----
";

    /// Short, so a reload shows up within a test.
    const TEST_RELOAD_INTERVAL: Duration = Duration::from_millis(50);

    /// A fresh directory per test, since tests run in parallel and rewrite their files.
    fn test_dir() -> PathBuf {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "pc-tls-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// An acceptor over `cert` and `key`, written to `dir`.
    fn acceptor_from(
        dir: &Path,
        cert: &str,
        key: &str,
        reload_every: Duration,
        hybrid_only: bool,
    ) -> Result<Option<TlsAcceptor>, String> {
        std::fs::write(dir.join("tls.crt"), cert).unwrap();
        std::fs::write(dir.join("tls.key"), key).unwrap();
        acceptor(
            dir.join("tls.crt").to_str(),
            dir.join("tls.key").to_str(),
            reload_every,
            hybrid_only,
        )
    }

    /// The aws-lc-rs provider, offering only `group`.
    fn offering(group: &'static dyn rustls::crypto::SupportedKxGroup) -> CryptoProvider {
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        provider.kx_groups = vec![group];
        provider
    }

    /// A handshake with `addr` from a client on `provider` that trusts both test certificates.
    async fn handshake_with(
        addr: SocketAddr,
        provider: CryptoProvider,
    ) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let mut roots = rustls::RootCertStore::empty();
        for cert in [TEST_TLS_CERT, OTHER_TLS_CERT] {
            roots.add(der(cert)).unwrap();
        }
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let tcp = TcpStream::connect(addr).await?;
        tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(
                rustls::pki_types::ServerName::try_from("localhost").unwrap(),
                tcp,
            )
            .await
    }

    /// Accepts TLS handshakes on an OS-assigned port; nothing is served after them.
    async fn start(acceptor: TlsAcceptor) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let _ = acceptor.accept(stream).await;
                });
            }
        });
        addr
    }

    /// The leaf certificate `addr` serves to a new connection.
    async fn served_cert(addr: SocketAddr) -> CertificateDer<'static> {
        let conn = handshake_with(addr, rustls::crypto::aws_lc_rs::default_provider())
            .await
            .expect("handshake failed");
        conn.get_ref().1.peer_certificates().unwrap()[0].clone()
    }

    fn der(cert: &str) -> CertificateDer<'static> {
        CertificateDer::from_pem_slice(cert.as_bytes()).unwrap()
    }

    /// Waits up to two seconds for `addr` to serve `cert` to a new connection.
    async fn wait_for_served(addr: SocketAddr, cert: &str) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while served_cert(addr).await != der(cert) {
            assert!(Instant::now() < deadline, "the new pair was not served");
            tokio::time::sleep(TEST_RELOAD_INTERVAL).await;
        }
    }

    #[tokio::test]
    async fn a_renewed_pair_is_served_without_a_restart() {
        let dir = test_dir();
        let acceptor = acceptor_from(
            &dir,
            TEST_TLS_CERT,
            TEST_TLS_KEY,
            TEST_RELOAD_INTERVAL,
            false,
        )
        .unwrap()
        .unwrap();
        let addr = start(acceptor).await;
        assert_eq!(served_cert(addr).await, der(TEST_TLS_CERT));

        std::fs::write(dir.join("tls.key"), OTHER_TLS_KEY).unwrap();
        std::fs::write(dir.join("tls.crt"), OTHER_TLS_CERT).unwrap();
        wait_for_served(addr, OTHER_TLS_CERT).await;

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_pair_that_does_not_load_keeps_the_current_one() {
        let dir = test_dir();
        let acceptor = acceptor_from(
            &dir,
            TEST_TLS_CERT,
            TEST_TLS_KEY,
            TEST_RELOAD_INTERVAL,
            false,
        )
        .unwrap()
        .unwrap();
        let addr = start(acceptor).await;

        // Only the key changes, so the files no longer make a pair.
        std::fs::write(dir.join("tls.key"), OTHER_TLS_KEY).unwrap();
        tokio::time::sleep(TEST_RELOAD_INTERVAL * 6).await;
        assert_eq!(served_cert(addr).await, der(TEST_TLS_CERT));

        // Completing the pair later still gets it served.
        std::fs::write(dir.join("tls.crt"), OTHER_TLS_CERT).unwrap();
        wait_for_served(addr, OTHER_TLS_CERT).await;

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_key_that_does_not_match_the_cert_is_refused_at_start() {
        let dir = test_dir();
        let refused = acceptor_from(&dir, TEST_TLS_CERT, OTHER_TLS_KEY, RELOAD_INTERVAL, false)
            .err()
            .expect("a key that does not match the certificate must be refused");
        assert!(refused.contains("not a usable pair"), "{refused}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn the_acceptor_prefers_the_hybrid() {
        let dir = test_dir();
        let acceptor = acceptor_from(&dir, TEST_TLS_CERT, TEST_TLS_KEY, RELOAD_INTERVAL, false)
            .unwrap()
            .unwrap();
        let first = acceptor.config().crypto_provider().kx_groups[0].name();
        assert_eq!(first, NamedGroup::X25519MLKEM768);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_hybrid_only_acceptor_refuses_a_classic_client() {
        let dir = test_dir();
        let acceptor = acceptor_from(&dir, TEST_TLS_CERT, TEST_TLS_KEY, RELOAD_INTERVAL, true)
            .unwrap()
            .unwrap();
        let addr = start(acceptor).await;

        let classic = handshake_with(addr, offering(rustls::crypto::aws_lc_rs::kx_group::X25519));
        assert!(classic.await.is_err(), "a classic-only client was served");
        let hybrid = handshake_with(
            addr,
            offering(rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768),
        );
        assert!(hybrid.await.is_ok(), "a hybrid client was refused");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_hybrid_only_client_refuses_a_classic_server() {
        // A peer that offers only X25519, as a classic-only server does.
        let config = ServerConfig::builder_with_provider(Arc::new(offering(
            rustls::crypto::aws_lc_rs::kx_group::X25519,
        )))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![der(TEST_TLS_CERT)],
            PrivateKeyDer::from_pem_slice(TEST_TLS_KEY.as_bytes()).unwrap(),
        )
        .unwrap();
        let addr = start(TlsAcceptor::from(Arc::new(config))).await;

        assert!(
            handshake_with(addr, client_provider(true)).await.is_err(),
            "a hybrid-only client completed a classic handshake"
        );
        assert!(
            handshake_with(addr, client_provider(false)).await.is_ok(),
            "the default client refused a classic server"
        );
    }
}
