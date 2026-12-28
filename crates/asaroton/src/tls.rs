//! TLS on Asaroton's own listeners, for a server without a reverse proxy in front: certificate
//! files that are read again when they change (a renewal by certbot or another ACME client),
//! or a certificate that Asaroton obtains and renews itself from an ACME certificate authority
//! (Let's Encrypt), validated on the listener itself (TLS-ALPN-01, so no port 80).

use std::{
    future::Future,
    io,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::Context as _;
use asaroton_service::keep_going::keep_going;
use axum_server::tls_rustls::RustlsConfig;
use futures::StreamExt as _;
use rustls::{ServerConfig, pki_types::pem::PemObject as _};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};

use crate::config::Config;

/// The protocols a TLS listener offers, most preferred first: what axum-server offers on a
/// listener with certificate files.
const ALPN: [&[u8]; 2] = [b"h2", b"http/1.1"];

/// How long a client gets for its TLS handshake, as axum-server gives it on a listener with
/// certificate files: a connection that never finishes one would otherwise be kept for ever.
const HANDSHAKE_WITHIN: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------- certificate files

/// Ends a task when dropped: the watch on a listener's certificate files ends with the
/// listener.
#[derive(Debug)]
pub struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// What a file looks like on disk: enough to notice that it was written to or replaced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Stamp {
    modified: Option<SystemTime>,
    changed: (i64, i64),
    len: u64,
    dev: u64,
    ino: u64,
}

/// The stamps of a listener's certificate and key file; `None` for one that cannot be looked
/// at (missing, no permission).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileStamps([Option<Stamp>; 2]);

impl FileStamps {
    pub fn of(cert: &Path, key: &Path) -> Self {
        Self([stamp(cert), stamp(key)])
    }
}

/// Follows symbolic links: certbot's `live/` names are links that a renewal points at new
/// files, and the files are what is served.
fn stamp(path: &Path) -> Option<Stamp> {
    use std::os::unix::fs::MetadataExt as _;
    let meta = std::fs::metadata(path).ok()?;
    Some(Stamp {
        modified: meta.modified().ok(),
        changed: (meta.ctime(), meta.ctime_nsec()),
        len: meta.len(),
        dev: meta.dev(),
        ino: meta.ino(),
    })
}

/// When to load a listener's certificate files again: once they changed, and have stood still
/// from one look to the next, since a renewal writes the certificate and the key one after
/// the other and a look in between would pair a new certificate with the old key. Files that
/// failed to load are not tried again until they change once more, so that a broken file gives
/// one warning, not one a minute.
#[derive(Debug)]
struct CertWatch {
    /// The files as they were when what is served was read from them.
    loaded: FileStamps,
    /// The files at the previous look.
    seen: FileStamps,
    /// Files that could not be loaded.
    failed: Option<FileStamps>,
}

impl CertWatch {
    fn new(loaded: FileStamps) -> Self {
        Self {
            loaded,
            seen: loaded,
            failed: None,
        }
    }

    /// Takes a look at the files: whether to load them now.
    fn look(&mut self, now: FileStamps) -> bool {
        let settled = now == self.seen;
        self.seen = now;
        settled && now != self.loaded && Some(now) != self.failed
    }

    /// The files of the last look were loaded.
    fn loaded(&mut self) {
        self.loaded = self.seen;
        self.failed = None;
    }

    /// The files of the last look could not be loaded.
    fn failed(&mut self) {
        self.failed = Some(self.seen);
    }
}

/// Looks at a listener's certificate and key every `every` and loads them into `tls` when
/// they changed (see [`CertWatch`]), so that a renewed certificate is served without a
/// restart. Connections that are open keep the certificate they started with. A file that
/// cannot be loaded (missing, unreadable, a key that does not fit the certificate) leaves the
/// previous certificate in use, with a warning. `loaded` are the files' stamps from before
/// `tls` was read from them.
pub fn reload_when_changed(
    tls: RustlsConfig,
    cert: PathBuf,
    key: PathBuf,
    loaded: FileStamps,
    every: Duration,
    listener: &'static str,
) -> AbortOnDrop {
    let with = (tls, cert, key);
    AbortOnDrop(keep_going(
        "TLS certificate",
        with,
        move |(tls, cert, key)| async move {
            let mut watch = CertWatch::new(loaded);
            let mut looks = tokio::time::interval(every);
            looks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // The first tick is at once; the files were read just now.
            looks.tick().await;
            loop {
                looks.tick().await;
                if !watch.look(FileStamps::of(&cert, &key)) {
                    continue;
                }
                match tls.reload_from_pem_file(&cert, &key).await {
                    Ok(()) => {
                        watch.loaded();
                        tracing::info!(
                            listener,
                            cert = %cert.display(),
                            key = %key.display(),
                            "loaded the changed TLS certificate; new connections get it"
                        );
                    }
                    Err(e) => {
                        watch.failed();
                        tracing::warn!(
                            listener,
                            cert = %cert.display(),
                            key = %key.display(),
                            error = %e,
                            "the TLS certificate or key changed but cannot be loaded; still serving the previous one"
                        );
                    }
                }
            }
        },
    ))
}

// ---------------------------------------------------------------- ACME

/// Starts obtaining the certificate for the listeners with `acme = true` from the ACME
/// certificate authority in `[acme]`, and keeps it renewed for as long as the server runs.
/// A certificate obtained before is taken from `acme.cache_dir` at once. Until there is one,
/// TLS handshakes on those listeners fail (the authority's own validation excepted).
pub fn start_acme(config: &Config) -> anyhow::Result<AcmeAcceptor> {
    let domains = config.acme_domains();
    let directory = config.acme_directory();
    let cache_dir = config.acme_cache_dir();
    private_dir(&cache_dir)?;
    let extra_ca_certs = config
        .acme
        .as_ref()
        .map(|acme| acme.extra_ca_certs.as_slice())
        .unwrap_or_default();
    let client = acme_client_config(extra_ca_certs)?;
    let mut state = rustls_acme::AcmeConfig::new_with_client_config(&domains, Arc::new(client))
        .contact(config.acme_contact())
        .cache(rustls_acme::caches::DirCache::new(cache_dir.clone()))
        .directory(&directory)
        .state();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let challenge = state.challenge_rustls_config_with_provider(Arc::clone(&provider));
    let mut default = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("TLS settings for ACME")?
        .with_no_client_auth()
        .with_cert_resolver(state.resolver());
    default.alpn_protocols = ALPN.iter().map(|p| p.to_vec()).collect();
    tracing::info!(
        ?domains,
        directory,
        cache = %cache_dir.display(),
        "TLS certificate from an ACME certificate authority"
    );
    // The state does all its work (loading what was kept, ordering, renewing a third of the
    // certificate's lifetime before it ends, retrying with growing waits after a failure)
    // while it is polled, and says what happened in each item.
    tokio::spawn(async move {
        let mut serving = false;
        while let Some(event) = state.next().await {
            use rustls_acme::EventOk;
            match event {
                Ok(EventOk::DeployedCachedCert) => {
                    serving = true;
                    tracing::info!("ACME: serving the certificate obtained before");
                }
                Ok(EventOk::DeployedNewCert) => {
                    serving = true;
                    tracing::info!(
                        "ACME: serving a new certificate from the certificate authority"
                    );
                }
                Ok(EventOk::CertCacheStore) => {
                    tracing::info!("ACME: certificate kept for the next start");
                }
                Ok(EventOk::AccountCacheStore) => {
                    tracing::info!("ACME: account key kept for the next start");
                }
                Err(e) if serving => tracing::warn!(
                    error = %e,
                    "ACME: renewing the certificate failed; still serving the current one, trying again later"
                ),
                Err(e) => tracing::error!(
                    error = %e,
                    "ACME: no certificate yet, so listeners with acme = true refuse TLS; trying again later"
                ),
            }
        }
    });
    Ok(AcmeAcceptor {
        challenge,
        default: Arc::new(default),
        handshake_within: HANDSHAKE_WITHIN,
    })
}

/// Creates `dir` if needed and keeps it to the server's user: it holds the private keys of
/// the ACME account and of the certificate. It must also be writable: without a kept
/// certificate every start asks for a new one, and the authority hands out only a few for
/// the same names a week (Let's Encrypt: five).
fn private_dir(dir: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .with_context(|| format!("creating acme.cache_dir {}", dir.display()))?;
    let group_and_other = std::fs::metadata(dir)?.permissions().mode() & 0o077;
    anyhow::ensure!(
        group_and_other == 0,
        "acme.cache_dir {} must be private to the server user (mode 0700)",
        dir.display()
    );
    let probe = dir.join(format!(
        ".asaroton-write-test-{:016x}",
        rand::random::<u64>()
    ));
    std::fs::File::create_new(&probe)
        .and_then(|_| std::fs::remove_file(&probe))
        .with_context(|| format!("acme.cache_dir {} is not writable", dir.display()))
}

/// TLS for the connections to the ACME directory: the usual web roots, and the CA
/// certificates in `extra_ca_certs`.
fn acme_client_config(extra_ca_certs: &[PathBuf]) -> anyhow::Result<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    for path in extra_ca_certs {
        let pem = std::fs::read(path)
            .with_context(|| format!("reading acme.extra_ca_certs {}", path.display()))?;
        for cert in rustls::pki_types::CertificateDer::pem_slice_iter(&pem) {
            let cert = cert.with_context(|| {
                format!(
                    "reading a certificate in acme.extra_ca_certs {}",
                    path.display()
                )
            })?;
            roots.add(cert).with_context(|| {
                format!("a certificate in acme.extra_ca_certs {}", path.display())
            })?;
        }
    }
    Ok(rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .context("TLS settings for the ACME directory")?
    .with_root_certificates(roots)
    .with_no_client_auth())
}

/// Accepts the TLS connections of a listener with `acme = true`. The certificate authority's
/// TLS-ALPN-01 validation (a handshake that offers the protocol `acme-tls/1` and nothing
/// else) gets the validation certificate and is closed after the handshake; every other
/// connection gets the certificate obtained and is served, offering HTTP/2 and HTTP/1.1.
#[derive(Clone)]
pub struct AcmeAcceptor {
    challenge: Arc<ServerConfig>,
    default: Arc<ServerConfig>,
    handshake_within: Duration,
}

impl std::fmt::Debug for AcmeAcceptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AcmeAcceptor").finish_non_exhaustive()
    }
}

impl AcmeAcceptor {
    async fn handshake<I>(&self, stream: I) -> io::Result<tokio_rustls::server::TlsStream<I>>
    where
        I: AsyncRead + AsyncWrite + Unpin,
    {
        let start =
            tokio_rustls::LazyConfigAcceptor::new(rustls::server::Acceptor::default(), stream)
                .await?;
        if rustls_acme::is_tls_alpn_challenge(&start.client_hello()) {
            let mut tls = start.into_stream(Arc::clone(&self.challenge)).await?;
            // The handshake was the answer; the authority sends nothing more.
            let _ = tls.shutdown().await;
            tracing::info!("ACME: answered the certificate authority's validation (TLS-ALPN-01)");
            return Err(io::Error::other(
                "a TLS-ALPN-01 validation, answered and closed",
            ));
        }
        start.into_stream(Arc::clone(&self.default)).await
    }
}

impl<I, S> axum_server::accept::Accept<I, S> for AcmeAcceptor
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: Send + 'static,
{
    type Stream = tokio_rustls::server::TlsStream<I>;
    type Service = S;
    type Future = Pin<Box<dyn Future<Output = io::Result<(Self::Stream, S)>> + Send>>;

    fn accept(&self, stream: I, service: S) -> Self::Future {
        let acceptor = self.clone();
        Box::pin(async move {
            let tls = tokio::time::timeout(acceptor.handshake_within, acceptor.handshake(stream))
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "TLS handshake timed out")
                })??;
            Ok((tls, service))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum_server::accept::Accept as _;
    use tokio::io::AsyncReadExt as _;

    fn stamps(n: u64) -> FileStamps {
        let stamp = Stamp {
            modified: None,
            changed: (0, 0),
            len: n,
            dev: 1,
            ino: n,
        };
        FileStamps([Some(stamp), Some(stamp)])
    }

    #[test]
    fn changed_files_are_loaded_once_they_stand_still() {
        let mut watch = CertWatch::new(stamps(1));
        assert!(!watch.look(stamps(1)), "nothing changed");
        assert!(
            !watch.look(stamps(2)),
            "just changed: maybe halfway written"
        );
        assert!(watch.look(stamps(2)), "stood still since the previous look");
        watch.loaded();
        assert!(!watch.look(stamps(2)), "loaded already");
        // Changing at every look, as a slow writer would: wait.
        assert!(!watch.look(stamps(3)));
        assert!(!watch.look(stamps(4)));
        assert!(watch.look(stamps(4)));
    }

    #[test]
    fn files_that_failed_are_tried_again_only_once_they_change() {
        let mut watch = CertWatch::new(stamps(1));
        assert!(!watch.look(stamps(2)));
        assert!(watch.look(stamps(2)));
        watch.failed();
        assert!(
            !watch.look(stamps(2)),
            "the same broken files: no warning a minute"
        );
        assert!(!watch.look(stamps(3)));
        assert!(watch.look(stamps(3)), "fixed files are tried");
        watch.loaded();
        assert!(!watch.look(stamps(3)));
        // A file that goes missing is tried (and fails); put back as it was, there is nothing to
        // load.
        let mut watch = CertWatch::new(stamps(1));
        assert!(!watch.look(FileStamps([None, stamps(1).0[1]])));
        assert!(
            watch.look(FileStamps([None, stamps(1).0[1]])),
            "a missing file is tried, and fails"
        );
        watch.failed();
        assert!(!watch.look(stamps(1)));
        assert!(
            !watch.look(stamps(1)),
            "the files of what is served: nothing to do"
        );
    }

    #[test]
    fn the_acme_cache_does_not_change_permissions_or_overwrite_existing_files() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir =
            std::env::temp_dir().join(format!("asaroton-acme-{:016x}", rand::random::<u64>()));
        private_dir(&dir).unwrap();
        let other = dir.join(".asaroton-write-test");
        std::fs::write(&other, b"keep").unwrap();
        private_dir(&dir).unwrap();
        assert_eq!(std::fs::read(&other).unwrap(), b"keep");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(private_dir(&dir).is_err());
        assert_eq!(
            std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o755
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_file_on_disk_has_a_stamp_that_follows_its_changes() {
        let dir = std::env::temp_dir().join(format!("asaroton-tls-stamp-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
        std::fs::write(&cert, b"one").unwrap();
        std::fs::write(&key, b"one").unwrap();
        let first = FileStamps::of(&cert, &key);
        assert!(first.0.iter().all(Option::is_some));
        assert_eq!(first, FileStamps::of(&cert, &key));
        // Replaced by another file of the same size, as `mv` or a certbot link would.
        let other = dir.join("other.pem");
        std::fs::write(&other, b"two").unwrap();
        std::fs::rename(&other, &key).unwrap();
        assert_ne!(first, FileStamps::of(&cert, &key));
        std::fs::remove_file(&cert).unwrap();
        assert!(FileStamps::of(&cert, &key).0[0].is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A self-signed certificate for `name`, and a server configuration that serves it with
    /// `alpn`.
    fn server(
        name: &str,
        alpn: &[&[u8]],
    ) -> (
        rustls::pki_types::CertificateDer<'static>,
        Arc<ServerConfig>,
    ) {
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec![name.to_owned()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let der = cert.der().clone();
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(key.serialize_der().into());
        let mut config = ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![der.clone()], key)
        .unwrap();
        config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        (der, Arc::new(config))
    }

    /// Connects to `acceptor` offering `alpn` and trusting `roots`: the certificate the server
    /// showed, the protocol agreed on, the bytes the server sent once accepted ("served"), and
    /// whether the acceptor handed the connection on.
    async fn connect(
        acceptor: &AcmeAcceptor,
        roots: &[rustls::pki_types::CertificateDer<'static>],
        alpn: &[&[u8]],
    ) -> (Vec<u8>, Option<Vec<u8>>, Vec<u8>, bool) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acceptor = acceptor.clone();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            match acceptor.accept(tcp, ()).await {
                Ok((mut tls, ())) => {
                    tls.write_all(b"served").await.unwrap();
                    tls.shutdown().await.unwrap();
                    true
                }
                Err(_) => false,
            }
        });
        let mut store = rustls::RootCertStore::empty();
        for root in roots {
            store.add(root.clone()).unwrap();
        }
        let mut client = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(store)
        .with_no_client_auth();
        client.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut tls = tokio_rustls::TlsConnector::from(Arc::new(client))
            .connect("acme.test".try_into().unwrap(), tcp)
            .await
            .unwrap();
        let (_, conn) = tls.get_ref();
        let shown = conn.peer_certificates().unwrap()[0].to_vec();
        let agreed = conn.alpn_protocol().map(<[u8]>::to_vec);
        let mut got = Vec::new();
        let _ = tls.read_to_end(&mut got).await;
        (shown, agreed, got, server.await.unwrap())
    }

    #[tokio::test]
    async fn the_validation_gets_the_challenge_certificate_and_everyone_else_the_real_one() {
        let (challenge_cert, challenge) = server("acme.test", &[b"acme-tls/1"]);
        let (real_cert, default) = server("acme.test", &ALPN);
        let acceptor = AcmeAcceptor {
            challenge,
            default,
            handshake_within: HANDSHAKE_WITHIN,
        };
        let roots = [challenge_cert.to_vec(), real_cert.to_vec()].map(Into::into);

        let (shown, agreed, got, served) = connect(&acceptor, &roots, &[b"acme-tls/1"]).await;
        assert_eq!(shown, challenge_cert.to_vec(), "the validation certificate");
        assert_eq!(agreed.as_deref(), Some(&b"acme-tls/1"[..]));
        assert!(
            got.is_empty() && !served,
            "closed after the handshake, not served"
        );

        for (offered, expected) in [
            (&[&b"h2"[..], b"http/1.1"][..], Some(&b"h2"[..])),
            (&[&b"http/1.1"[..]][..], Some(&b"http/1.1"[..])),
            (&[][..], None),
            // Offering acme-tls/1 among others is no validation.
            (&[&b"acme-tls/1"[..], b"h2"][..], Some(&b"h2"[..])),
        ] {
            let (shown, agreed, got, served) = connect(&acceptor, &roots, offered).await;
            assert_eq!(
                shown,
                real_cert.to_vec(),
                "the real certificate for {offered:?}"
            );
            assert_eq!(agreed.as_deref(), expected, "protocol for {offered:?}");
            assert!(served && got == b"served", "served for {offered:?}");
        }
    }

    #[tokio::test]
    async fn a_handshake_that_never_comes_is_given_up() {
        let (_, challenge) = server("acme.test", &[b"acme-tls/1"]);
        let (_, default) = server("acme.test", &ALPN);
        let acceptor = AcmeAcceptor {
            challenge,
            default,
            handshake_within: Duration::from_millis(200),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _silent = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (tcp, _) = listener.accept().await.unwrap();
        let err = acceptor.accept(tcp, ()).await.err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }
}
