//! Server discovery (spec: server-server API, "Resolving server names").
//!
//! Outcome of resolving `server_name`: the host/port to connect to, the `Host` header to send
//! and the name the TLS certificate must be valid for.
//!
//! Anyone can make this server resolve a name: an X-Matrix header naming an unknown origin is
//! enough to have its keys fetched. So a name, its `.well-known` (and the redirects there) and
//! its SRV target may only lead to public addresses or to the ranges the operator exempted
//! (`allowed_internal_ranges`), as for URL previews (tracker #144). The servers listed in
//! `insecure_http_servers` (test servers) are exempt: the operator named them.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use asaroton_service::Services;
use asaroton_store::{DiscoveryEntry, Ts, now_ts};
use dashmap::DashMap;
use hickory_resolver::{TokioResolver, proto::rr::RecordType};
use ruma::{OwnedServerName, ServerName};
use tokio::sync::Semaphore;

use crate::{
    Error, FederationConfig, Result,
    outbound::{self, IpRange},
};

/// Where to send requests for a server name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resolved {
    /// Host to connect to (IP literal or DNS name). The target of an SRV record, where the
    /// server has one; otherwise the same as `tls_name`.
    pub host: String,
    pub port: u16,
    /// Value of the `Host` header.
    pub host_header: String,
    /// Name the certificate must match, and the name asked for in the TLS handshake (SNI):
    /// the server name, or the name it delegates to. Never the target of an SRV record, which
    /// is unauthenticated DNS data: a certificate for the target proves nothing about the
    /// server.
    pub tls_name: String,
    /// Plain HTTP (test-only servers).
    pub insecure: bool,
}

impl Resolved {
    /// The URL that requests go to. It names `tls_name`, because the HTTP client takes both
    /// the name for the TLS handshake and the name to check the certificate against from the
    /// URL. Where the host to connect to is another one, the client's DNS hook is told its
    /// addresses under this name (`Discovery::overrides`), and the port here is the port
    /// there.
    pub fn base_url(&self) -> String {
        let scheme = if self.insecure { "http" } else { "https" };
        let host = if self.tls_name.contains(':') && !self.tls_name.starts_with('[') {
            format!("[{}]", self.tls_name)
        } else {
            self.tls_name.clone()
        };
        format!("{scheme}://{host}:{}", self.port)
    }
}

/// What was found for a server, as it is kept in memory.
#[derive(Clone)]
struct Kept {
    resolved: Resolved,
    expires: Ts,
    /// It is not looked up again before this, also when nothing answers there.
    settled_until: Ts,
    /// How many lookups in a row have failed. What is kept then is a guess.
    failed: u32,
}

/// What could not be asked when a server was looked up.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unasked {
    Nothing,
    /// Whether it has a `.well-known`. Without one it is found by its own name.
    WellKnown,
    /// Whether it has an SRV record.
    Srv,
}

/// Resolver with a cache.
#[derive(Clone)]
pub struct Discovery {
    services: Arc<Services>,
    resolver: Arc<TokioResolver>,
    /// For `.well-known`: to permitted addresses only.
    http: reqwest::Client,
    /// For `.well-known` of the servers in `insecure_http_servers`.
    http_exempt: reqwest::Client,
    allowed: Arc<[IpRange]>,
    cache: Arc<DashMap<OwnedServerName, Kept>>,
    places: Arc<Semaphore>,
    insecure: Vec<OwnedServerName>,
    /// Host name (lower case) -> addresses, consulted by the federation HTTP client's DNS
    /// hook so that SRV targets are honoured while SNI/Host stay on the delegated name.
    pub(crate) overrides: Arc<DashMap<String, Vec<SocketAddr>>>,
}

impl std::fmt::Debug for Discovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Discovery")
    }
}

const WELL_KNOWN_TTL: Duration = Duration::from_hours(24);
const FAILURE_TTL: Duration = Duration::from_hours(1);
/// How long after a lookup that failed the next one waits; twice as long after each that follows,
/// up to [`FAILURE_TTL`]. Also how long after a lookup a server that cannot be reached is not looked
/// up again.
const RETRY: Duration = Duration::from_mins(1);
/// How long past its time an address is still used when the server cannot be looked up.
const OLD_ADDRESS_TTL: Duration = Duration::from_hours(24);
/// How many servers at a time are looked up in the database, or written there: there can be
/// thousands to look up at once (see `sender::STORE_PLACES`).
const STORE_PLACES: usize = 4;
/// A `.well-known/matrix/server` answer is a line of JSON; a longer one is not read on.
const MAX_WELL_KNOWN_BYTES: usize = 64 * 1024;

fn millis(duration: Duration) -> Ts {
    Ts::try_from(duration.as_millis()).unwrap_or(Ts::MAX / 2)
}

/// The `.well-known` client without the address rules.
fn well_known_client(config: &FederationConfig) -> Result<reqwest::ClientBuilder> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::limited(5))
        .user_agent(concat!("asaroton/", env!("CARGO_PKG_VERSION")));
    for pem in &config.extra_ca_certs_pem {
        for cert in reqwest::Certificate::from_pem_bundle(pem)
            .map_err(|e| Error::Protocol(format!("ca cert: {e}")))?
        {
            builder = builder.add_root_certificate(cert);
        }
    }
    if config.danger_accept_invalid_certs {
        builder = builder.danger_accept_invalid_certs(true);
    }
    Ok(builder)
}

impl Discovery {
    pub fn new(services: Arc<Services>, config: &FederationConfig) -> Result<Self> {
        let resolver = TokioResolver::builder_tokio()
            .map_err(|e| Error::Protocol(format!("dns resolver: {e}")))?
            .build()
            .map_err(|e| Error::Protocol(format!("dns resolver: {e}")))?;
        let allowed = outbound::parse_ranges(&config.allowed_internal_ranges)?;
        let http = outbound::guarded(well_known_client(config)?, &allowed)?
            .build()
            .map_err(|e| Error::Protocol(format!("http client: {e}")))?;
        let http_exempt = well_known_client(config)?
            .build()
            .map_err(|e| Error::Protocol(format!("http client: {e}")))?;
        Ok(Self {
            services,
            resolver: Arc::new(resolver),
            http,
            http_exempt,
            allowed,
            cache: Arc::new(DashMap::new()),
            places: Arc::new(Semaphore::new(STORE_PLACES)),
            insecure: config.insecure_http_servers.clone(),
            overrides: Arc::new(DashMap::new()),
        })
    }

    /// Resolve, using the in-memory and database caches.
    pub async fn resolve(&self, server_name: &ServerName) -> Result<Resolved> {
        // All federation HTTP requests, including unsigned ones, pass through here.
        // Check the Matrix destination before any cache hit, delegation or DNS request.
        crate::check_server(&self.services, server_name)?;
        let now = now_ts();
        let kept = self.cache.get(server_name).map(|kept| kept.clone());
        if let Some(kept) = &kept
            && kept.expires > now
        {
            return Ok(kept.resolved.clone());
        }
        let known = {
            let _place = self.places.acquire().await;
            self.services.store.get_discovery(server_name).await?
        };
        let known = known.map(|db| {
            let resolved = Resolved {
                host: db.host,
                port: db.port,
                host_header: db.host_header,
                tls_name: db.tls_name,
                insecure: self.insecure.iter().any(|s| s == server_name),
            };
            (resolved, db.expires_ts)
        });
        if let Some((resolved, expires)) = &known
            && *expires > now
        {
            self.install_override(server_name, resolved).await?;
            let kept = Kept {
                resolved: resolved.clone(),
                expires: *expires,
                settled_until: 0,
                failed: 0,
            };
            self.cache.insert(server_name.to_owned(), kept);
            return Ok(resolved.clone());
        }
        let (found, ttl, unasked) = self.resolve_uncached(server_name).await?;
        let old = known.filter(|(_, expires)| *expires + millis(OLD_ADDRESS_TTL) > now);
        let (resolved, sure) = match (unasked, old) {
            (Unasked::Nothing, _) => (found, true),
            // It was found by its own name before: many servers have nothing that could answer.
            (Unasked::WellKnown, Some((old, _))) if old.host_header == found.host_header => {
                (found, true)
            }
            // That we cannot ask does not mean that the server moved.
            (_, Some((old, _))) => (old, false),
            (_, None) => (found, false),
        };
        self.install_override(server_name, &resolved).await?;
        let now = now_ts();
        let kept = if sure {
            let expires = now + millis(ttl);
            self.remember(server_name, &resolved, expires).await;
            Kept {
                resolved: resolved.clone(),
                expires,
                settled_until: now + millis(RETRY),
                failed: 0,
            }
        } else {
            let failed = kept.map_or(0, |kept| kept.failed);
            let wait = (RETRY * 2_u32.pow(failed.min(10))).min(FAILURE_TTL);
            Kept {
                resolved: resolved.clone(),
                expires: now + millis(wait),
                settled_until: now + millis(wait),
                failed: failed + 1,
            }
        };
        self.cache.insert(server_name.to_owned(), kept);
        Ok(resolved)
    }

    async fn remember(&self, server_name: &ServerName, resolved: &Resolved, expires_ts: Ts) {
        let entry = DiscoveryEntry {
            server_name: server_name.to_owned(),
            host: resolved.host.clone(),
            port: resolved.port,
            host_header: resolved.host_header.clone(),
            tls_name: resolved.tls_name.clone(),
            expires_ts,
        };
        let _place = self.places.acquire().await;
        if let Err(e) = self.services.store.set_discovery(&entry).await {
            tracing::warn!(server = %server_name, error = %e, "the address of a server could not be stored");
        }
    }

    /// Forgets the servers that nobody has asked for since their time ran out an hour ago. The
    /// database keeps their last address for a while longer.
    pub(crate) fn prune(&self) {
        let now = now_ts();
        self.cache
            .retain(|_, kept| kept.expires + millis(FAILURE_TTL) > now);
    }

    /// Nothing answers at the address of a server: it is looked up again, unless that was done
    /// just now. The address stays known for when it cannot be looked up either.
    pub async fn invalidate(&self, server_name: &ServerName) {
        let now = now_ts();
        let resolved = match self.cache.get_mut(server_name) {
            Some(mut kept) if kept.expires > now && kept.settled_until <= now => {
                kept.expires = now;
                kept.resolved.clone()
            }
            _ => return,
        };
        self.remember(server_name, &resolved, now).await;
    }

    /// When the host to connect to differs from the name in the URL (it is the target of an
    /// SRV record), tell the HTTP client's DNS hook where to find that name: at the target's
    /// addresses. Without that the client would look the name up itself and go wherever its
    /// own address records point, so a target that has no address is an error.
    ///
    /// The hook knows names only, not ports. A name that is reached both directly on a port
    /// of its own and through an SRV record would get the one entry for both; nobody is known
    /// to run a server that way.
    ///
    /// Here too the address rules are applied, to every result, cached ones included: a
    /// literal address must be permitted, and of an SRV target's addresses only the permitted
    /// ones are used. A name that resolves to a host name is checked by the HTTP client's DNS
    /// hook.
    async fn install_override(&self, server_name: &ServerName, r: &Resolved) -> Result<()> {
        let exempt = self.insecure.iter().any(|s| s == server_name);
        let literal = outbound::literal_address(&r.host);
        if let Some(ip) = literal
            && !exempt
            && !outbound::permitted(&self.allowed, ip)
        {
            tracing::info!(server = %server_name, %ip, "not contacting a server at an internal address");
            return Err(Error::Discovery(
                server_name.to_owned(),
                format!("{ip} is not a public address"),
            ));
        }
        let name = r.tls_name.to_ascii_lowercase();
        if r.host == r.tls_name {
            self.overrides.remove(&name);
            return Ok(());
        }
        let addrs: Vec<SocketAddr> = match literal {
            Some(ip) => vec![SocketAddr::new(ip, r.port)],
            None => match self.resolver.lookup_ip(r.host.as_str()).await {
                Ok(ips) => ips
                    .iter()
                    .filter(|ip| exempt || outbound::permitted(&self.allowed, *ip))
                    .map(|ip| SocketAddr::new(ip, r.port))
                    .collect(),
                Err(_) => Vec::new(),
            },
        };
        if addrs.is_empty() {
            self.overrides.remove(&name);
            return Err(Error::Discovery(
                server_name.to_owned(),
                format!(
                    "no public address for {}, the target of its SRV record",
                    r.host
                ),
            ));
        }
        self.overrides.insert(name, addrs);
        Ok(())
    }

    /// Where a server is, for how long, and what of that could not be asked.
    async fn resolve_uncached(
        &self,
        server_name: &ServerName,
    ) -> Result<(Resolved, Duration, Unasked)> {
        let insecure = self.insecure.iter().any(|s| s == server_name);
        let host = server_name.host();
        let explicit_port = server_name.port();

        // 1. IP literal.
        if let Some(ip) = outbound::literal_address(host) {
            let port = explicit_port.unwrap_or(8448);
            return Ok((
                Resolved {
                    host: ip.to_string(),
                    port,
                    host_header: server_name.to_string(),
                    tls_name: ip.to_string(),
                    insecure,
                },
                WELL_KNOWN_TTL,
                Unasked::Nothing,
            ));
        }
        // 2. Explicit port: connect directly.
        if let Some(port) = explicit_port {
            return Ok((
                Resolved {
                    host: host.to_owned(),
                    port,
                    host_header: server_name.to_string(),
                    tls_name: host.to_owned(),
                    insecure,
                },
                WELL_KNOWN_TTL,
                Unasked::Nothing,
            ));
        }
        // 3. .well-known/matrix/server
        let unasked = match self.well_known(server_name, insecure).await {
            Ok(Some((delegated, ttl))) => {
                let d_host = delegated.host();
                if let Some(ip) = outbound::literal_address(d_host) {
                    let port = delegated.port().unwrap_or(8448);
                    return Ok((
                        Resolved {
                            host: ip.to_string(),
                            port,
                            host_header: delegated.to_string(),
                            tls_name: ip.to_string(),
                            insecure,
                        },
                        ttl,
                        Unasked::Nothing,
                    ));
                }
                if let Some(port) = delegated.port() {
                    return Ok((
                        Resolved {
                            host: d_host.to_owned(),
                            port,
                            host_header: delegated.to_string(),
                            tls_name: d_host.to_owned(),
                            insecure,
                        },
                        ttl,
                        Unasked::Nothing,
                    ));
                }
                let srv = self.srv(d_host).await;
                if let Ok(Some((target, port))) = srv {
                    return Ok((
                        Resolved {
                            host: target,
                            port,
                            host_header: d_host.to_owned(),
                            tls_name: d_host.to_owned(),
                            insecure,
                        },
                        ttl,
                        Unasked::Nothing,
                    ));
                }
                return Ok((
                    Resolved {
                        host: d_host.to_owned(),
                        port: 8448,
                        host_header: d_host.to_owned(),
                        tls_name: d_host.to_owned(),
                        insecure,
                    },
                    ttl,
                    match srv {
                        Ok(_) => Unasked::Nothing,
                        Err(()) => Unasked::Srv,
                    },
                ));
            }
            Ok(None) => Unasked::Nothing,
            Err(e) => {
                tracing::debug!(server = %server_name, error = %e, "well-known lookup failed");
                Unasked::WellKnown
            }
        };
        // 4. SRV records.
        let srv = self.srv(host).await;
        if let Ok(Some((target, port))) = srv {
            return Ok((
                Resolved {
                    host: target,
                    port,
                    host_header: host.to_owned(),
                    tls_name: host.to_owned(),
                    insecure,
                },
                FAILURE_TTL,
                unasked,
            ));
        }
        // 5. Fallback: host:8448.
        Ok((
            Resolved {
                host: host.to_owned(),
                port: 8448,
                host_header: host.to_owned(),
                tls_name: host.to_owned(),
                insecure,
            },
            FAILURE_TTL,
            if srv.is_err() { Unasked::Srv } else { unasked },
        ))
    }

    /// `GET https://<server>/.well-known/matrix/server`. An error when the server could not be
    /// asked, or could not answer now.
    async fn well_known(
        &self,
        server_name: &ServerName,
        insecure: bool,
    ) -> Result<Option<(OwnedServerName, Duration)>> {
        let scheme = if insecure { "http" } else { "https" };
        let url = format!("{scheme}://{server_name}/.well-known/matrix/server");
        let http = if self.insecure.iter().any(|s| s == server_name) {
            &self.http_exempt
        } else {
            // A literal address in the URL is not resolved, so not checked by the client.
            if let Some(ip) = outbound::literal_address(server_name.host())
                && !outbound::permitted(&self.allowed, ip)
            {
                return Err(Error::Discovery(
                    server_name.to_owned(),
                    format!("{ip} is not a public address"),
                ));
            }
            &self.http
        };
        let resp = match http.get(&url).send().await {
            Ok(r) => r,
            Err(e) => return Err(Error::Discovery(server_name.to_owned(), e.to_string())),
        };
        let status = resp.status();
        if status.is_server_error() || status == http::StatusCode::TOO_MANY_REQUESTS {
            return Err(Error::Discovery(
                server_name.to_owned(),
                format!("its .well-known gives {status}"),
            ));
        }
        if !status.is_success() {
            return Ok(None);
        }
        let ttl = resp
            .headers()
            .get(http::header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| {
                v.split(',').find_map(|d| {
                    d.trim()
                        .strip_prefix("max-age=")
                        .and_then(|n| n.parse::<u64>().ok())
                })
            })
            .map_or(WELL_KNOWN_TTL, |s| {
                Duration::from_secs(s.clamp(3600, 48 * 3600))
            });
        // Read up to the limit, not on: an answer that does not end by then is no answer.
        let mut body = Vec::new();
        let mut resp = resp;
        loop {
            match resp.chunk().await {
                Ok(Some(chunk)) if body.len() + chunk.len() <= MAX_WELL_KNOWN_BYTES => {
                    body.extend_from_slice(&chunk);
                }
                Ok(Some(_)) => {
                    tracing::debug!(server = %server_name, "the .well-known answer is too long");
                    return Ok(None);
                }
                Ok(None) => break,
                Err(e) => return Err(Error::Discovery(server_name.to_owned(), e.to_string())),
            }
        }
        let body: serde_json::Value = match serde_json::from_slice(&body) {
            Ok(b) => b,
            Err(_) => return Ok(None),
        };
        let Some(delegated) = body.get("m.server").and_then(|v| v.as_str()) else {
            return Ok(None);
        };
        match OwnedServerName::try_from(delegated) {
            Ok(d) => Ok(Some((d, ttl))),
            Err(_) => Ok(None),
        }
    }

    /// `_matrix-fed._tcp` then legacy `_matrix._tcp` SRV lookups; picks the best record. An error
    /// when it has none as far as is known, but not every question was answered.
    async fn srv(&self, host: &str) -> std::result::Result<Option<(String, u16)>, ()> {
        let mut answered = Ok(None);
        for prefix in ["_matrix-fed._tcp.", "_matrix._tcp."] {
            let name = format!("{prefix}{host}.");
            let lookup = match self.resolver.lookup(name.as_str(), RecordType::SRV).await {
                Ok(lookup) => lookup,
                Err(e) => {
                    if !e.is_no_records_found() {
                        answered = Err(());
                    }
                    continue;
                }
            };
            let mut records: Vec<(u16, u16, String, u16)> = lookup
                .answers()
                .iter()
                .filter_map(|r| match &r.data {
                    hickory_resolver::proto::rr::RData::SRV(s) => {
                        Some((s.priority, s.weight, s.target.to_utf8(), s.port))
                    }
                    _ => None,
                })
                .collect();
            if records.is_empty() {
                continue;
            }
            records.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
            let (_, _, target, port) = records.remove(0);
            return Ok(Some((target.trim_end_matches('.').to_owned(), port)));
        }
        answered
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    };

    use hickory_resolver::{
        config::{NameServerConfig, ResolverConfig},
        net::runtime::TokioRuntimeProvider,
    };
    use ruma::server_name;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, UdpSocket},
    };

    use super::*;

    fn resolved(host: &str, tls_name: &str, port: u16) -> Resolved {
        Resolved {
            host: host.to_owned(),
            port,
            host_header: tls_name.to_owned(),
            tls_name: tls_name.to_owned(),
            insecure: false,
        }
    }

    #[test]
    fn the_url_names_the_host_the_certificate_is_for() {
        // A server behind an SRV record: connect to the target, ask for the delegated name.
        assert_eq!(
            resolved("meow.host.example", "federation.example", 443).base_url(),
            "https://federation.example:443"
        );
        assert_eq!(
            resolved("matrix.example", "matrix.example", 8448).base_url(),
            "https://matrix.example:8448"
        );
        assert_eq!(
            resolved("2001:db8::1", "2001:db8::1", 8448).base_url(),
            "https://[2001:db8::1]:8448"
        );
        let lab = Resolved {
            insecure: true,
            ..resolved("127.0.0.1", "127.0.0.1", 18448)
        };
        assert_eq!(lab.base_url(), "http://127.0.0.1:18448");
    }

    /// The web server and the name server of a server in these tests. Both give what they are
    /// told to: a status and a body, and a DNS response code without records.
    struct There {
        web: Mutex<(u16, String)>,
        dns: AtomicU8,
        asked: AtomicUsize,
    }

    const NO_SUCH_NAME: u8 = 3;
    const SERVER_FAILURE: u8 = 2;

    async fn there() -> (Arc<There>, SocketAddr, SocketAddr) {
        let there = Arc::new(There {
            web: Mutex::default(),
            dns: AtomicU8::new(NO_SUCH_NAME),
            asked: AtomicUsize::new(0),
        });
        let web = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let web_address = web.local_addr().unwrap();
        let there_web = Arc::clone(&there);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = web.accept().await {
                let mut request = Vec::new();
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    if stream.read_buf(&mut request).await.unwrap_or(0) == 0 {
                        break;
                    }
                }
                there_web.asked.fetch_add(1, Ordering::Relaxed);
                let (status, body) = there_web.web.lock().unwrap().clone();
                let answer = format!(
                    "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(answer.as_bytes()).await;
            }
        });
        let dns = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dns_address = dns.local_addr().unwrap();
        let there_dns = Arc::clone(&there);
        tokio::spawn(async move {
            let mut query = [0_u8; 512];
            while let Ok((length, from)) = dns.recv_from(&mut query).await {
                query[2] |= 0x80;
                query[3] = 0x80 | there_dns.dns.load(Ordering::Relaxed);
                let _ = dns.send_to(&query[..length], from).await;
            }
        });
        (there, web_address, dns_address)
    }

    impl There {
        fn gives(&self, status: u16, body: &str) {
            *self.web.lock().unwrap() = (status, body.to_owned());
        }

        fn delegates_to(&self, to: &str) {
            self.gives(200, &format!(r#"{{"m.server":"{to}"}}"#));
        }

        fn asked(&self) -> usize {
            self.asked.swap(0, Ordering::Relaxed)
        }
    }

    async fn discovery(pool: sqlx::PgPool, web: SocketAddr, dns: SocketAddr) -> Discovery {
        let store = Arc::new(asaroton_store::PostgresStore::from_pool(pool));
        let services = Services::new(crate::join::resident_tests::config(), store)
            .await
            .unwrap();
        let config = FederationConfig {
            insecure_http_servers: vec![server_name!("far.test").to_owned()],
            ..Default::default()
        };
        let mut discovery = Discovery::new(services, &config).unwrap();
        discovery.http_exempt = reqwest::Client::builder()
            .proxy(reqwest::Proxy::http(format!("http://{web}")).unwrap())
            .build()
            .unwrap();
        let mut server = NameServerConfig::udp(dns.ip());
        server.connections[0].port = dns.port();
        let config = ResolverConfig::from_parts(None, Vec::new(), vec![server]);
        let resolver = TokioResolver::builder_with_config(config, TokioRuntimeProvider::default());
        discovery.resolver = Arc::new(resolver.build().unwrap());
        discovery
    }

    impl Discovery {
        async fn finds(&self) -> String {
            let found = self.resolve(server_name!("far.test")).await.unwrap();
            format!("{}:{}", found.host, found.port)
        }

        /// Until when the database has an address for the server.
        async fn stored(&self) -> Option<Ts> {
            let entry = self.services.store.get_discovery(server_name!("far.test"));
            entry.await.unwrap().map(|entry| entry.expires_ts)
        }

        /// The time of what is known is over, by this much, and memory is empty.
        async fn runs_out(&self, ago: Duration) {
            let store = &self.services.store;
            let entry = store.get_discovery(server_name!("far.test")).await.unwrap();
            let expires_ts = now_ts() - millis(ago);
            let entry = DiscoveryEntry {
                expires_ts,
                ..entry.unwrap()
            };
            store.set_discovery(&entry).await.unwrap();
            self.cache.clear();
        }
    }

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn a_server_that_cannot_be_looked_up_is_where_it_was(pool: sqlx::PgPool) {
        let (there, web, dns) = there().await;
        let discovery = discovery(pool, web, dns).await;
        there.delegates_to("here.test:4443");
        assert_eq!(discovery.finds().await, "here.test:4443");
        assert!(discovery.stored().await > Some(now_ts()));

        let minute = Duration::from_mins(1);
        for (status, response) in [
            (502, NO_SUCH_NAME),
            (429, NO_SUCH_NAME),
            (404, SERVER_FAILURE),
        ] {
            discovery.runs_out(minute).await;
            there.gives(status, "");
            there.dns.store(response, Ordering::Relaxed);
            there.asked();
            assert_eq!(discovery.finds().await, "here.test:4443", "{status}");
            assert_eq!(discovery.finds().await, "here.test:4443", "{status}");
            assert_eq!(there.asked(), 1, "not asked again right away ({status})");
            assert!(discovery.stored().await < Some(now_ts()), "{status}");
        }
        // Not for good.
        discovery.runs_out(OLD_ADDRESS_TTL + minute).await;
        assert_eq!(discovery.finds().await, "far.test:8448");
        assert!(discovery.stored().await < Some(now_ts()));
        // And a server that says that it has none has none.
        discovery.runs_out(minute).await;
        there.dns.store(NO_SUCH_NAME, Ordering::Relaxed);
        assert_eq!(discovery.finds().await, "far.test:8448");
        assert!(discovery.stored().await > Some(now_ts()));
        // Which stands when it cannot be asked the next time.
        discovery.runs_out(minute).await;
        there.gives(502, "");
        assert_eq!(discovery.finds().await, "far.test:8448");
        assert!(discovery.stored().await > Some(now_ts()));
    }

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn a_guess_is_not_kept(pool: sqlx::PgPool) {
        let (there, web, dns) = there().await;
        let discovery = discovery(pool, web, dns).await;
        there.gives(503, "");
        let far = server_name!("far.test");
        for wait in [1, 2, 4, 8, 16, 32, 60, 60] {
            assert_eq!(discovery.finds().await, "far.test:8448");
            assert_eq!(discovery.stored().await, None);
            // That nothing answers there does not bring the next lookup nearer.
            discovery.invalidate(far).await;
            let mut kept = discovery.cache.get_mut(far).unwrap();
            let left = kept.expires - now_ts();
            let wait = millis(Duration::from_mins(wait));
            assert!((wait - 10_000..=wait).contains(&left), "{wait} {left}");
            // How long the next one waits is known for an hour.
            kept.expires = now_ts() - millis(Duration::from_mins(59));
            drop(kept);
            discovery.prune();
        }
        discovery.cache.get_mut(far).unwrap().expires = now_ts() - millis(FAILURE_TTL);
        discovery.prune();
        assert!(discovery.cache.is_empty());
        there.delegates_to("here.test:4443");
        assert_eq!(discovery.finds().await, "here.test:4443");
        assert!(discovery.stored().await > Some(now_ts()));
    }

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn a_server_that_does_not_answer_is_looked_up_again(pool: sqlx::PgPool) {
        let (there, web, dns) = there().await;
        let discovery = discovery(pool, web, dns).await;
        let far = server_name!("far.test");
        there.delegates_to("here.test:4443");
        assert_eq!(discovery.finds().await, "here.test:4443");
        there.delegates_to("moved.test:4443");
        discovery.invalidate(far).await;
        assert_eq!(
            discovery.finds().await,
            "here.test:4443",
            "looked up just now"
        );
        discovery.cache.get_mut(far).unwrap().settled_until = 0;
        discovery.invalidate(far).await;
        assert_eq!(discovery.finds().await, "moved.test:4443");
        // Also when all there is of it comes from the database.
        there.delegates_to("again.test:4443");
        discovery.cache.clear();
        assert_eq!(discovery.finds().await, "moved.test:4443");
        discovery.invalidate(far).await;
        assert_eq!(discovery.finds().await, "again.test:4443");
        // With both out of reach it stays where it was.
        discovery.cache.clear();
        discovery.finds().await;
        there.gives(502, "");
        discovery.invalidate(far).await;
        assert_eq!(discovery.finds().await, "again.test:4443");
    }
}
