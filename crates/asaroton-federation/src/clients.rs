//! The HTTP clients for requests to other servers.
//!
//! The URL of a request holds the name that the certificate must be valid for, and that name is
//! all that the HTTP client knows when it looks for an address or for an open connection. A server
//! behind an SRV record is not where its name says. So each of those has a client of its own, which
//! goes to the target of the record whatever the URL says. The others share one, which goes to the
//! name in the URL. Neither knows an address or a connection of the other.

use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};

use hickory_resolver::{TokioResolver, net::NetError};
use parking_lot::Mutex;
use ruma::{OwnedServerName, ServerName};
use rustls::pki_types::{CertificateDer, pem::PemObject};

use crate::{
    Error, FederationConfig, Result,
    discovery::Resolved,
    once_more::once_more,
    outbound::{self, IpRange},
};

/// How many servers have a client of their own at the same time. One takes 5 KiB, and 25 KiB more
/// with an open connection.
const MAX_OWN: usize = 2000;
/// How long one that is not used is kept. Its connections are closed long before.
const OWN_TTL: Duration = Duration::from_hours(1);
/// How long a new connection waits for the name server when an address is known from before.
const DNS_PATIENCE: Duration = Duration::from_secs(2);

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Looks up addresses, and leaves out those that a request may not go to.
struct Addresses {
    dns: Arc<TokioResolver>,
    /// The ranges that may be reached although they are not public (tracker #144).
    allowed: Arc<[IpRange]>,
    /// Hosts of `insecure_http_servers` (lower case), which may be anywhere.
    exempt: HashSet<String>,
}

impl Addresses {
    async fn of(&self, host: &str, anywhere: bool) -> Result<Vec<IpAddr>, NetError> {
        let mut ips: Vec<IpAddr> = match outbound::literal_address(host) {
            Some(ip) => vec![ip],
            None => self.dns.lookup_ip(host).await?.iter().collect(),
        };
        ips.retain(|ip| anywhere || outbound::permitted(&self.allowed, *ip));
        Ok(ips)
    }
}

/// The target of an SRV record.
struct Target {
    host: String,
    anywhere: bool,
    /// Where it was the last time.
    known: Mutex<Vec<IpAddr>>,
}

impl Target {
    /// Its addresses. That the name server does not answer now does not mean that they changed.
    async fn addresses(&self, addresses: &Addresses) -> Vec<IpAddr> {
        let known = self.known.lock().clone();
        let asked = addresses.of(&self.host, self.anywhere);
        let found = if known.is_empty() {
            asked.await
        } else {
            match tokio::time::timeout(DNS_PATIENCE, asked).await {
                Ok(found) => found,
                Err(_) => return known,
            }
        };
        let found = match found {
            Ok(found) => found,
            Err(e) if e.is_no_records_found() => Vec::new(),
            Err(_) => return known,
        };
        self.known.lock().clone_from(&found);
        found
    }
}

/// The DNS hook of a client.
struct Hook {
    addresses: Arc<Addresses>,
    /// Where all its requests go. Without one, each goes to the name in its URL.
    target: Option<Arc<Target>>,
}

impl reqwest::dns::Resolve for Hook {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let addresses = Arc::clone(&self.addresses);
        let target = self.target.clone();
        Box::pin(async move {
            let ips = if let Some(target) = target {
                let ips = target.addresses(&addresses).await;
                if ips.is_empty() {
                    return Err(BoxError::from(no_address(&target.host)));
                }
                ips
            } else {
                let host = name.as_str().to_ascii_lowercase();
                let ips = addresses.of(&host, addresses.exempt.contains(&host)).await;
                let ips = ips.map_err(BoxError::from)?;
                if ips.is_empty() {
                    tracing::info!(%host, "not contacting a server at an internal address");
                    return Err(format!("{host} does not resolve to a public address").into());
                }
                ips
            };
            // The port is the one in the URL.
            let to = ips.into_iter().map(|ip| SocketAddr::new(ip, 0));
            Ok(Box::new(to) as reqwest::dns::Addrs)
        })
    }
}

fn no_address(target: &str) -> String {
    format!("no public address for {target}, the target of its SRV record")
}

/// The client of a server behind an SRV record.
struct Own {
    at: Resolved,
    http: reqwest::Client,
    used: Instant,
}

pub(crate) struct Clients {
    addresses: Arc<Addresses>,
    /// None when any certificate will do (tests only).
    tls: Option<rustls::ClientConfig>,
    shared: reqwest::Client,
    own: Mutex<HashMap<OwnedServerName, Own>>,
}

impl Clients {
    pub(crate) fn new(config: &FederationConfig, dns: Arc<TokioResolver>) -> Result<Self> {
        let exempt = config.insecure_http_servers.iter();
        let addresses = Arc::new(Addresses {
            dns,
            allowed: outbound::parse_ranges(&config.allowed_internal_ranges)?,
            exempt: exempt.map(|s| s.host().to_ascii_lowercase()).collect(),
        });
        let tls = tls_config(config)?;
        let shared = client(Arc::clone(&addresses), None, tls.as_ref())?;
        Ok(Self {
            addresses,
            tls,
            shared,
            own: Mutex::default(),
        })
    }

    /// The client that takes requests for a server to where it is: an error when that is nowhere
    /// that this server may go.
    pub(crate) async fn for_server(
        &self,
        server_name: &ServerName,
        at: &Resolved,
    ) -> Result<reqwest::Client> {
        // The HTTP client does not ask its hook for a literal address.
        if let Some(ip) = outbound::literal_address(&at.host)
            && !at.insecure
            && !outbound::permitted(&self.addresses.allowed, ip)
        {
            tracing::info!(server = %server_name, %ip, "not contacting a server at an internal address");
            return Err(Error::Discovery(
                server_name.to_owned(),
                format!("{ip} is not a public address"),
            ));
        }
        if at.host == at.tls_name {
            return Ok(self.shared.clone());
        }
        if let Some(own) = self.own.lock().get_mut(server_name)
            && own.at == *at
        {
            own.used = Instant::now();
            return Ok(own.http.clone());
        }
        let target = Arc::new(Target {
            host: at.host.clone(),
            anywhere: at.insecure,
            known: Mutex::default(),
        });
        if target.addresses(&self.addresses).await.is_empty() {
            return Err(Error::Discovery(
                server_name.to_owned(),
                no_address(&at.host),
            ));
        }
        let http = client(Arc::clone(&self.addresses), Some(target), self.tls.as_ref())?;
        let entry = Own {
            at: at.clone(),
            http: http.clone(),
            used: Instant::now(),
        };
        let mut own = self.own.lock();
        if own.len() >= MAX_OWN && !own.contains_key(server_name) {
            forget_longest_unused(&mut own);
        }
        own.insert(server_name.to_owned(), entry);
        Ok(http)
    }

    /// Forgets the clients that nobody has used for an hour.
    pub(crate) fn prune(&self) {
        (self.own.lock()).retain(|_, own| own.used.elapsed() < OWN_TTL);
    }
}

/// A quarter at once, so that not every new server makes us look through all of them. A request that
/// goes on has its client itself.
fn forget_longest_unused(own: &mut HashMap<OwnedServerName, Own>) {
    let mut used: Vec<Instant> = own.values().map(|own| own.used).collect();
    let (_, until, _) = used.select_nth_unstable(own.len() / 4);
    let until = *until;
    own.retain(|_, own| own.used > until);
}

fn client(
    addresses: Arc<Addresses>,
    target: Option<Arc<Target>>,
    tls: Option<&rustls::ClientConfig>,
) -> Result<reqwest::Client> {
    // HTTP/1.1 only: with HTTP/2 the explicit `Host` header (the delegated name, possibly
    // with a port) next to `:authority` makes some servers (Synapse's own HTTP/2 stack)
    // reset the stream with a protocol error.
    let builder = reqwest::Client::builder()
        .user_agent(concat!("asaroton/", env!("CARGO_PKG_VERSION")))
        .http1_only()
        .connect_timeout(Duration::from_secs(10))
        .pool_idle_timeout(Duration::from_secs(90))
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Hook { addresses, target });
    let builder = match tls {
        Some(tls) => builder.tls_backend_preconfigured(tls.clone()),
        None => builder.danger_accept_invalid_certs(true),
    };
    once_more(builder)
        .build()
        .map_err(|e| Error::Protocol(format!("http client: {e}")))
}

/// The TLS settings that the HTTP client would make by itself, but once for all clients: it
/// would read the certificates of the system for each of them.
fn tls_config(config: &FederationConfig) -> Result<Option<rustls::ClientConfig>> {
    if config.danger_accept_invalid_certs {
        return Ok(None);
    }
    let mut roots = Vec::new();
    for pem in &config.extra_ca_certs_pem {
        for cert in CertificateDer::pem_slice_iter(pem) {
            roots.push(cert.map_err(|e| Error::Protocol(format!("ca cert: {e}")))?);
        }
    }
    let wrong = |e: rustls::Error| Error::Protocol(format!("tls: {e}"));
    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
    let verifier =
        rustls_platform_verifier::Verifier::new_with_extra_roots(roots, Arc::clone(&provider))
            .map_err(wrong)?;
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(wrong)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Some(tls))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn behind_a_record(i: usize) -> (OwnedServerName, Resolved) {
        let name = format!("s{i}.test");
        let at = Resolved {
            // No name server is asked for this one.
            host: "127.0.0.1".to_owned(),
            port: 8448,
            host_header: name.clone(),
            tls_name: name.clone(),
            insecure: true,
        };
        (OwnedServerName::try_from(name).unwrap(), at)
    }

    fn clients() -> Clients {
        let dns = TokioResolver::builder_tokio().unwrap().build().unwrap();
        Clients::new(&FederationConfig::default(), Arc::new(dns)).unwrap()
    }

    #[tokio::test]
    async fn only_so_many_servers_have_a_client_of_their_own() {
        let clients = clients();
        let (first, at) = behind_a_record(0);
        for i in 0..MAX_OWN * 2 {
            let (server, there) = behind_a_record(i);
            clients.for_server(&server, &there).await.unwrap();
            // It is in use all the time.
            clients.for_server(&first, &at).await.unwrap();
            assert!(clients.own.lock().len() <= MAX_OWN);
        }
        let own = clients.own.lock();
        assert!(own.contains_key(&first));
        assert!(own.contains_key(&behind_a_record(MAX_OWN * 2 - 1).0));
        assert!(!own.contains_key(&behind_a_record(1).0));
        assert!(own.len() > MAX_OWN / 2);
    }

    #[tokio::test]
    async fn a_client_is_for_one_place() {
        let clients = clients();
        let (server, at) = behind_a_record(1);
        clients.for_server(&server, &at).await.unwrap();
        let moved = Resolved {
            host: "127.0.0.2".to_owned(),
            ..at
        };
        clients.for_server(&server, &moved).await.unwrap();
        assert_eq!(clients.own.lock()[&server].at, moved);
        // Without a record it has none.
        let (server, at) = behind_a_record(2);
        let direct = Resolved {
            host: at.tls_name.clone(),
            ..at
        };
        clients.for_server(&server, &direct).await.unwrap();
        assert_eq!(clients.own.lock().len(), 1);
    }
}
