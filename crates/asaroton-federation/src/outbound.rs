//! Fetching URLs that somebody else chose: URL previews, push gateways, and media a remote
//! server redirects us to.
//!
//! Such a URL may only lead to the public internet. Without that rule a user (or a page
//! they preview, or another homeserver) could make this server talk to services that listen
//! on its own host or network, and read their answers back. The check sits where the address
//! is known: literal addresses are checked in the URL, host names when they are resolved,
//! and every redirect is checked like the first request. An operator can exempt ranges, for
//! a push gateway on the local network for example, and close others.
//!
//! The host and its network can have public addresses as well. Of the host itself such a URL
//! reaches the web server, on the ports for that, and so it does of a neighbour with a public IPv4
//! address, which can be anybody's server at the same hosting provider. A neighbour with an IPv6
//! address can be a printer at home, which only the router keeps from the world: nothing is
//! reached there.
//!
//! Requests to other homeservers' federation endpoints do not come through here. They are held
//! to public addresses too ([`Rules::refusal`]), but a homeserver may well be a neighbour.

use std::{
    cell::Cell,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use tokio::time::Instant;

use crate::{Error, FederationConfig, Result};

const MAX_REDIRECTS: usize = 5;
const TIMEOUT: Duration = Duration::from_secs(15);
/// Where a web server listens for the world.
const WEB_PORTS: [u16; 2] = [80, 443];

tokio::task_local! {
    /// The port that the request of this task goes to now. The HTTP client tells its resolver
    /// the name alone.
    static PORT: Cell<u16>;
}

/// An address range in CIDR notation (`10.0.0.0/8`, `fd00::/8`), or a single address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IpRange {
    network: IpAddr,
    prefix: u32,
}

impl FromStr for IpRange {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        let (address, prefix) = match s.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (s, None),
        };
        let network: IpAddr = address
            .trim()
            .parse()
            .map_err(|_| format!("{s}: not an IP address or range"))?;
        let bits = if network.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix {
            Some(p) => p
                .trim()
                .parse::<u32>()
                .ok()
                .filter(|p| *p <= bits)
                .ok_or_else(|| format!("{s}: the prefix must be a number up to {bits}"))?,
            None => bits,
        };
        Ok(Self { network, prefix })
    }
}

impl IpRange {
    fn contains(&self, ip: IpAddr) -> bool {
        fn masked(value: u128, bits: u32, prefix: u32) -> u128 {
            if prefix == 0 {
                0
            } else {
                value >> (bits - prefix)
            }
        }
        match (self.network, plain(ip)) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                masked(u128::from(u32::from(net)), 32, self.prefix)
                    == masked(u128::from(u32::from(ip)), 32, self.prefix)
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                masked(u128::from(net), 128, self.prefix)
                    == masked(u128::from(ip), 128, self.prefix)
            }
            _ => false,
        }
    }
}

/// The address that a host name in a URL is, if it is one. The HTTP client takes more spellings
/// for an address than the usual one (`127.1`, `2130706433`, `0x7f.1`, a dot at the end), and
/// connects to it without a look in the DNS.
pub(crate) fn literal_address(host: &str) -> Option<IpAddr> {
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare.parse() {
        return Some(ip);
    }
    match url::Host::parse(host).ok()? {
        url::Host::Ipv4(ip) => Some(IpAddr::V4(ip)),
        url::Host::Ipv6(ip) => Some(IpAddr::V6(ip)),
        url::Host::Domain(_) => None,
    }
}

/// An IPv4 address written as IPv6 (`::ffff:10.0.0.1`) is that IPv4 address.
fn plain(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        IpAddr::V4(_) => ip,
    }
}

/// The IPv4 address that an IPv6 address carries, in the forms that lead there.
fn carried(ip: Ipv6Addr) -> Option<Ipv4Addr> {
    let s = ip.segments();
    let embedded = |hi: u16, lo: u16| Some(Ipv4Addr::from((u32::from(hi) << 16) | u32::from(lo)));
    if s[..6].iter().all(|x| *x == 0) && !ip.is_unspecified() && !ip.is_loopback() {
        return embedded(s[6], s[7]); // IPv4-compatible (deprecated)
    }
    if s[0] == 0x0064 && s[1] == 0xff9b && s[2..6].iter().all(|x| *x == 0) {
        return embedded(s[6], s[7]); // NAT64
    }
    if s[..4].iter().all(|x| *x == 0) && s[4] == 0xffff && s[5] == 0 {
        return embedded(s[6], s[7]); // IPv4-translated (SIIT)
    }
    if s[0] == 0x2002 {
        return embedded(s[1], s[2]); // 6to4
    }
    None
}

/// The address where what is sent to `ip` arrives.
fn destination(ip: IpAddr) -> IpAddr {
    match plain(ip) {
        IpAddr::V6(v6) => carried(v6).map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 @ IpAddr::V4(_) => v4,
    }
}

/// Whether an address is on the public internet.
fn is_public(ip: IpAddr) -> bool {
    match plain(ip) {
        IpAddr::V4(v4) => public_v4(v4),
        IpAddr::V6(v6) => public_v6(v6),
    }
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    let internal = a == 0                                   // "this network"
        || a == 10                                          // private
        || (a == 100 && (64..128).contains(&b))             // carrier-grade NAT
        || a == 127                                         // loopback
        || (a == 169 && b == 254)                           // link-local, cloud metadata
        || (a == 172 && (16..32).contains(&b))              // private
        || (a == 192 && b == 0 && (c == 0 || c == 2))       // protocol assignments, documentation
        || (a == 192 && b == 168)                           // private
        || (a == 198 && (18..20).contains(&b))              // benchmarking
        || (a == 198 && b == 51 && c == 100)                // documentation
        || (a == 203 && b == 0 && c == 113)                 // documentation
        || a >= 224; // multicast, reserved, broadcast
    !internal
}

fn public_v6(ip: Ipv6Addr) -> bool {
    let s = ip.segments();
    if let Some(v4) = carried(ip) {
        return public_v4(v4);
    }
    let internal = ip.is_unspecified()
        || ip.is_loopback()
        || (s[0] & 0xfe00) == 0xfc00                        // unique local
        || (s[0] & 0xffc0) == 0xfe80                        // link-local
        || (s[0] & 0xff00) == 0xff00                        // multicast
        || (s[0] & 0xffc0) == 0xfec0                        // site-local (deprecated)
        || (s[0] == 0x0064 && s[1] == 0xff9b && s[2] == 1)  // local-use NAT64, any network behind it
        || (s[0] == 0x0100 && s[1..4].iter().all(|x| *x == 0)) // discard-only
        // IETF protocol assignments (Teredo, which reaches any IPv4 address through relays,
        // benchmarking, ORCHID), and documentation (tracker #154).
        || (s[0] == 0x2001 && s[1] < 0x0200)
        || (s[0] == 0x2001 && s[1] == 0x0db8);
    !internal
}

/// The addresses of this host's interfaces, each with the length of its network's prefix. Read
/// each time, as they can change while the server runs.
fn interfaces() -> Vec<IpRange> {
    static UNREADABLE: std::sync::Once = std::sync::Once::new();
    let found = match nix::ifaddrs::getifaddrs() {
        Ok(found) => found,
        Err(error) => {
            UNREADABLE.call_once(|| {
                tracing::warn!(%error, "the network interfaces of this host cannot be read: URL previews, push gateways and media redirects are not kept from its own public addresses and networks (federation.denied_ranges can name them)");
            });
            return Vec::new();
        }
    };
    let address = |of: Option<nix::sys::socket::SockaddrStorage>| {
        let of = of?;
        let v4 = of.as_sockaddr_in().map(|v4| IpAddr::V4(v4.ip()));
        v4.or_else(|| of.as_sockaddr_in6().map(|v6| IpAddr::V6(v6.ip())))
    };
    let found = found
        .filter_map(|interface| {
            let network = address(interface.address)?;
            let prefix = match address(interface.netmask) {
                Some(IpAddr::V4(mask)) => u32::from(mask).leading_ones(),
                Some(IpAddr::V6(mask)) => u128::from(mask).leading_ones(),
                None => 0,
            };
            // Without a prefix it says nothing about its neighbours.
            let whole = if network.is_ipv4() { 32 } else { 128 };
            let prefix = if prefix == 0 { whole } else { prefix };
            Some(IpRange { network, prefix })
        })
        .collect();
    // There is none without IPv6, and on another system than Linux.
    let routes = std::fs::read_to_string("/proc/self/net/ipv6_route").unwrap_or_default();
    on_their_links(found, &routes)
}

/// Gives each IPv6 address the network that it is in by the routes, if that is larger. `DHCPv6`
/// hands out a single address, and who else is on the link is said by the router apart from it.
/// `routes` is what Linux has in `/proc/net/ipv6_route`.
fn on_their_links(mut addresses: Vec<IpRange>, routes: &str) -> Vec<IpRange> {
    const UP: u32 = 0x1;
    const GATEWAY: u32 = 0x2;
    const REJECT: u32 = 0x200;
    /// The size of a link's network. A larger one is no link: so a tunnel gets all there is.
    const LINK: u32 = 64;
    let links = routes.lines().filter_map(|route| {
        let mut fields = route.split_ascii_whitespace();
        let network = u128::from_str_radix(fields.next()?, 16).ok()?;
        let prefix = u32::from_str_radix(fields.next()?, 16).ok()?;
        let flags = u32::from_str_radix(fields.nth(6)?, 16).ok()?;
        let on_link = flags & (UP | GATEWAY | REJECT) == UP && prefix >= LINK;
        on_link.then(|| IpRange {
            network: IpAddr::V6(network.into()),
            prefix,
        })
    });
    for link in links {
        for own in &mut addresses {
            if link.contains(own.network) {
                own.prefix = own.prefix.min(link.prefix);
            }
        }
    }
    addresses
}

/// Whose web servers a URL may lead to among the public IPv6 addresses near this server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Near {
    /// Its own: what is there is for the world.
    Own,
    /// Those of its neighbours as well, where another homeserver can be.
    Neighbours,
}

/// Which addresses requests may go to.
#[derive(Debug)]
pub(crate) struct Rules {
    /// Ranges that may be reached although they are not public, or are near (tracker #144).
    allowed: Vec<IpRange>,
    /// Ranges that may not be reached in any case.
    denied: Vec<IpRange>,
    /// [`interfaces`], but for tests.
    interfaces: fn() -> Vec<IpRange>,
}

impl Rules {
    pub(crate) fn new(config: &FederationConfig) -> Result<Arc<Self>> {
        let parse = |setting: &str, ranges: &[String]| {
            let ranges = ranges.iter().map(|range| range.parse());
            let ranges = ranges.collect::<std::result::Result<Vec<IpRange>, String>>();
            ranges.map_err(|e| Error::Protocol(format!("{setting}: {e}")))
        };
        Ok(Arc::new(Self {
            allowed: parse("allowed_internal_ranges", &config.allowed_internal_ranges)?,
            denied: parse("denied_ranges", &config.denied_ranges)?,
            interfaces,
        }))
    }

    fn allows(&self, ip: IpAddr) -> bool {
        self.allowed.iter().any(|range| range.contains(ip))
    }

    /// Why no request may go to `ip`, if so.
    pub(crate) fn refusal(&self, ip: IpAddr) -> Option<String> {
        let to = destination(ip);
        if (self.denied.iter()).any(|range| range.contains(ip) || range.contains(to)) {
            return Some(format!("{ip} is in the denied ranges"));
        }
        (!is_public(ip) && !self.allows(ip)).then(|| format!("{ip} is not a public address"))
    }

    /// Why a URL that somebody else chose may not lead to this port of `ip`, if so.
    /// `interfaces` are those of this host.
    fn refusal_at(
        &self,
        near: Near,
        interfaces: &[IpRange],
        ip: IpAddr,
        port: Option<u16>,
    ) -> Option<String> {
        let refused = self.refusal(ip);
        if refused.is_some() || self.allows(ip) {
            return refused;
        }
        let to = destination(ip);
        let whose = if interfaces.iter().any(|own| plain(own.network) == to) {
            "is an address of this server"
        } else if !interfaces.iter().any(|own| own.contains(to)) {
            return None;
        } else if to.is_ipv4() || near == Near::Neighbours {
            "is on a network of this server"
        } else {
            return Some(format!("{ip} is on a network of this server"));
        };
        let web = port.is_some_and(|port| WEB_PORTS.contains(&port));
        (!web).then(|| format!("{ip} {whose}, where only ports 80 and 443 may be reached"))
    }

    /// Why a URL may not be fetched, if so. A host name passes here; its addresses are checked
    /// when it is resolved.
    fn refusal_of(&self, near: Near, url: &reqwest::Url) -> Option<String> {
        if !matches!(url.scheme(), "http" | "https") {
            return Some("only http and https URLs can be fetched".to_owned());
        }
        let ip = match url.host()? {
            url::Host::Ipv4(ip) => IpAddr::V4(ip),
            url::Host::Ipv6(ip) => IpAddr::V6(ip),
            url::Host::Domain(_) => return None,
        };
        self.refusal_at(near, &(self.interfaces)(), ip, url.port_or_known_default())
    }
}

/// Why a request was not made: it leads somewhere it may not go.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct NotPermitted(String);

/// Whether a request failed because it may not go where it leads, and why.
pub(crate) fn not_permitted(error: &reqwest::Error) -> Option<&str> {
    let mut source = std::error::Error::source(error);
    while let Some(error) = source {
        if let Some(NotPermitted(why)) = error.downcast_ref() {
            return Some(why);
        }
        source = error.source();
    }
    None
}

/// The addresses of `host` where a request may go. That there are none at all is no refusal: they
/// can come back.
fn usable(
    host: &str,
    found: impl Iterator<Item = IpAddr>,
    refusal: impl Fn(IpAddr) -> Option<String>,
) -> std::result::Result<Vec<SocketAddr>, Box<dyn std::error::Error + Send + Sync>> {
    let mut refused = None;
    let mut usable = Vec::new();
    for ip in found {
        match refusal(ip) {
            Some(why) => refused = Some(why),
            None => usable.push(SocketAddr::new(ip, 0)),
        }
    }
    match refused {
        _ if !usable.is_empty() => Ok(usable),
        Some(why) => Err(NotPermitted(format!("{host} cannot be reached: {why}")).into()),
        None => Err(format!("{host} has no address").into()),
    }
}

/// Resolves host names, leaving out the addresses a fetch may not go to.
struct PublicResolver {
    inner: Arc<hickory_resolver::TokioResolver>,
    rules: Arc<Rules>,
    near: Near,
}

impl reqwest::dns::Resolve for PublicResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let inner = Arc::clone(&self.inner);
        let (rules, near) = (Arc::clone(&self.rules), self.near);
        // Unknown for a request that was not made with `send`: then it is no web server's.
        let port = PORT.try_with(Cell::get).ok();
        Box::pin(async move {
            let host = name.as_str().to_owned();
            let found = inner
                .lookup_ip(host.as_str())
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;
            let interfaces = (rules.interfaces)();
            let refusal = |ip| rules.refusal_at(near, &interfaces, ip, port);
            let usable = usable(&host, found.iter(), refusal)?;
            Ok(Box::new(usable.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// The HTTP client for URLs that somebody else chose.
#[derive(Clone)]
pub struct Outbound {
    client: reqwest::Client,
    rules: Arc<Rules>,
}

impl std::fmt::Debug for Outbound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Outbound")
    }
}

/// A client builder that goes only to permitted addresses: host names are resolved to those
/// only, and a redirect is followed (at most five) only where the first request could go. A
/// URL with a literal address has to be checked by the caller ([`Outbound::parse`] does). Its
/// requests are made with [`send`].
pub(crate) fn guarded(
    builder: reqwest::ClientBuilder,
    rules: &Arc<Rules>,
    near: Near,
) -> Result<reqwest::ClientBuilder> {
    let resolver = hickory_resolver::TokioResolver::builder_tokio()
        .map_err(|e| Error::Protocol(format!("dns resolver: {e}")))?
        .build()
        .map_err(|e| Error::Protocol(format!("dns resolver: {e}")))?;
    let hop_rules = Arc::clone(rules);
    Ok(builder
        // A proxy from the environment would be handed the URL without these checks.
        .no_proxy()
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() >= MAX_REDIRECTS {
                return attempt.error("too many redirects");
            }
            if let Some(why) = hop_rules.refusal_of(near, attempt.url()) {
                return attempt.error(NotPermitted(why));
            }
            let port = attempt.url().port_or_known_default().unwrap_or_default();
            let _ = PORT.try_with(|now| now.set(port));
            attempt.follow()
        }))
        .dns_resolver(Arc::new(PublicResolver {
            inner: Arc::new(resolver),
            rules: Arc::clone(rules),
            near,
        })))
}

/// Makes a request of a [`guarded`] client, which hears from it what port each hop goes to.
pub(crate) async fn send(request: reqwest::RequestBuilder) -> reqwest::Result<reqwest::Response> {
    let (client, request) = request.build_split();
    let request = request?;
    let port = request.url().port_or_known_default().unwrap_or_default();
    PORT.scope(Cell::new(port), client.execute(request)).await
}

impl Outbound {
    pub fn new(config: &FederationConfig) -> Result<Self> {
        let rules = Rules::new(config)?;
        let client = guarded(
            reqwest::Client::builder()
                .user_agent(concat!("asaroton/", env!("CARGO_PKG_VERSION")))
                .timeout(TIMEOUT)
                .connect_timeout(Duration::from_secs(10)),
            &rules,
            Near::Own,
        )?
        .build()
        .map_err(|e| Error::Protocol(format!("http client: {e}")))?;
        Ok(Self { client, rules })
    }

    /// Parse a URL and refuse it when it plainly leads somewhere it may not.
    pub fn parse(&self, url: &str) -> Result<reqwest::Url> {
        let parsed = reqwest::Url::parse(url).map_err(|_| Error::Protocol("invalid URL".into()))?;
        match self.rules.refusal_of(Near::Own, &parsed) {
            Some(why) => Err(Error::Protocol(why)),
            None => Ok(parsed),
        }
    }

    /// A request to a URL that passed [`Self::parse`], to be made with [`send`]. Its host name,
    /// and every redirect, is checked on the way.
    pub fn request(&self, method: reqwest::Method, url: reqwest::Url) -> reqwest::RequestBuilder {
        self.client.request(method, url)
    }

    /// Fetch media from the URL a homeserver redirected us to (typically its CDN): a plain
    /// `GET` without our signature, bounded in time and size. Returns the bytes and the
    /// content type.
    pub(crate) async fn media_location(
        &self,
        origin: &ruma::ServerName,
        url: &str,
        max_body: usize,
        patience: crate::client::Patience,
    ) -> Result<(Vec<u8>, String)> {
        let parsed = self
            .parse(url)
            .map_err(|e| Error::Protocol(format!("{origin}: unusable media location: {e}")))?;
        let quiet = patience.quiet.map(|quiet| Instant::now() + quiet);
        let asked = self
            .request(reqwest::Method::GET, parsed)
            .timeout(patience.whole);
        let resp = crate::client::unless_quiet(origin, quiet, send(asked)).await?;
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_owned();
        let bytes = crate::client::read_body(origin, resp, Some(max_body), patience.quiet).await?;
        if !status.is_success() {
            return Err(Error::Protocol(format!(
                "{origin}: media location answered {status}"
            )));
        }
        Ok((bytes.to_vec(), content_type))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap_or_else(|e| panic!("{s}: {e}"))
    }

    fn ranges(list: &[&str]) -> Vec<IpRange> {
        list.iter()
            .map(|s| s.parse().unwrap_or_else(|e| panic!("{e}")))
            .collect()
    }

    #[test]
    fn internal_addresses_are_not_public() {
        for internal in [
            "0.0.0.0",
            "10.1.2.3",
            "100.64.0.1",
            "100.127.255.255",
            "127.0.0.1",
            "127.8.8.8",
            "169.254.169.254",
            "172.16.0.1",
            "172.31.255.255",
            "192.0.0.8",
            "192.0.2.1",
            "192.168.2.4",
            "198.18.0.1",
            "198.51.100.7",
            "203.0.113.9",
            "224.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:127.0.0.1",
            "::ffff:192.168.2.4",
            "::10.0.0.1",
            "64:ff9b::7f00:1",
            "2002:c0a8:0204::1",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "ff02::1",
            "2001:db8::1",
            "64:ff9b:1::7f00:1",
            "64:ff9b:1::808:808",
            "2001:0:4136:e378:8000:63bf:3fff:fdd2",
            "2001:2::1",
            "fec0::1",
            "100::1",
            "::ffff:0:7f00:1",
            "::ffff:0:a00:1",
        ] {
            assert!(!is_public(ip(internal)), "{internal}");
        }
        for public in [
            "1.1.1.1",
            "62.131.54.100",
            "100.63.255.255",
            "100.128.0.1",
            "172.15.0.1",
            "172.32.0.1",
            "192.0.1.1",
            "198.17.0.1",
            "198.20.0.1",
            "223.255.255.254",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
            "2002:0808:0808::1",
            "2a00:1450:400e::200e",
            "2001:4860:4860::8888",
            "2001:200::1",
            "::ffff:0:808:808",
        ] {
            assert!(is_public(ip(public)), "{public}");
        }
    }

    #[test]
    fn every_spelling_of_an_address_is_one() {
        for local in [
            "127.0.0.1",
            "127.1",
            "2130706433",
            "0x7f000001",
            "0x7f.1",
            "0177.0.0.1",
            "127.0.0.1.",
            "[::ffff:127.0.0.1]",
        ] {
            let found = literal_address(local).map(plain);
            assert_eq!(found, Some(ip("127.0.0.1")), "{local}");
        }
        for name in ["example.org", "localhost", "1.example.org", "127.0.0.1.nl"] {
            assert_eq!(literal_address(name), None, "{name}");
        }
    }

    #[test]
    fn ranges_parse_and_match() {
        let private: IpRange = "192.168.2.0/24".parse().unwrap_or_else(|e| panic!("{e}"));
        assert!(private.contains(ip("192.168.2.4")));
        assert!(private.contains(ip("::ffff:192.168.2.4")));
        assert!(!private.contains(ip("192.168.3.4")));
        assert!(!private.contains(ip("fd00::1")));
        let single: IpRange = "127.0.0.2".parse().unwrap_or_else(|e| panic!("{e}"));
        assert!(single.contains(ip("127.0.0.2")));
        assert!(!single.contains(ip("127.0.0.1")));
        let v6: IpRange = "fd00::/8".parse().unwrap_or_else(|e| panic!("{e}"));
        assert!(v6.contains(ip("fd12:3456::1")));
        assert!(!v6.contains(ip("fe80::1")));
        assert!(!v6.contains(ip("10.0.0.1")));
        let all: IpRange = "0.0.0.0/0".parse().unwrap_or_else(|e| panic!("{e}"));
        assert!(all.contains(ip("10.0.0.1")) && all.contains(ip("8.8.8.8")));
        let all6: IpRange = "::/0".parse().unwrap_or_else(|e| panic!("{e}"));
        assert!(all6.contains(ip("::1")) && !all6.contains(ip("127.0.0.1")));
        for bad in [
            "",
            "10.0.0.0/33",
            "fd00::/129",
            "example.org",
            "10.0.0.0/x",
            "10.0.0/8",
        ] {
            assert!(bad.parse::<IpRange>().is_err(), "{bad}");
        }
    }

    /// A host with a public address in each family, one in a private network, and loopback.
    fn a_host() -> Vec<IpRange> {
        ranges(&[
            "127.0.0.1/8",
            "93.184.216.34/24",
            "192.168.2.4/24",
            "2a00:1450:400e:1::25/64",
            "::1",
        ])
    }

    fn rules(allowed: &[&str], denied: &[&str]) -> Arc<Rules> {
        Arc::new(Rules {
            allowed: ranges(allowed),
            denied: ranges(denied),
            interfaces: a_host,
        })
    }

    fn url(s: &str) -> reqwest::Url {
        reqwest::Url::parse(s).unwrap_or_else(|e| panic!("{s}: {e}"))
    }

    fn refusal(rules: &Rules, url: &reqwest::Url) -> Option<String> {
        rules.refusal_of(Near::Own, url)
    }

    #[test]
    fn urls_with_literal_internal_addresses_are_refused() {
        let none = rules(&[], &[]);
        for bad in [
            "http://127.0.0.1:8018/_matrix/client/versions",
            "http://[::1]/",
            "http://[::ffff:10.0.0.1]/",
            "https://192.168.2.4/",
            "http://169.254.169.254/latest/meta-data/",
            // Other spellings of 127.0.0.1.
            "http://2130706433/",
            "http://0x7f000001/",
            "http://0177.0.0.1/",
            "http://127.1/",
            "ftp://example.org/",
            "file:///etc/passwd",
        ] {
            assert!(refusal(&none, &url(bad)).is_some(), "{bad}");
        }
        for good in [
            "https://example.org/page",
            "http://93.184.215.14/",
            "https://[2a00:1450:400e::200e]/",
        ] {
            assert_eq!(refusal(&none, &url(good)), None, "{good}");
        }
        // Host names pass here and are judged by what they resolve to.
        assert_eq!(refusal(&none, &url("http://localhost:8000/")), None);
        // An operator's exemption.
        let lan = rules(&["192.168.2.0/24", "127.0.0.2"], &[]);
        assert_eq!(
            refusal(&lan, &url("http://192.168.2.4:5000/_matrix/push/v1/notify")),
            None
        );
        assert_eq!(refusal(&lan, &url("http://127.0.0.2/")), None);
        assert!(refusal(&lan, &url("http://127.0.0.1/")).is_some());
        assert_eq!(lan.refusal(ip("192.168.2.9")), None);
        assert!(lan.refusal(ip("192.168.3.9")).is_some());
    }

    #[test]
    fn of_the_host_itself_the_web_server_is_reached() {
        let none = rules(&[], &[]);
        for web in [
            "http://93.184.216.34/",
            "https://93.184.216.34/page",
            "https://[2a00:1450:400e:1::25]/",
            "http://[2a00:1450:400e:1::25]:443/",
        ] {
            assert_eq!(refusal(&none, &url(web)), None, "{web}");
        }
        for other in [
            "http://93.184.216.34:8008/",
            "https://93.184.216.34:8448/",
            "http://93.184.216.34:22/",
            "http://[2a00:1450:400e:1::25]:8080/",
            // The same address, by way of IPv6.
            "http://[::ffff:93.184.216.34]:8008/",
            "http://[64:ff9b::93.184.216.34]:8008/",
            "http://[2002:5db8:d822::1]:8008/",
        ] {
            assert!(refusal(&none, &url(other)).is_some(), "{other}");
        }
    }

    #[test]
    fn of_a_neighbour_the_web_server_is_reached_over_ipv4() {
        let none = rules(&[], &[]);
        for neighbour in ["93.184.216.99", "[2a00:1450:400e:1::99]"] {
            for (port, web) in [(80, true), (443, true), (8008, false)] {
                let to = url(&format!("http://{neighbour}:{port}/"));
                let open = web && !neighbour.starts_with('[');
                assert_eq!(refusal(&none, &to).is_none(), open, "{to}");
                // A redirect of a .well-known.
                let refused = none.refusal_of(Near::Neighbours, &to);
                assert_eq!(refused.is_none(), web, "{to}: {refused:?}");
            }
            // The connection to another homeserver, on any port.
            let to = literal_address(neighbour).unwrap_or_else(|| panic!("{neighbour}"));
            assert_eq!(none.refusal(to), None);
        }
        assert_eq!(refusal(&none, &url("http://93.184.217.1:8008/")), None);
    }

    #[test]
    fn a_single_address_is_on_the_network_that_the_routes_say() {
        const NO_HOP: &str = "00000000000000000000000000000000";
        let route = |to: &str, prefix: &str, hop: &str, flags: &str| {
            format!("{to} {prefix} {NO_HOP} 00 {hop} 00000400 00000001 00000000 {flags}     eth0\n")
        };
        let own = "2a001450400e00010000000000000025";
        let alone = route(own, "80", NO_HOP, "00000001");
        let there = |routes: String| {
            let found = on_their_links(ranges(&["2a00:1450:400e:1::25/128", "::1"]), &routes);
            found.iter().map(|own| own.prefix).collect::<Vec<_>>()
        };
        // What a router says of its link, beside the address that it gave out.
        let link = |flags, hop| route("2a001450400e00010000000000000000", "40", hop, flags);
        assert_eq!(there(alone.clone() + &link("00000001", NO_HOP)), [64, 128]);
        for elsewhere in [
            String::new(),
            "nonsense\n".to_owned(),
            alone,
            // By way of a router, and closed.
            link("00000003", "fe800000000000000000000000000001"),
            link("00200200", NO_HOP),
            // Another network, and all of the internet into a tunnel.
            route("2a001450400e00020000000000000000", "40", NO_HOP, "00000001"),
            route("20000000000000000000000000000000", "03", NO_HOP, "00000001"),
        ] {
            assert_eq!(there(elsewhere.clone()), [128, 128], "{elsewhere}");
        }
    }

    #[test]
    fn the_settings_decide_about_what_is_near() {
        let some = rules(&["93.184.216.34", "2a00:1450:400e:1::/64"], &[]);
        assert_eq!(refusal(&some, &url("http://93.184.216.34:8008/")), None);
        assert_eq!(
            refusal(&some, &url("http://[2a00:1450:400e:1::99]:8008/")),
            None
        );
        assert!(refusal(&some, &url("http://93.184.216.99:8008/")).is_some());

        let but = rules(&["192.168.2.0/24"], &["192.168.2.1", "198.41.0.0/24"]);
        assert_eq!(but.refusal(ip("192.168.2.9")), None);
        for closed in ["192.168.2.1", "198.41.0.4", "64:ff9b::198.41.0.4"] {
            assert!(but.refusal(ip(closed)).is_some(), "{closed}");
        }
        assert!(refusal(&but, &url("https://198.41.0.4/")).is_some());
    }

    #[test]
    fn this_host_has_interfaces() {
        let found = interfaces();
        let loopback = found.iter().find(|own| own.network.is_loopback());
        assert!(loopback.is_some_and(|own| own.prefix > 0), "{found:?}");
    }

    /// Every name is here. Notes for what port each was asked.
    #[derive(Default)]
    struct Asked(parking_lot::Mutex<Vec<(String, Option<u16>)>>);

    impl reqwest::dns::Resolve for Asked {
        fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
            let asked = (name.as_str().to_owned(), PORT.try_with(Cell::get).ok());
            self.0.lock().push(asked);
            let here = SocketAddr::from(([127, 0, 0, 1], 0));
            Box::pin(async move { Ok(Box::new(std::iter::once(here)) as reqwest::dns::Addrs) })
        }
    }

    /// Answers every request with a redirect there, or with an empty page.
    async fn page(to: Option<String>) -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let _ = stream.read(&mut [0; 2048]).await;
                let head = match &to {
                    Some(to) => format!("302 Found\r\nlocation: {to}"),
                    None => "200 OK".to_owned(),
                };
                let answer =
                    format!("HTTP/1.1 {head}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                let _ = stream.write_all(answer.as_bytes()).await;
            }
        });
        port
    }

    #[tokio::test]
    async fn a_name_leads_where_its_addresses_may() {
        use hickory_resolver::{Hosts, TokioResolver, config::ResolverConfig};
        use reqwest::dns::Resolve;
        let mut hosts = Hosts::default();
        let names = "93.184.216.34 own.test both.test\n2a00:1450:400e:1::25 own.test\n\
             93.184.216.99 next.test\n2a00:1450:400e:1::99 next.test nextv6.test\n\
             2a00:1450:400e::200e both.test\n";
        hosts.read_hosts_conf(names.as_bytes()).unwrap();
        let nobody = ResolverConfig::from_parts(None, Vec::new(), Vec::new());
        let runtime = hickory_resolver::net::runtime::TokioRuntimeProvider::default();
        let mut dns = TokioResolver::builder_with_config(nobody, runtime)
            .build()
            .unwrap();
        dns.set_hosts(Arc::new(hosts));
        let resolver = PublicResolver {
            inner: Arc::new(dns),
            rules: rules(&[], &[]),
            near: Near::Own,
        };
        let found = async |name: &str, port: Option<u16>| {
            let name = || name.parse().unwrap();
            let found = match port {
                Some(port) => {
                    let asked = async { resolver.resolve(name()).await };
                    PORT.scope(Cell::new(port), asked).await
                }
                None => resolver.resolve(name()).await,
            };
            found.map_or(0, Iterator::count)
        };
        assert_eq!(found("own.test", Some(443)).await, 2);
        assert_eq!(found("own.test", Some(8008)).await, 0);
        assert_eq!(found("own.test", None).await, 0);
        // The neighbour is reached over IPv4 alone.
        assert_eq!(found("next.test", Some(443)).await, 1);
        assert_eq!(found("next.test", Some(8008)).await, 0);
        assert_eq!(found("nextv6.test", Some(443)).await, 0);
        assert_eq!(found("both.test", Some(8008)).await, 1);
    }

    #[test]
    fn a_name_without_addresses_is_unreachable_and_not_refused() {
        let why = |found: &[&str]| {
            let found = found.iter().map(|s| ip(s));
            let error = usable("some.test", found, |ip| Some(ip.to_string())).unwrap_err();
            error.downcast::<NotPermitted>().is_ok()
        };
        assert!(why(&["10.0.0.1"]));
        assert!(!why(&[]));
    }

    #[tokio::test]
    async fn the_resolver_hears_the_port_of_each_hop() {
        let last = page(None).await;
        let first = page(Some(format!("http://last.test:{last}/"))).await;
        let asked = Arc::new(Asked::default());
        let client = guarded(reqwest::Client::builder(), &rules(&[], &[]), Near::Own).unwrap();
        let client = client.dns_resolver(Arc::clone(&asked)).build().unwrap();
        let answer = send(client.get(format!("http://first.test:{first}/"))).await;
        assert_eq!(answer.unwrap().status(), 200);
        let hops = [
            ("first.test".to_owned(), Some(first)),
            ("last.test".to_owned(), Some(last)),
        ];
        assert_eq!(*asked.0.lock(), hops);
    }

    #[tokio::test]
    async fn a_refused_redirect_says_why() {
        for (to, why) in [
            ("http://93.184.216.34:8008/", "only ports 80 and 443"),
            ("http://93.184.216.99:8008/", "only ports 80 and 443"),
            (
                "http://[2a00:1450:400e:1::99]/",
                "is on a network of this server",
            ),
            ("http://127.0.0.1/", "is not a public address"),
        ] {
            let first = page(Some(to.to_owned())).await;
            let client = guarded(reqwest::Client::builder(), &rules(&[], &[]), Near::Own).unwrap();
            let client = client.dns_resolver(Arc::new(Asked::default()));
            let client = client.build().unwrap();
            let refused = send(client.get(format!("http://first.test:{first}/"))).await;
            let refused = refused.unwrap_err();
            let said = not_permitted(&refused).unwrap_or_default();
            assert!(said.contains(why), "{to}: {refused:?}");
        }
    }

    #[test]
    fn a_bad_range_is_a_configuration_error() {
        let bad = vec!["10.0.0.0/8".to_owned(), "nonsense".to_owned()];
        let allowed = FederationConfig {
            allowed_internal_ranges: bad.clone(),
            ..Default::default()
        };
        let denied = FederationConfig {
            denied_ranges: bad,
            ..Default::default()
        };
        assert!(Outbound::new(&allowed).is_err() && Outbound::new(&denied).is_err());
    }
}
