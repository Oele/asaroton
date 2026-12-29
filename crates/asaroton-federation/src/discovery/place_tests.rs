//! Requests to servers that share a name, but not a place, against real listeners and a name
//! server of these tests: each goes to its own (tracker #692).

use std::{
    collections::HashMap,
    net::Ipv4Addr,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
};

use hickory_resolver::{
    config::{NameServerConfig, ResolverConfig},
    net::runtime::TokioRuntimeProvider,
    proto::{
        op::{Message, OpCode, ResponseCode},
        rr::{
            Name, RData, Record,
            rdata::{A, SRV},
        },
    },
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
};

use super::*;
use crate::client::FederationClient;

/// A self-signed certificate for the made-up name `delegated.test` and its key, generated
/// for these tests. Nothing trusts it except the clients that they build.
const CERT: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIBpTCCAUugAwIBAgIUDCSRrxrAYv6ZLX3K8gcWNAlBML4wCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOZGVsZWdhdGVkLnRlc3QwIBcNMjYxMTA2MTQzODU3WhgPMjEy
NjEwMTMxNDM4NTdaMBkxFzAVBgNVBAMMDmRlbGVnYXRlZC50ZXN0MFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAEVwDPssK5aOXnNxHOlkl+PazgEWXIJUY/yQxqRrOp
viMKtOY+BUS6wXu+yzOIYPFbc5PVVj/Tye8XGSoZ123nxqNvMG0wDAYDVR0TAQH/
BAIwADAZBgNVHREEEjAQgg5kZWxlZ2F0ZWQudGVzdDAOBgNVHQ8BAf8EBAMCB4Aw
EwYDVR0lBAwwCgYIKwYBBQUHAwEwHQYDVR0OBBYEFCJZoOZIEf0zlTEICdzNWWgi
FcR7MAoGCCqGSM49BAMCA0gAMEUCIQCSvau+oNqaisG8TPBLFOvl6Sq7+Lgs+JpO
VaQE6p2jjwIgDOMR+3YgMIXs++5B7mcm8VLqX2ak78imznn8fByzmVg=
-----END CERTIFICATE-----
";
const KEY: &[u8] = b"\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgjQtZJo7fmXku0kpt
//hCOsgVNou59FK5Itqlb6jjuXShRANCAARXAM+ywrlo5ec3Ec6WSX49rOARZcgl
Rj/JDGpGs6m+Iwq05j4FRLrBe77LM4hg8Vtzk9VWP9PJ7xcZKhnXbefG
-----END PRIVATE KEY-----
";

/// What the name server of a test does with a question.
const ANSWER: u8 = 0;
const FAIL: u8 = 1;
const STAY_SILENT: u8 = 2;

/// A name server. A name that it does not have does not exist.
#[derive(Default)]
struct Names {
    a: Mutex<HashMap<String, Ipv4Addr>>,
    srv: Mutex<HashMap<String, (String, u16)>>,
    does: AtomicU8,
}

impl Names {
    fn is_at(&self, name: &str, ip: [u8; 4]) {
        (self.a.lock().unwrap()).insert(name.to_owned(), Ipv4Addr::from(ip));
    }

    fn has_srv(&self, name: &str, target: &str, port: u16) {
        (self.srv.lock().unwrap()).insert(
            format!("_matrix-fed._tcp.{name}"),
            (target.to_owned(), port),
        );
    }

    fn answer(&self, question: &[u8]) -> Option<Vec<u8>> {
        let question = Message::from_vec(question).unwrap();
        let query = question.queries[0].clone();
        let name = query.name().to_ascii().to_ascii_lowercase();
        let name = name.trim_end_matches('.');
        let found = match query.query_type() {
            RecordType::A => (self.a.lock().unwrap().get(name)).map(|ip| RData::A(A(*ip))),
            RecordType::SRV => self.srv.lock().unwrap().get(name).map(|(target, port)| {
                let target = Name::from_ascii(format!("{target}.")).unwrap();
                RData::SRV(SRV::new(1, 1, *port, target))
            }),
            _ => None,
        };
        let mut answer = Message::response(question.metadata.id, OpCode::Query);
        answer.metadata.response_code = match (self.does.load(Ordering::Relaxed), &found) {
            (STAY_SILENT, _) => return None,
            (FAIL, _) => ResponseCode::ServFail,
            (_, None) => ResponseCode::NXDomain,
            (_, Some(_)) => ResponseCode::NoError,
        };
        if self.does.load(Ordering::Relaxed) == ANSWER
            && let Some(found) = found
        {
            // Good for this moment only, so that each connection asks again.
            answer.add_answer(Record::from_rdata(query.name().clone(), 0, found));
        }
        answer.add_query(query);
        Some(answer.to_vec().unwrap())
    }

    async fn start(self: &Arc<Self>) -> Arc<TokioResolver> {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = socket.local_addr().unwrap();
        let names = Arc::clone(self);
        tokio::spawn(async move {
            let mut question = [0_u8; 4096];
            while let Ok((length, from)) = socket.recv_from(&mut question).await {
                if let Some(answer) = names.answer(&question[..length]) {
                    let _ = socket.send_to(&answer, from).await;
                }
            }
        });
        let mut server = NameServerConfig::udp(address.ip());
        server.connections[0].port = address.port();
        let config = ResolverConfig::from_parts(None, Vec::new(), vec![server]);
        let resolver = TokioResolver::builder_with_config(config, TokioRuntimeProvider::default());
        Arc::new(resolver.build().unwrap())
    }
}

/// Somewhere that a request can end up. It says which place it is.
#[derive(Default)]
struct Place {
    name: &'static str,
    connections: AtomicUsize,
    /// Whether it closes a connection after an answer.
    closes: AtomicBool,
    /// Whether it closes a connection when it has a request, without an answer.
    drops: AtomicBool,
    /// Of each request, the `Host` header.
    hosts: Mutex<Vec<String>>,
    handshakes: Mutex<Vec<Handshake>>,
}

/// Of a TLS connection, the server name that was asked for and the protocol agreed on.
type Handshake = (Option<String>, Option<Vec<u8>>);

impl Place {
    fn start(name: &'static str, listener: TcpListener, tls: bool) -> Arc<Self> {
        let place = Arc::new(Self {
            name,
            ..Self::default()
        });
        let here = Arc::clone(&place);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                here.connections.fetch_add(1, Ordering::Relaxed);
                let here = Arc::clone(&here);
                tokio::spawn(async move {
                    if !tls {
                        return here.serve(stream).await;
                    }
                    // A client that does not like the certificate ends the handshake.
                    if let Ok(stream) = acceptor().accept(stream).await {
                        let session = stream.get_ref().1;
                        let handshake = (
                            session.server_name().map(str::to_owned),
                            session.alpn_protocol().map(<[u8]>::to_vec),
                        );
                        here.handshakes.lock().unwrap().push(handshake);
                        here.serve(stream).await;
                    }
                });
            }
        });
        place
    }

    async fn serve(&self, mut stream: impl AsyncRead + AsyncWrite + Unpin) {
        loop {
            let mut request = Vec::new();
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                if stream.read_buf(&mut request).await.unwrap_or(0) == 0 {
                    return;
                }
            }
            let request = String::from_utf8(request).unwrap().to_lowercase();
            let host = request.lines().find_map(|line| line.strip_prefix("host: "));
            self.hosts.lock().unwrap().push(host.unwrap().to_owned());
            if self.drops.load(Ordering::Relaxed) {
                return;
            }
            let body = format!(r#"{{"place":"{}"}}"#, self.name);
            let closes = self.closes.load(Ordering::Relaxed);
            let connection = if closes { "close" } else { "keep-alive" };
            let answer = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: {connection}\r\n\r\n{body}",
                body.len()
            );
            if stream.write_all(answer.as_bytes()).await.is_err() || closes {
                return;
            }
        }
    }

    fn connections(&self) -> usize {
        self.connections.load(Ordering::Relaxed)
    }
}

/// It would rather speak HTTP/2.
fn acceptor() -> tokio_rustls::TlsAcceptor {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let certs = vec![CertificateDer::from_pem_slice(CERT).unwrap()];
    let key = PrivateKeyDer::from_pem_slice(KEY).unwrap();
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Arc::new(config).into()
}

/// A listener on 127.0.0.1 and one on 127.0.0.2, at the same port.
async fn two_at_one_port() -> (u16, TcpListener, TcpListener) {
    loop {
        let one = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = one.local_addr().unwrap().port();
        if let Ok(two) = TcpListener::bind(("127.0.0.2", port)).await {
            return (port, one, two);
        }
    }
}

/// Answers for the `.well-known` of each server, by its name, as the HTTP proxy of who asks.
async fn well_knowns(delegations: HashMap<&'static str, String>) -> reqwest::Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = Vec::new();
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                if stream.read_buf(&mut request).await.unwrap_or(0) == 0 {
                    break;
                }
            }
            let request = String::from_utf8(request).unwrap();
            let of = |name: &&str| request.starts_with(&format!("GET http://{name}/"));
            let (status, body) = match delegations.keys().find(|name| of(name)) {
                Some(name) => (200, format!(r#"{{"m.server":"{}"}}"#, delegations[name])),
                None => (404, String::new()),
            };
            let answer = format!(
                "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(answer.as_bytes()).await;
        }
    });
    let proxy = reqwest::Proxy::all(format!("http://{address}")).unwrap();
    reqwest::Client::builder().proxy(proxy).build().unwrap()
}

/// A server as it starts, with this name server and these answers for each `.well-known`.
async fn starts(
    pool: &sqlx::PgPool,
    config: &FederationConfig,
    resolver: &Arc<TokioResolver>,
    http: &reqwest::Client,
) -> FederationClient {
    let store = Arc::new(asaroton_store::PostgresStore::from_pool(pool.clone()));
    let services = Services::new(crate::join::resident_tests::config(), store)
        .await
        .unwrap();
    let mut discovery = Discovery::new(Arc::clone(&services), config).unwrap();
    discovery.resolver = Arc::clone(resolver);
    discovery.clients = Arc::new(Clients::new(config, Arc::clone(resolver)).unwrap());
    discovery.http = http.clone();
    discovery.http_exempt = http.clone();
    FederationClient::new(services, discovery)
}

async fn asks(client: &FederationClient, server: &str) -> Result<String> {
    let server = OwnedServerName::try_from(server).unwrap();
    let answer = client.get_json(&server, "/_matrix/key/v2/server").await?;
    Ok(answer["place"].as_str().unwrap().to_owned())
}

fn local(insecure: &[&str]) -> FederationConfig {
    let insecure = insecure.iter();
    FederationConfig {
        extra_ca_certs_pem: vec![CERT.to_vec()],
        insecure_http_servers: insecure
            .map(|s| OwnedServerName::try_from(*s).unwrap())
            .collect(),
        allowed_internal_ranges: vec!["127.0.0.0/8".to_owned()],
        ..Default::default()
    }
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_server_and_the_same_name_with_a_port_are_two_places(pool: sqlx::PgPool) {
    let (port, one, two) = two_at_one_port().await;
    let three = TcpListener::bind("127.0.0.2:0").await.unwrap();
    let other_port = three.local_addr().unwrap().port();
    let names = Arc::new(Names::default());
    names.has_srv("delegated.test", "target.test", port);
    names.is_at("target.test", [127, 0, 0, 1]);
    names.is_at("delegated.test", [127, 0, 0, 2]);
    let resolver = names.start().await;
    let http = well_knowns(HashMap::new()).await;
    let behind = Place::start("behind the record", one, true);
    let same_port = Place::start("same port", two, true);
    let another = Place::start("another port", three, true);

    let asked = [
        ("delegated.test".to_owned(), "behind the record"),
        (format!("delegated.test:{port}"), "same port"),
        (format!("delegated.test:{other_port}"), "another port"),
    ];
    for (round, order) in [[0, 1, 2, 0, 1, 0], [1, 0, 2, 0, 1, 0]].iter().enumerate() {
        let client = starts(&pool, &local(&[]), &resolver, &http).await;
        for i in order {
            let (server, place) = &asked[*i];
            assert_eq!(
                asks(&client, server).await.unwrap(),
                *place,
                "{server} {round}"
            );
        }
        // Each keeps its connection, and nobody uses that of another.
        for place in [&behind, &same_port, &another] {
            assert_eq!(place.connections(), round + 1, "{}", place.name);
        }
    }
    for ((server, _), place) in asked.iter().zip([&behind, &same_port, &another]) {
        assert!(place.hosts.lock().unwrap().iter().all(|h| h == server));
        // Always the name that the certificate is for, never that of the target, and only the
        // protocol that we speak.
        let handshake = (
            Some("delegated.test".to_owned()),
            Some(b"http/1.1".to_vec()),
        );
        let handshakes = place.handshakes.lock().unwrap();
        assert_eq!(*handshakes, vec![handshake; 2], "{}", place.name);
    }
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn servers_that_delegate_to_one_name_each_have_their_place(pool: sqlx::PgPool) {
    let (port, one, two) = two_at_one_port().await;
    let three = TcpListener::bind("127.0.0.2:0").await.unwrap();
    let other_port = three.local_addr().unwrap().port();
    let names = Arc::new(Names::default());
    names.has_srv("both.test", "target.test", port);
    names.is_at("target.test", [127, 0, 0, 1]);
    names.is_at("both.test", [127, 0, 0, 2]);
    let resolver = names.start().await;
    let http = well_knowns(HashMap::from([
        ("one.test", "both.test".to_owned()),
        ("two.test", "both.test".to_owned()),
        ("three.test", format!("both.test:{port}")),
        ("four.test", format!("both.test:{other_port}")),
    ]))
    .await;
    let _behind = Place::start("behind the record", one, false);
    let same_port = Place::start("same port", two, false);
    let _another = Place::start("another port", three, false);

    let servers = ["one.test", "two.test", "three.test", "four.test"];
    let places = [
        "behind the record",
        "behind the record",
        "same port",
        "another port",
    ];
    for order in [
        [0, 1, 2, 3, 0, 1, 2, 3],
        [3, 2, 1, 0, 3, 2, 1, 0],
        [2, 0, 3, 1, 0, 2, 1, 3],
    ] {
        let store = Arc::new(asaroton_store::PostgresStore::from_pool(pool.clone()));
        for server in servers {
            forgets(&*store, server).await;
        }
        let client = starts(&pool, &local(&servers), &resolver, &http).await;
        for i in order {
            assert_eq!(asks(&client, servers[i]).await.unwrap(), places[i]);
        }
        // The same from what the database has.
        let client = starts(&pool, &local(&servers), &resolver, &http).await;
        for i in order {
            assert_eq!(asks(&client, servers[i]).await.unwrap(), places[i]);
        }
    }
    let host = format!("both.test:{port}");
    assert!(same_port.hosts.lock().unwrap().iter().all(|h| *h == host));
}

/// The database has nothing of a server that is of use.
async fn forgets(store: &dyn asaroton_store::Store, server: &str) {
    let server = OwnedServerName::try_from(server).unwrap();
    if let Some(entry) = store.get_discovery(&server).await.unwrap() {
        let entry = DiscoveryEntry {
            expires_ts: 0,
            ..entry
        };
        store.set_discovery(&entry).await.unwrap();
    }
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_target_is_looked_up_for_each_connection(pool: sqlx::PgPool) {
    let (port, one, two) = two_at_one_port().await;
    let names = Arc::new(Names::default());
    names.has_srv("delegated.test", "target.test", port);
    names.is_at("target.test", [127, 0, 0, 1]);
    let resolver = names.start().await;
    let http = well_knowns(HashMap::new()).await;
    let here = Place::start("here", one, true);
    let moved = Place::start("moved", two, true);
    here.closes.store(true, Ordering::Relaxed);
    moved.closes.store(true, Ordering::Relaxed);
    let client = starts(&pool, &local(&[]), &resolver, &http).await;
    let goes_to = async |place: &str| {
        let went = asks(&client, "delegated.test").await;
        assert_eq!(went.unwrap(), place);
    };
    let goes_nowhere = async || {
        let why = (asks(&client, "delegated.test").await.unwrap_err()).to_string();
        let expected = "no public address for target.test, the target of its SRV record";
        assert!(why.contains(expected), "{why}");
    };

    goes_to("here").await;
    names.is_at("target.test", [127, 0, 0, 2]);
    goes_to("moved").await;
    // A name server that does not answer says nothing about the address.
    for does in [FAIL, STAY_SILENT] {
        names.does.store(does, Ordering::Relaxed);
        let start = std::time::Instant::now();
        goes_to("moved").await;
        assert!(start.elapsed() < Duration::from_secs(5));
    }
    names.does.store(ANSWER, Ordering::Relaxed);
    // Not to an address that is not permitted, whatever it was before.
    names.is_at("target.test", [10, 1, 2, 3]);
    goes_nowhere().await;
    names.does.store(FAIL, Ordering::Relaxed);
    goes_nowhere().await;
    names.does.store(ANSWER, Ordering::Relaxed);
    names.is_at("target.test", [127, 0, 0, 1]);
    goes_to("here").await;
    names.a.lock().unwrap().clear();
    goes_nowhere().await;

    // From the start too. Then there is nothing to remember.
    names.is_at("target.test", [10, 1, 2, 3]);
    let client = starts(&pool, &local(&[]), &resolver, &http).await;
    let refused = asks(&client, "delegated.test").await.unwrap_err();
    assert!(matches!(refused, Error::Discovery(..)), "{refused}");
    names.is_at("target.test", [127, 0, 0, 1]);
    assert_eq!(asks(&client, "delegated.test").await.unwrap(), "here");
    let nowhere = starts(&pool, &FederationConfig::default(), &resolver, &http).await;
    let refused = asks(&nowhere, "delegated.test").await.unwrap_err();
    assert!(matches!(refused, Error::Discovery(..)), "{refused}");
}

/// What is lost with a kept connection is asked again (tracker #731), but no more than any other
/// request at an address that is not permitted.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn the_second_try_goes_only_where_it_may(pool: sqlx::PgPool) {
    let http = well_knowns(HashMap::new()).await;
    for behind_a_record in [false, true] {
        for permitted in [true, false] {
            let (port, one, two) = two_at_one_port().await;
            let names = Arc::new(Names::default());
            let (server, host) = if behind_a_record {
                names.has_srv("delegated.test", "target.test", port);
                ("delegated.test".to_owned(), "target.test")
            } else {
                (format!("delegated.test:{port}"), "delegated.test")
            };
            names.is_at(host, [127, 0, 0, 1]);
            let resolver = names.start().await;
            let here = Place::start("here", one, true);
            let moved = Place::start("moved", two, true);
            let range = if permitted {
                "127.0.0.0/8"
            } else {
                "127.0.0.1/32"
            };
            let config = FederationConfig {
                allowed_internal_ranges: vec![range.to_owned()],
                ..local(&[])
            };
            forgets(
                &asaroton_store::PostgresStore::from_pool(pool.clone()),
                &server,
            )
            .await;
            let client = starts(&pool, &config, &resolver, &http).await;
            assert_eq!(asks(&client, &server).await.unwrap(), "here");
            // The connection goes back to the client in the background.
            tokio::time::sleep(Duration::from_millis(100)).await;

            here.drops.store(true, Ordering::Relaxed);
            names.is_at(host, [127, 0, 0, 2]);
            let went = asks(&client, &server).await;
            assert_eq!(here.connections(), 1, "{server}");
            assert_eq!(here.hosts.lock().unwrap().len(), 2, "{server}");
            if permitted {
                assert_eq!(went.unwrap(), "moved", "{server}");
            } else {
                assert!(matches!(went, Err(Error::Transport(..))), "{went:?}");
            }
            assert_eq!(moved.connections(), usize::from(permitted), "{server}");
        }
    }
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_certificate_for_another_name_is_not_accepted(pool: sqlx::PgPool) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let names = Arc::new(Names::default());
    names.has_srv("other.test", "delegated.test", port);
    names.is_at("delegated.test", [127, 0, 0, 1]);
    let resolver = names.start().await;
    let http = well_knowns(HashMap::new()).await;
    let place = Place::start("the target", listener, true);
    let client = starts(&pool, &local(&[]), &resolver, &http).await;
    // It is for the target of the record, which proves nothing about the server.
    let refused = asks(&client, "other.test").await.unwrap_err().to_string();
    assert!(refused.contains("certificate"), "{refused}");
    assert_eq!(place.hosts.lock().unwrap().len(), 0);
    // One of an authority that we do not know is not accepted either.
    let config = FederationConfig {
        extra_ca_certs_pem: Vec::new(),
        ..local(&[])
    };
    let client = starts(&pool, &config, &resolver, &http).await;
    names.has_srv("delegated.test", "target.test", port);
    names.is_at("target.test", [127, 0, 0, 1]);
    let refused = asks(&client, "delegated.test").await.unwrap_err();
    assert!(refused.to_string().contains("certificate"), "{refused}");
}
