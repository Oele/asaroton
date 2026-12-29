//! A question that is lost with a kept connection is asked once more.
//!
//! A server closes a connection that has not been used for a while, and need not say so before. When
//! a request goes out over it at that very moment, no answer comes. That says nothing about the
//! server, so nobody has to hear of it: the same request goes out again, to the same place and with
//! the same signature, within the time that the first one had. Only a GET does, and only once. What
//! changes something at the other server is never sent twice here.

use std::{
    cell::Cell,
    error::Error,
    io::{self, ErrorKind},
};

use http::Method;
use reqwest::{ClientBuilder, RequestBuilder, Response, retry};
use tower::util::MapResponseLayer;

tokio::task_local! {
    /// Whether a connection was made for the request that this task sends with [`send`].
    static CONNECTED: Cell<bool>;
}

/// What the HTTP client says of a connection that ended before the answer was there.
const NO_ANSWER: &str = "connection closed before message completed";

/// Any host: a policy of the HTTP client is for the hosts that are equal to something.
struct Any;

impl PartialEq<&str> for Any {
    fn eq(&self, _: &&str) -> bool {
        true
    }
}

/// Has the client ask again what is lost with a kept connection, for the requests that go out with
/// [`send`]. This takes the place of its own policy, which is about HTTP/2 only.
pub(crate) fn once_more(builder: ClientBuilder) -> ClientBuilder {
    let policy = retry::for_host(Any)
        .no_budget()
        .max_retries_per_request(1)
        .classify_fn(|asked| {
            let kept = CONNECTED.try_with(Cell::get).is_ok_and(|new| !new);
            if kept && asked.method() == Method::GET && asked.error().is_some_and(is_lost) {
                tracing::debug!(host = ?asked.uri().host(), "a kept connection was closed: asking once more");
                asked.retryable()
            } else {
                asked.success()
            }
        });
    builder
        .retry(policy)
        .connector_layer(MapResponseLayer::new(connected))
}

/// Sends a request, and keeps in mind whether it gets a connection that was there already.
pub(crate) async fn send(request: RequestBuilder) -> reqwest::Result<Response> {
    CONNECTED.scope(Cell::new(false), request.send()).await
}

/// A connection is there. One that the client makes in the background is for later requests.
fn connected<C>(connection: C) -> C {
    let _ = CONNECTED.try_with(|new| new.set(true));
    connection
}

/// Whether the connection ended without an answer.
fn is_lost(error: &(dyn Error + 'static)) -> bool {
    let mut causes = std::iter::successors(Some(error), |&cause| cause.source());
    causes.any(|cause| match cause.downcast_ref::<io::Error>() {
        Some(cause) => matches!(
            cause.kind(),
            // The last one is TLS that stops without a word.
            ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
                | ErrorKind::UnexpectedEof
        ),
        None => cause.to_string() == NO_ANSWER,
    })
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use tokio::{
        io::{AsyncReadExt as _, AsyncWriteExt as _},
        net::{TcpListener, TcpStream},
    };

    use super::*;

    /// How a server ends a connection.
    #[derive(Clone, Copy, Debug)]
    enum End {
        /// After it read the request.
        Closed,
        /// With the request unread, so that the other side gets a reset.
        Reset,
    }

    struct Server {
        url: String,
        connections: Arc<AtomicUsize>,
    }

    impl Server {
        /// A server that gives so many answers over each connection, the last number for all that
        /// come after, and ends it at the next request.
        async fn new(answers: &'static [usize], end: End) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/file", listener.local_addr().unwrap());
            let connections = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&connections);
            tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let nth = count.fetch_add(1, Ordering::SeqCst);
                    let answers = answers[nth.min(answers.len() - 1)];
                    tokio::spawn(serve(stream, answers, end));
                }
            });
            Self { url, connections }
        }

        async fn asked(&self, client: &reqwest::Client, method: Method) -> Option<u16> {
            let request = client.request(method, &self.url);
            let answer = send(request.timeout(Duration::from_secs(10))).await.ok()?;
            let status = answer.status().as_u16();
            assert_eq!(answer.text().await.unwrap(), "ok");
            // The connection goes back to the client in the background.
            tokio::time::sleep(Duration::from_millis(100)).await;
            Some(status)
        }

        fn connections(&self) -> usize {
            self.connections.load(Ordering::SeqCst)
        }
    }

    async fn serve(mut stream: TcpStream, answers: usize, end: End) {
        for nth in 0..=answers {
            if nth == answers && matches!(end, End::Reset) {
                stream.peek(&mut [0]).await.unwrap();
                return;
            }
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                match stream.read_u8().await {
                    Ok(byte) => request.push(byte),
                    Err(_) => return,
                }
            }
            if nth < answers {
                let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";
                stream.write_all(answer).await.unwrap();
            }
        }
    }

    fn client() -> reqwest::Client {
        let builder = reqwest::Client::builder().http1_only().no_proxy();
        once_more(builder).build().unwrap()
    }

    #[tokio::test]
    async fn a_question_that_a_kept_connection_loses_is_asked_again() {
        for end in [End::Closed, End::Reset] {
            let (server, client) = (Server::new(&[1], end).await, client());
            for nth in 1..=3 {
                let answer = server.asked(&client, Method::GET).await;
                assert_eq!(answer, Some(200), "{end:?}");
                assert_eq!(server.connections(), nth, "{end:?}");
            }
        }
    }

    #[tokio::test]
    async fn it_is_asked_again_once() {
        for end in [End::Closed, End::Reset] {
            let (server, client) = (Server::new(&[1, 0], end).await, client());
            assert_eq!(server.asked(&client, Method::GET).await, Some(200));
            assert_eq!(server.asked(&client, Method::GET).await, None, "{end:?}");
            assert_eq!(server.connections(), 2, "{end:?}");
        }
    }

    #[tokio::test]
    async fn a_new_connection_without_an_answer_is_a_failure() {
        for end in [End::Closed, End::Reset] {
            let (server, client) = (Server::new(&[0], end).await, client());
            assert_eq!(server.asked(&client, Method::GET).await, None, "{end:?}");
            assert_eq!(server.connections(), 1, "{end:?}");
        }
    }

    #[tokio::test]
    async fn what_changes_something_is_sent_once() {
        for method in [Method::PUT, Method::POST] {
            let (server, client) = (Server::new(&[1], End::Closed).await, client());
            assert_eq!(server.asked(&client, Method::GET).await, Some(200));
            assert_eq!(server.asked(&client, method.clone()).await, None);
            assert_eq!(server.connections(), 1, "{method}");
        }
    }
}
