//! Authenticating incoming federation requests.

use ruma::OwnedServerName;

use crate::{Federation, Result, client::InboundKeys};

impl Federation {
    /// Check an incoming request's `X-Matrix` header as far as it goes without the body: it
    /// parses, names this server, and its origin's key can be had. Done before the body is
    /// read, so that a request from a made-up origin is refused before it costs anything
    /// (tracker #141). The signature check that follows needs nothing else.
    pub async fn origin_keys(&self, headers: &http::HeaderMap) -> Result<InboundKeys> {
        self.client.inbound_keys(self, headers).await
    }

    /// Verify the `X-Matrix` signature of an incoming request and return its origin.
    ///
    /// A verified request also tells the sender that the origin is up, which ends a backoff
    /// towards it.
    pub fn authenticate_request(
        &self,
        keys: InboundKeys,
        request: &http::Request<&[u8]>,
    ) -> Result<OwnedServerName> {
        let origin = self.client.verify_inbound(keys, request)?;
        self.sender.heard_from(&origin);
        Ok(origin)
    }
}
