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

    /// The origin of a request that brings a transaction, when its signature is one over the body
    /// just as it was sent. That takes no memory for what is in it. `None` says nothing yet: see
    /// [`Self::authenticate_request`].
    pub fn authenticate_as_sent(
        &self,
        keys: &InboundKeys,
        request: &http::Request<&[u8]>,
    ) -> Option<OwnedServerName> {
        let is_signed = self.client.is_signed_as_sent(keys, request);
        is_signed.then(|| {
            self.sender.heard_from(keys.origin());
            keys.origin().to_owned()
        })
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
