//! Authenticating incoming federation requests.

use ruma::OwnedServerName;

use crate::{Federation, Result};

impl Federation {
    /// Verify the `X-Matrix` signature of an incoming request and return its origin.
    ///
    /// A verified request also tells the sender that the origin is up, which ends a backoff
    /// towards it.
    pub async fn authenticate_request(
        &self,
        request: &http::Request<&[u8]>,
    ) -> Result<OwnedServerName> {
        let origin = self.client.verify_inbound(self, request).await?;
        self.sender.heard_from(&origin);
        Ok(origin)
    }

    /// Check an incoming request's `X-Matrix` header as far as it goes without the body: it
    /// parses, names this server, and its origin's key can be had. Done before the body is
    /// read, so that a request from a made-up origin is refused before it costs anything
    /// (tracker #141); the key is cached for the signature check that follows.
    pub async fn origin_key_known(&self, headers: &http::HeaderMap) -> Result<()> {
        self.client.origin_key_known(self, headers).await
    }
}
