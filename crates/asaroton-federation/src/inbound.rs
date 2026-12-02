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
}
