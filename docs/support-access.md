# User-approved support diagnostics

A server administrator can ask a local account holder to share three diagnostics for up to five minutes. The account holder sees the operator's Matrix ID, reason, access scope and absolute expiry before deciding. The operator stays signed in as themselves. The homeserver creates no Matrix access token, device, refresh token or encryption key for the account holder.

## Request and consent

Use TLS and send ordinary credentials in the Authorization bearer header. The homeserver accepts these requests from a personal administrative device session.

| Caller | Method and path | Result |
| --- | --- | --- |
| Operator | `POST /_synapse/admin/v1/users/{user_id}/login` | HTTP 202 with a pending request, its ID, scope and deadline. Accepts an optional single-line `reason` (up to 500 bytes) and an optional future `valid_until_ms`. The server caps expiry at five minutes after the request. |
| Account holder | `GET /_asaroton/client/v1/support/requests` | Up to 100 of the account's latest requests, newest first. |
| Account holder | `GET /_asaroton/client/v1/support/requests/{id}` | Request details, decisions and the last 100 diagnostic accesses, newest first. |
| Account holder | `POST /_asaroton/client/v1/support/requests/{id}/decision` | Send `{"approve":true}` or `{"approve":false}`. Approval requires a signed-in device that already existed when the operator created the request. |
| Operator | `GET /_asaroton/admin/v1/support/requests/{id}` | Details and access history from the same operator session. |
| Operator | `POST /_asaroton/admin/v1/support/requests/{id}/ticket` | Redeem an approved request once. Response contains a `support_ticket`, its absolute expiry and scope. If this response is lost, revoke and make a fresh request. |
| Either party | `DELETE` the respective operator or account-holder request URL | Revoke a pending, approved or issued grant immediately. |

Asaroton clients can also open a request with `POST /_asaroton/admin/v1/users/{user_id}/support`. Both creation URLs use the same consent flow.

Ordinary account sign-in continues through the usual Matrix or OAuth flow. Clients that expect an unrestricted token in the response to the Synapse admin login endpoint require explicit integration with the consent and diagnostic APIs above. A Matrix client can present pending requests in its signed-in account settings. The bundled OAuth account portal currently has no support-consent screen. The user should never give anyone their access token to obtain support.

## Reading diagnostics

Keep using the same administrative bearer credential which opened the request. Additionally send the ticket in the `X-Asaroton-Support-Ticket` header. The ticket digest is stored separately from Matrix access tokens. A renewal or logout of the operator credential requires a fresh request. The homeserver checks administrative authority and expiry on every diagnostic access.

Relative to `/_asaroton/admin/v1/support/requests/{id}`, these three GET operations are available.

| Path | Data returned |
| --- | --- |
| `/account` | Matrix user ID and display name. |
| `/rooms` | Room IDs that the account is currently joined to. |
| `/rooms/{room_id}` | Room ID, name, room version and joined-member count, for a currently joined room. |

There is no diagnostic method for timelines, encryption keys, private account data or write operations. The database records the requesting operator, target account, reason, decision, issue/revocation times and revoking account. For each valid ticket use it records the time, operation and the room ID for a room lookup, even when the lookup finds no membership. Both parties can inspect the most recent 100 uses of their request. Expiry is derived from the stored deadline. The audit history survives a restart and database backup.
