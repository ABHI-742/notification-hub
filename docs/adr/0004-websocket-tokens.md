# ADR 0004: WebSocket connections use short-lived tokens signed by visitormanagement

**Status:** accepted

## Context

Residents and gatekeepers sign in to visitormanagement, not to the hub. The hub must know who opens a
WebSocket, and which flat a resident belongs to, without sharing a session store or a database with
visitormanagement.

## Decision

- visitormanagement issues a token at `/resident/notifications/token` or `/gatekeeper/notifications/token`
  to a signed-in user: RS256, issuer `visitormanagement`, audience `notification-hub`, subject = user id,
  `role`, `flatId` for residents, 5-minute lifetime.
- It publishes its public key at `/.well-known/jwks.json`. The hub checks the signature, issuer, audience
  and expiry with Spring Security's `NimbusJwtDecoder`.
- The token is sent in the STOMP `CONNECT` frame (`Authorization: Bearer ...`), not in the URL, so it does
  not end up in access logs.
- After CONNECT a client can only subscribe to `/user/queue/notifications`, and cannot send.

## Consequences

- The hub holds no user data and needs no call to visitormanagement per connection (keys are cached).
- Only the private key can mint tokens; the hub cannot.
- A token is checked only when the connection opens. A user removed from visitormanagement keeps an open
  connection until it closes; the 5-minute lifetime limits how long a stolen token can open new ones.
- Without `NOTIFY_TOKEN_PRIVATE_KEY`, visitormanagement generates a key at start-up, so tokens stop working
  after a restart and several instances would disagree. Production needs a configured key.
