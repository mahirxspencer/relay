# Security policy

## Supported versions

`main` only. One author, no backport branches: fixes land on `main` and nowhere
else.

## Reporting a vulnerability

Do not open a public issue. Use GitHub's private reporting: **Security** tab →
**Report a vulnerability**. If you cannot use it, write to
`mahirusa03@gmail.com`.

Expect an answer within a few days. This is not a funded project, so there is no
bounty.

## What Relay does for you

- **Signs every delivery.** `X-Relay-Signature: v1=<hex HMAC-SHA256>` over
  `<timestamp>.<body>`. The timestamp is inside the signed material, so a
  captured request cannot be replayed with a fresh one. `relay.signing.verify`
  is the reference check; it rejects a signature more than 300 s away from the
  receiver's clock.
- **Refuses redirects.** A `3xx` is a permanent failure, so a signed payload is
  never forwarded to a host you did not register.
- **Shows a secret once.** An endpoint's signing secret is returned at creation
  and never again; `GET /v1/endpoints` does not include it.
- **Checks the bearer token in constant time** when `RELAY_API_TOKEN` is set.
- **Binds to loopback.** `python -m relay serve` listens on `127.0.0.1` unless
  you pass `--host`.

## What a deployment must do instead

- **Set `RELAY_API_TOKEN`.** It is unset by default, and then every `/v1/*` call
  is open. `/healthz` and `/metrics` are open either way.
- **Put TLS in front.** Relay speaks plain HTTP and sends secrets and payloads
  over the wire.
- **Protect `relay.db`.** Endpoint secrets and every event body are stored there
  in plaintext, with no encryption at rest. Treat a copy of the file as a copy
  of the secrets.
- **Restrict endpoint URLs.** Relay will POST to any URL you register, including
  `127.0.0.1` and `169.254.169.254`; server-side request forgery is not
  mitigated (see [docs/DESIGN.md](docs/DESIGN.md)). Filter at the network
  egress, or register endpoints yourself.
- **Give the token only to trusted callers.** One token, one tenant: whoever
  holds it can register endpoints, read deliveries, replay them and pause
  subscribers.

## Not in scope

Multi-tenancy, per-endpoint credentials, quotas and rate limits are out of scope
for this version, as are denial-of-service attacks by a caller that already
holds the token.
