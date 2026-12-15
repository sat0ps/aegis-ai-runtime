# JWT access-token identity

The gateway now has an explicit opt-in OIDC access-token verification mode, separate from local demo authentication. It validates an intentionally narrow RFC 9068-style RS256 profile using PyJWT and cryptography. It is a resource server, not an identity provider, login client or general OIDC discovery implementation.

Configure operator-owned settings (example values only):

    export AEGIS_AUTH_MODE=oidc
    export AEGIS_OIDC_ISSUER=https://idp.example.test
    export AEGIS_OIDC_AUDIENCE=aegis-api
    export AEGIS_OIDC_JWKS_URL=https://idp.example.test/keys
    export AEGIS_OIDC_TENANT_CLAIM=tenant_id
    export AEGIS_TENANT_POLICIES='{"team-a":{"name":"engineering","private_only":true,"concurrency":2}}'

Do not configure AEGIS_PRIVATE_KEY or AEGIS_PUBLIC_KEY in this mode. Supply an access token issued for the API, with typ at+jwt or application/at+jwt, RS256, a bounded kid, issuer, exact string audience, subject, client_id, jti, integer iat/exp (optional integer nbf), the configured tenant claim and space-separated scope. The default maximum token lifetime is one hour; expiry and future issuance are checked with no clock leeway. Inference requires aegis:inference and provider health requires aegis:health:read. The verified tenant identifier must map to an operator-configured policy; caller headers cannot grant tenant membership or scopes. Real Entra ID and other issuers may need a separate token profile/claim adapter.

Only the configured HTTPS JWKS URL is fetched, with a separate HTTP pool, TLS verification, no redirects, no caller credentials and a two-second default deadline, 128 KiB decoded response cap and 64-key cap. Only RSA public signing keys (2048 to 4096 bits) are accepted. Header-provided URLs, JWKs, critical extensions and algorithms are rejected. Successful keys are cached for five minutes by default; one global five-second minimum refresh interval and an asynchronous lock bound unknown-kid refreshes. Rotation may take up to the refresh cooldown; cached keys are accepted until TTL or replacement. An expired/failed cache cannot authenticate tokens. No stale-key fallback after a failed refresh.

OIDC inference is intentionally private-only, even if a tenant is cloud-eligible in its configured policy. Caller-declared public classification cannot authorise cloud egress; a future trusted classification mechanism is required. Demo mode retains synthetic fallback examples; environment-configured demo keys require a loopback peer and must only be served on loopback with untrusted proxy headers disabled. Explicit factory-injected demo tenants are for isolated tests. The separate opt-in operator drain key remains a management credential.

This does not implement token revocation, replay prevention, IdP provisioning, mTLS, DLP, distributed identity cache or trusted request classification. The presence of jti does not establish replay protection. Deploy behind authenticated TLS ingress with request rate and body limits. Readiness remains a routing indicator, not proof of IdP availability. No real issuer or cloud deployment has been verified.

References: https://www.rfc-editor.org/rfc/rfc9068 and https://pyjwt.readthedocs.io/en/latest/usage.html . Tests generate ephemeral RSA keys and use synthetic JWKS HTTP responses; no real issuer secrets are used.
