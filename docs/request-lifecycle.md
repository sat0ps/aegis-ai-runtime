# Bounded request lifecycle

This change is a partial implementation of issue #7. It replaces wait-based process-local tenant admission with fail-fast, atomic (within one event loop) tenant and global in-flight limits. No distributed state is claimed.

One monotonic deadline covers admitted provider attempts, fallback and upstream body reads. For streaming, the deadline also covers ASGI response delivery. Once response headers are committed, a timeout or invalid oversized stream terminates the response instead of attempting a second HTTP status or replaying the request. Cleanup has a separate bounded 500 ms allowance. The deadline starts after FastAPI request validation and authentication; inbound body size/time limits and ordinary non-streaming downstream delivery are not included yet.

The gateway limits decoded upstream body bytes for both JSON and streaming responses. This is not a compressed-wire-byte limit, full SSE validation, or an upper bound on HTTP library allocation per chunk. Configure edge and transport limits before untrusted deployment. Provider errors remain generic to callers; no prompt payloads enter the metadata audit log.

Defaults: 30 s deadline, 32 process-local concurrent requests, 1 MiB non-streaming response, 4 MiB streaming response. The application factory accepts overrides for deterministic tests. Tenant limits remain process-local. Redis leases, graceful drain, trusted identity, circuit breakers, strict response schemas and live inference remain separate work.

Tests cover shared fallback deadline, private policy, cross-tenant global capacity, cancellation, oversized bodies, slow streaming, stream cap, ASGI send stall and idempotent release. Test results are established by CI, not claimed by this document.
