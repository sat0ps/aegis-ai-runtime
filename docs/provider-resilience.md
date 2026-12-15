# Provider resilience

Partial implementation of #8. Each configured provider has a process-local circuit breaker, a configurable consecutive failure threshold (default 3), cooldown (15 seconds) and a single recovery trial after cooldown. Trials use actual eligible requests, not additional paid synthetic inference. Concurrent late outcomes from an earlier circuit generation cannot reopen or reset the recovered state. A neutral/cancelled trial restarts cooldown rather than certifying recovery.

429, selected retryable 5xx, transport failures, oversized responses and malformed successful responses count as provider failures; other 5xx also count but stop the current request. Non-5xx non-retryable status codes and ambiguous cancellation or total-deadline expiry are neutral. Upstream streaming read errors count as failures; downstream aborts do not. The response stream is never replayed. Successful full consumption is currently the stream success criterion, not strict SSE contract validation. Closed-state failures are counted by completion order.

The maximum number of eligible provider attempts per request defaults to 3, sharing the existing total deadline. Open circuits are skipped without spending attempts; confidentiality filtering occurs before circuit admission. The process-local circuit state is not shared across replicas.

- GET /healthz: process liveness only.
- GET /readyz: routing readiness for the default private path. Returns 503 if no private provider is eligible for an attempt; cooldown expiry permits recovery. It can report routing_ready before a real inference has succeeded and is not proof of upstream availability.
- GET /v1/provider-health: authenticated passive observations, restricted to eligible providers for the tenant/classification; no endpoint URLs or keys returned. Initial observation is unknown.

No active background health probe or measured availability is claimed. Active authenticated model checks, real inference verification, distributed breaker state, load balancing, durable idempotency and cost reconciliation remain separate work. Non-streaming retries after ambiguous transport errors can incur duplicate provider charges. Do not use real confidential data with the demo identity/classification controls.
