# Architecture decisions and threat model

## ADR-001: Separate policy from provider transport
Decision: a small policy-aware Python reference gateway first; compare Doubleword Control Layer/Onwards and Azure API Management later. Reason: establish a repeatable conformance suite rather than reimplement a production gateway blindly. Doubleword may be an upstream routing component, but its policy and fallback behaviour must be independently validated. APIM may provide an external identity and API governance boundary. Neither integration exists in v0.1.

## ADR-002: Confidentiality before availability
Decision: default to internal; private-only tenant policy overrides caller classification; cloud fallback is permitted only for a cloud-eligible tenant and explicitly public requests. No allowed backend means HTTP 503. After a successful SSE response starts, never switch providers. Trade-off: fail closed even when service availability suffers. Caller classification is insufficient for real enterprise data; future classification provenance and DLP enforcement are required.

## ADR-003: Bounded asynchronous I/O
Decision: reuse a shared HTTPX connection pool and cap in-flight requests per tenant. Avoid unbounded queueing; reject on admission timeout. Trade-off: process-local limits are not distributed and do not control tokens or total inference spend. Add durable atomic token reservation with Redis/PostgreSQL before multi-replica deployment. Define cancellation and total request deadlines, provider-specific retries, breaker recovery, upstream response size limits and stream validation.

## Threat model
| Threat | v0.1 control | Remaining work |
|---|---|---|
| Unauthenticated model access | Demo keys | OIDC, workload identity, rotation, TLS |
| Confidentiality violation during fallback | Eligibility filter and private default | Trusted labels, policy enforcement beyond app, DLP and egress tests |
| Resource exhaustion | Bounded message size, token limit, tenant concurrency | Edge body limits, global concurrency, distributed quota, total deadlines |
| Provider credential leakage | Server-side configured credentials, no redirect | Secret manager, TLS, redaction and rotation |
| Prompt/tool injection | No tool execution in v0.1 | Explicit tool policy, schema validation, approval, isolation |
| Audit disclosure | Metadata only application audit | Sink policy, access controls, retention and end-to-end logging validation |
| Cross-tenant data access | No persisted application state | Tenant-scoped storage, negative tests, RLS, scoped identity |
| Provider replay and billing duplication | No mid-stream fallback | Idempotency strategy and ambiguity-aware accounting |

## References
- Doubleword: https://docs.doubleword.ai/control-layer/control-layer-overview
- MCP specification: https://modelcontextprotocol.io/specification/
- OpenTelemetry: https://opentelemetry.io/docs/

These references inform technical design; integrations are planned until verified.
