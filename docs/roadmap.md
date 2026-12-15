# Engineering roadmap and release gates

Build and validate one vertical slice at a time. No phase is considered complete until code, executable tests, a failure demonstration and a run record exist.

| Milestone | Deliverable | Exit evidence |
|---|---|---|
| v0.1 | Reference model gateway | Policy, routing, error, stream and concurrency tests, local demo |
| v0.2 | Doubleword integration and independent comparison | Pinned upstream release, deployable config, identical workload tests against reference and Doubleword, raw timings, verified confidential routes |
| v0.3 | Identity and durable tenancy | OIDC/JWKS validation, per-team scopes, PostgreSQL migrations, transaction-safe usage reservations, Redis quotas, cross-tenant and replay negative tests |
| v0.4 | MCP gateway and two synthetic tools | SDK pinned to specific protocol version, tools/list and tools/call, policy-based visibility, scoped identity, explicit approval for changes, contract tests |
| v0.5 | Agent runtime | Agno agent with bounded steps, persisted state, approval handoff, safe retry and tool idempotency, deterministic mock tests |
| v0.6 | AI observability and evaluation | OpenTelemetry trace linkage, Langfuse evaluation, synthetic golden/adversarial data, reproducible scores, regression gate |
| v0.7 | Operable reference deployment | Compose plus Helm on local Kubernetes, probes, resource requests, network policies, CI/SBOM/scans, rollback and backup/restore tests |
| v1.0 | Case study | Reproducible load/fault experiments, measured latency, throughput and error rates, SLO review, limitations, demo video |

## Core demonstration

Synthetic engineering incident: an agent retrieves approved synthetic service inventory and runbooks using MCP, queries an eligible LLM through the gateway, proposes a remediation and records a human approval before simulated execution. A private endpoint fails during the run; the confidential request fails closed, while a public test request may fall back. Demonstrate traces and evaluation evidence, not live employer operations.

## Benchmark protocol (planned)

Use the same client and provider stub for gateway overhead comparison; then run separately against real local inference. Record CPU/RAM, versions, concurrency, warm-up, sample counts, request sizes, time-to-first-token, p50/p95/p99 latency and failure rate. Separate gateway latency from inference time. Test slow providers, 429, 503, mid-stream disconnect and malformed responses. Preserve raw samples and scripts. No performance claim before measurement.

## Governance (planned)

Map controls to ISO/IEC 42001 themes and NIST AI RMF Govern/Map/Measure/Manage. This is an illustrative control mapping, not certification or a compliance conclusion. Include a threat model, risk register, data-flow inventory, approval evidence and model/version inventory. Use synthetic data only.
