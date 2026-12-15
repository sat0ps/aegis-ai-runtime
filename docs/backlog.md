# Engineering backlog

All items remain open until independently verifiable acceptance criteria are met. Existing v0.1 code is partial evidence, not grounds to close an epic. Dependencies identify prerequisite epics; work can overlap where interfaces permit.

## EPIC-01: Architecture and engineering foundations (P0)
Dependencies: None.

- **EPIC-01.01: Define service boundaries and architecture decisions.** Document API, policy, inference, tools and runtime boundaries; record rejected alternatives and trust assumptions; version ADRs.
- **EPIC-01.02: Establish reproducible development environment.** Pin dependency resolution; document Python support; run clean-environment install and tests; publish reproducible commands.
- **EPIC-01.03: Establish contribution and verification standards.** Define PR checklist, evidence schema and definition of done; distinguish planned, simulated and live verification.

## EPIC-02: Backend API and model gateway (P0)
Dependencies: EPIC-01.

- **EPIC-02.01: Harden versioned model API and provider adapters.** Document supported OpenAI request/response subset; implement typed provider interface, stable error schema and compatibility tests.
- **EPIC-02.02: Enforce bounded asynchronous request lifecycle.** Add total deadlines, cancellation cleanup, response limits and global admission control; test timeout, disconnect and concurrency saturation.
- **EPIC-02.03: Implement resilient routing and accounting.** Add policy-filtered balancing, retry budgets, circuit breaker state and ambiguous billing handling; test fallback denial, recovery and streaming interruption.

## EPIC-03: Identity, security and multi-tenancy (P0)
Dependencies: EPIC-01, EPIC-02.

- **EPIC-03.01: Validate OIDC access tokens and scopes.** Verify issuer, audience, signature, expiry and key rotation; test missing, malformed, expired and wrong-audience tokens.
- **EPIC-03.02: Persist tenant policy and usage reservations.** Add PostgreSQL migrations and tenant-scoped queries; implement atomic reservations and reconciliation; prove rollback and cross-tenant denial.
- **EPIC-03.03: Implement distributed admission and quotas.** Redis-backed request and token limits; define outage behaviour; test multi-replica races, quota recovery and trusted classification provenance.

## EPIC-04: Doubleword and hybrid inference (P0)
Dependencies: EPIC-02, EPIC-03.

- **EPIC-04.01: Integrate a pinned Doubleword release.** Review upstream licence and interface; add reproducible deployment/configuration and smoke tests; do not claim unsupported capabilities.
- **EPIC-04.02: Connect private inference and approved cloud providers.** Configure llama.cpp or approved equivalent; use synthetic prompts; verify explicit provider allowlists and no confidential cloud fallback.
- **EPIC-04.03: Run gateway conformance comparison.** Exercise direct, Aegis and Doubleword paths with identical requests and fault scenarios; preserve versions, raw results and limitations.

## EPIC-05: Secure MCP gateway (P0)
Dependencies: EPIC-02, EPIC-03.

- **EPIC-05.01: Implement Streamable HTTP MCP transport.** Pin protocol and SDK; support initialise, tools/list and tools/call; validate protocol errors and session lifecycle with client contract tests.
- **EPIC-05.02: Enforce tool-level authorisation and approval.** Bind tenant and scope to allowed tools; validate schemas; reject unauthorised actions and prompt-injected tool requests; audit approval decisions.
- **EPIC-05.03: Register and exercise synthetic engineering tools.** Provide read-only inventory and simulated remediation; test discovery filtering, cancellation, timeouts and blocked cross-tenant tool calls.

## EPIC-06: Agent execution runtime (P1)
Dependencies: EPIC-03, EPIC-04, EPIC-05.

- **EPIC-06.01: Implement bounded Agno execution.** Pin framework; implement maximum steps, time budgets and tool policy; test with deterministic model and synthetic tools.
- **EPIC-06.02: Persist workflow state and recover execution.** Implement transactional checkpoints, idempotency and cancellation; test crash recovery without repeated side effects.
- **EPIC-06.03: Implement human approval and orchestration comparison.** Persist approval request and decision; verify rejected or expired approval blocks execution; compare an equivalent LangGraph workflow with documented trade-offs.

## EPIC-07: Knowledge and retrieval services (P1)
Dependencies: EPIC-03.

- **EPIC-07.01: Build versioned ingestion pipeline.** Use synthetic documents, stable IDs, deterministic upserts, deletion and incremental updates; test retries and duplicate ingestion.
- **EPIC-07.02: Implement tenant-scoped hybrid retrieval.** PostgreSQL/pgvector and lexical ranking; citations, abstention and tenant filters; verify cross-tenant isolation and retrieval contracts.
- **EPIC-07.03: Evaluate retrieval quality and freshness.** Create a labelled synthetic corpus; record recall, grounding, freshness and latency with raw inputs and reproducible scoring.

## EPIC-08: Observability and AI evaluation (P1)
Dependencies: EPIC-02, EPIC-05, EPIC-06, EPIC-07.

- **EPIC-08.01: Instrument end-to-end OpenTelemetry traces.** Correlate request, model, agent and tool spans; exclude sensitive payloads; test propagation and exporter failure.
- **EPIC-08.02: Integrate Langfuse for model and agent evaluation.** Pin client version; configure synthetic traces, scores and usage attribution; verify redaction and end-to-end trace visibility.
- **EPIC-08.03: Implement regression evaluation and release gate.** Version golden and adversarial cases, define thresholds and failure conditions; demonstrate a deliberate regression blocking CI.

## EPIC-09: Kubernetes and infrastructure delivery (P1)
Dependencies: EPIC-02, EPIC-03, EPIC-05.

- **EPIC-09.01: Package services for local Compose deployment.** Non-root containers, health checks and dependency readiness; document secret injection; verify a clean local install.
- **EPIC-09.02: Implement Helm and Kubernetes deployment.** Probes, resource requests/limits, network policies and secrets references; validate manifests and test rollout/rollback on a local cluster.
- **EPIC-09.03: Establish infrastructure and GitOps automation.** Document Terraform and GitOps choices; validate plans without deploying paid resources; demonstrate reconciliation in an approved lab.

## EPIC-10: Performance and resilience engineering (P1)
Dependencies: EPIC-04, EPIC-05, EPIC-06, EPIC-08, EPIC-09.

- **EPIC-10.01: Implement reproducible load benchmark harness.** Define warm-up, sample counts, concurrency and payload sizes; record p50/p95/p99, TTFT, throughput and error rates; separate mock and real inference.
- **EPIC-10.02: Run controlled fault injection and recovery.** Exercise provider 429/503, stream interruption, database outage and agent crash; record recovery, isolation and resource cleanup.
- **EPIC-10.03: Define and validate service objectives.** Define measured scope, SLIs, error budgets and SLO targets; record capacity limits and unmet targets without asserting production availability.

## EPIC-11: Governance and security assurance (P1)
Dependencies: EPIC-03, EPIC-05, EPIC-08, EPIC-09.

- **EPIC-11.01: Maintain threat model and data flow inventory.** Document identities, egress, trust boundaries, sensitive fields, threat mitigations and residual risk; verify negative controls.
- **EPIC-11.02: Implement supply-chain and secret assurance.** Add dependency and container scans, SBOM, secret detection and review gates; record findings and remediation or accepted exceptions.
- **EPIC-11.03: Map controls to AI governance frameworks.** Map ISO/IEC 42001 themes and NIST AI RMF to evidence; record gaps, owners and limitations; explicitly avoid certification claims.

## EPIC-12: Release engineering and documentation (P1)
Dependencies: EPIC-01, EPIC-02, EPIC-03, EPIC-04, EPIC-05, EPIC-06, EPIC-07, EPIC-08, EPIC-09, EPIC-10, EPIC-11.

- **EPIC-12.01: Establish versioned releases and CI evidence.** Automated unit, integration and security checks; changelog, versioned artifacts and checksums; require passed checks before release.
- **EPIC-12.02: Write operational runbooks and execute recovery exercise.** Document incident response, backup, restore and rollback; execute synthetic recovery exercise and publish postmortem.
- **EPIC-12.03: Publish reproducible end-to-end case study.** Demonstrate identity, retrieval, tool calls, inference, fail-closed behaviour and audit; publish commands, raw evidence, limits and no claims of real customers.

## Production hardening acceptance criteria

These are additional mandatory exit conditions for the referenced work items, not implemented features. They preserve the 12-epic scope and existing task numbering. Use synthetic data and approved infrastructure. Real inference measurements and live deployment verification must be reported separately from mocked tests.

### [#6: EPIC-02.01](https://github.com/sat0ps/aegis-ai-runtime/issues/6)

- [ ] Validate successful non-streaming upstream responses against typed schemas, including choices, finish reasons, model alias and usage when present; reject malformed JSON, invalid fields and oversized bodies without exposing provider internals.
- [ ] Validate SSE framing and supported event schemas incrementally; test malformed events, truncated streams and compatibility with documented OpenAI API subset.

### [#7: EPIC-02.02](https://github.com/sat0ps/aegis-ai-runtime/issues/7)

- [ ] Enforce a monotonic end-to-end deadline across admission, retries, upstream I/O and streaming; an upstream that continuously emits small chunks must not bypass the total deadline.
- [ ] Bound queues and apply backpressure; release admission leases and HTTP connections on timeout, cancellation, client disconnect and errors.
- [ ] Implement graceful shutdown with readiness withdrawal, bounded drain and cancellation of remaining work; verify no leaked tasks or connections.

### [#8: EPIC-02.03](https://github.com/sat0ps/aegis-ai-runtime/issues/8)

- [ ] Implement per-provider circuit breakers with closed/open/half-open transitions, bounded recovery probes, configurable failure thresholds and cooldown; avoid counting caller errors as provider failures.
- [ ] Separate process liveness from readiness and upstream availability; use bounded, authenticated or synthetic provider probes as appropriate; exclude unhealthy providers without violating routing policy.
- [ ] Enforce finite retry budgets across eligible providers; distinguish failures before and after streaming starts and never silently switch providers mid-stream.
- [ ] Define idempotency and ambiguous retry semantics; deduplicate supported requests or explicitly document when duplicate provider billing cannot be prevented. Test recovery, retry exhaustion, breaker concurrency and readiness transitions.

### [#10: EPIC-03.01](https://github.com/sat0ps/aegis-ai-runtime/issues/10)

- [ ] Replace static demo bearer keys in deployed mode with standard OAuth 2.0/OIDC access-token validation using a trusted issuer and JWKS; derive tenant identity and scopes from verified claims, not arbitrary request headers.
- [ ] Test wrong issuer, audience, signature, algorithm, expiry, missing scopes and key rotation. Keep demo-key mode explicitly local-only; fail closed if identity verification is unavailable.

### [#11: EPIC-03.02](https://github.com/sat0ps/aegis-ai-runtime/issues/11)

- [ ] Persist authoritative tenant routing policies, classification provenance, model price versions and token/expenditure limits.
- [ ] Use atomic PostgreSQL reservations and reconciliation with idempotency keys; reserve conservative estimated usage before dispatch, reconcile actual usage after response, and handle missing usage, cancellation and ambiguous upstream billing without releasing spend prematurely.
- [ ] Test concurrent reservations, rollback, duplicate requests, failed reconciliation and tenant isolation; distinguish estimated spend from actual billed spend.

### [#12: EPIC-03.03](https://github.com/sat0ps/aegis-ai-runtime/issues/12)

- [ ] Enforce distributed per-tenant and global concurrency with Redis atomic operations and expiring, ownership-checked leases; ensure renewal/release does not remove another request's lease.
- [ ] Enforce request and token rate limits across multiple gateway replicas; coordinate with durable budget reservations in #11 to prevent budget overshoot by race.
- [ ] Resolve confidentiality using authenticated tenant policy and trusted classification provenance; caller labels may only make policy more restrictive, never authorise unapproved cloud routing. Unknown labels fail closed; document limitations of classification and DLP.
- [ ] Define Redis outage, partition and lease expiry behaviour. Demonstrate two or more replicas enforcing the same limit, crash recovery, saturation and no unsafe fail-open.

### [#15: EPIC-04.02](https://github.com/sat0ps/aegis-ai-runtime/issues/15)

- [ ] Run live inference smoke tests against an approved real llama.cpp endpoint (and approved cloud endpoint only if available) using synthetic data; record exact model, quantisation, server and hardware configuration, request/response status, streaming and usage limitations.
- [ ] Demonstrate that a private provider outage never sends confidential traffic to cloud. Capture observed upstream requests or equivalent network evidence; do not use employer data or credentials in evidence.

### [#16: EPIC-04.03](https://github.com/sat0ps/aegis-ai-runtime/issues/16)

- [ ] Compare direct inference, Aegis and a pinned Doubleword deployment on identical synthetic workloads; separate mock conformance results from real model measurements.
- [ ] Record raw latency samples, p50/p95/p99, time to first token, throughput, error rates and resource usage with warm-up, sample counts and concurrency; report failed or unavailable paths honestly.

### [#30: EPIC-08.01](https://github.com/sat0ps/aegis-ai-runtime/issues/30)

- [ ] Propagate correlation identifiers and trace context through provider attempts, retries, circuit breaker decisions, admission, quota reconciliation and SSE cancellation; use bounded-cardinality metrics and redact sensitive payloads and credentials.
- [ ] Verify spans and metrics for success, timeout, fallback denial and provider recovery; observability failure must not bypass security policy.

### [#39: EPIC-10.02](https://github.com/sat0ps/aegis-ai-runtime/issues/39)

- [ ] Exercise slow and trickling responses, mid-stream disconnect, circuit open/half-open recovery, unhealthy readiness, Redis outage, lease expiry, concurrent budget reservations and graceful shutdown.
- [ ] Verify finite recovery and retry budgets, no cross-tenant leakage, correct resource release and auditable usage reconciliation. Record fault setup, expected versus actual outcome and raw evidence.

### [#42: EPIC-11.01](https://github.com/sat0ps/aegis-ai-runtime/issues/42)

- [ ] Document trust sources for classifications and identity, caller-controlled metadata, data egress constraints, fail-closed paths and residual risks of misclassification; never claim that labels alone detect confidential content.
- [ ] Map controls to tests for spoofed tenant or classification headers, unauthorised fallback, quota abuse and identity failure; document assumptions and unresolved gaps.
