# Aegis AI Runtime

Self-hosted infrastructure for governed AI runtimes, with a policy-aware model access layer and a roadmap for secure tool execution and agent orchestration. **v0.1 is a tested gateway vertical slice, not a production platform.** Examples and tests use synthetic data. No production deployments or compliance certifications are claimed.

## Problem

Teams need a stable model API that does not expose model credentials, silently leak private inputs during fallback, or allow one client to monopolise inference capacity. Aegis demonstrates those service boundaries before adding agent execution and tools.

```mermaid
flowchart LR
  A[Application] --> B[FastAPI reference gateway]
  B --> C[Identity + classification policy]
  C --> D[Tenant + process admission gate]
  D --> E[Private inference first]
  D -->|Only explicitly public, eligible tenant| F[Approved cloud fallback]
  B --> G[Metadata audit events]
  B -. Future .-> H[MCP / agent runtime]
  G -. Future .-> I[OTel + Langfuse]
```

## Implemented in v0.1

- Versioned `/v1/chat/completions` endpoint with a deliberately limited OpenAI-compatible request shape and generated OpenAPI schema.
- Typed OpenAI-compatible provider adapter, async HTTP connection reuse, explicit connect/read timeouts and no redirects. Expected pre-stream errors use a redacted, request-correlated [API contract](docs/provider-adapters.md).
- Local demo bearer keys or opt-in RS256 [OIDC access-token validation](docs/identity.md) with scoped tenant policy; fixed model alias and fail-fast tenant and process-wide admission limits.
- Default internal classification, private-only tenants and fail-closed demo cloud fallback. OIDC mode blocks caller-authorised cloud egress pending trusted classification.
- Eligible-provider failover for transport failures, 429 and selected 5xx responses **before** streaming starts; no provider switching after a 200 streaming response.
- Validated text-only JSON and SSE response contracts, a shared upstream/streaming deadline, bounded decoded response bytes, admission release on cancellation, request correlation ID and metadata-only audit events at INFO level. See [request lifecycle](docs/request-lifecycle.md).
- Per-provider circuit breakers, bounded retry attempts, passive health observations and routing readiness. See [provider resilience](docs/provider-resilience.md).
- Process-local graceful drain with readiness withdrawal and optional authenticated operator control, plus opt-in bounded model-list checks. See [operational lifecycle](docs/operational-lifecycle.md).
- Optional [Redis-backed distributed admission](docs/distributed-admission.md) with shared tenant/global limits and expiring ownership leases.
- Optional [PostgreSQL usage ledger](docs/budget-ledger.md) with atomic non-streaming reservations, tenant-scoped idempotency and conservative ambiguous-use accounting.
- Deterministic synthetic upstream, automated policy and failure tests, GitHub Actions workflow; see the repository Actions tab for executed test results.

## Run locally

Python 3.12 recommended. Install in a clean virtual environment.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

Terminal 1: `python -m uvicorn aegis.mock:app --host 127.0.0.1 --port 8081`

Terminal 2:

```bash
export LOCAL_URL=http://127.0.0.1:8081/v1
export LOCAL_MODEL=synthetic
export AEGIS_PRIVATE_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
# Save the generated key for your local curl shell only.
python -m uvicorn aegis.app:app --host 127.0.0.1 --port 8000
```

In a third terminal, set `AEGIS_PRIVATE_KEY` to the same demo key, then:

```bash
curl -sS http://127.0.0.1:8000/v1/chat/completions \
  -H "Authorization: Bearer $AEGIS_PRIVATE_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"engineering-assistant","messages":[{"role":"user","content":"Synthetic demo"}],"stream":false}'
```

Interactive OpenAPI docs: http://127.0.0.1:8000/docs . Use `stream:true` and `curl -N` to inspect SSE. To enable the metadata audit logger in a local Python entry point, configure `logging.basicConfig(level=logging.INFO)` before starting Uvicorn; do not enable HTTP payload logging. The synthetic provider is not an LLM and cannot establish model quality or throughput.

For local llama.cpp use `LOCAL_URL=http://127.0.0.1:8080/v1` and set `LOCAL_MODEL` to the actual served model identifier. Optional `LOCAL_KEY` for the upstream. A remote endpoint must be approved and secured before sending any data. Cloud routing is off by default. Explicit cloud configuration requires `CLOUD_URL`, `CLOUD_MODEL`, optional `CLOUD_KEY` and a separate `AEGIS_PUBLIC_KEY`. Never use real confidential data for this reference implementation.

## Evidence and limitations

See `docs/verification.md`, `docs/architecture.md`, `docs/roadmap.md` and `docs/backlog.md`. This version is a reference prototype with optional shared Redis admission (other runtime state remains process-local), caller-declared classification (not DLP), initial durable non-streaming usage budgets but no full rate or expenditure reconciliation, no real issuer interoperability evidence, no MCP transport, no Doubleword deployment, no Langfuse or Agno integration, no Kubernetes deployment, and no measured production SLO. Responses are validated against a deliberately narrow [text-only contract](docs/response-contract.md); real provider compatibility and active inference verification remain unverified. Use it on loopback only. Cloud fallback can incur duplicate inference charges after ambiguous network failures. No benchmark result or compliance certification is claimed.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).
