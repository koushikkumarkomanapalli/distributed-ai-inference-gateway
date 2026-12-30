# Distributed AI Inference Gateway with Multi-Tenant Scheduling

A local-first, synthetic-data project modelling a high-throughput, multi-tenant
AI inference gateway: tenant isolation, fair-share scheduling, quotas,
backpressure, worker-fleet reliability, AI model routing, telemetry, and
chaos/security testing.

**Synthetic data only.** Tenants, requests, and load are generated locally.
Models are mock/local by default (optional Gemini hook via `GEMINI_API_KEY`).
Results show scheduling, isolation, and recovery behaviour — not production
traffic performance. No real users or real traffic are involved.

## Features

- FastAPI gateway: `POST /token`, `POST /infer`, `GET /jobs/{id}`,
  `GET /health`, `GET /metrics`, `GET /slo`, `GET /dashboard`
- HMAC bearer tokens, RBAC (admin/operator/tenant_user/viewer), tenant isolation
- Per-tenant token-bucket quotas and rate limiting (HTTP 429)
- Priority queues with deficit-style fair-share scheduling across tenants
- Backpressure: bounded queue, low-priority load shedding (HTTP 503)
- Worker fleet simulation: health checks, autoscaling simulation,
  canary version routing, circuit breaker with half-open probe
- AI routing by cost/latency/accuracy, fallback chain, output safety
  validation, response caching
- Idempotency keys with exactly-once job completion (unique key + guarded
  status transition)
- SQLite job/audit store (PostgreSQL-compatible schema; Postgres in
  docker-compose), Redis cache when `REDIS_URL` is set, in-memory otherwise
- Kafka event publishing code path (`KAFKA_BOOTSTRAP`) with local event
  simulation by default; Kafka in docker-compose
- OpenTelemetry-style traces/metrics/structured logs, SLO and error-budget
  calculation, dashboard JSON
- Audit logs, data masking (email/card/phone) before storage
- GitHub Actions CI, Dockerfile, docker-compose (gateway/Redis/Postgres/Kafka),
  Terraform and Azure Bicep skeletons in `infra/`

## Run locally

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
PYTHONPATH=src .venv/bin/uvicorn gateway.app:app --port 8000
# or: docker compose up --build
```

```bash
TOKEN=$(curl -s -X POST localhost:8000/token -H 'content-type: application/json' \
  -d '{"tenant_id":"tenant-a"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["token"])')
curl -s -X POST localhost:8000/infer -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{"text":"hello","idempotency_key":"demo-1"}'
curl -s localhost:8000/slo
```

## Tests and measured results

Test method: unit/integration tests with pytest; security and chaos suites as
scripts; synthetic load test with 20 tenants (tenant-0 submits one third of
requests, an abusive-tenant pattern) and 10,000 requests against the local
in-process engine with 8 worker threads and mock models. Latency is
submit-to-completed timestamp per job. Full output in `results.json`.

```bash
PYTHONPATH=src .venv/bin/python -m pytest tests -q          # 15 passed
PYTHONPATH=src .venv/bin/python scripts/security_test.py
PYTHONPATH=src .venv/bin/python scripts/chaos_test.py
PYTHONPATH=src .venv/bin/python scripts/load_test.py 10000
```

Measured locally (synthetic, mock models, in-process):

| Metric | Result |
|---|---|
| Requests | 10,000 across 20 synthetic tenants |
| Completed / errors | 10,000 / 0 (0% error rate) |
| Throughput | 7,563 requests/second (in-process mock; not network throughput) |
| End-to-end latency p50 / p95 / p99 | 1.02 ms / 1.66 ms / 1.95 ms |
| Queue delay p50 / p95 / p99 | 0.66 ms / 1.27 ms / 1.51 ms |
| Non-abusive tenant fairness (Jain index) | 1.00 (350–352 completions each) |
| Abusive tenant completions | 3,334 (capacity was sufficient; fair scheduling protects completion order, quotas cap abuse in production config) |
| SLO check | availability 1.0 vs 99.9% target, processing p95 0.56 ms vs 500 ms target |

Chaos results: killing 3 of 4 workers still completed 100/100 jobs on the
remaining worker; 20 ms injected latency completed 20/20 jobs; store outage
failed 5/5 jobs during the fault and 20/20 completed after recovery
(circuit-breaker half-open probe, ~0.25 s); primary model failure fell back
to another model successfully.

Security results: cross-tenant job read blocked, invalid token blocked,
viewer role cannot infer, quota blocked the 4th request at burst limit 3,
and email/card/phone masking verified. Blocked attempts are audit-logged.

## Layout

- `src/gateway/` — engine, scheduler, workers, routing, store, auth,
  telemetry, events, FastAPI app
- `tests/` — pytest suite (15 tests)
- `scripts/` — load, chaos, security suites
- `infra/terraform/`, `infra/bicep/` — Azure deployment skeletons
- `DESIGN.md` — component design, error handling, security, scaling, failure modes
