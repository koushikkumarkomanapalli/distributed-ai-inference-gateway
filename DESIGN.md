# Design: Distributed AI Inference Gateway (synthetic, local-first)

## Problem

Serve AI inference for many tenants on shared workers without one tenant
starving others, leaking data across tenants, or taking the service down
when a worker, model, or store fails. All tenants, traffic, and models in
this project are synthetic/local; the design targets the production shape.

## Components

```text
Client -> FastAPI gateway (auth/RBAC, quota, masking, audit)
       -> Fair-share scheduler (priority queues per tenant)
       -> Worker fleet (health, canary, circuit breaker, autoscaling sim)
       -> AI router (cost/latency/accuracy, fallback, safety, cache)
       -> Store (SQLite locally / PostgreSQL schema, Redis cache)
       -> Events (local bus / Kafka), Telemetry (traces/metrics/logs, SLO)
```

- **Gateway (`app.py`, `engine.py`)**: token verification, RBAC, quota check,
  payload masking, idempotent job creation, enqueue, audit, telemetry span.
- **Scheduler (`scheduler.py`)**: per-tenant priority heap; dequeue picks the
  tenant with lowest served/weight (deficit-style fair share), then highest
  priority job in that tenant. Bounded queue sheds low-priority work first.
- **Workers (`workers.py`)**: simulated fleet with health flags, canary
  version taking a small traffic fraction, autoscaling rules on queue depth,
  circuit breaker (closed/open/half-open) around downstream failures.
- **Router (`routing.py`)**: model profiles (cost, latency, accuracy);
  cheapest model meeting accuracy/cost/latency constraints, fallback chain on
  model failure, output safety validation, optional Gemini hook.
- **Store (`store.py`)**: jobs + audit tables; unique idempotency key;
  exactly-once completion via guarded `pending -> completed` transition;
  Redis cache when configured, in-memory otherwise.
- **Telemetry (`telemetry.py`)**: OpenTelemetry-style spans, counters,
  latency histograms (p50/p95/p99), structured JSON logs, SLO/error budget.
- **Events (`events.py`)**: local event simulation; Kafka producer path when
  `KAFKA_BOOTSTRAP` is set (Kafka/Event Hubs in deployment).

## Error handling

- Invalid/expired token: 401. Wrong role or cross-tenant read: 403, audit-logged.
- Quota exceeded: 429 with per-tenant token bucket (burst + refill rate).
- Queue full: low-priority load shedding with 503; high-priority still admitted.
- Model failure: fallback to next model; all-models-failed marks job failed.
- Worker loss: unhealthy workers excluded from picking; remaining fleet serves.
- Store failure: jobs fail explicitly, circuit breaker opens after repeated
  failures, half-open probe allows recovery without a retry storm.
- Duplicate submit: same idempotency key returns the existing job; duplicate
  completion is blocked by the guarded transition (exactly-once effect).

## Security

- HMAC-signed tokens locally; replace with Entra ID/OIDC in deployment.
- RBAC roles; tenant isolation enforced on every job read (admin exception).
- Data masking (email, card, phone) before storage/logging.
- Audit log for submissions, quota rejections, cross-tenant attempts.
- Secrets via environment only; no keys in code. Output safety validation
  blocks secret-like model output.

## Scaling

- Stateless gateway replicas behind a load balancer; scheduler/workers scale
  horizontally (queue depth drives autoscaling simulation; Container Apps
  scale rules in `infra/`).
- PostgreSQL for jobs/audit, Redis for cache/rate-limit state, Kafka/Event
  Hubs for job/completion events, Application Insights for telemetry.
- Partitioning path: shard queues by tenant hash; fair-share weights per
  tenant tier; per-tenant concurrency caps in addition to rate quotas.
- Known local limits: in-process scheduler/store and mock models; measured
  throughput is not network or production throughput.

## Failure modes and mitigations

| Failure | Behaviour | Mitigation |
|---|---|---|
| Abusive tenant flood | Quota 429s; fair scheduling protects other tenants' order | Token bucket, weights, load shedding |
| Worker crash | Jobs route to healthy workers | Health checks, autoscaling, canary isolation |
| Model outage | Fallback chain serves from another model | Router fallback, circuit breaker |
| Store outage | Explicit job failure, breaker opens | Half-open recovery, idempotent resubmit |
| Retry storm | Duplicates collapse on idempotency key | Exactly-once completion guard |
| Cross-tenant access | 403 + audit event | Isolation check on every read |
| Latency injection | Queue delay/latency histograms move; SLO tracks p95 | Telemetry, error budget, autoscaling |

## Testing

Pytest unit/integration suite (15 tests), security suite (isolation, quota,
invalid token, RBAC, masking), chaos suite (worker kill, latency, store
failure, model fallback), synthetic load test (20 tenants, 10,000 requests,
throughput/latency/fairness/queue delay/error rate). Measured results and
method are in `README.md` and `results.json`. Synthetic results demonstrate
scheduling, isolation, and recovery behaviour, not production performance.
