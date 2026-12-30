"""Synthetic load test: 20 tenants, >=10,000 requests, local engine.

Measures throughput, p50/p95/p99 end-to-end latency, per-tenant fairness
(Jain index), queue delay, error rate. Synthetic tenants/load only.
"""
import sys, os, time, json, statistics, threading
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from gateway.engine import GatewayEngine
from gateway.auth import issue_token

def run(n_tenants=20, n_requests=10000, abusive_tenant=True):
    engine = GatewayEngine(workers=8)
    tokens = {}
    for i in range(n_tenants):
        tid = f"tenant-{i}"
        # tenant-0 is abusive: submits 5x share; fair scheduling should protect others
        engine.register_tenant(tid, weight=1.0)
        tokens[tid] = issue_token(tid)
    engine.start_workers(8)
    latencies, errors, per_tenant_done = [], 0, {f"tenant-{i}": 0 for i in range(n_tenants)}
    lock = threading.Lock()
    # request plan
    plan = []
    for n in range(n_requests):
        if abusive_tenant and n % 3 == 0:
            plan.append("tenant-0")
        else:
            plan.append(f"tenant-{1 + (n % (n_tenants-1))}")
    submitted = []  # (tenant, job_id, submit_time)
    start = time.perf_counter()
    for n, tid in enumerate(plan):
        try:
            r = engine.submit(tokens[tid], f"synthetic request {n} for {tid}",
                              priority=2 if n % 10 == 0 else 1,
                              idempotency_key=f"load-{n}")
            submitted.append((tid, r["job_id"], time.time()))
        except Exception:
            with lock: errors += 1
    # wait for completion
    deadline = time.time() + 120
    pending = dict((job, (tid, t0)) for tid, job, t0 in submitted)
    while pending and time.time() < deadline:
        done = []
        for job, (tid, t0) in list(pending.items())[:2000]:
            row = engine.store.get_job(job)
            if row and row["status"] in ("completed", "failed"):
                latencies.append(((row["completed_at"] or time.time())-t0)*1000)
                if row["status"] == "completed":
                    per_tenant_done[tid] += 1
                else:
                    errors += 1
                done.append(job)
        for job in done: del pending[job]
        if pending: time.sleep(0.01)
    elapsed = time.perf_counter() - start
    engine.stop_workers()
    latencies.sort()
    def pct(p): return latencies[min(len(latencies)-1, int(p*len(latencies)))] if latencies else 0
    counts = list(per_tenant_done.values())
    jain = (sum(counts)**2) / (len(counts)*sum(c*c for c in counts)) if counts else 0
    # fairness among non-abusive tenants
    others = counts[1:]
    jain_others = (sum(others)**2)/(len(others)*sum(c*c for c in others)) if others else 0
    queue = engine.telemetry.snapshot()["histograms"].get("queue_delay_ms", {})
    result = {
        "synthetic": True, "tenants": n_tenants, "requests": n_requests,
        "completed": sum(counts), "errors": errors,
        "error_rate": errors/n_requests if n_requests else 0,
        "elapsed_s": round(elapsed, 3),
        "throughput_req_per_s": round(n_requests/elapsed, 1),
        "latency_ms": {"p50": round(pct(0.50),2), "p95": round(pct(0.95),2),
                       "p99": round(pct(0.99),2)},
        "queue_delay_ms": {k: round(v,2) if isinstance(v,float) else v for k,v in queue.items()},
        "per_tenant_completed": per_tenant_done,
        "jain_fairness_all": round(jain,4),
        "jain_fairness_non_abusive": round(jain_others,4),
        "cache_hits": engine.telemetry.counters.get("cache_hits",0),
        "model_calls": engine.router.calls, "fallbacks": engine.router.fallbacks,
        "slo": engine.telemetry.slo(),
    }
    return result

if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 10000
    res = run(n_requests=n)
    print(json.dumps(res, indent=2))
    with open(os.path.join(os.path.dirname(__file__), "..", "results.json"), "w") as f:
        json.dump(res, f, indent=2)
