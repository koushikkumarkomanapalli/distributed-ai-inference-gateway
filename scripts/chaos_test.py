"""Chaos suite: worker kill, injected latency, store failure, model failure.
Measures recovery: jobs completed after fault, time to recover."""
import sys, os, time, json
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from gateway.engine import GatewayEngine
from gateway.auth import issue_token

def run():
    out = {}
    # 1. worker kill: kill 3 of 4, remaining must complete jobs; revive = recovery
    e = GatewayEngine(workers=4); e.register_tenant("t1"); tok = issue_token("t1")
    for w in ["worker-1","worker-2","worker-3"]: e.fleet.kill(w)
    t0 = time.perf_counter(); done = 0
    for i in range(100):
        r = e.infer_sync(tok, f"chaos kill {i}", idempotency_key=f"k{i}")
        done += r["status"] == "completed"
    for w in ["worker-1","worker-2","worker-3"]: e.fleet.revive(w)
    out["worker_kill"] = {"killed": 3, "of": 4, "jobs_completed": done, "of_jobs": 100,
                          "healthy_after_revive": len(e.fleet.healthy_workers()),
                          "elapsed_s": round(time.perf_counter()-t0,3)}
    # 2. injected latency on all workers
    e2 = GatewayEngine(workers=2); e2.register_tenant("t1"); tok2 = issue_token("t1")
    for w in e2.fleet.workers: w.extra_latency_ms = 20
    t0 = time.perf_counter(); done = 0
    for i in range(20):
        r = e2.infer_sync(tok2, f"latency {i}", idempotency_key=f"l{i}")
        done += r["status"] == "completed"
    out["injected_latency"] = {"extra_ms_per_job": 20, "jobs_completed": done, "of_jobs": 20,
                               "elapsed_s": round(time.perf_counter()-t0,3)}
    # 3. store failure then recovery
    e3 = GatewayEngine(workers=2); e3.register_tenant("t1"); tok3 = issue_token("t1")
    e3.store_failure = True
    failed = sum(e3.infer_sync(tok3, f"s{i}", idempotency_key=f"s{i}")["status"]=="failed"
                 for i in range(5))
    t0 = time.perf_counter(); e3.store_failure = False; time.sleep(0.25)  # circuit-breaker half-open probe
    recovered = sum(e3.infer_sync(tok3, f"r{i}", idempotency_key=f"r{i}")["status"]=="completed"
                    for i in range(20))
    out["store_failure"] = {"failed_during_outage": failed, "of_jobs": 5,
                            "completed_after_recovery": recovered, "of_recovery_jobs": 20,
                            "recovery_s": round(time.perf_counter()-t0,3)}
    # 4. primary model failure -> fallback
    e4 = GatewayEngine(workers=2, fail_models={"local-medium"})
    e4.register_tenant("t1"); tok4 = issue_token("t1")
    r = e4.infer_sync(tok4, "fallback check", idempotency_key="f1", min_accuracy=0.9)
    out["model_fallback"] = {"status": r["status"], "model_used": r["result"]["model"],
                             "fallback_from": r["result"].get("fallback_from"),
                             "fallbacks": e4.router.fallbacks}
    return out

if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
