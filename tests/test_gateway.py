import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
import pytest
from gateway.engine import GatewayEngine, AuthError, ForbiddenError
from gateway.scheduler import QuotaExceeded, LoadShed, FairScheduler, Tenant
from gateway.auth import issue_token
from gateway.routing import Router
from gateway.workers import CircuitBreaker, WorkerFleet
from gateway.store import mask

def engine_with(*tenants, **kw):
    e = GatewayEngine(**kw)
    for t in tenants: e.register_tenant(t)
    return e

def test_infer_sync_completes():
    e = engine_with("t1"); r = e.infer_sync(issue_token("t1"), "hello", idempotency_key="a1")
    assert r["status"] == "completed" and r["result"]["model"]

def test_idempotency_exactly_once():
    e = engine_with("t1"); tok = issue_token("t1")
    a = e.submit(tok, "same", idempotency_key="dup")
    b = e.submit(tok, "same", idempotency_key="dup")
    assert a["job_id"] == b["job_id"] and b["duplicate"] is True
    e.drain()
    assert e.get_job(tok, a["job_id"])["status"] == "completed"

def test_cross_tenant_blocked():
    e = engine_with("a", "b")
    job = e.infer_sync(issue_token("a"), "secret", idempotency_key="s1")
    with pytest.raises(ForbiddenError):
        e.get_job(issue_token("b"), job["job_id"])

def test_invalid_token_and_rbac():
    e = engine_with("t1")
    with pytest.raises(AuthError): e.submit("bad.token", "x")
    with pytest.raises(ForbiddenError):
        e.submit(issue_token("t1", role="viewer"), "x")

def test_quota():
    e = GatewayEngine(); e.register_tenant("small", quota_per_sec=0.001, burst=2)
    tok = issue_token("small")
    e.submit(tok, "1", idempotency_key="1"); e.submit(tok, "2", idempotency_key="2")
    with pytest.raises(QuotaExceeded): e.submit(tok, "3", idempotency_key="3")

def test_fair_scheduling_protects_small_tenant():
    s = FairScheduler(); s.register(Tenant("big")); s.register(Tenant("small"))
    for i in range(100): s.enqueue("big", 1, {"tenant_id": "big", "n": i})
    s.enqueue("small", 1, {"tenant_id": "small", "n": 0})
    first_two = [s.dequeue()["tenant_id"] for _ in range(2)]
    assert "small" in first_two  # small tenant not starved behind 100 big jobs

def test_priority_within_tenant():
    s = FairScheduler(); s.register(Tenant("t"))
    s.enqueue("t", 1, {"n": "low"}); s.enqueue("t", 5, {"n": "high"})
    assert s.dequeue()["n"] == "high"

def test_load_shedding():
    e = GatewayEngine(max_queue=2); e.register_tenant("t"); tok = issue_token("t")
    e.submit(tok, "1", priority=1, idempotency_key="1")
    e.submit(tok, "2", priority=1, idempotency_key="2")
    with pytest.raises(LoadShed):
        e.submit(tok, "3", priority=0, idempotency_key="3")

def test_routing_cost_accuracy_and_fallback():
    r = Router()
    assert r.choose(min_accuracy=0.85)["name"] == "local-medium"
    assert r.choose(min_accuracy=0.80)["name"] == "local-small"
    r2 = Router(fail_models={"local-medium"})
    out = r2.infer("text", min_accuracy=0.9)
    assert out["model"] != "local-medium" and out["fallback_from"] == "local-medium"

def test_output_safety_and_masking():
    assert Router.validate_output("api_key=abc") is False
    assert "[email]" in mask("x@y.com") and "[number]" in mask("4111111111111111")

def test_circuit_breaker():
    cb = CircuitBreaker(failure_threshold=2, reset_s=60)
    cb.record_failure(); cb.record_failure()
    assert cb.allow() is False

def test_worker_kill_and_autoscale():
    f = WorkerFleet(size=4); f.kill("worker-1")
    assert len(f.healthy_workers()) == 3
    assert f.autoscale(queue_depth=10000) == "scale_up"

def test_cache_hit():
    e = engine_with("t1"); tok = issue_token("t1")
    e.infer_sync(tok, "repeat text", idempotency_key="c1")
    r = e.infer_sync(tok, "repeat text", idempotency_key="c2")
    assert r["result"]["cache_hit"] is True

def test_chaos_and_security_suites():
    import chaos_test, security_test
    chaos = chaos_test.run()
    assert chaos["worker_kill"]["jobs_completed"] == 100
    assert chaos["store_failure"]["completed_after_recovery"] == 20
    sec = security_test.run()
    assert sec["cross_tenant_read_blocked"] and sec["invalid_token_blocked"]
    assert sec["rbac_viewer_cannot_infer"] and sec["quota_blocked_at_request"] is not None

def test_api():
    from fastapi.testclient import TestClient
    from gateway.app import app
    c = TestClient(app)
    assert c.get("/health").json()["status"] == "ok"
    tok = c.post("/token", json={"tenant_id": "api-tenant"}).json()["token"]
    r = c.post("/infer", json={"text": "hi", "idempotency_key": "api1"},
               headers={"Authorization": f"Bearer {tok}"})
    assert r.status_code == 200
    job_id = r.json()["job_id"]
    import time
    for _ in range(50):
        job = c.get(f"/jobs/{job_id}", headers={"Authorization": f"Bearer {tok}"}).json()
        if job["status"] == "completed": break
        time.sleep(0.05)
    assert job["status"] == "completed"
    assert c.get("/slo").status_code == 200
    assert c.post("/infer", json={"text": "x"}).status_code == 401
