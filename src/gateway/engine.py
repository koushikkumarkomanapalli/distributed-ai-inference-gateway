"""Core gateway engine: auth/RBAC, quotas, fair scheduling, worker fleet,
AI routing, caching, idempotency, telemetry, audit, chaos hooks."""
import time, uuid, threading
from .store import Store, mask, payload_hash
from .scheduler import FairScheduler, Tenant, QuotaExceeded, LoadShed
from .workers import WorkerFleet, CircuitBreaker
from .routing import Router, ModelError
from .telemetry import Telemetry
from .events import EventBus
from .auth import verify_token, can

class AuthError(Exception): pass
class ForbiddenError(Exception): pass
class NotFoundError(Exception): pass

class GatewayEngine:
    def __init__(self, db_path=":memory:", workers=4, max_queue=50000, fail_models=()):
        self.store = Store(db_path)
        self.scheduler = FairScheduler(max_queue=max_queue)
        self.fleet = WorkerFleet(size=workers)
        self.breaker = CircuitBreaker()
        self.router = Router(fail_models=fail_models)
        self.telemetry = Telemetry()
        self.events = EventBus()
        self.store_failure = False  # chaos hook
        self._stop = threading.Event()
        self._threads = []

    def register_tenant(self, tenant_id, weight=1.0, quota_per_sec=100000, burst=200000):
        t = Tenant(tenant_id, weight, quota_per_sec, burst)
        self.scheduler.register(t)
        return t

    def _auth(self, token, action):
        payload = verify_token(token) if token else None
        if not payload:
            raise AuthError("invalid or expired token")
        if not can(payload["role"], action):
            raise ForbiddenError(f"role {payload['role']} cannot {action}")
        return payload

    def submit(self, token, text, priority=1, idempotency_key=None,
               min_accuracy=0.85, max_cost=None, max_latency_ms=None):
        start = time.perf_counter()
        payload = self._auth(token, "infer")
        tenant_id = payload["tenant_id"]
        if tenant_id not in self.scheduler.tenants:
            self.register_tenant(tenant_id)
        tenant = self.scheduler.tenants[tenant_id]
        self.telemetry.inc("requests_total")
        with self.telemetry.span("submit", tenant_id):
            if not tenant.take_token():
                self.telemetry.inc("requests_error"); self.telemetry.inc("quota_rejected")
                self.store.audit(tenant_id, tenant_id, "quota_rejected")
                raise QuotaExceeded(f"tenant {tenant_id} quota exceeded")
            idem = idempotency_key or uuid.uuid4().hex
            job_id = uuid.uuid4().hex
            clean = mask(text)
            job, created = self.store.create_job(
                job_id, tenant_id, f"{tenant_id}:{idem}", priority,
                {"text": clean, "min_accuracy": min_accuracy,
                 "max_cost": max_cost, "max_latency_ms": max_latency_ms})
            if not created:
                self.telemetry.inc("idempotent_duplicates")
                return {"job_id": job["job_id"], "status": job["status"],
                        "duplicate": True, "tenant_id": tenant_id}
            try:
                self.scheduler.enqueue(tenant_id, priority,
                    {"job_id": job["job_id"], "tenant_id": tenant_id, "text": clean,
                     "enqueued_at": time.perf_counter(), "min_accuracy": min_accuracy,
                     "max_cost": max_cost, "max_latency_ms": max_latency_ms})
            except LoadShed:
                self.store.fail_job(job["job_id"], "load_shed")
                self.telemetry.inc("requests_error"); self.telemetry.inc("load_shed")
                raise
            self.events.publish("inference.jobs", {"job_id": job["job_id"], "tenant_id": tenant_id})
            self.store.audit(tenant_id, tenant_id, "job_submitted", job["job_id"])
            self.fleet.autoscale(self.scheduler.depth())
            self.telemetry.observe("submit_latency_ms", (time.perf_counter()-start)*1000)
            return {"job_id": job["job_id"], "status": "pending",
                    "duplicate": False, "tenant_id": tenant_id}

    def process_one(self):
        job = self.scheduler.dequeue()
        if job is None:
            return False
        queue_delay_ms = (time.perf_counter()-job["enqueued_at"])*1000
        self.telemetry.observe("queue_delay_ms", queue_delay_ms)
        start = time.perf_counter()
        with self.telemetry.span("process", job["tenant_id"], job_id=job["job_id"]):
            worker = self.fleet.pick()
            if worker is None or not self.breaker.allow():
                # requeue once via failure path: mark failed, caller may retry submit
                self.store.fail_job(job["job_id"], "no_healthy_worker_or_circuit_open")
                self.telemetry.inc("requests_error")
                return True
            try:
                if self.store_failure:
                    raise RuntimeError("store failure (chaos)")
                cache_key = payload_hash(job["tenant_id"], job["text"])
                cached = self.store.cache_get(cache_key)
                if cached:
                    result = dict(cached); result["cache_hit"] = True
                    self.telemetry.inc("cache_hits")
                else:
                    result = self.router.infer(job["text"], job["min_accuracy"],
                                               job["max_cost"], job["max_latency_ms"])
                    result["cache_hit"] = False
                    self.store.cache_set(cache_key, result)
                result["worker_id"] = worker.worker_id
                result["worker_version"] = worker.version
                if worker.extra_latency_ms:
                    time.sleep(worker.extra_latency_ms/1000)
                completed = self.store.complete_job(job["job_id"], result, queue_delay_ms)
                if completed:
                    worker.processed += 1
                    self.breaker.record_success()
                    self.events.publish("inference.completed",
                                        {"job_id": job["job_id"], "tenant_id": job["tenant_id"]})
                else:
                    self.telemetry.inc("exactly_once_blocked_duplicates")
            except (ModelError, RuntimeError) as e:
                worker.errors += 1
                self.breaker.record_failure()
                self.store.fail_job(job["job_id"], str(e))
                self.telemetry.inc("requests_error")
            self.telemetry.observe("latency_ms", (time.perf_counter()-start)*1000)
            return True

    def drain(self):
        n = 0
        while self.process_one():
            n += 1
        return n

    def start_workers(self, n=4):
        self._stop.clear()
        for _ in range(n):
            t = threading.Thread(target=self._worker_loop, daemon=True)
            t.start(); self._threads.append(t)
    def _worker_loop(self):
        while not self._stop.is_set():
            if not self.process_one():
                time.sleep(0.001)
    def stop_workers(self):
        self._stop.set()
        for t in self._threads: t.join(timeout=2)
        self._threads = []

    def get_job(self, token, job_id):
        payload = self._auth(token, "read")
        job = self.store.get_job(job_id)
        if not job:
            raise NotFoundError("job not found")
        # tenant isolation: non-admin can only read own jobs
        if payload["role"] != "admin" and job["tenant_id"] != payload["tenant_id"]:
            self.store.audit(payload["tenant_id"], payload["tenant_id"],
                             "cross_tenant_read_blocked", job_id)
            self.telemetry.inc("cross_tenant_blocked")
            raise ForbiddenError("job belongs to another tenant")
        import json
        return {"job_id": job["job_id"], "tenant_id": job["tenant_id"],
                "status": job["status"],
                "result": json.loads(job["result"]) if job["result"] else None,
                "queue_delay_ms": job["queue_delay_ms"]}

    def infer_sync(self, token, text, **kw):
        submitted = self.submit(token, text, **kw)
        self.drain()
        return self.get_job(token, submitted["job_id"])
