"""Worker fleet simulation: health checks, autoscaling, canary, circuit breaker."""
import time, threading, random

class CircuitBreaker:
    def __init__(self, failure_threshold=5, reset_s=0.2):
        self.failure_threshold, self.reset_s = failure_threshold, reset_s
        self.failures, self.opened_at, self.state = 0, None, "closed"
        self.lock = threading.Lock()
    def allow(self):
        with self.lock:
            if self.state == "open" and time.monotonic()-self.opened_at >= self.reset_s:
                self.state = "half_open"
            return self.state != "open"
    def record_success(self):
        with self.lock: self.failures, self.state = 0, "closed"
    def record_failure(self):
        with self.lock:
            self.failures += 1
            if self.failures >= self.failure_threshold:
                self.state, self.opened_at = "open", time.monotonic()

class Worker:
    def __init__(self, worker_id, version="v1", latency_ms=2.0):
        self.worker_id, self.version, self.latency_ms = worker_id, version, latency_ms
        self.healthy, self.processed, self.errors = True, 0, 0
        self.extra_latency_ms = 0
    def health(self):
        return {"worker_id": self.worker_id, "version": self.version,
                "healthy": self.healthy, "processed": self.processed, "errors": self.errors}

class WorkerFleet:
    def __init__(self, size=4, canary_fraction=0.1):
        self.lock = threading.Lock()
        self.workers = [Worker(f"worker-{i}", "v2-canary" if i == 0 else "v1")
                        for i in range(size)]
        self.canary_fraction = canary_fraction
        self.min_workers, self.max_workers = 2, 16
        self.scale_events = []
        self.rng = random.Random(42)
    def healthy_workers(self):
        return [w for w in self.workers if w.healthy]
    def pick(self):
        healthy = self.healthy_workers()
        if not healthy:
            return None
        canary = [w for w in healthy if w.version == "v2-canary"]
        stable = [w for w in healthy if w.version != "v2-canary"]
        if canary and stable and self.rng.random() < self.canary_fraction:
            return self.rng.choice(canary)
        return min(stable or healthy, key=lambda w: w.processed)
    def kill(self, worker_id):
        for w in self.workers:
            if w.worker_id == worker_id:
                w.healthy = False
    def revive(self, worker_id):
        for w in self.workers:
            if w.worker_id == worker_id:
                w.healthy = True; w.extra_latency_ms = 0
    def autoscale(self, queue_depth):
        """Scale up when queue per healthy worker is high, down when idle."""
        with self.lock:
            healthy = len(self.healthy_workers())
            if queue_depth > healthy*50 and len(self.workers) < self.max_workers:
                nid = f"worker-{len(self.workers)}"
                self.workers.append(Worker(nid))
                self.scale_events.append({"action": "scale_up", "to": len(self.workers),
                                          "queue_depth": queue_depth})
                return "scale_up"
            if queue_depth == 0 and len(self.workers) > self.min_workers:
                self.workers.pop()
                self.scale_events.append({"action": "scale_down", "to": len(self.workers),
                                          "queue_depth": queue_depth})
                return "scale_down"
            return "none"
    def status(self):
        return {"workers": [w.health() for w in self.workers],
                "healthy": len(self.healthy_workers()), "scale_events": self.scale_events}
