"""Tenant quotas (token bucket), priority queues, fair-share scheduling,
backpressure / load shedding."""
import time, threading, heapq, itertools, collections

class QuotaExceeded(Exception): pass
class LoadShed(Exception): pass

class Tenant:
    def __init__(self, tenant_id, weight=1.0, quota_per_sec=1000, burst=2000):
        self.tenant_id, self.weight = tenant_id, weight
        self.quota_per_sec, self.burst = quota_per_sec, burst
        self.tokens = burst
        self.last_refill = time.monotonic()
        self.served = 0
        self.rejected_quota = 0
    def take_token(self):
        now = time.monotonic()
        self.tokens = min(self.burst, self.tokens + (now-self.last_refill)*self.quota_per_sec)
        self.last_refill = now
        if self.tokens >= 1:
            self.tokens -= 1; return True
        self.rejected_quota += 1; return False

class FairScheduler:
    """Deficit-style fair share: pick tenant with lowest served/weight,
    highest priority job first within that tenant."""
    def __init__(self, max_queue=50000):
        self.lock = threading.Lock()
        self.tenants = {}
        self.queues = collections.defaultdict(list)  # tenant -> heap (-priority, seq, job)
        self.seq = itertools.count()
        self.max_queue = max_queue
        self.shed = 0
    def register(self, tenant):
        self.tenants[tenant.tenant_id] = tenant
    def depth(self):
        return sum(len(q) for q in self.queues.values())
    def enqueue(self, tenant_id, priority, job):
        with self.lock:
            if self.depth() >= self.max_queue:
                # load shedding: shed lowest priority work first
                if priority <= 0:
                    self.shed += 1
                    raise LoadShed("queue full, low-priority load shed")
            heapq.heappush(self.queues[tenant_id], (-priority, next(self.seq), job))
    def dequeue(self):
        with self.lock:
            candidates = [t for t, q in self.queues.items() if q]
            if not candidates:
                return None
            tenant_id = min(candidates,
                            key=lambda t: self.tenants[t].served / self.tenants[t].weight)
            _, _, job = heapq.heappop(self.queues[tenant_id])
            self.tenants[tenant_id].served += 1
            return job
