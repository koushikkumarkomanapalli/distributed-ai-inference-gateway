"""OpenTelemetry-style traces, metrics and structured logs (stdlib only).

If opentelemetry-sdk is installed it can be wired in deployment; locally
spans/metrics are kept in memory and exposed via /metrics and /slo so the
behaviour is testable without a collector.
"""
import time, uuid, threading, collections, json, logging, os

log = logging.getLogger("gateway")
logging.basicConfig(level=os.environ.get("GATEWAY_LOG_LEVEL","WARNING"), format="%(message)s")

class Telemetry:
    def __init__(self):
        self.lock = threading.Lock()
        self.spans = []
        self.counters = collections.Counter()
        self.histograms = collections.defaultdict(list)
    def span(self, name, tenant_id=None, **attrs):
        return _Span(self, name, tenant_id, attrs)
    def inc(self, name, n=1):
        with self.lock: self.counters[name] += n
    def observe(self, name, value):
        with self.lock: self.histograms[name].append(value)
    def snapshot(self):
        with self.lock:
            hist = {}
            for k, v in self.histograms.items():
                s = sorted(v)
                def pct(p): return s[min(len(s)-1, int(p*len(s)))] if s else 0
                hist[k] = {"count": len(s), "p50": pct(0.50), "p95": pct(0.95), "p99": pct(0.99)}
            return {"counters": dict(self.counters), "histograms": hist, "spans": len(self.spans)}
    def slo(self, target_availability=0.999, target_p95_ms=500):
        snap = self.snapshot()
        total = snap["counters"].get("requests_total", 0)
        errors = snap["counters"].get("requests_error", 0)
        availability = 1 - (errors/total) if total else 1.0
        p95 = snap["histograms"].get("latency_ms", {}).get("p95", 0)
        budget = max(0.0, (1-target_availability)*total)
        return {"target_availability": target_availability, "availability": availability,
                "error_budget_requests": budget, "errors": errors, "total": total,
                "target_p95_ms": target_p95_ms, "p95_ms": p95,
                "slo_met": availability >= target_availability and p95 <= target_p95_ms}

class _Span:
    def __init__(self, tel, name, tenant_id, attrs):
        self.tel, self.name, self.tenant_id, self.attrs = tel, name, tenant_id, attrs
        self.trace_id = uuid.uuid4().hex[:16]
    def __enter__(self):
        self.start = time.perf_counter(); return self
    def __exit__(self, *exc):
        dur_ms = (time.perf_counter()-self.start)*1000
        with self.tel.lock:
            self.tel.spans.append({"trace_id": self.trace_id, "name": self.name,
                "tenant_id": self.tenant_id, "duration_ms": dur_ms, "attrs": self.attrs,
                "error": exc[0] is not None})
        log.info(json.dumps({"trace_id": self.trace_id, "span": self.name,
            "tenant_id": self.tenant_id, "duration_ms": round(dur_ms,3)}))
        return False
