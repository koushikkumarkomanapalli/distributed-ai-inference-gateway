"""SQLite job/audit store (PostgreSQL-compatible schema) + cache.

Cache: Redis when REDIS_URL is set and redis-py installed, else in-memory.
Exactly-once completion is enforced by a UNIQUE idempotency key and a
guarded status transition (pending -> completed only once).
"""
import sqlite3, threading, json, time, os, hashlib

class Store:
    def __init__(self, path=":memory:"):
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.cache = {}
        self.redis = None
        if os.environ.get("REDIS_URL"):
            try:
                import redis  # optional
                self.redis = redis.from_url(os.environ["REDIS_URL"])
                self.redis.ping()
            except Exception:
                self.redis = None
        with self.lock:
            self.db.executescript("""
            CREATE TABLE IF NOT EXISTS jobs(
              job_id TEXT PRIMARY KEY, tenant_id TEXT, idempotency_key TEXT UNIQUE,
              status TEXT, priority INTEGER, payload TEXT, result TEXT,
              created_at REAL, completed_at REAL, queue_delay_ms REAL);
            CREATE TABLE IF NOT EXISTS audit(
              id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, tenant_id TEXT,
              actor TEXT, action TEXT, detail TEXT);
            """)
            self.db.commit()
    # cache
    def cache_get(self, key):
        if self.redis:
            v = self.redis.get(key)
            return json.loads(v) if v else None
        return self.cache.get(key)
    def cache_set(self, key, value):
        if self.redis:
            self.redis.set(key, json.dumps(value), ex=300)
        else:
            self.cache[key] = value
    def cache_clear(self):
        self.cache.clear()
    # jobs
    def create_job(self, job_id, tenant_id, idem_key, priority, payload):
        """Returns (job_dict, created_bool). Duplicate idem key returns existing."""
        with self.lock:
            cur = self.db.execute(
                "INSERT OR IGNORE INTO jobs VALUES (?,?,?,?,?,?,?,?,NULL,NULL)",
                (job_id, tenant_id, idem_key, "pending", priority,
                 json.dumps(payload), None, time.time()))
            self.db.commit()
            created = cur.rowcount == 1
            row = self.db.execute("SELECT * FROM jobs WHERE idempotency_key=?",
                                  (idem_key,)).fetchone()
            return dict(row), created
    def complete_job(self, job_id, result, queue_delay_ms):
        """Guarded transition: only first completion wins (exactly-once)."""
        with self.lock:
            cur = self.db.execute(
                "UPDATE jobs SET status='completed', result=?, completed_at=?, queue_delay_ms=? "
                "WHERE job_id=? AND status='pending'",
                (json.dumps(result), time.time(), queue_delay_ms, job_id))
            self.db.commit()
            return cur.rowcount == 1
    def fail_job(self, job_id, error):
        with self.lock:
            cur = self.db.execute(
                "UPDATE jobs SET status='failed', result=? WHERE job_id=? AND status='pending'",
                (json.dumps({"error": error}), job_id))
            self.db.commit()
            return cur.rowcount == 1
    def get_job(self, job_id):
        with self.lock:
            row = self.db.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            return dict(row) if row else None
    def audit(self, tenant_id, actor, action, detail=""):
        with self.lock:
            self.db.execute("INSERT INTO audit(ts,tenant_id,actor,action,detail) VALUES (?,?,?,?,?)",
                            (time.time(), tenant_id, actor, action, detail))
            self.db.commit()
    def audit_rows(self):
        with self.lock:
            return [dict(r) for r in self.db.execute("SELECT * FROM audit ORDER BY id")]

def mask(text):
    """Mask emails, long digit runs (cards/phones) in payloads/logs."""
    import re
    text = re.sub(r"[\w.+-]+@[\w-]+\.[\w.]+", "[email]", text)
    text = re.sub(r"\b\d{12,19}\b", "[number]", text)
    text = re.sub(r"\b\d{10}\b", "[phone]", text)
    return text

def payload_hash(tenant_id, text):
    return hashlib.sha256(f"{tenant_id}:{text}".encode()).hexdigest()
