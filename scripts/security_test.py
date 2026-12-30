"""Security suite: cross-tenant isolation, quota, invalid token, RBAC, masking."""
import sys, os, json
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from gateway.engine import GatewayEngine, AuthError, ForbiddenError
from gateway.scheduler import QuotaExceeded
from gateway.auth import issue_token
from gateway.store import mask

def run():
    e = GatewayEngine(workers=2)
    e.register_tenant("tenant-a"); e.register_tenant("tenant-b")
    e.register_tenant("tenant-small", quota_per_sec=0.001, burst=3)
    ta, tb = issue_token("tenant-a"), issue_token("tenant-b")
    job = e.infer_sync(ta, "private tenant a data", idempotency_key="sec1")
    cross_blocked = False
    try: e.get_job(tb, job["job_id"])
    except ForbiddenError: cross_blocked = True
    invalid_blocked = False
    try: e.submit("bad.token", "x")
    except AuthError: invalid_blocked = True
    viewer = issue_token("tenant-a", role="viewer")
    rbac_blocked = False
    try: e.submit(viewer, "x")
    except ForbiddenError: rbac_blocked = True
    ts = issue_token("tenant-small"); quota_blocked_at = None
    for i in range(10):
        try: e.submit(ts, f"q{i}", idempotency_key=f"q{i}")
        except QuotaExceeded: quota_blocked_at = i+1; break
    masked = mask("mail me at a@b.com card 4111111111111111 phone 9876543210")
    return {"cross_tenant_read_blocked": cross_blocked,
            "invalid_token_blocked": invalid_blocked,
            "rbac_viewer_cannot_infer": rbac_blocked,
            "quota_blocked_at_request": quota_blocked_at,
            "masking": masked,
            "audit_actions": [r["action"] for r in e.store.audit_rows()]}

if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
