"""HMAC-signed bearer tokens and RBAC. Local demo secret via env GATEWAY_SECRET."""
import hmac, hashlib, base64, json, os, time

SECRET = os.environ.get("GATEWAY_SECRET", "local-dev-secret-change-me").encode()
ROLES = {"admin": {"*"}, "operator": {"infer", "read", "metrics"},
         "tenant_user": {"infer", "read"}, "viewer": {"read"}}

def issue_token(tenant_id, role="tenant_user", ttl_s=3600):
    payload = {"tenant_id": tenant_id, "role": role, "exp": int(time.time())+ttl_s}
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    sig = hmac.new(SECRET, body.encode(), hashlib.sha256).hexdigest()
    return f"{body}.{sig}"

def verify_token(token):
    try:
        body, sig = token.split(".", 1)
        expected = hmac.new(SECRET, body.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, expected):
            return None
        payload = json.loads(base64.urlsafe_b64decode(body + "="*(-len(body)%4)))
        if payload["exp"] < time.time():
            return None
        return payload
    except Exception:
        return None

def can(role, action):
    perms = ROLES.get(role, set())
    return "*" in perms or action in perms
