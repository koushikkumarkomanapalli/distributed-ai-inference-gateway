"""FastAPI gateway. Synthetic/local-first; mock models by default."""
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel
from .engine import GatewayEngine, AuthError, ForbiddenError, NotFoundError
from .scheduler import QuotaExceeded, LoadShed
from .auth import issue_token

app = FastAPI(title="Distributed AI Inference Gateway (synthetic)")
engine = GatewayEngine(workers=4)
engine.start_workers(4)

class InferRequest(BaseModel):
    text: str
    priority: int = 1
    idempotency_key: str | None = None
    min_accuracy: float = 0.85
    max_cost: float | None = None
    max_latency_ms: float | None = None

class TokenRequest(BaseModel):
    tenant_id: str
    role: str = "tenant_user"

def _token(authorization):
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "missing bearer token")
    return authorization[7:]

@app.get("/health")
def health():
    return {"status": "ok", "synthetic": True, "fleet": engine.fleet.status(),
            "queue_depth": engine.scheduler.depth()}

@app.post("/token")
def token(req: TokenRequest):
    # Local demo token issuer; replace with real IdP (Entra ID) in deployment.
    engine.register_tenant(req.tenant_id)
    return {"token": issue_token(req.tenant_id, req.role), "tenant_id": req.tenant_id}

@app.post("/infer")
def infer(req: InferRequest, authorization: str = Header(default=None)):
    try:
        return engine.submit(_token(authorization), req.text, req.priority,
                             req.idempotency_key, req.min_accuracy,
                             req.max_cost, req.max_latency_ms)
    except AuthError as e: raise HTTPException(401, str(e))
    except ForbiddenError as e: raise HTTPException(403, str(e))
    except QuotaExceeded as e: raise HTTPException(429, str(e))
    except LoadShed as e: raise HTTPException(503, str(e))

@app.get("/jobs/{job_id}")
def get_job(job_id: str, authorization: str = Header(default=None)):
    try:
        return engine.get_job(_token(authorization), job_id)
    except AuthError as e: raise HTTPException(401, str(e))
    except ForbiddenError as e: raise HTTPException(403, str(e))
    except NotFoundError as e: raise HTTPException(404, str(e))

@app.get("/metrics")
def metrics():
    return engine.telemetry.snapshot()

@app.get("/slo")
def slo():
    return engine.telemetry.slo()

@app.get("/dashboard")
def dashboard():
    """SLO dashboard data (JSON) for a frontend / Grafana-style panel."""
    return {"slo": engine.telemetry.slo(), "metrics": engine.telemetry.snapshot(),
            "fleet": engine.fleet.status(), "queue_depth": engine.scheduler.depth(),
            "events": engine.events.count(), "synthetic": True}
