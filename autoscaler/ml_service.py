from fastapi import FastAPI
from pydantic import BaseModel
import time

from autoscaler.ml_models import ModelState, Point, hybrid_predict

app = FastAPI(title="Predscale ML Service")

STATE = ModelState(maxlen=180)

class PredictIn(BaseModel):
    service: str
    cpu: float
    rps: float
    latency_p95: float
    replicas: int
    timestamp: float | None = None

@app.post("/predict")
def predict(inp: PredictIn):
    t = float(inp.timestamp or time.time())
    STATE.add(Point(t=t, cpu=float(inp.cpu), rps=float(inp.rps), p95=float(inp.latency_p95), replicas=int(inp.replicas)))

    out = hybrid_predict(STATE)
    return {
        "service": inp.service,
        "predicted_cpu": out["predicted_cpu"],
        "confidence": out["confidence"],
        "model_used": out["model_used"],
        "models": out["models"],   # so worker can print/inspect all 4
        "timestamp": time.time(),
    }
