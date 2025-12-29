from fastapi import FastAPI
from typing import Optional
import requests

from .models import MetricsEvent
from .autoscaler import RuleBasedAutoscaler, ScaleDecision
from .executor import ScaleExecutor

app = FastAPI(title="PredScale Autoscaler API")

autoscaler = RuleBasedAutoscaler(min_replicas=1, max_replicas=15)
executor = ScaleExecutor()

ML_URL = "http://127.0.0.1:8001/predict"


@app.get("/health")
def health_check():
    return {"status": "ok"}


def get_ml_prediction(metrics: MetricsEvent) -> dict:
    payload = metrics.model_dump(mode="json")
    r = requests.post(ML_URL, json=payload, timeout=3)
    r.raise_for_status()
    return r.json()


@app.post("/decide")
def decide_scale(metrics: MetricsEvent, apply: bool = False) -> dict:
    """
    Decide scaling action using:
    - ML prediction (predicted_cpu)
    - Rule-based safety (current cpu/latency)
    """
    # 1) Call ML service
    ml = get_ml_prediction(metrics)
    predicted_cpu = float(ml.get("predicted_cpu", 0.0))
    confidence = float(ml.get("confidence", 0.0))

    # 2) Simple hybrid logic (ML helps but rules still protect)
    # If ML strongly predicts high CPU soon, "nudge" cpu upward to trigger early scale.
    hybrid_metrics = metrics
    if confidence >= 0.6 and predicted_cpu > metrics.cpu:
        hybrid_metrics = metrics.model_copy(update={"cpu": predicted_cpu})

    # 3) Decide using (possibly) adjusted cpu
    decision: Optional[ScaleDecision] = autoscaler.decide(hybrid_metrics)

    if decision is None:
        return {
            "action": "no_action",
            "ml": ml,
        }

    response = {
        "action": "scale",
        "service": decision.service,
        "old_replicas": decision.old_replicas,
        "new_replicas": decision.new_replicas,
        "reason": decision.reason,
        "ml": ml,
    }

    if apply:
        result = executor.apply_scale(decision.service, decision.new_replicas)
        response["applied"] = result.success
        response["executor_message"] = result.message
    else:
        response["applied"] = False

    return response
