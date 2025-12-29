import os
from typing import Dict, Any

# ---- knobs (env vars) ----
# Base infra cost per replica per hour (pick something reasonable for demo)
COST_PER_REPLICA_HR = float(os.getenv("COST_PER_REPLICA_HR", "0.05"))

# Optional per-request cost (set 0 for now unless you want it)
COST_PER_1K_REQ = float(os.getenv("COST_PER_1K_REQ", "0.0"))

# SLA target for p95 latency (sec)
SLA_P95_TARGET_SEC = float(os.getenv("SLA_P95_TARGET_SEC", "0.50"))

# Penalty $/hr when p95 exceeds target (demo knob)
SLA_PENALTY_PER_HR = float(os.getenv("SLA_PENALTY_PER_HR", "2.0"))


def clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def estimate_cost_and_sla(observed: Dict[str, Any]) -> Dict[str, float]:
    """
    observed should contain:
      - replicas (int)
      - rps (float)
      - latency_p95 (float)
    Returns:
      - est_cost_per_hour
      - est_sla_risk (0..1)
      - est_penalty_per_hour
    """
    replicas = int(observed.get("replicas", 0) or 0)
    rps = float(observed.get("rps", 0.0) or 0.0)
    p95 = float(observed.get("latency_p95", 0.0) or 0.0)

    # Cost model
    infra_cost = replicas * COST_PER_REPLICA_HR
    req_cost = (rps * 3600.0 / 1000.0) * COST_PER_1K_REQ
    est_cost_per_hour = infra_cost + req_cost

    # SLA risk: 0 at/below target, grows as p95 exceeds target (cap at 1)
    if SLA_P95_TARGET_SEC <= 0:
        risk = 0.0
    else:
        risk = (p95 - SLA_P95_TARGET_SEC) / SLA_P95_TARGET_SEC
    est_sla_risk = clamp(risk, 0.0, 1.0)

    # Optional penalty if above SLA target
    est_penalty_per_hour = SLA_PENALTY_PER_HR if p95 > SLA_P95_TARGET_SEC else 0.0

    return {
        "est_cost_per_hour": float(est_cost_per_hour),
        "est_sla_risk": float(est_sla_risk),
        "est_penalty_per_hour": float(est_penalty_per_hour),
    }
