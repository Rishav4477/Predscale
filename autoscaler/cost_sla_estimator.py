# autoscaler/cost_sla_estimator.py
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class EstimatorConfig:
    cost_per_replica_hr: float = 0.05
    sla_p95_target_sec: float = 0.50
    sla_penalty_per_hr: float = 2.0


def estimate_cost_and_sla(*, replicas: int, latency_p95_sec: float, cfg: EstimatorConfig) -> dict:
    """
    Returns a dict in the exact shape the dashboard expects under decision["estimates"].
    - est_cost_per_hour: linear cost model
    - est_sla_risk: 0..1 risk score based on p95 vs target
    - est_penalty_per_hour: penalty_per_hr * risk
    """
    reps = max(0, int(replicas))
    p95 = max(0.0, float(latency_p95_sec))

    est_cost_per_hour = reps * float(cfg.cost_per_replica_hr)

    # Risk model:
    # - 0 when p95 <= target
    # - linearly rises to 1 as p95 reaches 2x target (and clamps)
    tgt = max(1e-9, float(cfg.sla_p95_target_sec))
    if p95 <= tgt:
        est_sla_risk = 0.0
    else:
        est_sla_risk = (p95 - tgt) / tgt
        if est_sla_risk > 1.0:
            est_sla_risk = 1.0

    est_penalty_per_hour = float(cfg.sla_penalty_per_hr) * est_sla_risk

    return {
        "est_cost_per_hour": float(est_cost_per_hour),
        "est_sla_risk": float(est_sla_risk),
        "est_penalty_per_hour": float(est_penalty_per_hour),
    }
