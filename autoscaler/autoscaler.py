from dataclasses import dataclass
from typing import Optional
from .models import MetricsEvent


@dataclass
class ScaleDecision:
    service: str
    old_replicas: int
    new_replicas: int
    reason: str


class RuleBasedAutoscaler:
    """
    Super simple autoscaler:
    - If CPU > 75% OR p95 latency > 300ms → scale up by 1
    - If CPU < 30% AND p95 latency < 200ms → scale down by 1
    - Keeps replicas between min_replicas and max_replicas
    """

    def __init__(self, min_replicas: int = 1, max_replicas: int = 20):
        self.min_replicas = min_replicas
        self.max_replicas = max_replicas

    def decide(self, metrics: MetricsEvent) -> Optional[ScaleDecision]:
        current = metrics.replicas
        new_replicas = current
        reason = None

        # Scale up if high load
        if metrics.cpu > 0.75 or metrics.latency_p95 > 300:
            new_replicas = current + 1
            reason = "high_load"

        # Scale down if underutilized
        elif metrics.cpu < 0.30 and metrics.latency_p95 < 200 and current > self.min_replicas:
            new_replicas = current - 1
            reason = "underutilized"

        # Clamp to [min_replicas, max_replicas]
        if new_replicas < self.min_replicas:
            new_replicas = self.min_replicas
        if new_replicas > self.max_replicas:
            new_replicas = self.max_replicas

        # If nothing actually changed, return None
        if new_replicas == current or reason is None:
            return None

        return ScaleDecision(
            service=metrics.service,
            old_replicas=current,
            new_replicas=new_replicas,
            reason=reason,
        )
