from datetime import datetime
from pydantic import BaseModel


class MetricsEvent(BaseModel):
    service: str           # which microservice these metrics belong to
    timestamp: datetime    # time of the measurement
    cpu: float             # CPU usage (e.g., 0.72 = 72%)
    rps: float             # requests per second
    latency_p95: float     # 95th percentile latency in ms
    replicas: int          # current number of pods
