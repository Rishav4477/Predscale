from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, List, Optional

import requests

from .models import MetricsEvent


# ---------- Interface (so we can swap implementations easily) ----------

class MetricsSource(Protocol):
    def fetch(self) -> List[MetricsEvent]:
        """Return a batch of metrics events (usually 1 per service)."""
        ...


# ---------- Fake Source (works without infra) ----------

@dataclass
class FakeMetricsSource:
    service: str = "demo-service"
    replicas: int = 3
    cpu: float = 0.2
    rps: float = 50.0
    latency_p95: float = 120.0

    def fetch(self) -> List[MetricsEvent]:
        # simple drift logic
        self.cpu = min(1.2, max(0.0, self.cpu + 0.05))
        self.rps = self.rps + 20
        self.latency_p95 = self.latency_p95 + (50 if self.cpu > 0.7 else -10)
        self.latency_p95 = max(50.0, self.latency_p95)

        return [
            MetricsEvent(
                service=self.service,
                timestamp=datetime.utcnow(),
                cpu=float(self.cpu),
                rps=float(self.rps),
                latency_p95=float(self.latency_p95),
                replicas=int(self.replicas),
            )
        ]


# ---------- Prometheus Source (real metrics via Prometheus HTTP API) ----------

@dataclass
class PrometheusMetricsSource:
    """
    Reads metrics from Prometheus HTTP API (/api/v1/query).

    Assumes:
      - You deployed the FastAPI app as "http-demo" in namespace "default"
      - Prometheus scrapes it via ServiceMonitor
      - Your app exposes /metrics with:
          - http_requests_total
          - http_request_duration_seconds_bucket
    """

    prometheus_url: str
    service: str = "http-demo"
    replicas: int = 1

    # --- PromQL queries ---
    # CPU cores used across containers for http-demo pods
    cpu_query: str = (
        'sum(rate(container_cpu_usage_seconds_total{namespace="default",pod=~"http-demo-.*",container!="POD"}[1m]))'
    )

    # Requests per second across http-demo pods
    rps_query: str = (
        'sum(rate(http_requests_total{namespace="default",pod=~"http-demo-.*"}[1m]))'
    )

    # p95 latency in seconds -> we'll convert to ms in code
    latency_query: str = (
        'histogram_quantile(0.95, '
        'sum(rate(http_request_duration_seconds_bucket{namespace="default",pod=~"http-demo-.*"}[1m])) by (le))'
    )

    def _query(self, promql: str) -> Optional[float]:
        """
        Run an instant Prometheus query. Returns a float or None if unavailable.
        """
        try:
            r = requests.get(
                f"{self.prometheus_url}/api/v1/query",
                params={"query": promql},
                timeout=3,
            )
            r.raise_for_status()
            data = r.json()

            result = data.get("data", {}).get("result", [])
            if not result:
                return None

            # Prometheus format: result[0]["value"] = [ <timestamp>, "<string-number>" ]
            value = result[0].get("value")
            if not value or len(value) < 2:
                return None

            return float(value[1])
        except Exception:
            return None

    def fetch(self) -> List[MetricsEvent]:
        cpu = self._query(self.cpu_query)
        rps = self._query(self.rps_query)
        lat_sec = self._query(self.latency_query)

        # Convert seconds -> ms (Prometheus histogram bucket metric is in seconds)
        latency_ms = float(lat_sec) * 1000.0 if lat_sec is not None else 0.0

        return [
            MetricsEvent(
                service=self.service,
                timestamp=datetime.utcnow(),
                cpu=float(cpu) if cpu is not None else 0.0,
                rps=float(rps) if rps is not None else 0.0,
                latency_p95=float(latency_ms),
                replicas=int(self.replicas),
            )
        ]
