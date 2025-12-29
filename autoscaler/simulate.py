import math
import random
import time
from datetime import datetime

import requests

from .models import MetricsEvent

API_URL = "http://127.0.0.1:8000/decide"


def generate_fake_metrics(t: int, replicas: int) -> MetricsEvent:
    service = "demo-service"

    base_load = 0.5 + 0.4 * math.sin(t / 20.0)
    if random.random() < 0.05:
        base_load += random.uniform(0.2, 0.4)

    cpu_per_replica = base_load / max(replicas, 1)
    cpu_per_replica = max(0.0, min(1.2, cpu_per_replica))

    rps = base_load * 400 + random.uniform(-30, 30)
    latency_p95 = 120 + 400 * max(cpu_per_replica - 0.5, 0) + random.uniform(-20, 20)

    return MetricsEvent(
        service=service,
        timestamp=datetime.utcnow(),
        cpu=cpu_per_replica,
        rps=max(0.0, rps),
        latency_p95=max(50.0, latency_p95),
        replicas=replicas,
    )


def call_autoscaler_api(metrics: MetricsEvent) -> dict:
    # Pydantic model -> dict -> JSON
    payload = metrics.model_dump(mode="json")
    resp = requests.post(API_URL, json=payload, timeout=3)
    resp.raise_for_status()
    return resp.json()


def main():
    replicas = 3
    print(f"Starting simulation with {replicas} replicas...\n")

    for t in range(0, 150):
        metrics = generate_fake_metrics(t, replicas)
        result = call_autoscaler_api(metrics)

        cpu_pct = metrics.cpu * 100
        print(
            f"[t={t:03d}] cpu={cpu_pct:5.1f}%  "
            f"rps={metrics.rps:6.1f}  "
            f"lat_p95={metrics.latency_p95:6.1f}ms  "
            f"replicas={replicas}  "
            f"api_action={result.get('action')}"
        )

        # If API says scale, update our local replica count for the next loop
        if result.get("action") == "scale":
            new_replicas = int(result["new_replicas"])
            print(
                f"  → API DECISION: {replicas} → {new_replicas} "
                f"({result.get('reason')})"
            )
            replicas = new_replicas

        time.sleep(0.05)


if __name__ == "__main__":
    main()
