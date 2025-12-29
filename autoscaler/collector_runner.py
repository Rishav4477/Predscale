# autoscaler/collector_runner.py
import json
import os
import re
import time
import subprocess
from typing import Optional

import requests
from kafka import KafkaProducer


def env(name: str, default: str) -> str:
    v = os.getenv(name)
    return v if v not in (None, "") else default


PROM_URL = env("PROM_URL", "http://localhost:9090")
KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_METRICS = env("TOPIC_METRICS", "metrics")

SERVICE = env("SERVICE", "http-demo")
NAMESPACE = env("NAMESPACE", "default")
POD_REGEX = env("POD_REGEX", r"http-demo-.*")
DEPLOYMENT = env("DEPLOYMENT", "http-demo")

SCRAPE_SEC = float(env("SCRAPE_SEC", "5"))

# ✅ CPU query you showed works (NO container filters)
CPU_Q = env(
    "CPU_QUERY",
    f'sum(rate(container_cpu_usage_seconds_total{{namespace="{NAMESPACE}",pod=~"{POD_REGEX}"}}[1m]))'
)

# These may vary depending on your stack; keep as env overrides.
# If they don’t exist in your Prometheus, they will return empty -> we treat as 0.
RPS_Q = env(
    "RPS_QUERY",
    # common fallbacks: try service/pod labels; adjust if your metric names differ
    f'sum(rate(http_requests_total{{namespace="{NAMESPACE}",pod=~"{POD_REGEX}"}}[1m]))'
)

LAT_P95_Q = env(
    "LAT_P95_QUERY",
    # common histogram name; override if yours differs
    f'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{{namespace="{NAMESPACE}",pod=~"{POD_REGEX}"}}[5m])) by (le))'
)


def prom_instant(query: str) -> Optional[float]:
    try:
        r = requests.get(f"{PROM_URL}/api/v1/query", params={"query": query}, timeout=5)
        r.raise_for_status()
        data = r.json()
        res = data.get("data", {}).get("result", [])
        if not res:
            return None
        # result is [[ts, "value"]]
        v = res[0].get("value", [None, None])[1]
        return float(v)
    except Exception:
        return None


def get_replicas_kubectl() -> Optional[int]:
    try:
        out = subprocess.check_output(
            ["kubectl", "-n", NAMESPACE, "get", "deploy", DEPLOYMENT, "-o", "jsonpath={.status.replicas}"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        if out == "":
            return None
        return int(out)
    except Exception:
        return None


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda d: json.dumps(d).encode("utf-8"),
        linger_ms=10,
    )

    print("Collector runner started.")
    print(f" - Reading from Prometheus: {PROM_URL}")
    print(f" - Publishing to Kafka topic: {TOPIC_METRICS}")
    print(f" - Target service: {SERVICE}")
    print(f" - Namespace: {NAMESPACE}")
    print(f" - Pod regex: {POD_REGEX}")
    print(f" - Deployment: {DEPLOYMENT}")
    print(f" - CPU_QUERY: {CPU_Q}")

    while True:
        ts = time.time()

        cpu = prom_instant(CPU_Q)
        rps = prom_instant(RPS_Q)
        lat_p95 = prom_instant(LAT_P95_Q)

        # Treat missing as 0 (but you’ll see it in logs)
        cpu = float(cpu) if cpu is not None else 0.0
        rps = float(rps) if rps is not None else 0.0
        lat_p95 = float(lat_p95) if lat_p95 is not None else 0.0

        replicas = get_replicas_kubectl()
        replicas_out = replicas if replicas is not None else -1

        msg = {
            "service": SERVICE,
            "namespace": NAMESPACE,
            "timestamp": ts,
            # ✅ unified keys that worker will read
            "cpu": cpu,
            "rps": rps,
            "latency_p95": lat_p95,
            "replicas": replicas_out,
        }

        producer.send(TOPIC_METRICS, msg)
        producer.flush(timeout=2)

        rep_str = "?" if replicas is None else str(replicas)
        print(
            f"published metrics -> service={SERVICE} cpu={cpu:.6f} rps={rps:.2f} "
            f"lat_p95={lat_p95:.3f} replicas={rep_str}"
        )
        time.sleep(SCRAPE_SEC)


if __name__ == "__main__":
    main()
