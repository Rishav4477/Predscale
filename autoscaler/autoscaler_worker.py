import os
import json
import time
import math
import subprocess
from typing import Any, Dict, Optional

import requests

# kafka-python
from kafka import KafkaConsumer, KafkaProducer


# ----------------------------
# Env / Config
# ----------------------------
SERVICE = os.getenv("SERVICE", "http-demo")
NAMESPACE = os.getenv("NAMESPACE", "default")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
METRICS_TOPIC = os.getenv("METRICS_TOPIC", "metrics")
DECISIONS_TOPIC = os.getenv("DECISIONS_TOPIC", "decisions")

APPLY = os.getenv("APPLY", "0").strip() == "1"

CPU_TARGET = float(os.getenv("CPU_TARGET", "0.70"))
MIN_REPLICAS = int(os.getenv("MIN_REPLICAS", "1"))
MAX_REPLICAS = int(os.getenv("MAX_REPLICAS", "6"))

SCALE_UP_STEP = int(os.getenv("SCALE_UP_STEP", "1"))
SCALE_DOWN_STEP = int(os.getenv("SCALE_DOWN_STEP", "1"))

SCALE_UP_COOLDOWN_SEC = int(os.getenv("SCALE_UP_COOLDOWN_SEC", "10"))
SCALE_DOWN_COOLDOWN_SEC = int(os.getenv("SCALE_DOWN_COOLDOWN_SEC", "20"))

# Aggression multiplier for more “aggressive” scaling using predicted CPU
AGGRESSION = float(os.getenv("AGGRESSION", "1.0"))

# ML endpoint
ML_URL = os.getenv("ML_URL", "http://127.0.0.1:8001/predict").strip()

# Cost/SLA estimator knobs
COST_PER_REPLICA_HR = float(os.getenv("COST_PER_REPLICA_HR", "0.05"))
SLA_P95_TARGET_SEC = float(os.getenv("SLA_P95_TARGET_SEC", "0.50"))
SLA_PENALTY_PER_HR = float(os.getenv("SLA_PENALTY_PER_HR", "2.0"))

# loop timing
POLL_SEC = float(os.getenv("WORKER_POLL_SEC", "2.0"))


# ----------------------------
# Helpers
# ----------------------------
def clamp(x: int, lo: int, hi: int) -> int:
    return max(lo, min(hi, x))


def now_ts() -> float:
    return time.time()


def estimate_cost_and_sla(new_replicas: int, observed_p95: float) -> Dict[str, float]:
    """
    Simple estimator:
      - cost/hr scales linearly with replicas
      - SLA risk is 0 if p95 <= target, else increases up to 1
      - penalty/hr = risk * SLA_PENALTY_PER_HR
    """
    est_cost_per_hour = float(new_replicas) * COST_PER_REPLICA_HR

    if observed_p95 <= SLA_P95_TARGET_SEC:
        risk = 0.0
    else:
        # normalize how far above target we are (cap at 1)
        # e.g. if target=0.5 and p95=1.0 => (1.0-0.5)/0.5 = 1.0
        risk = min(1.0, (observed_p95 - SLA_P95_TARGET_SEC) / max(1e-9, SLA_P95_TARGET_SEC))

    est_penalty_per_hour = risk * SLA_PENALTY_PER_HR
    return {
        "est_cost_per_hour": est_cost_per_hour,
        "est_sla_risk": float(risk),
        "est_penalty_per_hour": float(est_penalty_per_hour),
    }


# ----------------------------
# K8s scaler (python client if available, else kubectl fallback)
# ----------------------------
class K8sScaler:
    def __init__(self, namespace: str, deployment: str):
        self.namespace = namespace
        self.deployment = deployment
        self._mode = None  # "py" or "kubectl"
        self._apps_v1 = None

        # try python client first
        try:
            from kubernetes import client, config  # type: ignore
            try:
                config.load_kube_config()
            except Exception:
                # in-cluster fallback
                config.load_incluster_config()

            self._apps_v1 = client.AppsV1Api()
            self._mode = "py"
        except Exception:
            self._mode = "kubectl"

    def get_current_replicas(self) -> Optional[int]:
        try:
            if self._mode == "py":
                dep = self._apps_v1.read_namespaced_deployment_scale(
                    name=self.deployment, namespace=self.namespace
                )
                return int(dep.status.replicas or 0)
            else:
                cmd = [
                    "kubectl",
                    "-n",
                    self.namespace,
                    "get",
                    "deploy",
                    self.deployment,
                    "-o",
                    "json",
                ]
                out = subprocess.check_output(cmd, stderr=subprocess.STDOUT).decode("utf-8")
                d = json.loads(out)
                return int(d.get("spec", {}).get("replicas", 0))
        except Exception:
            return None

    def scale(self, replicas: int) -> (bool, Optional[str]):
        replicas = int(replicas)
        try:
            if self._mode == "py":
                body = {"spec": {"replicas": replicas}}
                self._apps_v1.patch_namespaced_deployment_scale(
                    name=self.deployment, namespace=self.namespace, body=body
                )
                return True, None

            # kubectl fallback
            cmd = [
                "kubectl",
                "-n",
                self.namespace,
                "scale",
                "deployment",
                self.deployment,
                f"--replicas={replicas}",
            ]
            out = subprocess.check_output(cmd, stderr=subprocess.STDOUT).decode("utf-8")
            return True, out.strip()
        except subprocess.CalledProcessError as e:
            return False, e.output.decode("utf-8", errors="replace")
        except Exception as e:
            return False, str(e)


# ----------------------------
# ML call
# ----------------------------
def ml_predict(service: str, cpu: float, rps: float, latency_p95: float, replicas: int) -> Dict[str, Any]:
    """
    Calls ML service. Expected response shape (your current ml_service does this):
      {
        "service": "...",
        "predicted_cpu": ...,
        "confidence": ...,
        "model_used": "...",
        "timestamp": ...
      }
    """
    payload = {
        "service": service,
        "cpu": float(cpu),
        "rps": float(rps),
        "latency_p95": float(latency_p95),
        "replicas": int(replicas),
    }
    try:
        r = requests.post(ML_URL, json=payload, timeout=1.5)
        data = {}
        try:
            data = r.json()
        except Exception:
            data = {"error": "non-json response"}

        data["http_status"] = r.status_code
        if r.status_code != 200:
            data["error"] = data.get("error") or f"ML HTTP {r.status_code}"
        return data
    except Exception as e:
        return {"http_status": 0, "error": str(e)}


# ----------------------------
# Decision logic
# ----------------------------
def desired_replicas_from_cpu(pred_cpu: float) -> int:
    """
    If CPU_TARGET is "cores/sec rate", the simplest proportional rule is:
      desired = ceil(pred_cpu / CPU_TARGET) * AGGRESSION
    Then clamp to min/max.
    """
    if CPU_TARGET <= 0:
        return MIN_REPLICAS
    raw = math.ceil((pred_cpu / CPU_TARGET) * AGGRESSION)
    return clamp(int(raw), MIN_REPLICAS, MAX_REPLICAS)


def step_towards(current: int, target: int) -> int:
    if target > current:
        return clamp(current + SCALE_UP_STEP, MIN_REPLICAS, MAX_REPLICAS)
    if target < current:
        return clamp(current - SCALE_DOWN_STEP, MIN_REPLICAS, MAX_REPLICAS)
    return current


# ----------------------------
# Main worker
# ----------------------------
def main():
    print(f"Autoscaler worker started. Consuming '{METRICS_TOPIC}' and publishing to '{DECISIONS_TOPIC}'. apply={APPLY}")
    print(f"Kafka: {KAFKA_BOOTSTRAP}")
    print(f"ML: {ML_URL}")
    print(f"Target: {NAMESPACE}/{SERVICE}")
    print(f"Limits: min={MIN_REPLICAS} max={MAX_REPLICAS} cpu_target={CPU_TARGET} aggression={AGGRESSION}")

    scaler = K8sScaler(namespace=NAMESPACE, deployment=SERVICE)

    consumer = KafkaConsumer(
        METRICS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        consumer_timeout_ms=1000,
        value_deserializer=lambda x: x,
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda d: json.dumps(d).encode("utf-8"),
    )

    last_scale_up = 0.0
    last_scale_down = 0.0

    while True:
        had_msg = False

        for msg in consumer:
            had_msg = True
            try:
                raw = msg.value
                if isinstance(raw, (bytes, bytearray)):
                    raw = raw.decode("utf-8", errors="replace")
                d = json.loads(raw) if isinstance(raw, str) else raw
                if not isinstance(d, dict):
                    continue
            except Exception:
                continue

            service = d.get("service") or d.get("svc") or d.get("name")
            if service != SERVICE:
                continue

            ts = float(d.get("timestamp", now_ts()) or now_ts())

            cpu = float(d.get("cpu", 0.0) or 0.0)
            rps = float(d.get("rps", 0.0) or 0.0)
            p95 = float(d.get("latency_p95", 0.0) or 0.0)
            observed_replicas = int(d.get("replicas", 0) or 0)

            # Prefer live replicas from cluster if available (helps when metrics lag)
            live_rep = scaler.get_current_replicas()
            if live_rep is not None and live_rep > 0:
                replicas = live_rep
            else:
                replicas = observed_replicas if observed_replicas > 0 else MIN_REPLICAS

            # ML prediction
            ml = ml_predict(service=SERVICE, cpu=cpu, rps=rps, latency_p95=p95, replicas=replicas)
            http_status = int(ml.get("http_status", 0) or 0)
            pred_cpu = cpu
            conf = 0.0
            model_used = "none"
            ml_err = None

            if http_status == 200 and "predicted_cpu" in ml:
                pred_cpu = float(ml.get("predicted_cpu", cpu) or cpu)
                conf = float(ml.get("confidence", 0.0) or 0.0)
                model_used = str(ml.get("model_used", "unknown"))
                ml_err = None
            else:
                ml_err = ml.get("error") or "ml_unavailable"

            print(f"ML_HTTP={http_status} model={model_used} pred_cpu={pred_cpu} err={ml_err}")

            # Decide target replicas from predicted cpu
            target_rep = desired_replicas_from_cpu(pred_cpu)
            new_rep = replicas

            action = "no_action"
            reason = "stable"

            now = now_ts()
            if target_rep > replicas:
                if (now - last_scale_up) >= SCALE_UP_COOLDOWN_SEC:
                    new_rep = step_towards(replicas, target_rep)
                    action = "scale_up"
                    reason = "cpu_above_target"
                else:
                    action = "no_action"
                    reason = "cooldown_up"
            elif target_rep < replicas:
                if (now - last_scale_down) >= SCALE_DOWN_COOLDOWN_SEC:
                    new_rep = step_towards(replicas, target_rep)
                    action = "scale_down"
                    reason = "cpu_below_target"
                else:
                    action = "no_action"
                    reason = "cooldown_down"
            else:
                action = "no_action"
                reason = "stable"

            # Cost/SLA estimates for the *candidate* new replica count
            estimates = estimate_cost_and_sla(new_replicas=new_rep, observed_p95=p95)
            total_cost_hr = float(estimates["est_cost_per_hour"])
            delta_cost_hr = float(total_cost_hr - (replicas * COST_PER_REPLICA_HR))

            applied = False
            apply_error = None

            if APPLY and new_rep != replicas and action in ("scale_up", "scale_down"):
                ok, err = scaler.scale(new_rep)
                applied = bool(ok)
                apply_error = None if ok else (err or "scale_failed")
                if applied:
                    if action == "scale_up":
                        last_scale_up = now
                    else:
                        last_scale_down = now

            decision = {
                "service": SERVICE,
                "timestamp": ts,
                "namespace": NAMESPACE,
                "action": action,
                "reason": reason,
                "old_replicas": int(replicas),
                "new_replicas": int(new_rep),
                "applied": bool(applied),
                "apply_error": apply_error,
                "observed": {
                    "service": SERVICE,
                    "timestamp": ts,
                    "cpu": cpu,
                    "rps": rps,
                    "latency_p95": p95,
                    "replicas": int(replicas),
                },
                "ml": {
                    "predicted_cpu": float(pred_cpu),
                    "confidence": float(conf),
                    "model_used": model_used,
                    "http_status": http_status,
                    "error": ml_err,
                },
                "estimates": {
                    **estimates,
                    "total_cost_hr": total_cost_hr,
                    "delta_cost_hr": delta_cost_hr,
                },
            }

            producer.send(DECISIONS_TOPIC, decision)
            producer.flush(timeout=1)

            print("decision:", decision)

        if not had_msg:
            time.sleep(POLL_SEC)


if __name__ == "__main__":
    main()
