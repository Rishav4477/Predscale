import json
import subprocess
from typing import Optional, Tuple


def _run(cmd: list[str], timeout: int = 10) -> Tuple[int, str, str]:
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    return p.returncode, p.stdout.strip(), p.stderr.strip()


def get_deployment_replicas(namespace: str, deployment: str) -> Optional[int]:
    """
    Reads live replicas from Kubernetes (deployment.spec.replicas).
    Requires kubectl configured to talk to your cluster.
    """
    cmd = ["kubectl", "-n", namespace, "get", "deploy", deployment, "-o", "json"]
    rc, out, err = _run(cmd, timeout=10)
    if rc != 0:
        return None
    try:
        obj = json.loads(out)
        return int(obj.get("spec", {}).get("replicas", 0))
    except Exception:
        return None


def scale_deployment(namespace: str, deployment: str, replicas: int) -> Tuple[bool, Optional[str]]:
    """
    Scales a deployment using kubectl (no python k8s client needed).
    Returns (ok, error_message).
    """
    cmd = ["kubectl", "-n", namespace, "scale", "deploy", deployment, f"--replicas={int(replicas)}"]
    rc, out, err = _run(cmd, timeout=15)
    if rc == 0:
        return True, None
    return False, (err or out or "kubectl scale failed")
