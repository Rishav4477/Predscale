from __future__ import annotations
from dataclasses import dataclass
from typing import Deque, Dict, List, Tuple
from collections import deque
import math
import time


@dataclass
class Point:
    t: float
    cpu: float
    rps: float
    p95: float
    replicas: int


class ModelState:
    def __init__(self, maxlen: int = 120):
        self.points: Deque[Point] = deque(maxlen=maxlen)

    def add(self, p: Point):
        self.points.append(p)

    def last(self) -> Point | None:
        return self.points[-1] if self.points else None

    def window(self, n: int) -> List[Point]:
        if n <= 0:
            return list(self.points)
        return list(self.points)[-n:]


def _safe_mean(xs: List[float]) -> float:
    return sum(xs) / len(xs) if xs else 0.0


def baseline_naive(st: ModelState) -> Tuple[float, float]:
    p = st.last()
    if not p:
        return 0.0, 0.1
    return p.cpu, 0.4


def ema_trend(st: ModelState, alpha: float = 0.35, n: int = 40) -> Tuple[float, float]:
    pts = st.window(n)
    if len(pts) < 3:
        return baseline_naive(st)

    ema = pts[0].cpu
    for p in pts[1:]:
        ema = alpha * p.cpu + (1 - alpha) * ema

    # simple trend based on last vs earlier mean
    early = _safe_mean([p.cpu for p in pts[: max(3, len(pts)//3)]])
    late = _safe_mean([p.cpu for p in pts[-max(3, len(pts)//3):]])
    slope = late - early

    pred = max(0.0, ema + 0.8 * slope)
    conf = 0.65 if abs(slope) > 0.02 else 0.55
    return pred, conf


def burst_detector(st: ModelState, n: int = 12) -> Tuple[float, float]:
    pts = st.window(n)
    if len(pts) < 6:
        return baseline_naive(st)

    cpus = [p.cpu for p in pts]
    mu = _safe_mean(cpus)
    var = _safe_mean([(x - mu) ** 2 for x in cpus])
    sd = math.sqrt(var)

    last = cpus[-1]
    # if last is a spike relative to mean, predict higher short-term
    if sd > 1e-6 and (last - mu) > 1.2 * sd:
        return max(0.0, last + 0.15), 0.85
    return max(0.0, mu), 0.45


def rps_regression(st: ModelState, n: int = 30) -> Tuple[float, float]:
    pts = st.window(n)
    if len(pts) < 8:
        return baseline_naive(st)

    xs = [p.rps for p in pts]
    ys = [p.cpu for p in pts]
    xbar = _safe_mean(xs)
    ybar = _safe_mean(ys)

    num = sum((x - xbar) * (y - ybar) for x, y in zip(xs, ys))
    den = sum((x - xbar) ** 2 for x in xs)
    if den < 1e-9:
        return baseline_naive(st)

    b = num / den
    a = ybar - b * xbar

    last = pts[-1]
    pred = max(0.0, a + b * last.rps)
    # confidence higher when rps has variance
    conf = 0.7 if den > 1.0 else 0.55
    return pred, conf


def hybrid_predict(st: ModelState) -> Dict[str, float | str | Dict]:
    """
    Returns:
      predicted_cpu, confidence, model_used, models{...}
    """
    b_pred, b_conf = baseline_naive(st)
    e_pred, e_conf = ema_trend(st)
    u_pred, u_conf = burst_detector(st)
    r_pred, r_conf = rps_regression(st)

    models = {
        "baseline": {"pred": b_pred, "conf": b_conf},
        "ema_trend": {"pred": e_pred, "conf": e_conf},
        "burst": {"pred": u_pred, "conf": u_conf},
        "rps_reg": {"pred": r_pred, "conf": r_conf},
    }

    # gating logic (aggressive):
    # - if burst conf high -> take burst
    # - else if rps says rising -> trust rps
    # - else use ema_trend
    # - fallback baseline
    chosen = "ema_trend"
    pred = e_pred
    conf = e_conf

    if u_conf >= 0.80:
        chosen, pred, conf = "burst", u_pred, u_conf
    else:
        # compare rps-based vs ema; if rps predicts notably higher, take it
        if (r_conf >= 0.65) and (r_pred > e_pred + 0.05):
            chosen, pred, conf = "rps_reg", r_pred, r_conf

    # clamp to sane range
    pred = float(max(0.0, min(5.0, pred)))
    conf = float(max(0.0, min(1.0, conf)))

    return {
        "predicted_cpu": pred,
        "confidence": conf,
        "model_used": chosen,
        "models": models,
    }
