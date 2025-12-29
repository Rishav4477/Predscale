import os
import json
import time
import threading
from collections import defaultdict, deque
from typing import Any, Dict, Deque, Optional

from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse, JSONResponse

# ----------------------------
# Config
# ----------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
METRICS_TOPIC = os.getenv("METRICS_TOPIC", "metrics")
DECISIONS_TOPIC = os.getenv("DECISIONS_TOPIC", "decisions")
MAX_POINTS = int(os.getenv("DASHBOARD_MAX_POINTS", "300"))

# ----------------------------
# In-memory state
# ----------------------------
LATEST: Dict[str, Dict[str, Any]] = {}
LAST_ACTION: Dict[str, str] = defaultdict(lambda: "unknown")
LAST_ESTIMATES: Dict[str, Dict[str, float]] = defaultdict(
    lambda: {
        "est_cost_per_hour": 0.0,
        "est_sla_risk": 0.0,
        "est_penalty_per_hour": 0.0,
    }
)

# unified time series per service: deque of dict points
# point shape:
# { t, cpu, rps, latency_p95, replicas, est_cost_per_hour, est_sla_risk }
SERIES: Dict[str, Deque[Dict[str, float]]] = defaultdict(lambda: deque(maxlen=MAX_POINTS))

_state_lock = threading.Lock()
app = FastAPI(title="Predscale Metrics Dashboard")

# ----------------------------
# HTML Dashboard (Chart.js)
# ----------------------------
INDEX_HTML = r"""
<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Predscale Metrics</title>
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <style>
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial; margin: 24px; }
    .top { display:flex; align-items:center; justify-content:space-between; gap:16px; flex-wrap:wrap; }
    h1 { margin:0; font-size: 42px; }
    .pill { display:inline-block; padding:6px 10px; border:1px solid #ddd; border-radius:999px; margin-left:10px; font-size:14px; color:#333; background:#fafafa;}
    .latest { margin-top: 14px; padding: 14px; border:1px solid #eee; border-radius:12px; background:#fcfcfc; }
    .grid { display:grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-top: 16px; }
    .grid2 { display:grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-top: 16px; }
    .card { border: 1px solid #eee; border-radius: 12px; padding: 14px; background: #fff; }
    .card h3 { margin:0 0 10px 0; font-size: 16px; }
    .small { color:#666; font-size: 13px; }
    select { padding: 8px 10px; border-radius: 10px; border: 1px solid #ddd; }
    canvas { width: 100% !important; height: 260px !important; }
  </style>
</head>
<body>
  <div class="top">
    <div>
      <h1>Predscale Metrics
        <span class="pill" id="kafkaPill"></span>
        <span class="pill" id="topicsPill"></span>
      </h1>
      <div class="small">Auto-refresh: <span id="refreshMs">1500</span> ms</div>
    </div>
    <div>
      <div class="small">Service</div>
      <select id="serviceSelect"></select>
    </div>
  </div>

  <div class="latest">
    <div style="font-weight:700; margin-bottom:6px;">Latest</div>
    <div id="latestLine" class="small">loading...</div>
  </div>

  <div class="grid">
    <div class="card">
      <h3>CPU (cores/sec rate)</h3>
      <canvas id="cpuChart"></canvas>
    </div>
    <div class="card">
      <h3>RPS</h3>
      <canvas id="rpsChart"></canvas>
    </div>
    <div class="card">
      <h3>Latency p95 (sec)</h3>
      <canvas id="p95Chart"></canvas>
    </div>
    <div class="card">
      <h3>Replicas</h3>
      <canvas id="repChart"></canvas>
    </div>
  </div>

  <div class="grid2">
    <div class="card">
      <h3>Estimated Cost / hour ($)</h3>
      <canvas id="costChart"></canvas>
    </div>
    <div class="card">
      <h3>Estimated SLA Risk (0..1)</h3>
      <canvas id="slaChart"></canvas>
    </div>
  </div>

  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
  <script>
    const REFRESH_MS = 1500;

    document.getElementById("refreshMs").textContent = REFRESH_MS;
    document.getElementById("kafkaPill").textContent = "Kafka: " + (location.hostname === "127.0.0.1" ? "localhost:9092" : "see backend env");
    document.getElementById("topicsPill").textContent = "topics: metrics, decisions";

    const qs = (id) => document.getElementById(id);

    let cpuChart, rpsChart, p95Chart, repChart, costChart, slaChart;

    function makeChart(canvasId, label) {
      const ctx = qs(canvasId).getContext("2d");
      return new Chart(ctx, {
        type: "line",
        data: { labels: [], datasets: [{ label, data: [], tension: 0.2, pointRadius: 0 }] },
        options: {
          responsive: true,
          animation: false,
          plugins: { legend: { display: false } },
          scales: { x: { ticks: { maxTicksLimit: 8 } }, y: { beginAtZero: false } }
        }
      });
    }

    function setSeries(chart, points, field) {
      const labels = points.map(p => {
        const d = new Date(p.t * 1000);
        return d.toLocaleTimeString([], {minute:"2-digit", second:"2-digit"});
      });
      const data = points.map(p => p[field]);
      chart.data.labels = labels;
      chart.data.datasets[0].data = data;
      chart.update();
    }

    async function fetchJSON(url) {
      const r = await fetch(url, { cache: "no-store" });
      if (!r.ok) throw new Error(`${url} -> ${r.status}`);
      return await r.json();
    }

    async function loadServices() {
      const data = await fetchJSON("/api/services");
      const select = qs("serviceSelect");
      select.innerHTML = "";
      (data.services || []).forEach(s => {
        const opt = document.createElement("option");
        opt.value = s; opt.textContent = s;
        select.appendChild(opt);
      });
      if (!select.value && (data.services || []).length > 0) select.value = data.services[0];
    }

    async function refresh() {
      const service = qs("serviceSelect").value;
      if (!service) return;

      const latest = await fetchJSON(`/api/latest?service=${encodeURIComponent(service)}`);
      const L = latest.latest;

      qs("latestLine").textContent =
        `cpu=${(L.cpu ?? 0).toFixed(4)}  rps=${(L.rps ?? 0).toFixed(2)}  p95=${(L.latency_p95 ?? 0).toFixed(3)}  replicas=${L.replicas ?? 0}  ` +
        `cost/hr=$${(L.est_cost_per_hour ?? 0).toFixed(3)}  sla_risk=${(L.est_sla_risk ?? 0).toFixed(2)}  last_action=${L.last_action ?? "unknown"}`;

      const series = await fetchJSON(`/api/series?service=${encodeURIComponent(service)}`);
      const points = series.points || [];

      setSeries(cpuChart, points, "cpu");
      setSeries(rpsChart, points, "rps");
      setSeries(p95Chart, points, "latency_p95");
      setSeries(repChart, points, "replicas");
      setSeries(costChart, points, "est_cost_per_hour");
      setSeries(slaChart, points, "est_sla_risk");
    }

    async function main() {
      cpuChart = makeChart("cpuChart", "CPU");
      rpsChart = makeChart("rpsChart", "RPS");
      p95Chart = makeChart("p95Chart", "p95");
      repChart = makeChart("repChart", "replicas");
      costChart = makeChart("costChart", "cost/hr");
      slaChart = makeChart("slaChart", "sla risk");

      await loadServices();
      qs("serviceSelect").addEventListener("change", refresh);

      await refresh();
      setInterval(() => refresh().catch(console.error), REFRESH_MS);
    }

    main().catch(console.error);
  </script>
</body>
</html>
"""

# ----------------------------
# Helpers
# ----------------------------
def _parse_json_value(v: Any) -> Optional[Dict[str, Any]]:
    if v is None:
        return None
    if isinstance(v, (bytes, bytearray)):
        try:
            v = v.decode("utf-8", errors="replace")
        except Exception:
            return None
    if isinstance(v, str):
        v = v.strip()
        if not v:
            return None
        try:
            return json.loads(v)
        except Exception:
            return None
    if isinstance(v, dict):
        return v
    return None


def _append_point(service: str, point: Dict[str, float]) -> None:
    with _state_lock:
        SERIES[service].append(point)


def _current_point(service: str) -> Dict[str, float]:
    """Return last known point, or a zero point."""
    with _state_lock:
        if SERIES[service]:
            return dict(SERIES[service][-1])
    return {
        "t": time.time(),
        "cpu": 0.0,
        "rps": 0.0,
        "latency_p95": 0.0,
        "replicas": 0.0,
        "est_cost_per_hour": 0.0,
        "est_sla_risk": 0.0,
    }


# ----------------------------
# Kafka consumer loop
# ----------------------------
def _kafka_loop():
    try:
        from kafka import KafkaConsumer
    except Exception as e:
        print("ERROR: kafka-python not available. Install it: pip install kafka-python")
        print("Details:", e)
        return

    def make_consumer(topic: str) -> KafkaConsumer:
        return KafkaConsumer(
            topic,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            auto_offset_reset="latest",
            enable_auto_commit=True,
            consumer_timeout_ms=1000,
            value_deserializer=lambda x: x,  # parse ourselves
        )

    metrics_consumer = make_consumer(METRICS_TOPIC)
    decisions_consumer = make_consumer(DECISIONS_TOPIC)

    print(f"[dashboard] consuming kafka bootstrap={KAFKA_BOOTSTRAP}, topics={METRICS_TOPIC},{DECISIONS_TOPIC}")

    while True:
        try:
            # 1) metrics
            for msg in metrics_consumer:
                d = _parse_json_value(msg.value)
                if not d:
                    continue

                service = d.get("service") or d.get("svc") or d.get("name")
                if not service:
                    continue

                ts = d.get("timestamp")
                ts_f = float(ts) if isinstance(ts, (int, float)) else time.time()

                cpu = float(d.get("cpu", 0.0) or 0.0)
                rps = float(d.get("rps", 0.0) or 0.0)
                p95 = float(d.get("latency_p95", 0.0) or 0.0)
                rep = float(d.get("replicas", 0.0) or 0.0)

                est = LAST_ESTIMATES[service]
                est_cost = float(est.get("est_cost_per_hour", 0.0) or 0.0)
                est_sla = float(est.get("est_sla_risk", 0.0) or 0.0)
                est_pen = float(est.get("est_penalty_per_hour", 0.0) or 0.0)

                # update latest (atomic-ish)
                with _state_lock:
                    LATEST[service] = {
                        "service": service,
                        "timestamp": ts_f,
                        "cpu": cpu,
                        "rps": rps,
                        "latency_p95": p95,
                        "replicas": int(rep),
                        "last_action": LAST_ACTION[service],
                        "est_cost_per_hour": est_cost,
                        "est_sla_risk": est_sla,
                        "est_penalty_per_hour": est_pen,
                    }

                _append_point(
                    service,
                    {
                        "t": ts_f,
                        "cpu": cpu,
                        "rps": rps,
                        "latency_p95": p95,
                        "replicas": rep,
                        "est_cost_per_hour": est_cost,
                        "est_sla_risk": est_sla,
                    },
                )

            # 2) decisions (action + estimates)
            for msg in decisions_consumer:
                d = _parse_json_value(msg.value)
                if not d:
                    continue

                service = d.get("service") or (d.get("observed") or {}).get("service")
                if not service:
                    continue

                action = d.get("action") or (d.get("decision") or {}).get("action")
                if action:
                    with _state_lock:
                        LAST_ACTION[service] = str(action)
                        if service in LATEST:
                            LATEST[service]["last_action"] = str(action)

                estimates = d.get("estimates") or {}
                if isinstance(estimates, dict) and estimates:
                    est_cost = float(estimates.get("est_cost_per_hour", 0.0) or 0.0)
                    est_sla = float(estimates.get("est_sla_risk", 0.0) or 0.0)
                    est_pen = float(estimates.get("est_penalty_per_hour", 0.0) or 0.0)

                    with _state_lock:
                        LAST_ESTIMATES[service] = {
                            "est_cost_per_hour": est_cost,
                            "est_sla_risk": est_sla,
                            "est_penalty_per_hour": est_pen,
                        }
                        if service in LATEST:
                            LATEST[service]["est_cost_per_hour"] = est_cost
                            LATEST[service]["est_sla_risk"] = est_sla
                            LATEST[service]["est_penalty_per_hour"] = est_pen

                    # IMPORTANT: push a point even if metrics didn't change,
                    # so cost/sla charts move immediately.
                    last = _current_point(service)
                    now = time.time()
                    last.update(
                        {
                            "t": now,
                            "est_cost_per_hour": est_cost,
                            "est_sla_risk": est_sla,
                        }
                    )
                    _append_point(service, last)

        except Exception as e:
            print("[dashboard] kafka loop error:", e)
            time.sleep(1.0)


@app.on_event("startup")
def _start_bg():
    t = threading.Thread(target=_kafka_loop, daemon=True)
    t.start()

# ----------------------------
# Routes
# ----------------------------
@app.get("/", response_class=HTMLResponse)
def index():
    return HTMLResponse(INDEX_HTML)

@app.get("/api/services")
def api_services():
    with _state_lock:
        services = sorted(set(LATEST.keys()) | set(SERIES.keys()) | set(LAST_ACTION.keys()))
    return JSONResponse({"services": services})

@app.get("/api/latest")
def api_latest(service: str = Query(...)):
    with _state_lock:
        if service not in LATEST:
            est = LAST_ESTIMATES[service]
            return JSONResponse(
                {
                    "latest": {
                        "service": service,
                        "timestamp": time.time(),
                        "cpu": 0.0,
                        "rps": 0.0,
                        "latency_p95": 0.0,
                        "replicas": 0,
                        "last_action": LAST_ACTION[service],
                        "est_cost_per_hour": float(est.get("est_cost_per_hour", 0.0)),
                        "est_sla_risk": float(est.get("est_sla_risk", 0.0)),
                        "est_penalty_per_hour": float(est.get("est_penalty_per_hour", 0.0)),
                    }
                }
            )
        return JSONResponse({"latest": LATEST[service]})

@app.get("/api/series")
def api_series(service: str = Query(...), limit: int = Query(180, ge=10, le=MAX_POINTS)):
    with _state_lock:
        pts = list(SERIES[service])[-limit:]
    # normalize numeric fields
    points = []
    for p in pts:
        points.append(
            {
                "t": float(p.get("t", 0.0)),
                "cpu": float(p.get("cpu", 0.0)),
                "rps": float(p.get("rps", 0.0)),
                "latency_p95": float(p.get("latency_p95", 0.0)),
                "replicas": float(p.get("replicas", 0.0)),
                "est_cost_per_hour": float(p.get("est_cost_per_hour", 0.0)),
                "est_sla_risk": float(p.get("est_sla_risk", 0.0)),
            }
        )
    return JSONResponse({"service": service, "points": points})

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=int(os.getenv("DASHBOARD_PORT", "8002")))
