import random
import time
from fastapi import FastAPI, Request, Response
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST

app = FastAPI(title="PredScale Demo HTTP App")

# Prometheus metrics
REQ_COUNT = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["method", "path", "status"],
)

REQ_LATENCY = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.4, 0.8, 1.6, 3.2),
)

@app.middleware("http")
async def prometheus_middleware(request: Request, call_next):
    start = time.time()
    status_code = "500"
    try:
        response = await call_next(request)
        status_code = str(response.status_code)
        return response
    finally:
        elapsed = time.time() - start
        path = request.url.path
        method = request.method
        # record metrics
        REQ_COUNT.labels(method=method, path=path, status=status_code).inc()
        REQ_LATENCY.labels(method=method, path=path).observe(elapsed)

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/work")
def work(ms: int = 50):
    """
    Simulates work (latency + a bit of CPU).
    ms controls base latency; we add jitter.
    """
    jitter = random.randint(0, 80)
    sleep_ms = max(0, ms + jitter)

    # CPU-ish loop
    x = 0
    for _ in range(50_000):
        x += 1

    time.sleep(sleep_ms / 1000.0)
    return {"ok": True, "slept_ms": sleep_ms, "x": x}

@app.get("/metrics")
def metrics():
    data = generate_latest()
    return Response(content=data, media_type=CONTENT_TYPE_LATEST)
