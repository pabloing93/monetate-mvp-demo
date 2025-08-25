from fastapi import FastAPI, Query
from prometheus_client import Counter, Histogram, generate_latest
from fastapi.responses import PlainTextResponse
import yaml
import os
import snowflake_io, rules_engine

app = FastAPI(title="Micro Recs API")

# --- Prometheus metrics ---
REQUEST_COUNT = Counter("http_requests_total", "Total HTTP requests", ["path", "method"])
REQUEST_LATENCY = Histogram("http_request_duration_seconds", "Request latency (s)", ["path"])
RULES_FIRED = Counter("rules_fired_total", "Total times a rule fired", ["rule"])

# --- Load rules.yaml once at startup ---
RULES_PATH = os.getenv("RULES_PATH", "configs/rules.yaml")
with open(RULES_PATH, "r") as f:
    rules = yaml.safe_load(f)["rules"]

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type="text/plain")

@app.get("/recs")
def recs(category: str = Query(...), n: int = 5):
    REQUEST_COUNT.labels(path="/recs", method="GET").inc()
    with REQUEST_LATENCY.labels(path="/recs").time():
        # --- Extract from Snowflake ---
        scores = snowflake_io.get_category_scores(category, n*3)  # grab more than N
        
        # --- Apply YAML rules ---
        adjusted = rules_engine.apply_rules(scores, rules, RULES_FIRED)
        
        # --- Return Top N ---
        return adjusted[:n]
