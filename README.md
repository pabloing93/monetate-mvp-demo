# MVP Micro Recommendations

A microservices demo for merchandising recommendations, batch ETL, and metrics. This project shows how to build a simple recommendation system using Python, FastAPI, Spark, Docker, and monitoring tools.

## Tech Stack

- **Python**: Main language for API and ETL jobs
- **FastAPI**: REST API for recommendations
- **Apache Spark**: ETL job for calculating product popularity
- **Snowflake**: Data warehouse (integration placeholder)
- **Prometheus & Grafana**: Monitoring and metrics
- **Docker & Docker Compose**: Containerization and orchestration

## Project Structure

```
mvp-micro-recs/
├─ docker-compose.yml         # Multi-service orchestration
├─ README.md                  # Project documentation
├─ configs/                   # Config files
│  ├─ rules.yaml              # Merchandising rules
│  ├─ prometheus.yml          # Prometheus config
│  └─ grafana/                # Grafana data/plugins/dashboards
├─ data/                      # Sample data
│  ├─ catalog.csv             # Product catalog
│  └─ seed_events.csv         # Click/purchase events
├─ spark_job/
│  └─ job.py                  # Spark ETL job
├─ api/
│  ├─ main.py                 # FastAPI entrypoint
│  ├─ rules_engine.py         # YAML rules logic
│  ├─ snowflake_io.py         # Snowflake helpers
│  ├─ metrics.py              # Prometheus metrics
│  └─ requirements.txt        # API dependencies
├─ scripts/
│  └─ produce_clicks.py       # (Optional) Kafka producer
```

## Workflow (End-to-End)

1. **Start Services**  
	Run `docker-compose up --build` to start all containers (API, Spark job, Prometheus, Grafana).

2. **Batch ETL**  
	- The Spark job (`spark_job/job.py`) reads event data from `data/seed_events.csv`.
	- It calculates product popularity scores and (optionally) writes them to Snowflake.

3. **API Service**  
	- The FastAPI app (`api/main.py`) serves recommendations at `/recommendations`.
	- It uses merchandising rules from `configs/rules.yaml` to boost, bury, or pin products.

4. **Monitoring**  
	- Prometheus scrapes API metrics (via `/metrics` endpoint).
	- Grafana visualizes metrics and dashboards.


## How to Run Locally

1. Install Docker and Docker Compose.
2. Clone this repo:  
3. Start all services:  
	`docker-compose up --build`
4. Access:
	- API: [http://localhost:8000](http://localhost:8000)
	- Prometheus: [http://localhost:9090](http://localhost:9090)
	- Grafana: [http://localhost:3000](http://localhost:3000)

- Each service is isolated in its own folder.
- Configs and data are easy to find and edit.
- You can add new rules in `configs/rules.yaml` to change recommendations.
- ETL logic is in `spark_job/job.py`—try editing it to change how popularity is calculated.
- API logic is in `api/`—explore how endpoints work and how rules are applied.
- Monitoring is automatic; check Grafana for dashboards.

