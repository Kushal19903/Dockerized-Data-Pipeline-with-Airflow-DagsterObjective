# Dockerized Stock Market Data Pipeline (Airflow + Postgres + Redis)

A **stock market**, **dockerized** data pipeline that fetches **daily stock market data** from the free **Alpha Vantage API** and stores it in **PostgreSQL**.  
The pipeline is orchestrated by **Apache Airflow (CeleryExecutor)** for robustness, security, and scalability.

---

## 🚀 Key Features
- Daily stock data via **Alpha Vantage** `TIME_SERIES_DAILY` (free endpoint)
- Robust ingestion with **retries, exponential backoff, and rate limit handling**
- **Idempotent UPSERT** into Postgres (`market.stock_prices`)
- Compatibility view `stock_data` for easy querying
- **Docker Compose** single-command startup
- **Airflow DAG** with health checks, data quality checks, retries, and timeouts

---

## OUTPUT

<img src="dashboard.png" alt="workflow" width="100%">
<img src="graph.png" alt="workflow" width="100%">
<img src="graph2.png" alt="workflow" width="100%">
<img src="graph3.png" alt="workflow" width="100%">

## 🏗 Architecture
```bash
- **Airflow Webserver & Scheduler** (CeleryExecutor)
- **Airflow Worker** (Celery)
- **Redis** (Celery broker)
- **PostgreSQL** (Airflow metadata DB + stock data store)
- **Optional monitor** container (`/health` endpoint)

**Default ports**  
| Service         | Port |
|-----------------|------|
| Airflow Webserver | 8080 / 18080 |
| PostgreSQL      | 5432 / 55432 |
| Redis           | 6379 |
| Monitor         | 8000 / 18000 |
```

---

## 📂 Project Structure


# Project structure
```bash
- dags/stock_market_pipeline.py — Airflow DAG definition
- scripts/data_fetcher.py — Fetches from Alpha Vantage and upserts rows
- scripts/db_utils.py — Postgres pool + schema + UPSERT helpers
- scripts/integration_check.py — Verifies env, DB, and API
- db/init/init.sql — Creates schema market, table stock_prices, and view stock_data
- docker-compose.yml — All services (Airflow, Postgres, Redis, monitor)
- docker-compose.override.yml — Optional dev overrides (alternate ports, extra logging)
- Dockerfile — Airflow image with Python deps
- requirements.txt — Python dependencies
- logs/, plugins/, config/ — Airflow mounts
```

# Prerequisites
```bash
- Docker Desktop (Windows/macOS) or Docker Engine (Linux)
- Docker Compose (Compose v2 preferred — docker compose)
- On Windows, use cmd or PowerShell (no WSL path syntax)
```

# Environment variables (.env)

```bash
Copy .env.example to .env and set values. Required:
- ALPHA_VANTAGE_API_KEY=<your_key>
- AIRFLOW_FERNET_KEY=<generate one> (python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())")
- AIRFLOW_SECRET_KEY=<any secure random string>
- POSTGRES_USER=airflow
- POSTGRES_PASSWORD=airflow
- POSTGRES_DB=airflow
Optional:
- SYMBOLS=AAPL,MSFT,GOOGL (comma-separated)
- FETCH_FREQUENCY=daily (default) or intraday
- REQUESTS_TIMEOUT, MAX_RETRIES, BACKOFF_BASE, LOG_LEVEL, DB_MINCONN, DB_MAXCONN
- SMTP_* for email on failure
```




# Running from (Windows cmd/PowerShell)

# ▶ Quick Start
1️⃣ Start the stack


# 1) Open a terminal and go to the project directory:
```bash
   cd /d "C:\Users\Kushal S\Desktop\stock"
```

# 2) Start all services (build images and run):
```bash
   docker compose up -d --build
   # If your Docker only supports the legacy CLI:
   # docker-compose up -d --build
```

# 3) Check container health:
```bash
   docker compose ps
   # Expect postgres/redis/webserver/scheduler/worker running (healthy or starting)
```


# 4) Open Airflow UI:
```bash
   - http://localhost:8080 (or http://localhost:18080 if using override)
   - Login with user/pass from .env (defaults: admin/admin)
```

# 5) Unpause the DAG and trigger a run:
   - In UI, find DAG “stock_market_pipeline”, toggle to unpause
   - Click “Trigger DAG” and watch tasks in Graph view

# 6) Verify data in Postgres (optional via CLI):
```bash
   docker compose exec postgres psql -U airflow -d airflow -c "SELECT symbol, COUNT(*) FROM market.stock_prices GROUP BY 1 ORDER BY 1;"
   docker compose exec postgres psql -U airflow -d airflow -c "SELECT * FROM stock_data ORDER BY timestamp DESC LIMIT 5;"
```

# Integration sanity check (inside container)
- Run a quick environment + DB + API check:
```bash
  docker compose run --rm --entrypoint bash airflow-webserver -lc "python /opt/airflow/scripts/integration_check.py"
  Expected:
  - Database connectivity: OK
  - Alpha Vantage API: OK
```

# Manual ingestion (one-off) to validate end-to-end quickly

- Execute the fetcher once inside the webserver container:
```bash
  docker compose exec airflow-webserver python -c "import os; from scripts.data_fetcher import fetch_and_store; syms=[s.strip().upper() for s in os.getenv('SYMBOLS','AAPL,MSFT,GOOGL').split(',') if s.strip()]; print('Using symbols:', syms); print(fetch_and_store(syms))"
- Typical output (first run): upserted N rows per symbol; on later runs it may upsert 0 if already up to date.
```


# How it works (high level)

- The Airflow DAG runs daily by default. It first validates the API key, then calls fetch_and_store().
- fetch_and_store() uses requests + tenacity to call the free Alpha Vantage TIME_SERIES_DAILY endpoint.
- Responses are parsed into rows and UPSERTed into market.stock_prices (PRIMARY KEY (symbol, ts)).
- A compatibility view stock_data maps to the columns required for easy querying.
- Retries/backoff and rate-limit handling ensure resilience; DQ checks guard against empty ingestions.



# Common commands
```bash
- Start:         docker compose up -d --build
- Status:        docker compose ps
- Logs (tail):   docker compose logs -f airflow-webserver
- Trigger DAG:   docker compose exec airflow-webserver airflow dags trigger stock_market_pipeline
- DB counts:     docker compose exec postgres psql -U airflow -d airflow -c "SELECT symbol, COUNT(*) FROM market.stock_prices GROUP BY 1 ORDER BY 1;"
- Stop (keep DB): docker compose down
- Reset (wipe DB): docker compose down -v
```


# Notes
- The project defaults to TIME_SERIES_DAILY to avoid premium endpoint gating and works with the free Alpha Vantage key.
- To demonstrate a fresh insert when already up-to-date, temporarily set SYMBOLS=IBM in .env and run a one-off ingestion again.
