# Dockerized Stock Market Data Pipeline (Airflow + Postgres + Redis)

A production-ready, dockerized data pipeline that fetches daily stock market data from the free Alpha Vantage API and stores it in PostgreSQL. The pipeline is orchestrated by Apache Airflow (CeleryExecutor) and is designed for robustness, security, and scalability.

Key features
- Daily stock data via Alpha Vantage TIME_SERIES_DAILY (free endpoint)
- Robust ingestion with retries, exponential backoff, and rate limit handling
- Idempotent UPSERT into Postgres (schema market.stock_prices)
- A compatibility view stock_data for easy querying (as required by the assignment)
- Docker Compose single-command startup
- Airflow DAG with health checks, data quality checks, retries, and timeouts

Architecture
- Airflow Webserver & Scheduler (CeleryExecutor)
- Airflow Worker (Celery)
- Redis (Celery broker)
- PostgreSQL (Airflow metadata DB and the stock data store)
- Optional monitor container (simple /health endpoint)

Default ports
- Airflow Webserver: 8080 (and 18080 if docker-compose.override.yml is used)
- PostgreSQL: 5432 (and 55432 if override is used)
- Redis: 6379
- Monitor: 8000 (and 18000 if override is used)

What’s implemented
- Orchestration: Apache Airflow DAG stock_market_pipeline
- Data fetching: scripts/data_fetcher.py using requests + tenacity (retries/backoff)
- Database utilities: scripts/db_utils.py (connection pool, schema creation, UPSERT)
- Schema: db/init/init.sql (creates market schema, stock_prices table, stock_data view, indexes)
- Integration checks: scripts/integration_check.py (validates env, DB connection, and API)
- Dockerization: docker-compose.yml, Dockerfile, requirements.txt
- Security: All secrets & configs via .env (no hardcoded secrets)

Tech stack
- Apache Airflow 2.9.x (CeleryExecutor)
- PostgreSQL 15
- Redis 7
- Python 3.10
- requests, tenacity, psycopg2-binary, pandas, SQLAlchemy, python-dotenv

Project structure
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

Prerequisites
- Docker Desktop (Windows/macOS) or Docker Engine (Linux)
- Docker Compose (Compose v2 preferred — docker compose)
- On Windows, use cmd or PowerShell (no WSL path syntax)

Environment variables (.env)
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

Running from scratch (Windows cmd/PowerShell)
1) Open a terminal and go to the project directory:
   cd /d "C:\Users\Kushal S\Desktop\stock"

2) Start all services (build images and run):
   docker compose up -d --build
   # If your Docker only supports the legacy CLI:
   # docker-compose up -d --build

3) Check container health:
   docker compose ps
   # Expect postgres/redis/webserver/scheduler/worker running (healthy or starting)

4) Open Airflow UI:
   - http://localhost:8080 (or http://localhost:18080 if using override)
   - Login with user/pass from .env (defaults: admin/admin)

5) Unpause the DAG and trigger a run:
   - In UI, find DAG “stock_market_pipeline”, toggle to unpause
   - Click “Trigger DAG” and watch tasks in Graph view

6) Verify data in Postgres (optional via CLI):
   docker compose exec postgres psql -U airflow -d airflow -c "SELECT symbol, COUNT(*) FROM market.stock_prices GROUP BY 1 ORDER BY 1;"
   docker compose exec postgres psql -U airflow -d airflow -c "SELECT * FROM stock_data ORDER BY timestamp DESC LIMIT 5;"

Integration sanity check (inside container)
- Run a quick environment + DB + API check:
  docker compose run --rm --entrypoint bash airflow-webserver -lc "python /opt/airflow/scripts/integration_check.py"
  Expected:
  - Database connectivity: OK
  - Alpha Vantage API: OK

Manual ingestion (one-off) to validate end-to-end quickly
- Execute the fetcher once inside the webserver container:
  docker compose exec airflow-webserver python -c "import os; from scripts.data_fetcher import fetch_and_store; syms=[s.strip().upper() for s in os.getenv('SYMBOLS','AAPL,MSFT,GOOGL').split(',') if s.strip()]; print('Using symbols:', syms); print(fetch_and_store(syms))"
- Typical output (first run): upserted N rows per symbol; on later runs it may upsert 0 if already up to date.

How it works (high level)
- The Airflow DAG runs daily by default. It first validates the API key, then calls fetch_and_store().
- fetch_and_store() uses requests + tenacity to call the free Alpha Vantage TIME_SERIES_DAILY endpoint.
- Responses are parsed into rows and UPSERTed into market.stock_prices (PRIMARY KEY (symbol, ts)).
- A compatibility view stock_data maps to the columns required for easy querying.
- Retries/backoff and rate-limit handling ensure resilience; DQ checks guard against empty ingestions.

Troubleshooting
- Airflow UI ERR_EMPTY_RESPONSE: The webserver is still starting; wait 60–90s. Check:
  docker compose logs -f airflow-webserver
- Env missing when running scripts locally: Always run checks inside the containers.
- Alpha Vantage rate limits: The pipeline uses TIME_SERIES_DAILY (free). If running very frequently, reduce SYMBOLS or wait a minute and retry. The code also sleeps between symbols.
- DAG not visible: Ensure dags/ is mounted and the file exists; refresh UI.
- Monitor container unhealthy: It is optional and does not affect the pipeline.

Common commands
- Start:         docker compose up -d --build
- Status:        docker compose ps
- Logs (tail):   docker compose logs -f airflow-webserver
- Trigger DAG:   docker compose exec airflow-webserver airflow dags trigger stock_market_pipeline
- DB counts:     docker compose exec postgres psql -U airflow -d airflow -c "SELECT symbol, COUNT(*) FROM market.stock_prices GROUP BY 1 ORDER BY 1;"
- Stop (keep DB): docker compose down
- Reset (wipe DB): docker compose down -v

Security notes
- Keep .env out of version control and rotate API keys if shared.
- Secrets are never echoed; they are provided to containers via env_file.

Notes
- The project defaults to TIME_SERIES_DAILY to avoid premium endpoint gating and works with the free Alpha Vantage key.
- To demonstrate a fresh insert when already up-to-date, temporarily set SYMBOLS=IBM in .env and run a one-off ingestion again.
