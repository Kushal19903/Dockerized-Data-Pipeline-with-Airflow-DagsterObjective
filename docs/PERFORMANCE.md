# Performance Tuning Guidelines

- Postgres:
  - Consider partitioning by symbol or time for very large datasets.
  - Tune work_mem, shared_buffers for bulk loads.
  - Use connection pooling (in-app pool provided; consider PgBouncer for many workers).

- Airflow:
  - Increase concurrency and add Celery workers for parallel symbols (ensure API rate limits respected).
  - Use task-level pools to limit concurrent API calls.

- Fetcher:
  - Batch inserts (execute_batch already used).
  - Adjust sleep duration between symbols to keep under API limits.

