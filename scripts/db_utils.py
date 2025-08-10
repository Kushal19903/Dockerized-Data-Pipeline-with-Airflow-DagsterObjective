import os
import logging
from contextlib import contextmanager
from typing import Iterable, List, Optional, Sequence, Tuple

import psycopg2
from psycopg2.extras import execute_batch
from psycopg2.pool import SimpleConnectionPool

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger("db_utils")

DB_MINCONN = int(os.getenv("DB_MINCONN", "1"))
DB_MAXCONN = int(os.getenv("DB_MAXCONN", "10"))

DATABASE = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "airflow"),
    "user": os.getenv("POSTGRES_USER", "airflow"),
    "password": os.getenv("POSTGRES_PASSWORD", "airflow"),
}

_pool: Optional[SimpleConnectionPool] = None

def init_pool():
    global _pool
    if _pool is None:
        dsn = "host={host} port={port} dbname={dbname} user={user} password={password}".format(**DATABASE)
        logger.info("Initializing connection pool to %s:%s/%s", DATABASE["host"], DATABASE["port"], DATABASE["dbname"])
        _pool = SimpleConnectionPool(DB_MINCONN, DB_MAXCONN, dsn=dsn)

@contextmanager
def get_conn():
    if _pool is None:
        init_pool()
    assert _pool is not None
    conn = _pool.getconn()
    try:
        yield conn
    finally:
        _pool.putconn(conn)

CREATE_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS market;
CREATE TABLE IF NOT EXISTS market.stock_prices (
    symbol TEXT NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    open NUMERIC(18,6) NOT NULL,
    high NUMERIC(18,6) NOT NULL,
    low NUMERIC(18,6) NOT NULL,
    close NUMERIC(18,6) NOT NULL,
    volume BIGINT NOT NULL,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, ts)
);
CREATE INDEX IF NOT EXISTS idx_stock_prices_symbol_ts ON market.stock_prices (symbol, ts DESC);
CREATE INDEX IF NOT EXISTS idx_stock_prices_ts ON market.stock_prices (ts DESC);
"""

UPSERT_SQL = """
INSERT INTO market.stock_prices (symbol, ts, open, high, low, close, volume)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (symbol, ts) DO UPDATE SET
  open = EXCLUDED.open,
  high = EXCLUDED.high,
  low = EXCLUDED.low,
  close = EXCLUDED.close,
  volume = EXCLUDED.volume,
  updated_at = NOW();
"""


def create_tables():
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(CREATE_TABLE_SQL)
            conn.commit()
        logger.info("Database schema ensured.")
    except Exception as e:
        logger.exception("Failed to create tables: %s", e)
        raise


def upsert_prices(rows: Sequence[Tuple[str, str, float, float, float, float, int]]):
    if not rows:
        logger.info("No rows to upsert.")
        return
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                execute_batch(cur, UPSERT_SQL, rows, page_size=1000)
            conn.commit()
        logger.info("Upserted %d rows.", len(rows))
    except Exception as e:
        logger.exception("Failed to upsert rows: %s", e)
        raise


def last_timestamp_for_symbol(symbol: str) -> Optional[str]:
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT MAX(ts) FROM market.stock_prices WHERE symbol=%s", (symbol,))
                row = cur.fetchone()
                return row[0].isoformat() if row and row[0] else None
    except Exception as e:
        logger.exception("Failed to query last timestamp: %s", e)
        raise

