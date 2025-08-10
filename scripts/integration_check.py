#!/usr/bin/env python3
import os
import sys
import requests
import psycopg2

REQUIRED_ENV = [
    "ALPHA_VANTAGE_API_KEY",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "POSTGRES_DB",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_SECRET_KEY",
]


def check_env():
    missing = [k for k in REQUIRED_ENV if not os.getenv(k)]
    if missing:
        print(f"Missing env vars: {', '.join(missing)}")
        return False
    return True


def check_db():
    # When running inside Docker, host is the service name 'postgres'
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = int(os.getenv("POSTGRES_PORT", "5432"))
    db = os.getenv("POSTGRES_DB")
    user = os.getenv("POSTGRES_USER")
    pwd = os.getenv("POSTGRES_PASSWORD")
    try:
        conn = psycopg2.connect(host=host, port=port, dbname=db, user=user, password=pwd)
        cur = conn.cursor()
        cur.execute("SELECT 1")
        cur.fetchone()
        conn.close()
        print("Database connectivity: OK")
        return True
    except Exception as e:
        print(f"Database connectivity failed: {e}")
        return False


def check_api():
    key = os.getenv("ALPHA_VANTAGE_API_KEY")
    try:
        r = requests.get("https://www.alphavantage.co/query", params={
            "function": "TIME_SERIES_DAILY_ADJUSTED",
            "symbol": "IBM",
            "apikey": key,
            "outputsize": "compact",
        }, timeout=10)
        if r.status_code == 200 and r.json():
            print("Alpha Vantage API: OK")
            return True
    except Exception as e:
        print(f"Alpha Vantage API check failed: {e}")
    return False


if __name__ == "__main__":
    ok = check_env() and check_db() and check_api()
    sys.exit(0 if ok else 1)

