#!/usr/bin/env python3
import secrets
from cryptography.fernet import Fernet

def generate_env_template():
    fernet_key = Fernet.generate_key().decode()
    secret_key = secrets.token_urlsafe(32)
    
    template = f"""# API Configuration
ALPHA_VANTAGE_API_KEY=your_alpha_vantage_api_key_here

# Airflow Configuration
AIRFLOW_USER=admin
AIRFLOW_PASSWORD=admin123
AIRFLOW_FERNET_KEY={fernet_key}
AIRFLOW_SECRET_KEY={secret_key}

# Database Configuration
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow123
POSTGRES_DB=airflow
POSTGRES_HOST=postgres
POSTGRES_PORT=5432

# Pipeline Configuration
SYMBOLS=AAPL,GOOGL,MSFT,TSLA,AMZN
FETCH_FREQUENCY=daily
LOG_LEVEL=INFO
MAX_RETRIES=3
RETRY_DELAY=60

# Email Configuration (Optional)
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=your-email@gmail.com
SMTP_PASSWORD=your-app-password
SMTP_MAIL_FROM=your-email@gmail.com

# Redis Configuration
REDIS_HOST=redis
REDIS_PORT=6379
REDIS_DB=0
"""
    
    with open('.env', 'w') as f:
        f.write(template)
    
    print("✅ .env file created successfully!")
    print(f"🔑 Fernet Key: {fernet_key}")
    print(f"🔐 Secret Key: {secret_key}")
    print("\n⚠️  Don't forget to:")
    print("1. Add your Alpha Vantage API key")
    print("2. Configure SMTP settings if needed")

if __name__ == "__main__":
    try:
        generate_env_template()
    except ImportError as e:
        print(f"❌ Missing library: {e}")
        print("Run: pip install cryptography")