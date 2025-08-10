import os
from dotenv import load_dotenv

load_dotenv()

required_vars = [
    'ALPHA_VANTAGE_API_KEY',
    'AIRFLOW_FERNET_KEY', 
    'AIRFLOW_SECRET_KEY'
]

print("🔍 Environment Variables Check:")
for var in required_vars:
    value = os.getenv(var)
    if value:
        print(f"✅ {var}: {'*' * len(value[:4])}... (set)")
    else:
        print(f"❌ {var}: Not set!")

# Test API key format
api_key = os.getenv('ALPHA_VANTAGE_API_KEY')
if api_key and len(api_key) == 16 and api_key.isalnum():
    print("✅ Alpha Vantage API key format looks correct")
elif api_key:
    print("⚠️  Alpha Vantage API key format might be incorrect")