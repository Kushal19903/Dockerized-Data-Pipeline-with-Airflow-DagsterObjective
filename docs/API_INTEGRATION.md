# API Integration Guide

This pipeline integrates with the Alpha Vantage API.

- Base URL: https://www.alphavantage.co/query
- Required param: apikey={ALPHA_VANTAGE_API_KEY}
- Functions used:
  - TIME_SERIES_DAILY_ADJUSTED
  - TIME_SERIES_INTRADAY (interval=5min)

Notes:
- Rate limits apply (free tier ~5 requests/min). The fetcher enforces sleep and retries with exponential backoff.
- Responses may include "Note" or "Information" keys indicating throttling; these are treated as retryable.
- For daily data, adjusted close may be present. Script maps to close column.

