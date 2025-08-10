-- PostgreSQL initialization and schema for stock data
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Schema
CREATE SCHEMA IF NOT EXISTS market;

-- Main table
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

-- Compatibility view for assignment requirement 'stock_data' table name
CREATE OR REPLACE VIEW stock_data AS
SELECT symbol,
       ts AS timestamp,
       open,
       high,
       low,
       close,
       volume
FROM market.stock_prices;

-- Indexes for performance
CREATE INDEX IF NOT EXISTS idx_stock_prices_symbol_ts ON market.stock_prices (symbol, ts DESC);
CREATE INDEX IF NOT EXISTS idx_stock_prices_ts ON market.stock_prices (ts DESC);

-- Upsert helper function (optional, for bulk loads)
CREATE OR REPLACE FUNCTION market.touch_updated_at()
RETURNS TRIGGER AS $$
BEGIN
  NEW.updated_at = NOW();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_touch_updated_at ON market.stock_prices;
CREATE TRIGGER trg_touch_updated_at
BEFORE UPDATE ON market.stock_prices
FOR EACH ROW EXECUTE FUNCTION market.touch_updated_at();
