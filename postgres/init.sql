-- Stock price anomaly detection database schema

-- Table for raw stock prices
CREATE TABLE IF NOT EXISTS stock_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    price DECIMAL(10, 2) NOT NULL,
    volume BIGINT,
    timestamp TIMESTAMP NOT NULL,
    source VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index for faster queries by symbol and timestamp
CREATE INDEX idx_stock_prices_symbol_timestamp ON stock_prices(symbol, timestamp DESC);
CREATE INDEX idx_stock_prices_timestamp ON stock_prices(timestamp DESC);

-- Table for detected anomalies
CREATE TABLE IF NOT EXISTS anomalies (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    price DECIMAL(10, 2) NOT NULL,
    expected_price DECIMAL(10, 2),
    deviation_percent DECIMAL(5, 2),
    anomaly_score DECIMAL(10, 4),
    anomaly_type VARCHAR(50),
    timestamp TIMESTAMP NOT NULL,
    detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    details JSONB
);

-- Index for anomaly queries
CREATE INDEX idx_anomalies_symbol_timestamp ON anomalies(symbol, timestamp DESC);
CREATE INDEX idx_anomalies_timestamp ON anomalies(timestamp DESC);
CREATE INDEX idx_anomalies_score ON anomalies(anomaly_score DESC);

-- Table for aggregated statistics (for dashboard)
CREATE TABLE IF NOT EXISTS stock_statistics (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    avg_price DECIMAL(10, 2),
    min_price DECIMAL(10, 2),
    max_price DECIMAL(10, 2),
    std_dev DECIMAL(10, 4),
    total_volume BIGINT,
    anomaly_count INTEGER,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index for statistics queries
CREATE INDEX idx_stock_statistics_symbol_window ON stock_statistics(symbol, window_end DESC);

-- View for recent anomalies with statistics
CREATE OR REPLACE VIEW recent_anomalies_view AS
SELECT
    a.symbol,
    a.price,
    a.expected_price,
    a.deviation_percent,
    a.anomaly_score,
    a.anomaly_type,
    a.timestamp,
    a.detected_at,
    s.avg_price as recent_avg_price,
    s.std_dev as recent_std_dev
FROM anomalies a
LEFT JOIN LATERAL (
    SELECT symbol, avg_price, std_dev
    FROM stock_statistics
    WHERE symbol = a.symbol
      AND window_end <= a.timestamp
    ORDER BY window_end DESC
    LIMIT 1
) s ON true
ORDER BY a.detected_at DESC;

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO dataengineer;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO dataengineer;
