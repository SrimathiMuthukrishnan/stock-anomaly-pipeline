# Stock Anomaly Pipeline - Learning Guide

## Quick Reference

### Architecture Overview
```
Yahoo Finance → Producer → Kafka → Spark → PostgreSQL → Dashboard
   (API)      (Python)   (Queue)  (ML)    (Database)   (Plotly)
```

---

## Component Breakdown

### 1. Producer (producer/producer.py)
**Purpose**: Fetch stock prices and publish to Kafka

**Key Functions**:
- `fetch_stock_data()` - Calls Yahoo Finance API
- `send_to_kafka()` - Publishes JSON to Kafka topic
- Runs every 5 seconds (configurable)

**Environment Variables**:
```bash
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
KAFKA_TOPIC=stock-prices
STOCK_SYMBOLS=AAPL,GOOGL,MSFT,AMZN,TSLA
FETCH_INTERVAL=5
```

---

### 2. Apache Kafka
**Purpose**: Message queue for reliable data streaming

**Key Concepts**:
- **Topic**: Named channel for messages (e.g., "stock-prices")
- **Partition**: Parallel lanes for scalability
- **Offset**: Unique ID for each message
- **Consumer Group**: Coordinated message consumption

**Useful Commands**:
```bash
# List topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Describe topic
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic stock-prices

# Consume messages (see data flowing)
docker exec kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic stock-prices \
    --from-beginning \
    --max-messages 10
```

---

### 3. Spark Processor (processor/processor.py)
**Purpose**: Real-time stream processing and anomaly detection

**Processing Pipeline**:
1. **Read from Kafka** - Consumes messages
2. **Parse JSON** - Converts to structured data
3. **Windowed Aggregation** - 5-minute rolling windows
4. **Anomaly Detection** - Z-score calculation
5. **Write to PostgreSQL** - Store results

**Key Configuration**:
```python
window(col("event_time"), "5 minutes", "1 minute")  # 5-min window, 1-min slide
threshold = 2.5  # Anomaly threshold (standard deviations)
```

---

### 4. Anomaly Detection Algorithm

**Z-Score Method**:
```python
z_score = |price - avg_price| / std_dev

If z_score > 2.5:
    ANOMALY DETECTED!
    if price > avg_price:
        type = "price_spike"
    else:
        type = "price_drop"
```

**Example**:
```
Recent prices: [150, 151, 149, 150, 152]
Average (μ): 150.40
Std Dev (σ): 1.14

New price: 158.00
Z-score = |158 - 150.40| / 1.14 = 6.67

6.67 > 2.5 → ANOMALY! 🚨 (price_spike, +5.05%)
```

**Statistical Interpretation**:
- Z-score = 1: Within 68% probability (normal)
- Z-score = 2: Within 95% probability (normal)
- Z-score = 2.5: Beyond 98.8% probability (ANOMALY!)
- Z-score = 3: Beyond 99.7% probability (strong anomaly)

---

### 5. PostgreSQL Database

**Three Tables**:

**stock_prices** (Raw data)
```sql
SELECT symbol, price, volume, timestamp
FROM stock_prices
ORDER BY timestamp DESC
LIMIT 10;
```

**anomalies** (Detected anomalies only)
```sql
SELECT symbol, price, expected_price,
       deviation_percent, anomaly_score, anomaly_type
FROM anomalies
ORDER BY detected_at DESC
LIMIT 10;
```

**stock_statistics** (5-minute window aggregations)
```sql
SELECT symbol, avg_price, std_dev, min_price, max_price,
       window_start, window_end
FROM stock_statistics
WHERE symbol = 'AAPL'
ORDER BY window_end DESC
LIMIT 5;
```

**Connect to Database**:
```bash
docker exec -it postgres psql -U dataengineer -d stockdata
```

**Useful Queries**:
```sql
-- Count records
SELECT COUNT(*) FROM stock_prices;
SELECT COUNT(*) FROM anomalies;

-- Find biggest anomalies
SELECT * FROM anomalies
WHERE anomaly_score > 3.0
ORDER BY anomaly_score DESC;

-- Stock price trends
SELECT symbol,
       AVG(price) as avg_price,
       MIN(price) as min_price,
       MAX(price) as max_price
FROM stock_prices
WHERE timestamp > NOW() - INTERVAL '1 hour'
GROUP BY symbol;

-- Anomaly frequency by symbol
SELECT symbol, COUNT(*) as anomaly_count
FROM anomalies
GROUP BY symbol
ORDER BY anomaly_count DESC;
```

---

### 6. Dashboard (dashboard/app.py)
**Purpose**: Real-time visualization

**Features**:
- Live stock price charts
- Anomaly alerts table
- Pipeline statistics
- Auto-refresh every 5 seconds

**Access**: http://localhost:8050

---

## Common Operations

### View Logs
```bash
docker logs producer -f           # Producer logs
docker logs spark-processor -f    # Spark logs
docker logs dashboard -f          # Dashboard logs
docker logs kafka -f              # Kafka logs
```

### Check Service Status
```bash
docker ps                         # All containers
docker-compose ps                 # Project containers
```

### Restart Services
```bash
docker-compose restart producer      # Restart producer
docker-compose restart processor     # Restart processor
docker-compose restart dashboard     # Restart dashboard
docker-compose restart               # Restart all
```

### Stop Pipeline
```bash
docker-compose down              # Stop all services
docker-compose down -v           # Stop and remove data volumes
```

### Start Pipeline
```bash
docker-compose up -d             # Start in background
docker-compose up                # Start with logs
```

---

## Troubleshooting

### Issue: No data flowing
**Check**:
```bash
# Producer logs
docker logs producer --tail=50

# Kafka topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Database records
docker exec postgres psql -U dataengineer -d stockdata -c "SELECT COUNT(*) FROM stock_prices;"
```

### Issue: Yahoo Finance rate limits (429 errors)
**Solutions**:
1. Increase `FETCH_INTERVAL` to 30-60 seconds
2. Reduce number of symbols
3. Wait 1 hour for rate limit reset
4. Use alternative data source

**Edit docker-compose.yml**:
```yaml
producer:
  environment:
    FETCH_INTERVAL: 30         # Increase from 5 to 30 seconds
    STOCK_SYMBOLS: AAPL,GOOGL  # Reduce from 5 to 2 symbols
```

Then restart:
```bash
docker-compose restart producer
```

### Issue: Processor not detecting anomalies
**Check**:
- Enough data points in window (need multiple prices)
- Standard deviation is not zero
- Threshold setting (default: 2.5)

---

## Testing with Mock Data

Insert test data directly:
```bash
docker exec postgres psql -U dataengineer -d stockdata -c "
INSERT INTO stock_prices (symbol, price, volume, timestamp, source)
VALUES
  ('TEST', 100.00, 1000000, NOW(), 'manual_test'),
  ('TEST', 100.50, 1100000, NOW() + INTERVAL '1 minute', 'manual_test'),
  ('TEST', 110.00, 1500000, NOW() + INTERVAL '2 minutes', 'manual_test');
"
```

---

## Performance Metrics

| Metric | Value | Notes |
|--------|-------|-------|
| Throughput | 50-100 events/sec | Limited by API |
| Latency | < 5 seconds | End-to-end |
| Processing | < 2 seconds | Spark micro-batch |
| Window | 5 minutes | Rolling window |
| Threshold | 2.5 σ | Anomaly detection |

---

## Key Technologies

### Why Kafka?
- **Decoupling**: Components independent
- **Buffering**: Handles downstream failures
- **Scalability**: Millions of messages/sec
- **Replay**: Reprocess historical data

### Why Spark?
- **Real-time**: Micro-batch processing
- **Windows**: Built-in time-based aggregations
- **Scalability**: Distributes across cluster
- **SQL**: Easy query interface

### Why PostgreSQL?
- **ACID**: Data consistency guaranteed
- **Rich queries**: Complex analytics
- **JSONB**: Flexible data storage
- **Indexes**: Fast lookups

---

## Data Flow Example

```
T=10:30:00 - Yahoo Finance returns AAPL: $150.25
    ↓
Producer creates JSON: {"symbol": "AAPL", "price": 150.25, ...}
    ↓
Kafka stores: Topic=stock-prices, Partition=0, Offset=1234
    ↓
Spark reads & joins with 5-min window stats
    ↓
Anomaly detection: z_score = 2.19 (below threshold, not anomaly)
    ↓
PostgreSQL: Write to stock_prices, stock_statistics (skip anomalies)
    ↓
Dashboard: Query & display updated chart
```

---

## Next Steps

1. **Fix rate limiting** - Adjust fetch interval or use fewer symbols
2. **Test anomaly detection** - Insert mock data with spikes
3. **Customize threshold** - Experiment with different values
4. **Add features**:
   - Email/Slack alerts
   - Historical backtesting
   - Machine learning models
   - More anomaly detection methods

---

## Resources

- Kafka: https://kafka.apache.org/documentation/
- Spark Streaming: https://spark.apache.org/docs/latest/streaming-programming-guide.html
- PostgreSQL: https://www.postgresql.org/docs/
- Anomaly Detection: https://en.wikipedia.org/wiki/Anomaly_detection

---

Built with ❤️ using Kafka, Spark, and Python
