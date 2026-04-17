# Getting Started Guide

## Quick Start (5 Minutes)

### Step 1: Prerequisites Check

Ensure you have:
- Docker Desktop installed and running
- At least 8GB RAM available
- Ports 9092, 5432, and 8050 free

```bash
# Check Docker is running
docker --version
docker-compose --version
```

### Step 2: Clone and Start

```bash
# Navigate to the project directory
cd stock-anomaly-pipeline

# Start the pipeline (builds images automatically)
docker-compose up -d

# This will start:
# - Zookeeper (Kafka dependency)
# - Kafka broker
# - PostgreSQL database
# - Stock producer (Python)
# - Spark processor (PySpark)
# - Dashboard (Plotly Dash)
```

### Step 3: Verify Services

```bash
# Check all services are running
docker-compose ps

# You should see all services with status "Up"
```

### Step 4: Access the Dashboard

Open your browser to: **http://localhost:8050**

You should see:
- Real-time stock price charts
- Anomaly detection alerts
- Live statistics

### Step 5: Monitor Logs

```bash
# View all logs
docker-compose logs -f

# View specific service logs
docker-compose logs -f producer
docker-compose logs -f processor
docker-compose logs -f dashboard
```

## Understanding the Flow

### 1. Data Ingestion (Producer)

The producer fetches stock data every 5 seconds:

```bash
# Check producer logs
docker-compose logs -f producer

# You should see:
# "Sent AAPL: $150.25 | Topic: stock-prices | Partition: 0 | Offset: 123"
```

### 2. Stream Processing (Spark)

Spark processes the data and detects anomalies:

```bash
# Check processor logs
docker-compose logs -f processor

# You should see:
# "Batch 5: Detected 2 anomalies"
# "Batch 5: Wrote 10 records to PostgreSQL"
```

### 3. Data Storage (PostgreSQL)

Check the database:

```bash
# Connect to PostgreSQL
docker exec -it postgres psql -U dataengineer -d stockdata

# Run queries
SELECT COUNT(*) FROM stock_prices;
SELECT * FROM anomalies ORDER BY detected_at DESC LIMIT 10;
SELECT * FROM stock_statistics ORDER BY window_end DESC LIMIT 5;

# Exit
\q
```

### 4. Visualization (Dashboard)

The dashboard auto-refreshes every 5 seconds at http://localhost:8050

## Performance Monitoring

### Use the monitoring script:

```bash
# One-time metrics
python3 scripts/monitor.py

# Continuous monitoring
python3 scripts/monitor.py --continuous
```

### Using Makefile:

```bash
# View all available commands
make help

# Monitor pipeline
make monitor

# View logs
make logs

# Restart pipeline
make restart

# Stop and clean everything
make clean
```

## Troubleshooting

### Issue: Services not starting

```bash
# Check logs for errors
docker-compose logs

# Common fixes:
# 1. Ensure ports are available
lsof -i :9092  # Kafka
lsof -i :5432  # PostgreSQL
lsof -i :8050  # Dashboard

# 2. Restart Docker Desktop
# 3. Clean up and restart
make clean
make up
```

### Issue: No data in dashboard

```bash
# Check if producer is running
docker-compose ps producer

# Check producer logs
docker-compose logs producer

# Restart producer
docker-compose restart producer
```

### Issue: Kafka connection errors

```bash
# Kafka takes ~30 seconds to initialize
# Wait and check health
docker-compose logs kafka

# Restart Kafka-dependent services
docker-compose restart producer processor
```

### Issue: Database connection errors

```bash
# Check PostgreSQL is healthy
docker-compose ps postgres

# Restart database-dependent services
docker-compose restart processor dashboard
```

## Customization

### Change stock symbols:

Edit `docker-compose.yml`:

```yaml
producer:
  environment:
    STOCK_SYMBOLS: AAPL,GOOGL,MSFT,AMZN,TSLA,NVDA,META
```

Then restart:

```bash
docker-compose restart producer
```

### Adjust fetch interval:

```yaml
producer:
  environment:
    FETCH_INTERVAL: 10  # seconds (default: 5)
```

### Modify anomaly threshold:

Edit `processor/processor.py`:

```python
def detect_anomalies(self, price: float, avg_price: float,
                    std_dev: float, threshold: float = 3.0):  # Change from 2.5
```

Then rebuild:

```bash
docker-compose up -d --build processor
```

## Next Steps

### 1. Add more features:
- Email/Slack alerts for anomalies
- Machine learning models for prediction
- Historical backtesting

### 2. Deploy to cloud:
- AWS: Use MSK (Kafka), RDS (PostgreSQL), ECS (containers)
- GCP: Use Pub/Sub, Cloud SQL, GKE
- See README.md for deployment guides

### 3. Scale the pipeline:
- Add Kafka partitions
- Increase Spark executors
- Implement caching (Redis)

### 4. Add monitoring:
- Prometheus + Grafana for metrics
- ELK stack for log aggregation
- Alerting (PagerDuty, Opsgenie)

## Learning Resources

### Understanding Kafka:
- https://kafka.apache.org/documentation/
- Kafka topics, partitions, and consumer groups

### Understanding Spark:
- https://spark.apache.org/docs/latest/streaming-programming-guide.html
- Structured streaming and windowing

### Understanding Anomaly Detection:
- Z-score statistical method
- Alternative: Isolation Forest, LSTM autoencoders

## Support

For issues or questions:
1. Check logs: `docker-compose logs`
2. Review this guide
3. Check README.md for architecture details
4. Open an issue on GitHub

---

**Happy Data Engineering!** 🚀
