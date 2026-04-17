# Quick Reference Guide

## Common Commands

### Starting & Stopping

```bash
# Start all services
docker-compose up -d

# Stop all services
docker-compose down

# Stop and remove all data
docker-compose down -v

# Restart specific service
docker-compose restart producer
docker-compose restart processor
docker-compose restart dashboard

# Rebuild and restart
docker-compose up -d --build
```

### Viewing Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f producer
docker-compose logs -f processor
docker-compose logs -f kafka
docker-compose logs -f dashboard

# Last 100 lines
docker-compose logs --tail=100 processor
```

### Service Status

```bash
# Check all services
docker-compose ps

# Check specific service
docker ps | grep producer
```

### Database Access

```bash
# Connect to PostgreSQL
docker exec -it postgres psql -U dataengineer -d stockdata

# Run query from command line
docker exec -it postgres psql -U dataengineer -d stockdata -c "SELECT COUNT(*) FROM stock_prices;"

# Common queries
SELECT COUNT(*) FROM stock_prices;
SELECT COUNT(*) FROM anomalies;
SELECT * FROM anomalies ORDER BY detected_at DESC LIMIT 10;
SELECT symbol, COUNT(*) FROM anomalies GROUP BY symbol;

# Exit psql
\q
```

### Kafka Management

```bash
# List topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Describe topic
docker exec -it kafka kafka-topics --describe --topic stock-prices --bootstrap-server localhost:9092

# Consume messages (see latest)
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic stock-prices \
  --from-beginning \
  --max-messages 10

# Check consumer groups
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --list
```

### Monitoring & Testing

```bash
# Install script dependencies
pip install -r scripts/requirements.txt

# Run validation tests
python3 scripts/validate_pipeline.py

# Monitor performance
python3 scripts/monitor.py

# Continuous monitoring
python3 scripts/monitor.py --continuous

# Performance tests
python3 scripts/performance_test.py
python3 scripts/performance_test.py --throughput 1000
python3 scripts/performance_test.py --latency
python3 scripts/performance_test.py --stress 60
```

### Using Makefile

```bash
# View available commands
make help

# Build images
make build

# Start pipeline
make up

# Stop pipeline
make down

# View logs
make logs

# Monitor performance
make monitor

# Clean everything
make clean

# Restart
make restart
```

## Configuration

### Environment Variables

Edit `docker-compose.yml` to modify:

```yaml
# Producer configuration
producer:
  environment:
    KAFKA_BOOTSTRAP_SERVERS: kafka:29092
    KAFKA_TOPIC: stock-prices
    STOCK_SYMBOLS: AAPL,GOOGL,MSFT,AMZN,TSLA  # Add more symbols
    FETCH_INTERVAL: 5  # Seconds between fetches

# Processor configuration
processor:
  environment:
    KAFKA_BOOTSTRAP_SERVERS: kafka:29092
    POSTGRES_HOST: postgres
    POSTGRES_DB: stockdata

# Dashboard configuration
dashboard:
  environment:
    POSTGRES_HOST: postgres
```

### Changing Stock Symbols

```yaml
STOCK_SYMBOLS: AAPL,GOOGL,MSFT,AMZN,TSLA,NVDA,META,NFLX,AMD,INTC
```

Then restart:
```bash
docker-compose restart producer
```

### Adjusting Anomaly Detection Sensitivity

Edit `processor/processor.py`:

```python
# Line ~60
def detect_anomalies(self, price: float, avg_price: float,
                    std_dev: float, threshold: float = 2.5):
```

Change `threshold`:
- Lower (e.g., 2.0) = More sensitive = More anomalies detected
- Higher (e.g., 3.0) = Less sensitive = Fewer anomalies detected

Then rebuild:
```bash
docker-compose up -d --build processor
```

## Troubleshooting

### Issue: Services won't start

```bash
# Check ports are free
lsof -i :9092   # Kafka
lsof -i :5432   # PostgreSQL
lsof -i :8050   # Dashboard

# Check logs for errors
docker-compose logs

# Clean and restart
make clean
make up
```

### Issue: No data appearing

```bash
# Check producer is running
docker-compose ps producer

# Check producer logs
docker-compose logs producer

# Manually test Kafka
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic stock-prices \
  --from-beginning
```

### Issue: Dashboard not loading

```bash
# Check dashboard logs
docker-compose logs dashboard

# Check if PostgreSQL has data
docker exec -it postgres psql -U dataengineer -d stockdata \
  -c "SELECT COUNT(*) FROM stock_prices;"

# Restart dashboard
docker-compose restart dashboard
```

### Issue: High CPU usage

```bash
# Check resource usage
docker stats

# Reduce producer frequency
# Edit docker-compose.yml: FETCH_INTERVAL: 10

# Reduce Spark workers
# Edit processor/processor.py: .config("spark.executor.instances", "1")
```

## URLs & Endpoints

| Service | URL | Credentials |
|---------|-----|-------------|
| Dashboard | http://localhost:8050 | None |
| PostgreSQL | localhost:5432 | user: dataengineer<br>pass: pipeline2024<br>db: stockdata |
| Kafka | localhost:9092 | None |
| Zookeeper | localhost:2181 | None |

## File Structure Reference

```
stock-anomaly-pipeline/
├── docker-compose.yml       # Main orchestration file
├── README.md               # Full documentation
├── GETTING_STARTED.md      # Quick start guide
├── CAREER_GUIDE.md         # Career transition advice
├── QUICK_REFERENCE.md      # This file
├── Makefile                # Convenience commands
│
├── producer/               # Data ingestion
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py
│
├── processor/              # Stream processing
│   ├── Dockerfile
│   ├── requirements.txt
│   └── processor.py
│
├── dashboard/              # Visualization
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py
│
├── postgres/               # Database
│   └── init.sql
│
└── scripts/                # Utilities
    ├── requirements.txt
    ├── monitor.py
    ├── validate_pipeline.py
    └── performance_test.py
```

## Performance Benchmarks

| Metric | Target | How to Measure |
|--------|--------|----------------|
| Latency | < 5s | `python3 scripts/performance_test.py --latency` |
| Throughput | 50-100 eps | `python3 scripts/monitor.py` |
| Anomaly Rate | 2-5% | Dashboard or monitor script |
| Database Size | ~100 MB/day | `SELECT pg_size_pretty(pg_database_size('stockdata'));` |

## Useful SQL Queries

```sql
-- Count records by symbol
SELECT symbol, COUNT(*) as count
FROM stock_prices
GROUP BY symbol
ORDER BY count DESC;

-- Recent anomalies
SELECT symbol, price, expected_price, anomaly_score, detected_at
FROM anomalies
ORDER BY detected_at DESC
LIMIT 20;

-- Anomaly statistics by symbol
SELECT
    symbol,
    COUNT(*) as total_anomalies,
    AVG(anomaly_score) as avg_score,
    MAX(anomaly_score) as max_score
FROM anomalies
GROUP BY symbol
ORDER BY total_anomalies DESC;

-- Hourly data volume
SELECT
    DATE_TRUNC('hour', timestamp) as hour,
    COUNT(*) as records,
    COUNT(DISTINCT symbol) as symbols
FROM stock_prices
WHERE timestamp >= NOW() - INTERVAL '24 hours'
GROUP BY hour
ORDER BY hour DESC;

-- Clean old data (keep last 7 days)
DELETE FROM stock_prices WHERE timestamp < NOW() - INTERVAL '7 days';
DELETE FROM anomalies WHERE timestamp < NOW() - INTERVAL '7 days';
```

## Next Steps After Setup

1. ✅ Run validation: `python3 scripts/validate_pipeline.py`
2. ✅ Check dashboard: http://localhost:8050
3. ✅ Monitor performance: `python3 scripts/monitor.py --continuous`
4. ✅ Run performance tests: `python3 scripts/performance_test.py`
5. 📖 Read CAREER_GUIDE.md for next projects
6. 🚀 Deploy to cloud (see README.md)
7. 📝 Add to your portfolio
8. 💼 Start applying to jobs!

## Getting Help

- Check logs: `docker-compose logs`
- Review GETTING_STARTED.md for troubleshooting
- Validate pipeline: `python3 scripts/validate_pipeline.py`
- Search issues on GitHub

---

**Pro Tip**: Create an alias for common commands:

```bash
# Add to ~/.bashrc or ~/.zshrc
alias stock-up='cd ~/stock-anomaly-pipeline && docker-compose up -d'
alias stock-down='cd ~/stock-anomaly-pipeline && docker-compose down'
alias stock-logs='cd ~/stock-anomaly-pipeline && docker-compose logs -f'
alias stock-monitor='cd ~/stock-anomaly-pipeline && python3 scripts/monitor.py'
```
