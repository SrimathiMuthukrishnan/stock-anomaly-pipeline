#!/usr/bin/env python3
"""
Performance monitoring script for the stock anomaly detection pipeline
"""
import time
import psycopg2
from datetime import datetime, timedelta

POSTGRES_CONFIG = {
    'host': 'localhost',
    'port': '5432',
    'database': 'stockdata',
    'user': 'dataengineer',
    'password': 'pipeline2024'
}


def get_connection():
    """Create PostgreSQL connection"""
    return psycopg2.connect(**POSTGRES_CONFIG)


def get_metrics():
    """Fetch performance metrics"""
    conn = get_connection()
    cursor = conn.cursor()

    metrics = {}

    # Total records in last hour
    cursor.execute("""
        SELECT COUNT(*) FROM stock_prices
        WHERE timestamp >= NOW() - INTERVAL '1 hour'
    """)
    metrics['records_last_hour'] = cursor.fetchone()[0]

    # Total records in last 24 hours
    cursor.execute("""
        SELECT COUNT(*) FROM stock_prices
        WHERE timestamp >= NOW() - INTERVAL '24 hours'
    """)
    metrics['records_last_24h'] = cursor.fetchone()[0]

    # Anomalies detected in last hour
    cursor.execute("""
        SELECT COUNT(*) FROM anomalies
        WHERE detected_at >= NOW() - INTERVAL '1 hour'
    """)
    metrics['anomalies_last_hour'] = cursor.fetchone()[0]

    # Anomalies detected in last 24 hours
    cursor.execute("""
        SELECT COUNT(*) FROM anomalies
        WHERE detected_at >= NOW() - INTERVAL '24 hours'
    """)
    metrics['anomalies_last_24h'] = cursor.fetchone()[0]

    # Average processing latency (estimated)
    cursor.execute("""
        SELECT AVG(EXTRACT(EPOCH FROM (created_at - timestamp)))
        FROM stock_prices
        WHERE timestamp >= NOW() - INTERVAL '1 hour'
    """)
    result = cursor.fetchone()[0]
    metrics['avg_latency_seconds'] = float(result) if result else 0

    # Database size
    cursor.execute("""
        SELECT pg_size_pretty(pg_database_size('stockdata'))
    """)
    metrics['database_size'] = cursor.fetchone()[0]

    # Throughput (events per second)
    if metrics['records_last_hour'] > 0:
        metrics['throughput_eps'] = metrics['records_last_hour'] / 3600
    else:
        metrics['throughput_eps'] = 0

    # Anomaly rate
    if metrics['records_last_24h'] > 0:
        metrics['anomaly_rate'] = (metrics['anomalies_last_24h'] /
                                   metrics['records_last_24h'] * 100)
    else:
        metrics['anomaly_rate'] = 0

    cursor.close()
    conn.close()

    return metrics


def print_metrics():
    """Print performance metrics"""
    try:
        metrics = get_metrics()

        print("\n" + "=" * 60)
        print("STOCK ANOMALY PIPELINE - PERFORMANCE METRICS")
        print("=" * 60)
        print(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("-" * 60)
        print(f"Records (Last Hour):      {metrics['records_last_hour']:,}")
        print(f"Records (Last 24h):       {metrics['records_last_24h']:,}")
        print(f"Anomalies (Last Hour):    {metrics['anomalies_last_hour']:,}")
        print(f"Anomalies (Last 24h):     {metrics['anomalies_last_24h']:,}")
        print("-" * 60)
        print(f"Throughput:               {metrics['throughput_eps']:.2f} events/sec")
        print(f"Avg Latency:              {metrics['avg_latency_seconds']:.2f} seconds")
        print(f"Anomaly Rate:             {metrics['anomaly_rate']:.2f}%")
        print(f"Database Size:            {metrics['database_size']}")
        print("=" * 60)

        # Calculate estimated daily metrics
        daily_records = metrics['records_last_24h']
        daily_gb = (daily_records * 200) / (1024**3)  # Assuming ~200 bytes per record

        print("\nPROJECTED DAILY METRICS:")
        print("-" * 60)
        print(f"Daily Records:            {daily_records:,}")
        print(f"Daily Data Volume:        {daily_gb:.2f} GB")
        print(f"Daily Anomalies:          {metrics['anomalies_last_24h']:,}")
        print("=" * 60 + "\n")

    except Exception as e:
        print(f"Error fetching metrics: {e}")


if __name__ == '__main__':
    import sys

    if '--continuous' in sys.argv:
        print("Continuous monitoring mode (Ctrl+C to stop)")
        try:
            while True:
                print_metrics()
                time.sleep(30)  # Update every 30 seconds
        except KeyboardInterrupt:
            print("\nMonitoring stopped.")
    else:
        print_metrics()
