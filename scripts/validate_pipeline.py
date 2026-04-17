#!/usr/bin/env python3
"""
Pipeline validation script - verifies all components are working correctly
"""
import time
import psycopg2
import requests
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

# Configuration
POSTGRES_CONFIG = {
    'host': 'localhost',
    'port': '5432',
    'database': 'stockdata',
    'user': 'dataengineer',
    'password': 'pipeline2024'
}

KAFKA_SERVERS = 'localhost:9092'
KAFKA_TOPIC = 'stock-prices'
DASHBOARD_URL = 'http://localhost:8050'


def test_postgres():
    """Test PostgreSQL connectivity and schema"""
    print("\n[1/4] Testing PostgreSQL...")
    try:
        conn = psycopg2.connect(**POSTGRES_CONFIG)
        cursor = conn.cursor()

        # Check tables exist
        cursor.execute("""
            SELECT table_name FROM information_schema.tables
            WHERE table_schema='public'
        """)
        tables = [row[0] for row in cursor.fetchall()]

        required_tables = ['stock_prices', 'anomalies', 'stock_statistics']
        missing_tables = [t for t in required_tables if t not in tables]

        if missing_tables:
            print(f"❌ FAILED: Missing tables: {missing_tables}")
            return False

        # Check if data is being written
        cursor.execute("SELECT COUNT(*) FROM stock_prices")
        count = cursor.fetchone()[0]

        cursor.close()
        conn.close()

        print(f"✅ PASSED: PostgreSQL connected, {count} records in stock_prices")
        return True

    except Exception as e:
        print(f"❌ FAILED: PostgreSQL error: {e}")
        return False


def test_kafka():
    """Test Kafka connectivity"""
    print("\n[2/4] Testing Kafka...")
    try:
        # Test producer
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_SERVERS,
            request_timeout_ms=5000
        )
        producer.close()

        # Test consumer
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_SERVERS,
            auto_offset_reset='latest',
            consumer_timeout_ms=5000
        )
        consumer.close()

        print(f"✅ PASSED: Kafka broker accessible at {KAFKA_SERVERS}")
        return True

    except KafkaError as e:
        print(f"❌ FAILED: Kafka error: {e}")
        return False
    except Exception as e:
        print(f"❌ FAILED: Kafka error: {e}")
        return False


def test_dashboard():
    """Test Dashboard accessibility"""
    print("\n[3/4] Testing Dashboard...")
    try:
        response = requests.get(DASHBOARD_URL, timeout=5)
        if response.status_code == 200:
            print(f"✅ PASSED: Dashboard accessible at {DASHBOARD_URL}")
            return True
        else:
            print(f"❌ FAILED: Dashboard returned status {response.status_code}")
            return False
    except requests.exceptions.ConnectionError:
        print(f"❌ FAILED: Cannot connect to dashboard at {DASHBOARD_URL}")
        return False
    except Exception as e:
        print(f"❌ FAILED: Dashboard error: {e}")
        return False


def test_data_flow():
    """Test end-to-end data flow"""
    print("\n[4/4] Testing End-to-End Data Flow...")
    try:
        conn = psycopg2.connect(**POSTGRES_CONFIG)
        cursor = conn.cursor()

        # Get initial count
        cursor.execute("SELECT COUNT(*) FROM stock_prices")
        initial_count = cursor.fetchone()[0]

        print(f"   Waiting 15 seconds for new data...")
        time.sleep(15)

        # Get new count
        cursor.execute("SELECT COUNT(*) FROM stock_prices")
        new_count = cursor.fetchone()[0]

        records_added = new_count - initial_count

        cursor.close()
        conn.close()

        if records_added > 0:
            print(f"✅ PASSED: {records_added} new records added (pipeline working)")
            return True
        else:
            print(f"❌ FAILED: No new records added (pipeline may not be running)")
            return False

    except Exception as e:
        print(f"❌ FAILED: Data flow test error: {e}")
        return False


def main():
    """Run all validation tests"""
    print("=" * 60)
    print("STOCK ANOMALY PIPELINE - VALIDATION TESTS")
    print("=" * 60)

    results = []

    # Run tests
    results.append(("PostgreSQL", test_postgres()))
    results.append(("Kafka", test_kafka()))
    results.append(("Dashboard", test_dashboard()))
    results.append(("Data Flow", test_data_flow()))

    # Summary
    print("\n" + "=" * 60)
    print("VALIDATION SUMMARY")
    print("=" * 60)

    passed = sum(1 for _, result in results if result)
    total = len(results)

    for name, result in results:
        status = "✅ PASSED" if result else "❌ FAILED"
        print(f"{name:20s} : {status}")

    print("-" * 60)
    print(f"Total: {passed}/{total} tests passed")
    print("=" * 60)

    if passed == total:
        print("\n🎉 All tests passed! Pipeline is working correctly.")
        return 0
    else:
        print("\n⚠️  Some tests failed. Check logs with: docker-compose logs")
        print("   Troubleshooting guide: GETTING_STARTED.md")
        return 1


if __name__ == '__main__':
    import sys
    sys.exit(main())
