#!/usr/bin/env python3
"""
Performance testing script for the pipeline
Simulates high load and measures throughput/latency
"""
import time
import json
import random
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import psycopg2

KAFKA_SERVERS = 'localhost:9092'
KAFKA_TOPIC = 'stock-prices'

POSTGRES_CONFIG = {
    'host': 'localhost',
    'port': '5432',
    'database': 'stockdata',
    'user': 'dataengineer',
    'password': 'pipeline2024'
}


class PerformanceTester:
    """Performance testing for the pipeline"""

    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all'
        )

    def generate_stock_data(self, symbol: str, base_price: float) -> dict:
        """Generate realistic stock data with some variation"""
        variation = random.uniform(-0.05, 0.05)
        price = base_price * (1 + variation)

        return {
            'symbol': symbol,
            'price': round(price, 2),
            'volume': random.randint(1000000, 10000000),
            'timestamp': datetime.now().isoformat(),
            'source': 'performance_test'
        }

    def run_throughput_test(self, num_messages: int = 1000, symbols: list = None):
        """Test throughput - how many messages can we process"""
        if symbols is None:
            symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA']

        base_prices = {
            'AAPL': 150.0,
            'GOOGL': 140.0,
            'MSFT': 370.0,
            'AMZN': 180.0,
            'TSLA': 250.0
        }

        print(f"\n{'='*60}")
        print(f"THROUGHPUT TEST - Sending {num_messages} messages")
        print(f"{'='*60}")

        start_time = time.time()
        sent_count = 0
        errors = 0

        for i in range(num_messages):
            symbol = random.choice(symbols)
            data = self.generate_stock_data(symbol, base_prices.get(symbol, 100.0))

            try:
                future = self.producer.send(KAFKA_TOPIC, value=data)
                future.get(timeout=10)
                sent_count += 1

                if (i + 1) % 100 == 0:
                    elapsed = time.time() - start_time
                    rate = sent_count / elapsed
                    print(f"Sent {sent_count}/{num_messages} messages ({rate:.2f} msg/sec)")

            except KafkaError as e:
                errors += 1
                print(f"Error sending message: {e}")

        self.producer.flush()
        end_time = time.time()

        duration = end_time - start_time
        throughput = sent_count / duration

        print(f"\n{'='*60}")
        print(f"THROUGHPUT TEST RESULTS")
        print(f"{'='*60}")
        print(f"Messages sent:     {sent_count}")
        print(f"Errors:            {errors}")
        print(f"Duration:          {duration:.2f} seconds")
        print(f"Throughput:        {throughput:.2f} messages/second")
        print(f"{'='*60}\n")

        return {
            'sent_count': sent_count,
            'errors': errors,
            'duration': duration,
            'throughput': throughput
        }

    def measure_latency(self, num_samples: int = 50):
        """Measure end-to-end latency"""
        print(f"\n{'='*60}")
        print(f"LATENCY TEST - Measuring processing time")
        print(f"{'='*60}")

        # Get initial record count
        conn = psycopg2.connect(**POSTGRES_CONFIG)
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM stock_prices WHERE source = 'latency_test'")
        initial_count = cursor.fetchone()[0]

        # Send test messages with timestamps
        test_symbol = 'LATENCY_TEST'
        start_times = []

        for i in range(num_samples):
            data = self.generate_stock_data(test_symbol, 100.0)
            data['source'] = 'latency_test'
            data['test_id'] = i

            send_time = time.time()
            self.producer.send(KAFKA_TOPIC, value=data)
            start_times.append(send_time)

            time.sleep(0.1)  # Small delay between messages

        self.producer.flush()

        # Wait for processing
        print(f"Waiting for messages to be processed...")
        time.sleep(10)

        # Check processing time
        cursor.execute("""
            SELECT timestamp, created_at
            FROM stock_prices
            WHERE source = 'latency_test'
            ORDER BY created_at DESC
            LIMIT %s
        """, (num_samples,))

        results = cursor.fetchall()
        cursor.close()
        conn.close()

        if not results:
            print("❌ No messages processed yet")
            return None

        # Calculate latencies
        latencies = []
        for ts, created_at in results:
            if ts and created_at:
                latency = (created_at - ts).total_seconds()
                latencies.append(latency)

        if latencies:
            avg_latency = sum(latencies) / len(latencies)
            min_latency = min(latencies)
            max_latency = max(latencies)
            p95_latency = sorted(latencies)[int(len(latencies) * 0.95)]

            print(f"\n{'='*60}")
            print(f"LATENCY TEST RESULTS ({len(latencies)} samples)")
            print(f"{'='*60}")
            print(f"Average Latency:   {avg_latency:.2f} seconds")
            print(f"Min Latency:       {min_latency:.2f} seconds")
            print(f"Max Latency:       {max_latency:.2f} seconds")
            print(f"P95 Latency:       {p95_latency:.2f} seconds")
            print(f"{'='*60}\n")

            return {
                'avg_latency': avg_latency,
                'min_latency': min_latency,
                'max_latency': max_latency,
                'p95_latency': p95_latency
            }

        return None

    def stress_test(self, duration_seconds: int = 60):
        """Stress test - sustained load for duration"""
        print(f"\n{'='*60}")
        print(f"STRESS TEST - Sustained load for {duration_seconds} seconds")
        print(f"{'='*60}")

        symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA', 'NVDA', 'META']
        base_prices = {sym: 100.0 + random.random() * 200 for sym in symbols}

        start_time = time.time()
        sent_count = 0
        errors = 0

        while time.time() - start_time < duration_seconds:
            symbol = random.choice(symbols)
            data = self.generate_stock_data(symbol, base_prices[symbol])

            try:
                self.producer.send(KAFKA_TOPIC, value=data)
                sent_count += 1

                if sent_count % 100 == 0:
                    elapsed = time.time() - start_time
                    rate = sent_count / elapsed
                    print(f"Progress: {elapsed:.0f}s | Sent: {sent_count} | Rate: {rate:.2f} msg/sec")

            except KafkaError:
                errors += 1

            time.sleep(0.1)  # 10 messages per second

        self.producer.flush()
        end_time = time.time()

        duration = end_time - start_time
        throughput = sent_count / duration

        print(f"\n{'='*60}")
        print(f"STRESS TEST RESULTS")
        print(f"{'='*60}")
        print(f"Duration:          {duration:.2f} seconds")
        print(f"Messages sent:     {sent_count}")
        print(f"Errors:            {errors}")
        print(f"Avg Throughput:    {throughput:.2f} messages/second")
        print(f"{'='*60}\n")

        return {
            'duration': duration,
            'sent_count': sent_count,
            'errors': errors,
            'throughput': throughput
        }

    def cleanup(self):
        """Clean up resources"""
        self.producer.close()


def main():
    """Run performance tests"""
    import sys

    tester = PerformanceTester()

    try:
        if '--throughput' in sys.argv:
            num_messages = int(sys.argv[sys.argv.index('--throughput') + 1]) \
                if len(sys.argv) > sys.argv.index('--throughput') + 1 else 1000
            tester.run_throughput_test(num_messages=num_messages)

        elif '--latency' in sys.argv:
            tester.measure_latency()

        elif '--stress' in sys.argv:
            duration = int(sys.argv[sys.argv.index('--stress') + 1]) \
                if len(sys.argv) > sys.argv.index('--stress') + 1 else 60
            tester.stress_test(duration_seconds=duration)

        else:
            # Run all tests
            print("\nRunning comprehensive performance tests...")
            print("This will take a few minutes...\n")

            tester.run_throughput_test(num_messages=500)
            time.sleep(5)

            tester.measure_latency(num_samples=30)
            time.sleep(5)

            tester.stress_test(duration_seconds=30)

            print("\n✅ All performance tests completed!")

    except KeyboardInterrupt:
        print("\n\nTests interrupted by user")
    except Exception as e:
        print(f"\n❌ Error running tests: {e}")
    finally:
        tester.cleanup()


if __name__ == '__main__':
    print("""
Performance Testing Tool
========================
Usage:
  python3 performance_test.py                    # Run all tests
  python3 performance_test.py --throughput 1000  # Throughput test
  python3 performance_test.py --latency          # Latency test
  python3 performance_test.py --stress 60        # Stress test (60 sec)
""")
    main()
