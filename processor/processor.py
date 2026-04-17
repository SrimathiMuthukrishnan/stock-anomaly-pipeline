#!/usr/bin/env python3
"""
PySpark Streaming Processor - Detects anomalies in stock prices
"""
import os
import json
import logging
from datetime import datetime
from typing import Iterator, Dict, Any
import psycopg2
from psycopg2.extras import execute_batch
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, stddev, count, min as spark_min,
    max as spark_max, sum as spark_sum, current_timestamp, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType, TimestampType
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class AnomalyDetector:
    """Detects anomalies in stock price data using statistical methods"""

    def __init__(
        self,
        kafka_servers: str,
        kafka_topic: str,
        postgres_config: Dict[str, str]
    ):
        self.kafka_servers = kafka_servers
        self.kafka_topic = kafka_topic
        self.postgres_config = postgres_config

        # Initialize Spark session
        self.spark = self._create_spark_session()

        # Define schema for incoming stock data
        self.stock_schema = StructType([
            StructField("symbol", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("volume", LongType(), True),
            StructField("timestamp", StringType(), True),
            StructField("source", StringType(), True),
            StructField("market_cap", LongType(), True),
            StructField("day_high", DoubleType(), True),
            StructField("day_low", DoubleType(), True)
        ])

    def _create_spark_session(self) -> SparkSession:
        """Create Spark session with Kafka support"""
        spark = SparkSession.builder \
            .appName("StockAnomalyDetection") \
            .config("spark.jars.packages",
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                    "org.postgresql:postgresql:42.7.1") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
            .config("spark.sql.shuffle.partitions", "4") \
            .getOrCreate()

        spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session created successfully")
        return spark

    def get_postgres_connection(self):
        """Create PostgreSQL connection"""
        return psycopg2.connect(
            host=self.postgres_config['host'],
            port=self.postgres_config['port'],
            database=self.postgres_config['database'],
            user=self.postgres_config['user'],
            password=self.postgres_config['password']
        )

    def detect_anomalies(self, price: float, avg_price: float,
                        std_dev: float, threshold: float = 2.5) -> Dict[str, Any]:
        """
        Detect anomalies using statistical methods (Z-score)

        Args:
            price: Current price
            avg_price: Average price in the window
            std_dev: Standard deviation in the window
            threshold: Number of standard deviations for anomaly

        Returns:
            Dictionary with anomaly information
        """
        if std_dev == 0 or std_dev is None:
            return {
                'is_anomaly': False,
                'anomaly_score': 0.0,
                'anomaly_type': None,
                'deviation_percent': 0.0
            }

        # Calculate Z-score
        z_score = abs((price - avg_price) / std_dev)
        deviation_percent = ((price - avg_price) / avg_price) * 100

        is_anomaly = z_score > threshold

        anomaly_type = None
        if is_anomaly:
            if price > avg_price:
                anomaly_type = 'price_spike'
            else:
                anomaly_type = 'price_drop'

        return {
            'is_anomaly': is_anomaly,
            'anomaly_score': float(z_score),
            'anomaly_type': anomaly_type,
            'deviation_percent': float(deviation_percent),
            'expected_price': float(avg_price)
        }

    def write_to_postgres_batch(self, batch_df, batch_id):
        """Write batch data to PostgreSQL"""
        def write_partition(partition: Iterator):
            """Write partition data to PostgreSQL"""
            rows = list(partition)
            if not rows:
                return

            conn = None
            try:
                conn = self.get_postgres_connection()
                cursor = conn.cursor()

                # Insert stock prices
                stock_data = [
                    (
                        row['symbol'],
                        row['price'],
                        row['volume'],
                        row['event_time'],
                        row['source']
                    )
                    for row in rows
                ]

                execute_batch(
                    cursor,
                    """
                    INSERT INTO stock_prices (symbol, price, volume, timestamp, source)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    stock_data
                )

                # Insert statistics
                stats_data = [
                    (
                        row['symbol'],
                        row['avg_price'],
                        row['min_price'],
                        row['max_price'],
                        row['std_dev'],
                        row['total_volume'],
                        row['anomaly_count'],
                        row['window_start'],
                        row['window_end']
                    )
                    for row in rows
                ]

                execute_batch(
                    cursor,
                    """
                    INSERT INTO stock_statistics
                    (symbol, avg_price, min_price, max_price, std_dev,
                     total_volume, anomaly_count, window_start, window_end)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    stats_data
                )

                # Insert anomalies (only rows that are anomalies)
                anomaly_data = [
                    (
                        row['symbol'],
                        row['price'],
                        row['expected_price'],
                        row['deviation_percent'],
                        row['anomaly_score'],
                        row['anomaly_type'],
                        row['event_time'],
                        json.dumps({
                            'volume': row['volume'],
                            'avg_price': row['avg_price'],
                            'std_dev': row['std_dev']
                        })
                    )
                    for row in rows if row['is_anomaly']
                ]

                if anomaly_data:
                    execute_batch(
                        cursor,
                        """
                        INSERT INTO anomalies
                        (symbol, price, expected_price, deviation_percent,
                         anomaly_score, anomaly_type, timestamp, details)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        anomaly_data
                    )

                    logger.info(f"Batch {batch_id}: Detected {len(anomaly_data)} anomalies")

                conn.commit()
                cursor.close()

                logger.info(f"Batch {batch_id}: Wrote {len(rows)} records to PostgreSQL")

            except Exception as e:
                logger.error(f"Error writing batch {batch_id} to PostgreSQL: {e}")
                if conn:
                    conn.rollback()
            finally:
                if conn:
                    conn.close()

        # Process each partition
        batch_df.foreachPartition(write_partition)

    def run(self):
        """Main processing loop"""
        logger.info("Starting Spark Streaming processor")

        # Read from Kafka
        df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_servers) \
            .option("subscribe", self.kafka_topic) \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()

        # Parse JSON from Kafka
        stock_df = df.select(
            from_json(col("value").cast("string"), self.stock_schema).alias("data")
        ).select("data.*") \
         .withColumn("event_time", col("timestamp").cast(TimestampType()))

        # Windowed aggregations (5-minute windows, 1-minute slide)
        windowed_stats = stock_df \
            .withWatermark("event_time", "10 minutes") \
            .groupBy(
                col("symbol"),
                window(col("event_time"), "5 minutes", "1 minute")
            ) \
            .agg(
                avg("price").alias("avg_price"),
                stddev("price").alias("std_dev"),
                spark_min("price").alias("min_price"),
                spark_max("price").alias("max_price"),
                spark_sum("volume").alias("total_volume"),
                count("*").alias("count")
            ) \
            .select(
                col("symbol"),
                col("avg_price"),
                col("std_dev"),
                col("min_price"),
                col("max_price"),
                col("total_volume"),
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end")
            )

        # Join current prices with windowed statistics
        enriched_df = stock_df.alias("current") \
            .join(
                windowed_stats.alias("stats"),
                (col("current.symbol") == col("stats.symbol")) &
                (col("current.event_time") >= col("stats.window_start")) &
                (col("current.event_time") < col("stats.window_end")),
                "left"
            ) \
            .select(
                col("current.symbol"),
                col("current.price"),
                col("current.volume"),
                col("current.event_time"),
                col("current.source"),
                col("stats.avg_price"),
                col("stats.std_dev"),
                col("stats.min_price"),
                col("stats.max_price"),
                col("stats.total_volume"),
                col("stats.window_start"),
                col("stats.window_end")
            )

        # Detect anomalies using pandas UDF would be ideal, but for simplicity
        # we'll use foreachBatch and calculate in Python
        def process_batch(batch_df, batch_id):
            """Process each micro-batch"""
            if batch_df.isEmpty():
                return

            # Collect to driver for anomaly detection
            # In production, use pandas UDF for better performance
            rows = batch_df.collect()

            processed_rows = []
            for row in rows:
                row_dict = row.asDict()

                # Detect anomalies
                anomaly_info = self.detect_anomalies(
                    row_dict.get('price', 0),
                    row_dict.get('avg_price', row_dict.get('price', 0)),
                    row_dict.get('std_dev', 0)
                )

                # Merge data
                processed_row = {**row_dict, **anomaly_info}
                processed_row['anomaly_count'] = 1 if anomaly_info['is_anomaly'] else 0

                processed_rows.append(processed_row)

            if processed_rows:
                # Write to PostgreSQL
                self.write_to_postgres_batch(processed_rows, batch_id)

        # Start streaming query
        query = enriched_df \
            .writeStream \
            .foreachBatch(process_batch) \
            .outputMode("append") \
            .option("checkpointLocation", "/tmp/checkpoint/anomaly_detection") \
            .start()

        logger.info("Streaming query started, processing data...")

        # Wait for termination
        query.awaitTermination()


def main():
    """Main entry point"""
    # Read configuration from environment
    kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    kafka_topic = os.getenv('KAFKA_TOPIC', 'stock-prices')

    postgres_config = {
        'host': os.getenv('POSTGRES_HOST', 'localhost'),
        'port': os.getenv('POSTGRES_PORT', '5432'),
        'database': os.getenv('POSTGRES_DB', 'stockdata'),
        'user': os.getenv('POSTGRES_USER', 'dataengineer'),
        'password': os.getenv('POSTGRES_PASSWORD', 'pipeline2024')
    }

    logger.info("=" * 60)
    logger.info("Stock Anomaly Detection Processor Starting")
    logger.info("=" * 60)
    logger.info(f"Kafka Servers: {kafka_servers}")
    logger.info(f"Kafka Topic: {kafka_topic}")
    logger.info(f"PostgreSQL: {postgres_config['host']}:{postgres_config['port']}")
    logger.info("=" * 60)

    detector = AnomalyDetector(kafka_servers, kafka_topic, postgres_config)
    detector.run()


if __name__ == '__main__':
    main()
