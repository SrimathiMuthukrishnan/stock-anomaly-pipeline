#!/usr/bin/env python3
"""
Stock Price Producer - Ingests real-time stock data into Kafka
"""
import os
import json
import time
import logging
from datetime import datetime
from typing import List, Dict, Any
import yfinance as yf
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class StockProducer:
    """Produces stock price data to Kafka topic"""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        symbols: List[str],
        fetch_interval: int = 5
    ):
        self.topic = topic
        self.symbols = symbols
        self.fetch_interval = fetch_interval

        # Initialize Kafka producer with retry logic
        self.producer = self._create_producer(bootstrap_servers)
        logger.info(f"Producer initialized for symbols: {symbols}")

    def _create_producer(self, bootstrap_servers: str) -> KafkaProducer:
        """Create Kafka producer with retry logic"""
        max_retries = 10
        retry_delay = 5

        for attempt in range(max_retries):
            try:
                producer = KafkaProducer(
                    bootstrap_servers=bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    acks='all',
                    retries=3,
                    max_in_flight_requests_per_connection=1
                )
                logger.info(f"Connected to Kafka at {bootstrap_servers}")
                return producer
            except KafkaError as e:
                logger.warning(
                    f"Kafka connection attempt {attempt + 1}/{max_retries} failed: {e}"
                )
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                else:
                    raise

    def fetch_stock_data(self, symbol: str) -> Dict[str, Any]:
        """Fetch current stock data for a symbol"""
        try:
            ticker = yf.Ticker(symbol)
            # Get latest quote data
            info = ticker.info

            # For real-time simulation, get the current/last price
            current_price = info.get('currentPrice') or info.get('regularMarketPrice')
            volume = info.get('volume') or info.get('regularMarketVolume', 0)

            if current_price is None:
                # Fallback: try to get from history
                hist = ticker.history(period='1d', interval='1m')
                if not hist.empty:
                    current_price = float(hist['Close'].iloc[-1])
                    volume = int(hist['Volume'].iloc[-1])
                else:
                    logger.warning(f"No price data available for {symbol}")
                    return None

            data = {
                'symbol': symbol,
                'price': float(current_price),
                'volume': int(volume),
                'timestamp': datetime.now().isoformat(),
                'source': 'yahoo_finance',
                'market_cap': info.get('marketCap'),
                'day_high': info.get('dayHigh'),
                'day_low': info.get('dayLow')
            }

            return data

        except Exception as e:
            logger.error(f"Error fetching data for {symbol}: {e}")
            return None

    def send_to_kafka(self, data: Dict[str, Any]) -> None:
        """Send stock data to Kafka topic"""
        try:
            future = self.producer.send(
                self.topic,
                key=data['symbol'],
                value=data
            )

            # Wait for send to complete
            record_metadata = future.get(timeout=10)

            logger.info(
                f"Sent {data['symbol']}: ${data['price']:.2f} | "
                f"Topic: {record_metadata.topic} | "
                f"Partition: {record_metadata.partition} | "
                f"Offset: {record_metadata.offset}"
            )

        except KafkaError as e:
            logger.error(f"Failed to send message to Kafka: {e}")

    def run(self) -> None:
        """Main loop to fetch and produce stock data"""
        logger.info(f"Starting producer loop (interval: {self.fetch_interval}s)")

        message_count = 0
        error_count = 0

        try:
            while True:
                for symbol in self.symbols:
                    data = self.fetch_stock_data(symbol)

                    if data:
                        self.send_to_kafka(data)
                        message_count += 1
                    else:
                        error_count += 1

                # Log statistics every 10 iterations
                if message_count % (len(self.symbols) * 10) == 0:
                    logger.info(
                        f"Statistics - Messages sent: {message_count}, "
                        f"Errors: {error_count}"
                    )

                time.sleep(self.fetch_interval)

        except KeyboardInterrupt:
            logger.info("Producer stopped by user")
        except Exception as e:
            logger.error(f"Producer error: {e}")
        finally:
            self.producer.flush()
            self.producer.close()
            logger.info(
                f"Producer shutdown - Total messages: {message_count}, "
                f"Errors: {error_count}"
            )


def main():
    # Read configuration from environment variables
    kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    topic = os.getenv('KAFKA_TOPIC', 'stock-prices')
    symbols_str = os.getenv('STOCK_SYMBOLS', 'AAPL,GOOGL,MSFT')
    fetch_interval = int(os.getenv('FETCH_INTERVAL', '5'))

    symbols = [s.strip() for s in symbols_str.split(',')]

    logger.info("=" * 60)
    logger.info("Stock Price Producer Starting")
    logger.info("=" * 60)
    logger.info(f"Kafka Servers: {kafka_servers}")
    logger.info(f"Topic: {topic}")
    logger.info(f"Symbols: {symbols}")
    logger.info(f"Fetch Interval: {fetch_interval}s")
    logger.info("=" * 60)

    producer = StockProducer(
        bootstrap_servers=kafka_servers,
        topic=topic,
        symbols=symbols,
        fetch_interval=fetch_interval
    )

    producer.run()


if __name__ == '__main__':
    main()
