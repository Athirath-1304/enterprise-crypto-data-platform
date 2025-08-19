"""
Kafka producer for real-time crypto data streaming.
Handles data ingestion and streaming to Kafka topics.
"""

import json
import logging
import time
from datetime import datetime
from typing import Dict, List, Any
from kafka import KafkaProducer
from kafka.errors import KafkaError
import pandas as pd

logger = logging.getLogger(__name__)


class CryptoKafkaProducer:
    """Kafka producer for crypto price data streaming."""
    
    def __init__(self, bootstrap_servers: str = "localhost:9092", topic: str = "crypto-prices"):
        """
        Initialize Kafka producer.
        
        Args:
            bootstrap_servers: Kafka broker addresses
            topic: Kafka topic name
        """
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.producer = None
        self._connect()
    
    def _connect(self):
        """Establish connection to Kafka."""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',  # Wait for all replicas
                retries=3,
                max_in_flight_requests_per_connection=1,
                enable_idempotence=True
            )
            logger.info(f"Connected to Kafka at {self.bootstrap_servers}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            raise
    
    def _on_send_success(self, record_metadata):
        """Callback for successful message send."""
        logger.debug(
            f"Message sent to {record_metadata.topic} "
            f"partition {record_metadata.partition} "
            f"offset {record_metadata.offset}"
        )
    
    def _on_send_error(self, excp):
        """Callback for failed message send."""
        logger.error(f"Failed to send message: {excp}")
    
    def send_crypto_data(self, data: Dict[str, Any]) -> bool:
        """
        Send crypto price data to Kafka topic.
        
        Args:
            data: Crypto price data dictionary
            
        Returns:
            bool: True if sent successfully, False otherwise
        """
        try:
            # Add timestamp if not present
            if 'timestamp' not in data:
                data['timestamp'] = datetime.utcnow().isoformat()
            
            # Use symbol as key for partitioning
            key = data.get('symbol', 'unknown')
            
            # Send message
            future = self.producer.send(
                topic=self.topic,
                key=key,
                value=data
            )
            
            # Add callbacks
            future.add_callback(self._on_send_success)
            future.add_errback(self._on_send_error)
            
            # Wait for send to complete
            record_metadata = future.get(timeout=10)
            
            logger.info(f"Sent crypto data for {key} to Kafka")
            return True
            
        except KafkaError as e:
            logger.error(f"Kafka error sending data: {e}")
            return False
        except Exception as e:
            logger.error(f"Error sending crypto data: {e}")
            return False
    
    def send_batch_data(self, data_list: List[Dict[str, Any]]) -> Dict[str, int]:
        """
        Send batch of crypto data to Kafka topic.
        
        Args:
            data_list: List of crypto price data dictionaries
            
        Returns:
            Dict with success and failure counts
        """
        results = {"success": 0, "failed": 0}
        
        for data in data_list:
            if self.send_crypto_data(data):
                results["success"] += 1
            else:
                results["failed"] += 1
        
        # Flush to ensure all messages are sent
        self.producer.flush()
        
        logger.info(f"Batch send complete: {results['success']} success, {results['failed']} failed")
        return results
    
    def send_dataframe(self, df: pd.DataFrame) -> Dict[str, int]:
        """
        Send pandas DataFrame to Kafka topic.
        
        Args:
            df: DataFrame with crypto price data
            
        Returns:
            Dict with success and failure counts
        """
        data_list = []
        
        for _, row in df.iterrows():
            data = row.to_dict()
            data_list.append(data)
        
        return self.send_batch_data(data_list)
    
    def close(self):
        """Close Kafka producer connection."""
        if self.producer:
            self.producer.close()
            logger.info("Kafka producer connection closed")


class CryptoStreamingService:
    """Service for continuous crypto data streaming."""
    
    def __init__(self, kafka_producer: CryptoKafkaProducer, interval: int = 60):
        """
        Initialize streaming service.
        
        Args:
            kafka_producer: Kafka producer instance
            interval: Streaming interval in seconds
        """
        self.kafka_producer = kafka_producer
        self.interval = interval
        self.running = False
        
    def start_streaming(self):
        """Start continuous streaming service."""
        self.running = True
        logger.info(f"Starting crypto streaming service (interval: {self.interval}s)")
        
        try:
            while self.running:
                # Fetch latest crypto data
                data = self._fetch_crypto_data()
                
                if data:
                    # Send to Kafka
                    success = self.kafka_producer.send_batch_data(data)
                    logger.info(f"Streamed {success['success']} records to Kafka")
                
                # Wait for next interval
                time.sleep(self.interval)
                
        except KeyboardInterrupt:
            logger.info("Streaming service stopped by user")
        except Exception as e:
            logger.error(f"Streaming service error: {e}")
        finally:
            self.stop_streaming()
    
    def stop_streaming(self):
        """Stop streaming service."""
        self.running = False
        logger.info("Crypto streaming service stopped")
    
    def _fetch_crypto_data(self) -> List[Dict[str, Any]]:
        """
        Fetch latest crypto data from API.
        
        Returns:
            List of crypto data dictionaries
        """
        try:
            # Import here to avoid circular imports
            from etl.extract import fetch_markets
            from etl.transform import transform
            
            # Fetch raw data
            raw_data = fetch_markets()
            
            if not raw_data:
                logger.warning("No data fetched from API")
                return []
            
            # Transform data
            df = transform(raw_data)
            
            if df.empty:
                logger.warning("No data after transformation")
                return []
            
            # Convert to list of dictionaries
            data_list = []
            for _, row in df.iterrows():
                data = row.to_dict()
                data['timestamp'] = datetime.utcnow().isoformat()
                data_list.append(data)
            
            return data_list
            
        except Exception as e:
            logger.error(f"Error fetching crypto data: {e}")
            return []


def create_kafka_producer(bootstrap_servers: str = "localhost:9092", topic: str = "crypto-prices") -> CryptoKafkaProducer:
    """Factory function to create Kafka producer."""
    return CryptoKafkaProducer(bootstrap_servers=bootstrap_servers, topic=topic)


def create_streaming_service(kafka_producer: CryptoKafkaProducer, interval: int = 60) -> CryptoStreamingService:
    """Factory function to create streaming service."""
    return CryptoStreamingService(kafka_producer=kafka_producer, interval=interval)


if __name__ == "__main__":
    # Example usage
    import logging
    
    # Setup logging
    logging.basicConfig(level=logging.INFO)
    
    # Create producer
    producer = create_kafka_producer()
    
    # Sample data
    sample_data = [
        {
            "symbol": "BTC",
            "price": 45000.0,
            "volume_24h": 25000000000,
            "market_cap": 850000000000,
            "price_change_24h": 2.5,
            "last_updated": datetime.utcnow().isoformat()
        },
        {
            "symbol": "ETH",
            "price": 3200.0,
            "volume_24h": 15000000000,
            "market_cap": 380000000000,
            "price_change_24h": -1.2,
            "last_updated": datetime.utcnow().isoformat()
        }
    ]
    
    # Send data
    results = producer.send_batch_data(sample_data)
    print(f"Sent {results['success']} messages, {results['failed']} failed")
    
    # Close connection
    producer.close()
