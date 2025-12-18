#!/usr/bin/env python3
"""
Kafka Client Manager
Handles producer/consumer connections with connection pooling
"""

from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError
import json
import logging
from typing import Dict, Any, Optional

# Configure logging
logger = logging.getLogger(__name__)

class KafkaManager:
    """Kafka client manager with connection pooling and error handling"""
    
    def __init__(self, bootstrap_servers: str = None):
        # Auto-detect Kafka server based on environment
        if bootstrap_servers is None:
            import os
            bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
        
        self.bootstrap_servers = bootstrap_servers
        self._producer = None  # Lazy initialization
        self._consumers = {}   # Topic -> Consumer mapping (dict for O(1) lookup)
        
        logger.info(f"🔗 [KAFKA] Manager initialized for {bootstrap_servers}")
        logger.debug(f"🔗 [KAFKA] Environment KAFKA_BOOTSTRAP_SERVERS: {os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'not_set')}")
        logger.debug(f"🔗 [KAFKA] Using bootstrap servers: {bootstrap_servers}")
    
    def get_producer(self) -> Optional[KafkaProducer]:
        """Get or create Kafka producer (optional - returns None if unavailable)"""
        if self._producer is None:
            try:
                logger.debug(f"🔗 [KAFKA] Attempting to create producer for {self.bootstrap_servers}")
                self._producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    acks=1,  # Wait for leader acknowledgment only
                    retries=3,  # More retries
                    batch_size=1,  # Send immediately
                    linger_ms=0,  # No batching delay
                    request_timeout_ms=30000,  # 30 second timeout
                    delivery_timeout_ms=60000  # 60 second delivery timeout
                )
                logger.info(f"✅ [KAFKA] Producer created successfully for {self.bootstrap_servers}")
            except Exception as e:
                logger.warning(f"⚠️ [KAFKA] Producer unavailable for {self.bootstrap_servers}: {e}")
                logger.debug(f"🔗 [KAFKA] Producer creation failed with full error: {str(e)}")
                return None
        
        return self._producer
    
    def send_message(self, topic: str, message: Dict[Any, Any], key: Optional[str] = None) -> bool:
        """Send message to Kafka topic with synchronous delivery"""
        try:
            producer = self.get_producer()
            if producer is None:
                logger.debug(f"📤 Kafka unavailable - message to {topic} skipped")
                return False
            
            # Send message and wait for confirmation
            future = producer.send(topic, value=message, key=key)
            record_metadata = future.get(timeout=10)  # Wait up to 10 seconds
            
            logger.debug(f"📤 Message sent to {topic} partition {record_metadata.partition}")
            return True
            
        except Exception as e:
            logger.error(f"📤 Kafka send failed for {topic}: {e}")
            return False
    
    def get_consumer(self, topic: str, group_id: str) -> Optional[KafkaConsumer]:
        """Get or create Kafka consumer for topic (optional)"""
        consumer_key = f"{topic}_{group_id}"
        
        if consumer_key not in self._consumers:
            try:
                consumer = KafkaConsumer(
                    topic,
                    bootstrap_servers=self.bootstrap_servers,
                    group_id=group_id,
                    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                    key_deserializer=lambda k: k.decode('utf-8') if k else None,
                    auto_offset_reset='earliest',  # Start from beginning for new consumers
                    enable_auto_commit=False,  # Manual commit for safety
                    max_poll_interval_ms=900000,  # 15 minutes for AI processing
                    session_timeout_ms=30000,  # 30s session timeout
                    request_timeout_ms=120000,  # 2 minutes request timeout
                    heartbeat_interval_ms=10000,  # 10s heartbeat
                    consumer_timeout_ms=1000  # Poll timeout
                )
                
                self._consumers[consumer_key] = consumer
                logger.info(f"✅ Consumer created for {topic} (group: {group_id})")
                
            except Exception as e:
                logger.warning(f"⚠️ Consumer unavailable for {topic}: {e}")
                return None
        
        return self._consumers[consumer_key]
    
    def close(self) -> None:
        """Close all Kafka connections"""
        try:
            # Close producer
            if self._producer:
                self._producer.close()
                logger.info("🔌 Producer closed")
            
            # Close all consumers
            for consumer_key, consumer in self._consumers.items():
                consumer.close()
                logger.info(f"🔌 Consumer {consumer_key} closed")
            
            # Clear references
            self._producer = None
            self._consumers.clear()
            
        except Exception as e:
            logger.error(f"❌ Error closing Kafka connections: {e}")

# Global Kafka manager instance (singleton)
kafka_manager = KafkaManager()