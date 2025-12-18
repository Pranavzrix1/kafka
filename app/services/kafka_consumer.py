#!/usr/bin/env python3
"""
Kafka Consumer for PDF Ingest Events
Processes PDF ingest messages and generates embeddings
"""

import json
import logging
import asyncio
from typing import Dict, Any
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from app.core.kafka_client import kafka_manager
from app.services.embedding_service import embedding_service
from app.services.pdf_processor import pdf_processor
from app.models.schemas import PDFIngestEvent, TextChunk

# Configure logging for debugging
logger = logging.getLogger(__name__)

class PDFIngestConsumer:
    """Kafka consumer for processing PDF ingest events"""
    
    def __init__(self, group_id: str = "embedding_service"):
        # Consumer configuration
        self.group_id = group_id
        self.topic = "pdf_ingest"
        self.consumer = None
        self.running = False
        
        logger.info(f"📥 PDF ingest consumer initialized (group={group_id})")
    
    def start_consumer(self):
        """Start consuming PDF ingest events"""
        try:
            logger.info(f"🚀 Starting consumer for topic: {self.topic}")
            
            # Get Kafka consumer from manager
            self.consumer = kafka_manager.get_consumer(self.topic, self.group_id)
            if self.consumer is None:
                logger.info(f"⚠️ Kafka unavailable - consumer will retry")
                return
            
            self.running = True
            logger.info(f"✅ Consumer started successfully for {self.topic}")
            
            # Main consumption loop
            while self.running:
                try:
                    # Poll for messages with timeout
                    message_batch = self.consumer.poll(timeout_ms=1000)
                    
                    # Process messages if any received
                    if message_batch:
                        self._process_message_batch(message_batch)
                    
                except KafkaError as e:
                    logger.warning(f"⚠️ Kafka error during consumption: {e}")
                    break
                except Exception as e:
                    logger.warning(f"⚠️ Unexpected error during consumption: {e}")
                    continue
            
        except Exception as e:
            logger.warning(f"⚠️ Failed to start consumer: {e}")
        finally:
            self._cleanup()
    
    def _process_message_batch(self, message_batch: Dict):
        """Process batch of Kafka messages"""
        # Iterate through topic partitions
        for topic_partition, messages in message_batch.items():
            logger.debug(f"📦 Processing {len(messages)} messages from {topic_partition}")
            
            # Process each message in the batch
            for message in messages:
                try:
                    self._process_single_message(message)
                except Exception as e:
                    logger.error(f"❌ Failed to process message: {e}")
                    continue
    
    def _process_single_message(self, message):
        """Process individual PDF ingest message"""
        try:
            # Decode message value from JSON
            event_data = message.value
            logger.info(f"📨 Processing PDF ingest event: {event_data.get('filename')}")
            
            # Parse event data into Pydantic model
            event = PDFIngestEvent(**event_data)
            
            # Extract text chunks from the processed PDF
            chunks = self._extract_chunks_from_pdf(event)
            
            if chunks:
                # Generate embeddings and store in FAISS
                success = embedding_service.process_text_chunks(chunks)
                
                if success:
                    logger.info(f"✅ Successfully processed embeddings for {event.filename}")
                else:
                    logger.error(f"❌ Failed to generate embeddings for {event.filename}")
            else:
                logger.warning(f"⚠️ No chunks extracted from {event.filename}")
                
        except Exception as e:
            logger.error(f"❌ Message processing failed: {e}")
    
    def _extract_chunks_from_pdf(self, event: PDFIngestEvent) -> list[TextChunk]:
        """Extract text chunks from PDF file"""
        try:
            logger.debug(f"📖 Extracting chunks from {event.file_path}")
            
            # Extract text from PDF file
            text = pdf_processor.extract_text(event.file_path)
            
            # Chunk the extracted text
            chunks = pdf_processor.chunk_text(text, event.filename)
            
            logger.debug(f"✂️ Extracted {len(chunks)} chunks from {event.filename}")
            return chunks
            
        except Exception as e:
            logger.error(f"❌ Chunk extraction failed for {event.filename}: {e}")
            return []
    
    def stop_consumer(self):
        """Stop the consumer gracefully"""
        logger.info("🛑 Stopping PDF ingest consumer")
        self.running = False
    
    def _cleanup(self):
        """Clean up consumer resources"""
        if self.consumer:
            try:
                self.consumer.close()
                logger.info("🔌 Consumer connection closed")
            except Exception as e:
                logger.error(f"❌ Error closing consumer: {e}")

class EmbeddingConsumerService:
    """Service to run PDF ingest consumer in background"""
    
    def __init__(self):
        self.consumer = PDFIngestConsumer()
        self.task = None
        
    async def start_async(self):
        """Start consumer in async background task"""
        logger.info("🔄 Starting embedding consumer service")
        
        # Run consumer in executor to avoid blocking
        loop = asyncio.get_event_loop()
        self.task = loop.run_in_executor(None, self.consumer.start_consumer)
        
        return self.task
    
    def stop(self):
        """Stop the consumer service"""
        if self.consumer:
            self.consumer.stop_consumer()
        
        if self.task:
            self.task.cancel()

# Global consumer service instance
consumer_service = EmbeddingConsumerService()