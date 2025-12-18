#!/usr/bin/env python3
"""
Retriever Agent - Optimized with DSA best practices
O(log n) vector search + O(k) filtering + O(1) messaging
"""

import logging
from typing import List, Dict, Any
from datetime import datetime
from app.core.kafka_client import kafka_manager
from app.services.embedding_service import embedding_service
from app.models.schemas import UserQuery, AgentMessage

logger = logging.getLogger(__name__)

class RetrieverAgent:
    """Optimized retriever with O(log n) search complexity"""
    
    def __init__(self):
        self.agent_id = "retriever_agent"  # Fixed ID for consistency
        self.input_topic = "user_query"  # Kafka input topic
        self.output_topic = "agent_communication"  # Kafka output topic
        self.group_id = "retriever_group"  # Consumer group
        
        # Optimized config - O(1) access
        self.config = {
            "max_chunks": 5,  # Top-k results
            "min_similarity": 0.7,  # Quality threshold
            "timeout_ms": 1000  # Kafka poll timeout
        }
        
        # State variables - O(1) access
        self.consumer = None
        self.running = False
        
        print(f"🔍 [RETRIEVER] Agent initialized: {self.agent_id}")
        logger.info(f"Retriever agent ready: {self.agent_id}")
    
    def start_agent(self):
        """Start agent with auto-retry - O(1) startup"""
        print(f"🚀 [RETRIEVER] Starting agent for topic: {self.input_topic}")
        
        # Retry loop for Kafka connection
        max_retries = 10
        retry_delay = 2
        
        for attempt in range(max_retries):
            try:
                print(f"🔄 [RETRIEVER] Connection attempt {attempt + 1}/{max_retries}")
                
                # Get Kafka consumer - O(1) operation
                self.consumer = kafka_manager.get_consumer(self.input_topic, self.group_id)
                if not self.consumer:
                    print(f"⚠️ [RETRIEVER] Kafka unavailable - retry in {retry_delay}s")
                    if attempt < max_retries - 1:
                        import time
                        time.sleep(retry_delay)
                        retry_delay = min(retry_delay * 2, 30)  # Exponential backoff, max 30s
                        continue
                    else:
                        print(f"❌ [RETRIEVER] Max retries reached - agent disabled")
                        return
                
                self.running = True  # Set running state
                print(f"✅ [RETRIEVER] Agent connected and running")
                
                # Main processing loop - O(∞) until stopped
                while self.running:
                    try:
                        # Poll for messages - O(1) with timeout
                        messages = self.consumer.poll(timeout_ms=self.config["timeout_ms"])
                        
                        if messages:  # Process if messages exist
                            self._process_messages(messages)  # O(m) where m = message count
                            
                    except Exception as e:
                        print(f"⚠️ [RETRIEVER] Processing error: {e}")
                        logger.warning(f"Message processing error: {e}")
                        continue  # Continue processing other messages
                
                break  # Exit retry loop if successful
                        
            except Exception as e:
                print(f"❌ [RETRIEVER] Attempt {attempt + 1} failed: {e}")
                logger.error(f"Agent startup attempt {attempt + 1} failed: {e}")
                if attempt < max_retries - 1:
                    import time
                    time.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, 30)
        
        self._cleanup()  # Always cleanup resources
    
    def _process_messages(self, message_batch: Dict):
        """Process message batch - O(m) complexity"""
        # Iterate partitions - O(p) where p = partition count
        for partition, messages in message_batch.items():
            print(f"📦 [RETRIEVER] Processing {len(messages)} messages from {partition}")
            
            # Process each message - O(m) where m = message count
            for msg in messages:
                try:
                    self._handle_query(msg)  # O(log n + k) per message
                except Exception as e:
                    print(f"❌ [RETRIEVER] Message failed: {e}")
                    logger.error(f"Message processing failed: {e}")
    
    def _handle_query(self, message):
        """Handle single query - O(log n + k) complexity"""
        # Extract query data - O(1)
        query_data = message.value
        request_id = query_data.get('query_id', 'unknown')  # Use request_id for correlation
        
        print(f"🔍 [RETRIEVER] Processing request: {request_id}")
        
        try:
            # Immediately commit message to prevent reprocessing
            self.consumer.commit()
            print(f"✅ [RETRIEVER] Message acknowledged: {request_id}")
            
            # Parse query - O(1)
            user_query = UserQuery(**query_data)
            
            # Log before AI processing
            print(f"🔎 [RETRIEVER] Starting vector search for: {request_id}")
            
            # Vector search - O(log n) FAISS search + O(k) filtering
            context = self._search_context(user_query.question)
            
            # Log after AI processing
            print(f"📚 [RETRIEVER] Vector search complete: {request_id} ({len(context)} chunks)")
            
            # Create response with request_id correlation - O(1)
            response = self._build_response(user_query, context)
            
            # Send to next agent - O(1)
            success = self._send_message(response)
            
            if success:
                print(f"✅ [RETRIEVER] Request processed: {request_id}")
            else:
                print(f"❌ [RETRIEVER] Send failed: {request_id}")
                
        except Exception as e:
            print(f"❌ [RETRIEVER] Processing failed for {request_id}: {e}")
            logger.error(f"Query processing failed for {request_id}: {e}")
    
    def _search_context(self, question: str) -> List[Dict]:
        """Vector search with filtering - O(log n + k)"""
        print(f"🔎 [RETRIEVER] Searching: '{question[:30]}...'")
        
        try:
            # FAISS similarity search - O(log n) complexity
            results = embedding_service.search_similar_chunks(
                query=question,
                k=self.config["max_chunks"]
            )
            
            # Filter by threshold - O(k) where k = max_chunks
            filtered = [
                chunk for chunk in results
                if chunk.get('similarity_score', 0) >= self.config["min_similarity"]
            ]
            
            # Already sorted by FAISS (descending similarity)
            print(f"📚 [RETRIEVER] Found {len(filtered)} relevant chunks")
            return filtered
            
        except Exception as e:
            print(f"❌ [RETRIEVER] Search failed: {e}")
            logger.error(f"Context search failed: {e}")
            return []  # Return empty list on failure
    
    def _build_response(self, query: UserQuery, context: List[Dict]) -> AgentMessage:
        """Build agent message - O(1) complexity"""
        # Create payload with request_id correlation - O(1) dictionary operations
        payload = {
            "request_id": query.query_id,  # Critical: request_id for correlation
            "original_query": query.question,
            "query_id": query.query_id,
            "session_id": query.session_id,
            "context_chunks": context,
            "metadata": {
                "chunk_count": len(context),
                "threshold": self.config["min_similarity"],
                "timestamp": datetime.utcnow().isoformat(),
                "agent": "retriever"
            }
        }
        
        # Create agent message - O(1)
        return AgentMessage(
            from_agent=self.agent_id,
            to_agent="reasoning_agent",
            message_type="retrieval",
            payload=payload,
            query_id=query.query_id
        )
    
    def _send_message(self, message: AgentMessage) -> bool:
        """Send to Kafka - O(1) complexity"""
        try:
            # Serialize message - O(1)
            data = message.model_dump(mode='json')
            
            # Send to Kafka - O(1) async operation
            success = kafka_manager.send_message(
                topic=self.output_topic,
                message=data,
                key=message.query_id  # Partition by query_id
            )
            
            if success:
                print(f"📤 [RETRIEVER] Sent to {message.to_agent}")
            
            return success
            
        except Exception as e:
            print(f"❌ [RETRIEVER] Send error: {e}")
            logger.error(f"Message send failed: {e}")
            return False
    
    def stop_agent(self):
        """Stop agent - O(1) complexity"""
        print(f"🛑 [RETRIEVER] Stopping agent")
        self.running = False  # Set stop flag
    
    def _cleanup(self):
        """Cleanup resources - O(1) complexity"""
        if self.consumer:
            try:
                self.consumer.close()  # Close Kafka consumer
                print(f"🔌 [RETRIEVER] Consumer closed")
            except Exception as e:
                print(f"❌ [RETRIEVER] Cleanup error: {e}")
    
    def get_stats(self) -> Dict[str, Any]:
        """Get agent stats - O(1) complexity"""
        return {
            "agent_id": self.agent_id,
            "agent_type": "retriever",
            "status": "running" if self.running else "stopped",
            "input_topic": self.input_topic,
            "output_topic": self.output_topic,
            "config": self.config
        }

# Global instance - Singleton pattern
retriever_agent = RetrieverAgent()