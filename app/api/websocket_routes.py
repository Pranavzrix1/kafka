#!/usr/bin/env python3
"""
WebSocket Routes for Real-time Chat
Real-time communication with authentication and message handling
"""

import logging
logger = logging.getLogger(__name__)

from fastapi import APIRouter, WebSocket, WebSocketDisconnect, HTTPException, status
from typing import Dict, Set, Optional
import json
import asyncio
from datetime import datetime
import uuid
import time

from app.middleware.auth import auth_manager
from app.core.kafka_client import kafka_manager
from app.models.schemas import UserQuery
from app.utils.flow_logger import flow_logger

class ConnectionManager:
    """WebSocket connection manager with O(1) operations"""
    
    def __init__(self):
        # Active connections using dict for O(1) lookups
        self.active_connections: Dict[str, WebSocket] = {}
        # Session to connection mapping for O(1) session->websocket lookup
        self.session_connections: Dict[str, str] = {}
        # Connection metadata for O(1) info retrieval
        self.connection_metadata: Dict[str, Dict] = {}
        # Response consumer task
        self.response_consumer_task = None
        # Message deduplication
        self.processed_messages: Set[str] = set()
        # Polling counter for reduced logging
        self.poll_count = 0
        
        logger.info("🔌 WebSocket connection manager initialized")
        # Start response consumer
        self.start_response_consumer()
    
    async def connect(self, websocket: WebSocket, session_id: str, user_id: str):
        """Accept WebSocket connection - O(1) connection setup"""
        try:
            await websocket.accept()  # Accept WebSocket connection
            
            # Generate unique connection ID
            connection_id = f"conn_{uuid.uuid4().hex[:8]}"
            
            # Store connection mappings - O(1) operations
            self.active_connections[connection_id] = websocket
            self.session_connections[session_id] = connection_id
            self.connection_metadata[connection_id] = {
                "session_id": session_id,
                "user_id": user_id,
                "connected_at": datetime.utcnow(),
                "message_count": 0
            }
            
            logger.info(f"🔗 WebSocket connected: {user_id} (session: {session_id})")
            
            # Send welcome message
            await self.send_personal_message({
                "type": "connection",
                "message": "Connected to RAG Chatbot",
                "user_id": user_id,
                "session_id": session_id,
                "timestamp": datetime.utcnow().isoformat()
            }, connection_id)
            
            return connection_id
            
        except Exception as e:
            logger.error(f"❌ WebSocket connection failed: {e}")
            raise
    
    def disconnect(self, connection_id: str):
        """Remove WebSocket connection - O(1) cleanup"""
        try:
            if connection_id in self.active_connections:
                # Get metadata before cleanup
                metadata = self.connection_metadata.get(connection_id, {})
                session_id = metadata.get("session_id")
                user_id = metadata.get("user_id", "unknown")
                
                # Remove all mappings - O(1) operations
                del self.active_connections[connection_id]
                if session_id and session_id in self.session_connections:
                    del self.session_connections[session_id]
                if connection_id in self.connection_metadata:
                    del self.connection_metadata[connection_id]
                
                logger.info(f"🔌 WebSocket disconnected: {user_id}")
                
        except Exception as e:
            logger.error(f"❌ WebSocket disconnect cleanup failed: {e}")
    
    async def send_personal_message(self, message: Dict, connection_id: str):
        """Send message to specific connection - O(1) message send"""
        try:
            if connection_id in self.active_connections:
                websocket = self.active_connections[connection_id]
                await websocket.send_text(json.dumps(message))
                
                # Update message count - O(1) metadata update
                if connection_id in self.connection_metadata:
                    self.connection_metadata[connection_id]["message_count"] += 1
                
                logger.debug(f"📤 Message sent to connection: {connection_id}")
                
        except Exception as e:
            logger.error(f"❌ Failed to send message to {connection_id}: {e}")
            # Remove broken connection
            self.disconnect(connection_id)
    
    async def send_to_session(self, message: Dict, session_id: str):
        """Send message to session - O(1) session lookup"""
        try:
            if session_id in self.session_connections:
                connection_id = self.session_connections[session_id]
                await self.send_personal_message(message, connection_id)
            else:
                logger.warning(f"⚠️ No active connection for session: {session_id}")
                
        except Exception as e:
            logger.error(f"❌ Failed to send message to session {session_id}: {e}")
    
    def get_connection_stats(self) -> Dict:
        """Get connection statistics - O(1) stats retrieval"""
        return {
            "total_connections": len(self.active_connections),
            "active_sessions": len(self.session_connections),
            "connections": [
                {
                    "connection_id": conn_id,
                    "user_id": meta.get("user_id"),
                    "session_id": meta.get("session_id"),
                    "connected_at": meta.get("connected_at").isoformat() if meta.get("connected_at") else None,
                    "message_count": meta.get("message_count", 0)
                }
                for conn_id, meta in self.connection_metadata.items()
            ]
        }
    
    def start_response_consumer(self):
        """Start background task to consume chatbot responses"""
        try:
            self.response_consumer_task = asyncio.create_task(self.consume_responses())
            logger.info("🔄 Response consumer task created")
        except Exception as e:
            logger.error(f"❌ Failed to start response consumer: {e}")
    
    async def consume_responses(self):
        """Consume responses with graceful degradation and timeout"""
        max_startup_wait = 300  # 5 minutes max wait for Kafka
        startup_timeout = time.time() + max_startup_wait
        
        logger.info("🔄 Starting WebSocket response consumer with timeout")
        
        while True:
            try:
                # Phase 1: Wait for Kafka with timeout
                consumer = await self.wait_for_kafka_with_timeout(startup_timeout)
                
                if consumer is None:
                    # Phase 2: Fallback mode - WebSocket still works
                    logger.warning("🔄 Kafka unavailable - entering fallback mode")
                    await self.fallback_mode()
                    # Reset timeout for next attempt
                    startup_timeout = time.time() + max_startup_wait
                    continue
                
                # Phase 3: Normal operation with circuit breaker
                logger.info("✅ Kafka connected - starting normal operation")
                await self.consume_with_circuit_breaker(consumer)
                
            except Exception as e:
                logger.error(f"📥 Consumer error: {e}")
                await asyncio.sleep(5)
    
    async def wait_for_kafka_with_timeout(self, deadline):
        """Wait for Kafka with absolute timeout"""
        retry_count = 0
        
        while time.time() < deadline:
            try:
                consumer = kafka_manager.get_consumer("chatbot_response", "websocket_consumer")
                if consumer:
                    logger.info("✅ Kafka consumer created successfully")
                    return consumer
            except Exception as e:
                logger.debug(f"Kafka connection attempt failed: {e}")
            
            retry_count += 1
            remaining = int(deadline - time.time())
            logger.info(f"📥 Waiting for Kafka... attempt {retry_count} ({remaining}s remaining)")
            await asyncio.sleep(2)
        
        logger.warning(f"⏰ Kafka connection timeout after {300}s")
        return None
    
    async def fallback_mode(self):
        """Fallback when Kafka unavailable - WebSocket still accepts queries"""
        logger.info("🔄 Fallback mode: WebSocket active, responses may be delayed")
        
        # Notify all active connections about fallback mode
        fallback_message = {
            "type": "system",
            "message": "System in fallback mode - responses may be delayed",
            "timestamp": datetime.utcnow().isoformat()
        }
        
        for session_id in list(self.session_connections.keys()):
            try:
                await self.send_to_session(fallback_message, session_id)
            except Exception as e:
                logger.error(f"Failed to send fallback message to {session_id}: {e}")
        
        # Wait before retrying Kafka connection
        await asyncio.sleep(30)
    
    async def consume_with_circuit_breaker(self, consumer):
        """Normal consumption with circuit breaker"""
        consecutive_errors = 0
        max_errors = 5
        
        logger.info("🔄 Starting message consumption with circuit breaker")
        
        while consecutive_errors < max_errors:
            try:
                # Single poll with timeout - NO INFINITE LOOP
                message_batch = await asyncio.to_thread(consumer.poll, timeout_ms=1000)
                
                if message_batch:
                    consecutive_errors = 0  # Reset on success
                    self.poll_count = 0  # Reset poll counter
                    logger.info(f"📥 Received {len(message_batch)} message batches")
                    for topic_partition, messages in message_batch.items():
                        for message in messages:
                            await self.handle_response_message(message)
                else:
                    # Reduce logging frequency - log every 30 polls (30 seconds)
                    self.poll_count += 1
                    if self.poll_count % 30 == 0:
                        logger.debug(f"🔄 Consumer alive, waiting for messages ({self.poll_count}s)")
                
                # Prevent CPU spinning
                await asyncio.sleep(0.1)
                
            except Exception as e:
                consecutive_errors += 1
                logger.error(f"📥 Poll error {consecutive_errors}/{max_errors}: {e}")
                await asyncio.sleep(1)
        
        # Circuit breaker triggered
        logger.warning("⚡ Circuit breaker triggered - too many consecutive errors")
        raise Exception("Circuit breaker: too many consecutive errors")
    
    async def handle_response_message(self, message):
        """Handle individual response message with deduplication"""
        try:
            # Parse response data
            response_data = message.value
            query_id = response_data.get("query_id")
            
            # Deduplicate messages by query_id
            if query_id in self.processed_messages:
                logger.debug(f"🔄 Skipping duplicate message: {query_id}")
                return
            
            # Mark as processed
            self.processed_messages.add(query_id)
            
            # Clean up old processed messages (keep last 1000)
            if len(self.processed_messages) > 1000:
                # Remove oldest 200 messages
                old_messages = list(self.processed_messages)[:200]
                for old_msg in old_messages:
                    self.processed_messages.discard(old_msg)
            
            logger.info(f"📨 Processing response: {query_id}")
            
            # Extract session info for routing
            session_id = response_data.get("session_id")
            
            if not session_id:
                logger.warning(f"⚠️ Response missing session_id: {query_id}")
                return
            
            # Extract answer from response array or direct answer field
            answer = ""
            if "response" in response_data and isinstance(response_data["response"], list) and len(response_data["response"]) > 0:
                answer = response_data["response"][0]
            else:
                answer = response_data.get("answer", "")
            
            # Create WebSocket response message
            ws_message = {
                "type": "response",
                "query_id": query_id,
                "answer": answer,
                "confidence_score": response_data.get("confidence_score", 0.0),
                "sources": response_data.get("sources", []),
                "timestamp": datetime.utcnow().isoformat()
            }
            
            # Send to WebSocket client
            await self.send_to_session(ws_message, session_id)
            
            # Log response delivery
            flow_logger.response_delivered(query_id, "WEBSOCKET", True)
            logger.info(f"✅ Response delivered: {query_id} -> {session_id}")
            
        except Exception as e:
            logger.error(f"❌ Failed to handle response message: {e}")

# Global connection manager
manager = ConnectionManager()

# Create WebSocket router
router = APIRouter(prefix="/ws", tags=["WebSocket Chat"])

@router.websocket("/chat/{session_id}")
async def websocket_chat_endpoint(websocket: WebSocket, session_id: str, token: Optional[str] = None):
    """WebSocket chat endpoint with authentication"""
    connection_id = None
    
    try:
        # Authenticate WebSocket connection
        if not token:
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Authentication required")
            return
        
        # Verify token and session
        try:
            user_info = auth_manager.verify_token(token)
            if user_info["session_id"] != session_id:
                logger.warning(f"⚠️ Session mismatch: {user_info['session_id']} != {session_id}")
                await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Session mismatch")
                return
        except HTTPException as e:
            logger.warning(f"⚠️ Token verification failed: {e.detail}")
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Invalid token")
            return
        except Exception as e:
            logger.error(f"❌ Authentication error: {e}")
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Authentication error")
            return
        
        user_id = user_info["user_id"]
        logger.info(f"🔐 WebSocket authentication successful: {user_id}")
        
        # Connect WebSocket
        connection_id = await manager.connect(websocket, session_id, user_id)
        
        # Message handling loop
        while True:
            try:
                # Receive message from client - O(1) message receive
                data = await websocket.receive_text()
                message_data = json.loads(data)
                
                logger.debug(f"📥 WebSocket message from {user_id}: {message_data}")
                
                # Handle different message types
                message_type = message_data.get("type", "query")
                
                if message_type == "query":
                    await handle_query_message(message_data, user_id, session_id, connection_id)
                elif message_type == "ping":
                    await handle_ping_message(connection_id)
                else:
                    logger.warning(f"⚠️ Unknown message type: {message_type}")
                
            except WebSocketDisconnect:
                logger.info(f"🔌 WebSocket client disconnected: {user_id}")
                break
            except json.JSONDecodeError:
                logger.warning(f"⚠️ Invalid JSON from {user_id}")
                await manager.send_personal_message({
                    "type": "error",
                    "message": "Invalid JSON format",
                    "timestamp": datetime.utcnow().isoformat()
                }, connection_id)
            except Exception as e:
                logger.error(f"❌ WebSocket message handling error: {e}")
                await manager.send_personal_message({
                    "type": "error", 
                    "message": "Message processing failed",
                    "timestamp": datetime.utcnow().isoformat()
                }, connection_id)
                
    except Exception as e:
        logger.error(f"❌ WebSocket connection error: {e}")
    finally:
        # Cleanup connection
        if connection_id:
            manager.disconnect(connection_id)

async def handle_query_message(message_data: Dict, user_id: str, session_id: str, connection_id: str):
    """Handle query message from WebSocket - O(1) query processing"""
    try:
        question = message_data.get("question", "").strip()
        
        if not question:
            await manager.send_personal_message({
                "type": "error",
                "message": "Question cannot be empty",
                "timestamp": datetime.utcnow().isoformat()
            }, connection_id)
            return
        
        if len(question) > 1000:
            await manager.send_personal_message({
                "type": "error",
                "message": "Question too long (max 1000 characters)",
                "timestamp": datetime.utcnow().isoformat()
            }, connection_id)
            return
        
        # Create user query
        user_query = UserQuery(
            question=question,
            session_id=session_id,
            user_id=user_id
        )
        
        # 🔄 LOG: Query received from WebSocket
        flow_logger.query_received(user_query.query_id, question, session_id, user_id)
        
        # Send acknowledgment to client
        await manager.send_personal_message({
            "type": "query_received",
            "query_id": user_query.query_id,
            "question": question,
            "status": "processing",
            "timestamp": datetime.utcnow().isoformat()
        }, connection_id)
        
        # Send to Kafka for processing
        success = kafka_manager.send_message(
            topic="user_query",
            message=user_query.model_dump(mode='json'),
            key=user_query.query_id
        )
        
        # 🔄 LOG: Kafka send result
        flow_logger.kafka_sent(user_query.query_id, "user_query", success)
        
        if success:
            logger.info(f"✅ WebSocket query submitted: {user_query.query_id}")
        else:
            await manager.send_personal_message({
                "type": "error",
                "message": "Failed to submit query for processing",
                "timestamp": datetime.utcnow().isoformat()
            }, connection_id)
            
    except Exception as e:
        logger.error(f"❌ Query message handling failed: {e}")
        await manager.send_personal_message({
            "type": "error",
            "message": "Query processing failed",
            "timestamp": datetime.utcnow().isoformat()
        }, connection_id)



async def handle_ping_message(connection_id: str):
    """Handle ping message for connection health - O(1) ping response"""
    try:
        await manager.send_personal_message({
            "type": "pong",
            "timestamp": datetime.utcnow().isoformat()
        }, connection_id)
        
    except Exception as e:
        logger.error(f"❌ Ping handling failed: {e}")

@router.get("/stats")
async def get_websocket_stats():
    """Get WebSocket connection statistics"""
    try:
        stats = manager.get_connection_stats()
        logger.info(f"📊 WebSocket stats: {stats['total_connections']} connections")
        return stats
        
    except Exception as e:
        logger.error(f"❌ WebSocket stats failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to get WebSocket statistics"
        )