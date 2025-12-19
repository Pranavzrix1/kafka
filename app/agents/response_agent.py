#!/usr/bin/env python3
"""
Response Agent
Final agent in the pipeline that formats and delivers chat responses
Processes reasoning results and sends final answers to chatbot_response topic
"""

import json
import logging
from typing import Dict, Any
from datetime import datetime
from app.core.kafka_client import kafka_manager
from app.models.schemas import AgentMessage, ChatResponse
from app.utils.flow_logger import flow_logger

# Configure logging for debugging
logger = logging.getLogger(__name__)

class ResponseAgent:
    """Agent responsible for formatting final responses and delivery"""
    
    def __init__(self, agent_id: str = "response_agent"):
        # Agent configuration
        self.agent_id = agent_id
        self.input_topic = "agent_communication"  # Listen for reasoning results
        self.output_topic = "chatbot_response"    # Send final responses
        self.group_id = f"{agent_id}_group"
        
        # Consumer state management
        self.consumer = None
        self.running = False
        
        logger.info(f"📝 Response agent initialized (id={agent_id})")
    
    def start_agent(self):
        """Start the response agent to process reasoning results"""
        try:
            logger.info(f"🚀 Starting response agent for topic: {self.input_topic}")
            
            # Initialize Kafka consumer
            self.consumer = kafka_manager.get_consumer(self.input_topic, self.group_id)
            if self.consumer is None:
                logger.debug(f"⚠️ Kafka unavailable - response agent disabled")
                return
            
            self.running = True
            
            # Main processing loop
            while self.running:
                try:
                    # Poll for agent communication messages
                    message_batch = self.consumer.poll(timeout_ms=1000)
                    
                    # Process messages if received
                    if message_batch:
                        self._process_message_batch(message_batch)
                        
                except Exception as e:
                    logger.debug(f"⚠️ Message processing error: {e}")
                    continue
                    
        except Exception as e:
            logger.debug(f"⚠️ Response agent unavailable: {e}")
        finally:
            self._cleanup()
    
    def _process_message_batch(self, message_batch: Dict):
        """Process batch of agent communication messages"""
        # Iterate through topic partitions
        for topic_partition, messages in message_batch.items():
            logger.debug(f"📦 Processing {len(messages)} messages from {topic_partition}")
            
            # Process each message
            for message in messages:
                try:
                    message_data = message.value
                    logger.debug(f"📝 Response agent received message: {message_data.get('message_type')} from {message_data.get('from_agent')} to {message_data.get('to_agent')}")
                    
                    # Only process messages for this agent
                    if self._is_message_for_me(message):
                        query_id = message_data.get('query_id')
                        logger.info(f"🎯 Response agent processing message for query: {query_id}")
                        
                        # 🔄 LOG: Response agent started
                        flow_logger.agent_processing(query_id, "response", "started", {
                            "received_from": message_data.get('from_agent')
                        })
                        
                        self._process_response_request(message)
                    else:
                        logger.debug(f"⏭️ Response agent skipping message not for me")
                except Exception as e:
                    logger.error(f"❌ Failed to process response request: {e}")
                    continue
    
    def _is_message_for_me(self, message) -> bool:
        """Check if message is intended for response agent"""
        try:
            message_data = message.value
            to_agent = message_data.get('to_agent')
            message_type = message_data.get('message_type')
            from_agent = message_data.get('from_agent')
            
            # Accept messages sent TO this agent OR reasoning messages (fallback if verification not running)
            return (to_agent == self.agent_id or 
                   (message_type == 'verification' and from_agent == 'verification_agent') or
                   (message_type == 'reasoning' and from_agent == 'reasoning_agent'))
            
        except Exception as e:
            logger.error(f"❌ Error checking message target: {e}")
            return False
    
    def _process_response_request(self, message):
        """Process verification results and create final response"""
        try:
            # Extract agent message data
            message_data = message.value
            logger.info(f"📝 Creating final response for query: {message_data.get('query_id')}")
            
            # Parse agent message
            agent_message = AgentMessage(**message_data)
            
            # Extract results from payload
            payload = agent_message.payload
            reasoning_result = payload.get('reasoning_result', {})
            verification_result = payload.get('verification_result', {})
            
            # Create final chat response
            chat_response = self._create_chat_response(agent_message, reasoning_result, verification_result)
            
            # Send to chatbot response topic
            success = self._send_final_response(chat_response)
            
            # 🔄 LOG: Response generated and sent to Kafka
            flow_logger.response_generated(agent_message.query_id, "response_agent", len(chat_response.answer))
            flow_logger.kafka_sent(agent_message.query_id, "chatbot_response", success)
            
            # 🔄 LOG: Response agent completed
            flow_logger.agent_processing(agent_message.query_id, "response", "completed", {
                "answer_length": len(chat_response.answer),
                "confidence_score": chat_response.confidence_score,
                "sources_count": len(chat_response.sources),
                "sent_to_kafka": success
            })
            
            if success:
                logger.info(f"✅ Final response sent for query: {agent_message.query_id}")
            else:
                logger.error(f"❌ Failed to send final response: {agent_message.query_id}")
                
        except Exception as e:
            query_id = message_data.get('query_id', 'unknown') if 'message_data' in locals() else 'unknown'
            
            # 🔄 LOG: Response agent error
            flow_logger.error_occurred(query_id, "response_processing", str(e))
            
            logger.error(f"❌ Response processing failed: {e}")
    
    def _create_chat_response(self, agent_message: AgentMessage, reasoning_result: Dict, verification_result: Dict) -> ChatResponse:
        """Create final chat response from reasoning and verification results"""
        
        # Extract answer and metadata
        answer = reasoning_result.get('answer', 'I apologize, but I could not generate an answer.')
        context_used = reasoning_result.get('context_used', 0)
        has_context = reasoning_result.get('has_context', False)
        
        # Use verification confidence score if available, otherwise fallback
        confidence_score = verification_result.get('confidence_score', 0.8 if has_context else 0.3)
        
        # Extract sources from original context
        original_payload = agent_message.payload
        context_chunks = original_payload.get('context_chunks', [])
        sources = list(set([chunk.get('source_file', 'Unknown') for chunk in context_chunks]))
        
        # Calculate processing time (simplified)
        processing_time_ms = 2000  # Placeholder
        
        # Create chat response with session info
        chat_response = ChatResponse(
            query_id=agent_message.query_id,
            answer=answer,
            confidence_score=confidence_score,
            sources=sources,
            processing_time_ms=processing_time_ms,
            session_id=original_payload.get('session_id'),
            user_id=original_payload.get('user_id')
        )
        
        logger.debug(f"📋 Created chat response with {len(sources)} sources")
        return chat_response
    
    def _send_final_response(self, chat_response: ChatResponse) -> bool:
        """Send final response to chatbot response topic"""
        try:
            # Convert to JSON-serializable format
            response_data = chat_response.model_dump(mode='json')
            
            # Send to chatbot response topic
            success = kafka_manager.send_message(
                topic=self.output_topic,
                message=response_data,
                key=chat_response.query_id  # Partition by query_id
            )
            
            if success:
                logger.debug(f"📤 Sent final response to {self.output_topic}")
            
            return success
            
        except Exception as e:
            logger.error(f"❌ Failed to send final response: {e}")
            return False
    
    def stop_agent(self):
        """Stop the response agent gracefully"""
        logger.info("🛑 Stopping response agent")
        self.running = False
    
    def _cleanup(self):
        """Clean up agent resources"""
        if self.consumer:
            try:
                self.consumer.close()
                logger.info("🔌 Response agent consumer closed")
            except Exception as e:
                logger.error(f"❌ Error closing consumer: {e}")
    
    def get_agent_stats(self) -> Dict[str, Any]:
        """Get agent statistics for monitoring"""
        return {
            "agent_id": self.agent_id,
            "agent_type": "response",
            "status": "running" if self.running else "stopped",
            "input_topic": self.input_topic,
            "output_topic": self.output_topic
        }

# Global response agent instance
response_agent = ResponseAgent()