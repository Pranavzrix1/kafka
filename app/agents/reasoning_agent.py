#!/usr/bin/env python3
"""
Reasoning Agent
LLM-powered agent for context-aware answer generation using OpenAI GPT-4o-mini
Processes retrieval results and generates intelligent responses
"""

import openai
import json
import logging
import os
from typing import List, Dict, Any, Optional
from datetime import datetime
from dotenv import load_dotenv
from app.core.kafka_client import kafka_manager
from app.models.schemas import AgentMessage
from app.utils.flow_logger import flow_logger
import time

# Load environment variables
load_dotenv()

# Configure logging for debugging
logger = logging.getLogger(__name__)

class ReasoningAgent:
    """Agent responsible for generating context-aware answers using LLM"""
    
    def __init__(self, agent_id: str = "reasoning_agent"):
        # Agent configuration
        self.agent_id = agent_id
        self.input_topic = "agent_communication"  # Listen for retrieval results
        self.output_topic = "agent_communication"  # Send to next agent
        self.group_id = f"{agent_id}_group"
        
        # Initialize OpenAI client
        self.api_key = os.getenv('OPENAI_API_KEY')
        if not self.api_key:
            raise ValueError("OPENAI_API_KEY not found in environment")
        
        self.client = openai.OpenAI(api_key=self.api_key)
        
        # LLM configuration for optimal performance
        self.model = os.getenv('LLM_MODEL', 'gpt-4o-mini')
        self.max_tokens = int(os.getenv('LLM_MAX_TOKENS', '1000'))
        self.temperature = float(os.getenv('LLM_TEMPERATURE', '0.7'))
        
        # Consumer state management
        self.consumer = None
        self.running = False
        
        logger.info(f"🧠 Reasoning agent initialized (model={self.model})")
    
    def start_agent(self):
        """Start the reasoning agent to process retrieval results"""
        try:
            logger.info(f"🚀 Starting reasoning agent for topic: {self.input_topic}")
            
            # Initialize Kafka consumer with message filtering
            self.consumer = kafka_manager.get_consumer(self.input_topic, self.group_id)
            if self.consumer is None:
                logger.debug(f"⚠️ Kafka unavailable - reasoning agent disabled")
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
            logger.debug(f"⚠️ Reasoning agent unavailable: {e}")
        finally:
            self._cleanup()
    
    def _process_message_batch(self, message_batch: Dict):
        """Process batch of agent communication messages"""
        # Iterate through topic partitions (O(p) where p = partitions)
        for topic_partition, messages in message_batch.items():
            logger.debug(f"📦 Processing {len(messages)} messages from {topic_partition}")
            
            # Process each message (O(m) where m = messages)
            for message in messages:
                try:
                    # Only process messages intended for this agent
                    if self._is_message_for_me(message):
                        self._process_reasoning_request(message)
                except Exception as e:
                    logger.error(f"❌ Failed to process reasoning request: {e}")
                    continue
    
    def _is_message_for_me(self, message) -> bool:
        """Check if message is intended for reasoning agent"""
        try:
            message_data = message.value
            to_agent = message_data.get('to_agent')
            message_type = message_data.get('message_type')
            
            # Filter for retrieval messages sent to reasoning agent
            return (to_agent == self.agent_id and message_type == 'retrieval')
            
        except Exception as e:
            logger.error(f"❌ Error checking message target: {e}")
            return False
    
    def _process_reasoning_request(self, message):
        """Process retrieval results and generate reasoning response"""
        try:
            # Extract agent message data
            message_data = message.value
            query_id = message_data.get('query_id')
            logger.info(f"🧠 Processing reasoning for query: {query_id}")
            
            # 🔄 LOG: Reasoning agent started
            flow_logger.agent_processing(query_id, "reasoning", "started", {
                "received_from": message_data.get('from_agent')
            })
            
            # Parse agent message
            agent_message = AgentMessage(**message_data)
            
            # Extract context and query from payload
            payload = agent_message.payload
            original_query = payload.get('original_query')
            context_chunks = payload.get('context_chunks', [])
            
            # Generate reasoning response using LLM
            reasoning_result = self._generate_reasoning(original_query, context_chunks, query_id)
            
            # Create response message for next agent
            response_message = self._create_response_message(agent_message, reasoning_result)
            
            # Send to next agent in pipeline
            success = self._send_to_next_agent(response_message)
            
            # 🔄 LOG: Reasoning agent completed
            flow_logger.agent_processing(query_id, "reasoning", "completed", {
                "answer_generated": bool(reasoning_result.get('answer')),
                "sent_to_next_agent": success,
                "tokens_used": reasoning_result.get('reasoning_metadata', {}).get('tokens_used', 0)
            })
            
            if success:
                logger.info(f"✅ Reasoning completed for query: {agent_message.query_id}")
            else:
                logger.error(f"❌ Failed to send reasoning result: {agent_message.query_id}")
                
        except Exception as e:
            query_id = message_data.get('query_id', 'unknown') if 'message_data' in locals() else 'unknown'
            
            # 🔄 LOG: Reasoning agent error
            flow_logger.error_occurred(query_id, "reasoning_processing", str(e))
            
            logger.error(f"❌ Reasoning processing failed: {e}")
    
    def _generate_reasoning(self, query: str, context_chunks: List[Dict], query_id: str = None) -> Dict[str, Any]:
        """
        Generate context-aware answer using LLM with chain of thought
        Returns reasoning result with answer and metadata
        """
        try:
            logger.debug(f"🤔 Generating reasoning for: '{query[:50]}...'")
            
            # Build context string from retrieved chunks
            context_text = self._build_context_string(context_chunks)
            
            # Create chain of thought prompt
            prompt = self._create_reasoning_prompt(query, context_text)
            
            # Call OpenAI API for reasoning
            start_time = time.time()
            response = self.client.chat.completions.create(
                model=self.model,
                messages=[
                    {"role": "system", "content": self._get_system_prompt()},
                    {"role": "user", "content": prompt}
                ],
                max_tokens=self.max_tokens,
                temperature=self.temperature,
                stream=False
            )
            llm_time_ms = (time.time() - start_time) * 1000
            
            # 🔄 LOG: LLM call completed
            if query_id:
                flow_logger.llm_call(query_id, self.model, response.usage.total_tokens, llm_time_ms)
            
            # Extract answer from response
            answer = response.choices[0].message.content.strip()
            
            # Build reasoning result
            reasoning_result = {
                "answer": answer,
                "context_used": len(context_chunks),
                "has_context": len(context_chunks) > 0,
                "reasoning_metadata": {
                    "model": self.model,
                    "tokens_used": response.usage.total_tokens,
                    "reasoning_timestamp": datetime.utcnow().isoformat()
                }
            }
            
            logger.info(f"🎯 Generated answer ({response.usage.total_tokens} tokens)")
            return reasoning_result
            
        except Exception as e:
            logger.error(f"❌ LLM reasoning failed: {e}")
            # Return fallback response
            return {
                "answer": "I apologize, but I'm unable to process your question at the moment. Please try again later.",
                "context_used": 0,
                "has_context": False,
                "error": str(e)
            }
    
    def _build_context_string(self, context_chunks: List[Dict]) -> str:
        """Build formatted context string from retrieved chunks"""
        if not context_chunks:
            return "No relevant context found."
        
        # Sort chunks by similarity score (descending)
        sorted_chunks = sorted(
            context_chunks, 
            key=lambda x: x.get('similarity_score', 0), 
            reverse=True
        )
        
        # Build context with chunk numbering
        context_parts = []
        for i, chunk in enumerate(sorted_chunks, 1):
            text = chunk.get('text', '').strip()
            source = chunk.get('source_file', 'Unknown')
            score = chunk.get('similarity_score', 0)
            
            context_parts.append(f"[Context {i}] (Source: {source}, Relevance: {score:.2f})\n{text}")
        
        return "\n\n".join(context_parts)
    
    def _create_reasoning_prompt(self, query: str, context: str) -> str:
        """Create chain of thought reasoning prompt"""
        return f"""Based on the provided context, please answer the following question using a step-by-step reasoning approach:

Question: {query}

Context:
{context}

Please provide a comprehensive answer that:
1. Analyzes the relevant information from the context
2. Explains your reasoning process
3. Provides a clear, accurate answer
4. Indicates if the context is insufficient to fully answer the question

Answer:"""
    
    def _get_system_prompt(self) -> str:
        """Get system prompt for LLM behavior"""
        return """You are an intelligent assistant that provides accurate, helpful answers based on provided context. 

Key guidelines:
- Use only the information provided in the context
- If the context doesn't contain enough information, clearly state this
- Provide step-by-step reasoning for your answers
- Be concise but comprehensive
- Maintain a helpful and professional tone
- If no context is provided, explain that you need more information to answer accurately"""
    
    def _create_response_message(self, original_message: AgentMessage, reasoning_result: Dict) -> AgentMessage:
        """Create response message with reasoning results"""
        
        # Combine original payload with reasoning results
        response_payload = {
            **original_message.payload,  # Include original context
            "reasoning_result": reasoning_result,
            "processing_chain": ["retriever_agent", "reasoning_agent"]
        }
        
        # Create response message
        response_message = AgentMessage(
            from_agent=self.agent_id,
            to_agent="verification_agent",  # Next agent in pipeline
            message_type="reasoning",
            payload=response_payload,
            query_id=original_message.query_id
        )
        
        logger.debug(f"📝 Created reasoning response message")
        return response_message
    
    def _send_to_next_agent(self, agent_message: AgentMessage) -> bool:
        """Send reasoning results to next agent"""
        try:
            # Convert to JSON-serializable format
            message_data = agent_message.model_dump(mode='json')
            
            # Send to agent communication topic
            success = kafka_manager.send_message(
                topic=self.output_topic,
                message=message_data,
                key=agent_message.query_id  # Partition by query_id
            )
            
            if success:
                logger.debug(f"📤 Sent reasoning result to {agent_message.to_agent}")
            
            return success
            
        except Exception as e:
            logger.error(f"❌ Failed to send reasoning message: {e}")
            return False
    
    def stop_agent(self):
        """Stop the reasoning agent gracefully"""
        logger.info("🛑 Stopping reasoning agent")
        self.running = False
    
    def _cleanup(self):
        """Clean up agent resources"""
        if self.consumer:
            try:
                self.consumer.close()
                logger.info("🔌 Reasoning agent consumer closed")
            except Exception as e:
                logger.error(f"❌ Error closing consumer: {e}")
    
    def get_agent_stats(self) -> Dict[str, Any]:
        """Get agent statistics for monitoring"""
        return {
            "agent_id": self.agent_id,
            "agent_type": "reasoning",
            "status": "running" if self.running else "stopped",
            "input_topic": self.input_topic,
            "output_topic": self.output_topic,
            "config": {
                "model": self.model,
                "max_tokens": self.max_tokens,
                "temperature": self.temperature
            }
        }

# Global reasoning agent instance
reasoning_agent = ReasoningAgent()