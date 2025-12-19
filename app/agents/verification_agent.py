import asyncio
import json
import logging
from typing import Dict, List, Set
from difflib import SequenceMatcher  # O(n*m) similarity matching
from collections import Counter  # O(1) lookups for frequency analysis
import os
from app.core.kafka_client import kafka_manager
from app.models.schemas import AgentMessage
from app.utils.flow_logger import flow_logger

logger = logging.getLogger(__name__)

class VerificationAgent:
    def __init__(self, agent_id: str = "verification_agent"):
        self.agent_id = agent_id
        self.input_topic = "agent_communication"
        self.output_topic = "agent_communication"
        self.group_id = f"{agent_id}_group"
        # OpenAI client for verification - lazy initialization
        self.openai_client = None
        self.running = False  # Agent state flag
        self.consumer = None
        
    def start_agent(self):
        """Start verification agent consumer"""
        try:
            logger.info(f"🚀 Starting verification agent for topic: {self.input_topic}")
            
            self.consumer = kafka_manager.get_consumer(self.input_topic, self.group_id)
            if self.consumer is None:
                logger.debug(f"⚠️ Kafka unavailable - verification agent disabled")
                return
            
            self.running = True
            logger.info(f"✅ Verification agent consumer created and running")
            
            while self.running:
                try:
                    message_batch = self.consumer.poll(timeout_ms=1000)
                    
                    if message_batch:
                        logger.debug(f"📦 Verification agent received {len(message_batch)} message batches")
                        self._process_message_batch(message_batch)
                        
                except Exception as e:
                    logger.debug(f"⚠️ Message processing error: {e}")
                    continue
                    
        except Exception as e:
            logger.debug(f"⚠️ Verification agent unavailable: {e}")
        finally:
            self._cleanup()
    
    def _process_message_batch(self, message_batch: Dict):
        """Process batch of agent communication messages"""
        for topic_partition, messages in message_batch.items():
            for message in messages:
                try:
                    message_data = message.value
                    logger.debug(f"🔍 Verification agent received: {message_data.get('message_type')} from {message_data.get('from_agent')} to {message_data.get('to_agent')}")
                    
                    if self._is_message_for_me(message):
                        query_id = message_data.get('query_id')
                        logger.info(f"🎯 Verification agent processing message for query: {query_id}")
                        
                        # 🔄 LOG: Verification agent started
                        flow_logger.agent_processing(query_id, "verification", "started", {
                            "received_from": message_data.get('from_agent')
                        })
                        
                        asyncio.run(self._process_verification_request(message))
                    else:
                        logger.debug(f"⏭️ Verification agent skipping message not for me")
                except Exception as e:
                    logger.error(f"❌ Failed to process verification request: {e}")
                    continue
    
    def _is_message_for_me(self, message) -> bool:
        """Check if message is intended for verification agent"""
        try:
            message_data = message.value
            to_agent = message_data.get('to_agent')
            from_agent = message_data.get('from_agent')
            message_type = message_data.get('message_type')
            
            # Only process reasoning messages TO this agent, not FROM this agent
            return (to_agent == self.agent_id and 
                    message_type == 'reasoning' and 
                    from_agent != self.agent_id)
            
        except Exception as e:
            logger.error(f"❌ Error checking message target: {e}")
            return False
            
    def stop_agent(self):
        """Stop verification agent"""
        self.running = False
        logger.info("🛑 Stopping verification agent")
    
    def _cleanup(self):
        """Clean up agent resources"""
        if self.consumer:
            try:
                self.consumer.close()
                logger.info("🔌 Verification agent consumer closed")
            except Exception as e:
                logger.error(f"❌ Error closing consumer: {e}")
        
    async def _process_verification_request(self, message):
        """Process reasoning results and verify response"""
        try:
            message_data = message.value
            logger.info(f"🔍 Verifying response for query: {message_data.get('query_id')}")
            
            agent_message = AgentMessage(**message_data)
            payload = agent_message.payload
            reasoning_result = payload.get('reasoning_result', {})
            
            # Extract data for verification
            query = payload.get('original_query', '')
            answer = reasoning_result.get('answer', '')
            context_chunks = payload.get('context_chunks', [])
            context_texts = [chunk.get('text', '') for chunk in context_chunks]
            
            logger.debug(f"Verifying answer for query: {query[:50]}...")
            
            # Step 1: Source validation
            source_score = self._validate_sources(answer, context_texts)
            logger.debug(f"Source validation score: {source_score}")
            
            # Step 2: Hallucination detection
            hallucination_score = await self._detect_hallucination(query, answer, context_texts)
            logger.debug(f"Hallucination detection score: {hallucination_score}")
            
            # Step 3: Confidence scoring
            confidence_score = self._calculate_confidence(source_score, hallucination_score)
            logger.debug(f"Final confidence score: {confidence_score}")
            
            # Add verification results to payload
            verification_payload = {
                **payload,
                "verification_result": {
                    "source_score": source_score,
                    "hallucination_score": hallucination_score,
                    "confidence_score": confidence_score,
                    "is_reliable": confidence_score >= 0.7
                },
                "processing_chain": payload.get("processing_chain", []) + ["verification_agent"]
            }
            
            # Create response message for response agent
            response_message = AgentMessage(
                from_agent=self.agent_id,
                to_agent="response_agent",
                message_type="verification",
                payload=verification_payload,
                query_id=agent_message.query_id
            )
            
            # Send to response agent
            success = self._send_to_next_agent(response_message)
            
            # 🔄 LOG: Verification agent completed
            flow_logger.agent_processing(agent_message.query_id, "verification", "completed", {
                "confidence_score": confidence_score,
                "source_score": source_score,
                "hallucination_score": hallucination_score,
                "sent_to_next_agent": success
            })
            
            if success:
                logger.info(f"✅ Verification completed - confidence: {confidence_score:.2f}")
            else:
                logger.error(f"❌ Failed to send verification result")
            
        except Exception as e:
            query_id = message_data.get('query_id', 'unknown') if 'message_data' in locals() else 'unknown'
            
            # 🔄 LOG: Verification agent error
            flow_logger.error_occurred(query_id, "verification_processing", str(e))
            
            logger.error(f"❌ Verification processing failed: {e}")
    
    def _send_to_next_agent(self, agent_message: AgentMessage) -> bool:
        """Send verification results to next agent"""
        try:
            message_data = agent_message.model_dump(mode='json')
            
            success = kafka_manager.send_message(
                topic=self.output_topic,
                message=message_data,
                key=agent_message.query_id
            )
            
            if success:
                logger.debug(f"📤 Sent verification result to {agent_message.to_agent}")
            
            return success
            
        except Exception as e:
            logger.error(f"❌ Failed to send verification message: {e}")
            return False
            
    def _validate_sources(self, answer: str, context: List[str]) -> float:
        """Validate answer against source context - O(n*m) similarity check"""
        if not context or not answer:
            return 0.0
            
        answer_words = set(answer.lower().split())  # O(n) word extraction
        context_text = " ".join(context).lower()  # O(n) context joining
        context_words = set(context_text.split())  # O(m) word extraction
        
        # Jaccard similarity - O(1) set operations
        intersection = len(answer_words & context_words)
        union = len(answer_words | context_words)
        
        jaccard_score = intersection / union if union > 0 else 0.0
        logger.debug(f"Jaccard similarity: {jaccard_score:.3f}")
        
        # Sequence similarity for key phrases - O(n*m) but bounded
        max_similarity = 0.0
        answer_sentences = answer.split('.')[:3]  # Limit to 3 sentences
        
        for sentence in answer_sentences:
            if len(sentence.strip()) < 10:  # Skip short sentences
                continue
                
            for ctx in context[:5]:  # Limit to top 5 context chunks
                similarity = SequenceMatcher(None, sentence.lower(), ctx.lower()).ratio()
                max_similarity = max(max_similarity, similarity)
                
        logger.debug(f"Max sequence similarity: {max_similarity:.3f}")
        
        # Weighted combination - O(1)
        source_score = 0.6 * jaccard_score + 0.4 * max_similarity
        return min(source_score, 1.0)  # Cap at 1.0
        
    async def _detect_hallucination(self, query: str, answer: str, context: List[str]) -> float:
        """Detect hallucinations using LLM verification - O(1) API call"""
        try:
            # Create verification prompt
            context_text = "\n".join(context[:3])  # Use top 3 contexts
            
            verification_prompt = f"""
            Analyze if the answer contains hallucinations or unsupported claims.
            
            Query: {query}
            Context: {context_text}
            Answer: {answer}
            
            Rate hallucination risk (0.0 = no hallucination, 1.0 = high hallucination):
            Consider: factual accuracy, context alignment, unsupported claims.
            Respond with only a number between 0.0 and 1.0.
            """
            
            # Initialize OpenAI client if needed
            if self.openai_client is None:
                import openai
                self.openai_client = openai.OpenAI(api_key=os.getenv("OPENAI_API_KEY"))
            
            # LLM verification call - O(1)
            response = await asyncio.to_thread(
                self.openai_client.chat.completions.create,
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": verification_prompt}],
                max_tokens=10,
                temperature=0.1
            )
            
            # Extract score - O(1)
            score_text = response.choices[0].message.content.strip()
            hallucination_risk = float(score_text)
            
            # Convert risk to reliability score
            reliability_score = 1.0 - hallucination_risk
            logger.debug(f"LLM hallucination risk: {hallucination_risk:.3f}")
            
            return max(0.0, min(1.0, reliability_score))  # Clamp to [0,1]
            
        except Exception as e:
            logger.error(f"Hallucination detection failed: {e}")
            return 0.5  # Default neutral score
            
    def _calculate_confidence(self, source_score: float, hallucination_score: float) -> float:
        """Calculate final confidence score - O(1) weighted average"""
        # Weighted combination of scores
        confidence = 0.6 * source_score + 0.4 * hallucination_score
        
        # Apply confidence penalties for edge cases
        if source_score < 0.3:  # Low source overlap penalty
            confidence *= 0.8
            
        if hallucination_score < 0.4:  # High hallucination risk penalty
            confidence *= 0.7
            
        return max(0.0, min(1.0, confidence))  # Clamp to [0,1]
    
    def get_agent_stats(self) -> Dict:
        """Get agent statistics for monitoring"""
        return {
            "agent_id": self.agent_id,
            "agent_type": "verification",
            "status": "running" if self.running else "stopped",
            "input_topic": self.input_topic,
            "output_topic": self.output_topic
        }

# Global verification agent instance
verification_agent = VerificationAgent()