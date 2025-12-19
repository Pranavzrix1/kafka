#!/usr/bin/env python3
"""
End-to-End Flow Logger
Comprehensive logging system to track query flow from frontend to response
"""

import logging
from datetime import datetime
from typing import Dict, Any, Optional
import json

class FlowLogger:
    """Centralized logger for tracking query flow"""
    
    def __init__(self):
        self.logger = logging.getLogger("FLOW_TRACKER")
        self.logger.setLevel(logging.INFO)
        
    def log_step(self, step: str, query_id: str, details: Dict[str, Any] = None, status: str = "INFO"):
        """Log a step in the query processing flow"""
        timestamp = datetime.utcnow().isoformat()
        
        log_entry = {
            "timestamp": timestamp,
            "query_id": query_id,
            "step": step,
            "status": status,
            "details": details or {}
        }
        
        # Create formatted message
        message = f"🔄 [{step.upper()}] Query: {query_id} | Status: {status}"
        if details:
            message += f" | Details: {json.dumps(details, indent=None)}"
        
        # Log based on status
        if status == "ERROR":
            self.logger.error(message)
        elif status == "WARNING":
            self.logger.warning(message)
        else:
            self.logger.info(message)
    
    def query_received(self, query_id: str, question: str, session_id: str, user_id: str):
        """Log when query is first received"""
        self.log_step("QUERY_RECEIVED", query_id, {
            "question": question[:100] + "..." if len(question) > 100 else question,
            "session_id": session_id,
            "user_id": user_id,
            "source": "frontend"
        })
    
    def kafka_sent(self, query_id: str, topic: str, success: bool):
        """Log when message is sent to Kafka"""
        status = "SUCCESS" if success else "ERROR"
        self.log_step("KAFKA_SENT", query_id, {
            "topic": topic,
            "success": success
        }, status)
    
    def agent_processing(self, query_id: str, agent_name: str, action: str, details: Dict = None):
        """Log agent processing steps"""
        self.log_step(f"AGENT_{agent_name.upper()}_{action.upper()}", query_id, details)
    
    def vector_search(self, query_id: str, chunks_found: int, search_time_ms: float):
        """Log vector search results"""
        self.log_step("VECTOR_SEARCH", query_id, {
            "chunks_found": chunks_found,
            "search_time_ms": search_time_ms
        })
    
    def llm_call(self, query_id: str, model: str, tokens_used: int, response_time_ms: float):
        """Log LLM API calls"""
        self.log_step("LLM_CALL", query_id, {
            "model": model,
            "tokens_used": tokens_used,
            "response_time_ms": response_time_ms
        })
    
    def response_generated(self, query_id: str, agent: str, answer_length: int):
        """Log when response is generated"""
        self.log_step("RESPONSE_GENERATED", query_id, {
            "agent": agent,
            "answer_length": answer_length
        })
    
    def response_delivered(self, query_id: str, delivery_method: str, success: bool):
        """Log when response is delivered to frontend"""
        status = "SUCCESS" if success else "ERROR"
        self.log_step("RESPONSE_DELIVERED", query_id, {
            "delivery_method": delivery_method,
            "success": success
        }, status)
    
    def error_occurred(self, query_id: str, step: str, error: str):
        """Log errors in processing"""
        self.log_step(f"ERROR_{step.upper()}", query_id, {
            "error": str(error)
        }, "ERROR")

# Global flow logger instance
flow_logger = FlowLogger()