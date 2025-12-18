#!/usr/bin/env python3
"""
Query API Routes
FastAPI endpoints for user queries and chat interactions
"""

from fastapi import APIRouter, HTTPException, status, Query as QueryParam
from fastapi.responses import JSONResponse
from typing import Optional
import logging
from app.models.schemas import UserQuery
from app.core.kafka_client import kafka_manager

# Configure logging
logger = logging.getLogger(__name__)

# Create router for query endpoints
router = APIRouter(prefix="/query", tags=["User Queries & Chat"])

@router.post("/ask")
async def ask_question(
    question: str = QueryParam(..., min_length=1, max_length=1000, description="User question"),
    session_id: Optional[str] = QueryParam(None, description="Optional session ID for context")
):
    """
    Submit a user question to the RAG system
    Triggers the multi-agent processing pipeline
    """
    logger.info(f"❓ New question received: '{question[:50]}...'")
    
    try:
        # Validate question content
        if not question.strip():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Question cannot be empty"
            )
        
        # Create user query object
        user_query = UserQuery(
            question=question.strip(),
            session_id=session_id
        )
        
        # Send query to Kafka topic for agent processing
        success = kafka_manager.send_message(
            topic="user_query",
            message=user_query.model_dump(mode='json'),
            key=user_query.query_id  # Partition by query_id for ordering
        )
        
        if success:
            # Return query accepted response
            response_data = {
                "query_id": user_query.query_id,
                "question": user_query.question,
                "session_id": user_query.session_id,
                "status": "processing",
                "message": "Question submitted for processing",
                "timestamp": user_query.timestamp.isoformat()
            }
            
            logger.info(f"✅ Query submitted: {user_query.query_id}")
            return JSONResponse(
                status_code=status.HTTP_202_ACCEPTED,
                content=response_data
            )
        else:
            logger.error(f"❌ Failed to submit query: {user_query.query_id}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to submit question for processing"
            )
            
    except HTTPException:
        # Re-raise HTTP exceptions
        raise
    except Exception as e:
        logger.error(f"❌ Question processing failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error during question processing"
        )

@router.get("/status/{query_id}")
async def get_query_status(query_id: str):
    """
    Get the processing status of a submitted query
    Returns current status and any available results
    """
    try:
        logger.info(f"📊 Status check for query: {query_id}")
        
        # In a full implementation, you would check a database or cache
        # For now, return a placeholder response
        status_data = {
            "query_id": query_id,
            "status": "processing",
            "message": "Query is being processed by the agent system",
            "estimated_completion": "30-60 seconds"
        }
        
        return status_data
        
    except Exception as e:
        logger.error(f"❌ Status check failed for {query_id}: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to get query status"
        )

@router.get("/health")
async def get_query_service_health():
    """
    Get query service health and statistics
    Returns service metrics and agent status
    """
    try:
        logger.info("📈 Query service health check")
        
        # Get service statistics
        health_data = {
            "service": "query_service",
            "status": "healthy",
            "endpoints": {
                "ask": "/query/ask",
                "status": "/query/status/{query_id}",
                "health": "/query/health"
            },
            "kafka_topics": {
                "input": "user_query",
                "output": "agent_communication"
            },
            "agents": {
                "retriever_agent": "active"
            }
        }
        
        return health_data
        
    except Exception as e:
        logger.error(f"❌ Health check failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Query service health check failed"
        )