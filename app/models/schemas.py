#!/usr/bin/env python3
"""
Pydantic Models for RAG Chatbot
Type-safe data structures with validation
"""

from pydantic import BaseModel, Field, validator
from typing import List, Optional, Dict, Any
from datetime import datetime
import uuid

class PDFUploadRequest(BaseModel):
    """PDF upload request model"""
    filename: str = Field(..., min_length=1, max_length=255)
    file_size: int = Field(..., gt=0, le=50*1024*1024)  # Max 50MB
    content_type: str = Field(default="application/pdf")
    
    @validator('filename')
    def validate_filename(cls, v):
        if not v.lower().endswith('.pdf'):
            raise ValueError('File must be a PDF')
        return v

class PDFIngestEvent(BaseModel):
    """Kafka event for PDF processing"""
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    filename: str
    file_path: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    user_id: Optional[str] = None
    
class TextChunk(BaseModel):
    """Text chunk with metadata"""
    chunk_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    text: str = Field(..., min_length=1)
    chunk_index: int = Field(..., ge=0)
    source_file: str
    page_number: Optional[int] = None
    
class UserQuery(BaseModel):
    """User query request"""
    query_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    question: str = Field(..., min_length=1, max_length=1000)
    session_id: Optional[str] = None
    user_id: Optional[str] = None
    timestamp: datetime = Field(default_factory=datetime.utcnow)

class QueryEvent(BaseModel):
    """Kafka event for user queries"""
    query_id: str
    question: str
    session_id: Optional[str] = None
    timestamp: datetime = Field(default_factory=datetime.utcnow)

class ChatResponse(BaseModel):
    """Chatbot response model"""
    query_id: str
    answer: str
    confidence_score: float = Field(..., ge=0.0, le=1.0)
    sources: List[str] = Field(default_factory=list)
    processing_time_ms: int = Field(..., ge=0)
    session_id: Optional[str] = None
    user_id: Optional[str] = None
    timestamp: datetime = Field(default_factory=datetime.utcnow)

class AgentMessage(BaseModel):
    """Inter-agent communication message"""
    message_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    from_agent: str
    to_agent: str
    message_type: str  # "retrieval", "reasoning", "verification", "response"
    payload: Dict[str, Any]
    query_id: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)

class HealthStatus(BaseModel):
    """API health status"""
    status: str = Field(..., pattern="^(healthy|unhealthy|degraded)$")
    services: Dict[str, str]
    timestamp: datetime = Field(default_factory=datetime.utcnow)

class VectorSearchResult(BaseModel):
    """Vector search result"""
    chunk_id: str
    text: str
    similarity_score: float = Field(..., ge=0.0, le=1.0)
    source_file: str
    page_number: Optional[int] = None