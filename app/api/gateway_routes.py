#!/usr/bin/env python3
"""
FastAPI Gateway Routes
Authentication, file upload, query processing, and WebSocket endpoints
"""

from fastapi import APIRouter, HTTPException, status, Request, Depends, UploadFile, File
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials
from fastapi import Depends
from typing import Optional, Dict, Any
import logging
import asyncio
from datetime import datetime

from app.middleware.auth import auth_manager, security, get_current_user, optional_auth
from app.models.schemas import UserQuery, PDFUploadRequest
from app.core.kafka_client import kafka_manager
from app.services.pdf_processor import pdf_processor

logger = logging.getLogger(__name__)

# Create gateway router
router = APIRouter(prefix="/gateway", tags=["API Gateway"])

@router.post("/auth/guest")
async def create_guest_session(request: Request):
    """Create guest session - O(1) session creation"""
    try:
        logger.info(f"🔑 Guest session request from {request.client.host}")
        
        # Create guest session with token
        session_data = auth_manager.create_guest_session(request)
        
        response_data = {
            "message": "Guest session created",
            "user_id": session_data["user_id"],
            "session_id": session_data["session_id"],
            "token": session_data["token"],
            "user_type": session_data["user_type"],
            "expires_in": "24 hours"
        }
        
        logger.info(f"✅ Guest session created: {session_data['user_id']}")
        return JSONResponse(
            status_code=status.HTTP_201_CREATED,
            content=response_data
        )
        
    except Exception as e:
        logger.error(f"❌ Guest session creation failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to create guest session"
        )

@router.post("/auth/logout")
async def logout_session(
    current_user: Dict[str, str] = Depends(get_current_user)
):
    """Logout and revoke session - O(1) session revocation"""
    try:
        session_id = current_user["session_id"]
        user_id = current_user["user_id"]
        
        # Revoke session
        success = auth_manager.revoke_session(session_id)
        
        if success:
            logger.info(f"🚪 User logged out: {user_id}")
            return {"message": "Logged out successfully", "user_id": user_id}
        else:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Session not found or already expired"
            )
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Logout failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Logout failed"
        )

@router.post("/upload")
async def secure_upload_pdf(
    file: UploadFile = File(...),
    current_user: Dict[str, str] = Depends(get_current_user)
):
    """Secure PDF upload with authentication - O(1) validation + O(n) processing"""
    try:
        user_id = current_user["user_id"]
        session_id = current_user["session_id"]
        
        logger.info(f"📤 Secure upload from user: {user_id}")
        
        # File validation - O(1) operations
        if not file.filename.lower().endswith('.pdf'):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Only PDF files allowed"
            )
        
        # Read and validate file content
        file_content = await file.read()
        file_size = len(file_content)
        
        # Size validation (50MB limit)
        max_size = 50 * 1024 * 1024
        if file_size > max_size:
            raise HTTPException(
                status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
                detail=f"File too large: {file_size} bytes (max: {max_size})"
            )
        
        if file_size == 0:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Empty file not allowed"
            )
        
        logger.info(f"📊 File validated: {file.filename} ({file_size} bytes)")
        
        # Process PDF with user context
        success = await pdf_processor.process_pdf_async(
            file_content, 
            file.filename,
            user_context={"user_id": user_id, "session_id": session_id}
        )
        
        if success:
            response_data = {
                "message": "PDF uploaded and processing started",
                "filename": file.filename,
                "file_size": file_size,
                "user_id": user_id,
                "session_id": session_id,
                "status": "processing",
                "timestamp": datetime.utcnow().isoformat()
            }
            
            logger.info(f"✅ Secure upload successful: {file.filename}")
            return JSONResponse(
                status_code=status.HTTP_202_ACCEPTED,
                content=response_data
            )
        else:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="PDF processing failed"
            )
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Secure upload failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Upload processing failed"
        )

@router.post("/query")
async def secure_query(
    question: str,
    current_user: Dict[str, str] = Depends(get_current_user)
):
    """Secure query processing with user context - O(1) query submission"""
    try:
        user_id = current_user["user_id"]
        session_id = current_user["session_id"]
        
        logger.info(f"❓ Secure query from user {user_id}: '{question[:50]}...'")
        
        # Validate question
        if not question.strip():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Question cannot be empty"
            )
        
        if len(question) > 1000:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Question too long (max 1000 characters)"
            )
        
        # Create user query with authentication context
        user_query = UserQuery(
            question=question.strip(),
            session_id=session_id,
            user_id=user_id
        )
        
        # Send to Kafka with user context - O(1) message send
        success = kafka_manager.send_message(
            topic="user_query",
            message=user_query.model_dump(mode='json'),
            key=user_query.query_id
        )
        
        if success:
            response_data = {
                "query_id": user_query.query_id,
                "question": user_query.question,
                "user_id": user_id,
                "session_id": session_id,
                "status": "processing",
                "message": "Query submitted for processing",
                "timestamp": user_query.timestamp.isoformat()
            }
            
            logger.info(f"✅ Secure query submitted: {user_query.query_id}")
            return JSONResponse(
                status_code=status.HTTP_202_ACCEPTED,
                content=response_data
            )
        else:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to submit query"
            )
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Secure query failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Query processing failed"
        )

@router.get("/status")
async def gateway_status(
    user: Optional[Dict[str, str]] = Depends(optional_auth)
):
    """Gateway status with optional authentication - O(1) status check"""
    try:
        # Basic gateway statistics
        status_data = {
            "service": "api_gateway",
            "status": "healthy",
            "authenticated": user is not None,
            "active_sessions": len(auth_manager.active_sessions),
            "endpoints": {
                "auth": "/gateway/auth/guest",
                "upload": "/gateway/upload",
                "query": "/gateway/query",
                "websocket": "/gateway/ws/{session_id}"
            },
            "features": [
                "JWT Authentication",
                "Session Management", 
                "Secure File Upload",
                "Query Processing",
                "WebSocket Chat"
            ]
        }
        
        # Add user info if authenticated
        if user:
            status_data["user_info"] = {
                "user_id": user["user_id"],
                "session_id": user["session_id"]
            }
        
        logger.info(f"📊 Gateway status check - authenticated: {user is not None}")
        return status_data
        
    except Exception as e:
        logger.error(f"❌ Gateway status check failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Status check failed"
        )