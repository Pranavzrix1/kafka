#!/usr/bin/env python3
"""
PDF Upload API Routes
FastAPI endpoints for PDF processing with validation
"""

from fastapi import APIRouter, UploadFile, File, HTTPException, status
from fastapi.responses import JSONResponse
import logging
from app.services.pdf_processor import pdf_processor
from app.models.schemas import PDFUploadRequest

# Configure logging
logger = logging.getLogger(__name__)

# Create router for PDF endpoints
router = APIRouter(prefix="/pdf", tags=["PDF Processing"])

@router.post("/upload")
async def upload_pdf(file: UploadFile = File(...)):
    """
    Upload and process PDF file
    Returns processing status and file info
    """
    logger.info(f"📤 PDF upload request: {file.filename}")
    
    try:
        # Validate file type (O(1) string operation)
        if not file.filename.lower().endswith('.pdf'):
            logger.warning(f"⚠️ Invalid file type: {file.filename}")
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Only PDF files are allowed"
            )
        
        # Read file content into memory
        file_content = await file.read()
        file_size = len(file_content)
        
        # Validate file size (50MB limit)
        max_size = 50 * 1024 * 1024  # 50MB in bytes
        if file_size > max_size:
            logger.warning(f"⚠️ File too large: {file_size} bytes")
            raise HTTPException(
                status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
                detail=f"File size ({file_size} bytes) exceeds limit ({max_size} bytes)"
            )
        
        # Validate file is not empty
        if file_size == 0:
            logger.warning("⚠️ Empty file uploaded")
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Empty file not allowed"
            )
        
        logger.info(f"📊 File validation passed: {file.filename} ({file_size} bytes)")
        
        # Process PDF asynchronously
        success = await pdf_processor.process_pdf_async(file_content, file.filename)
        
        if success:
            # Return success response
            response_data = {
                "message": "PDF uploaded and processing started",
                "filename": file.filename,
                "file_size": file_size,
                "status": "processing"
            }
            logger.info(f"✅ Upload successful: {file.filename}")
            return JSONResponse(
                status_code=status.HTTP_202_ACCEPTED,
                content=response_data
            )
        else:
            # Return processing error
            logger.error(f"❌ Processing failed: {file.filename}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="PDF processing failed"
            )
            
    except HTTPException:
        # Re-raise HTTP exceptions (validation errors)
        raise
    except Exception as e:
        # Handle unexpected errors
        logger.error(f"❌ Unexpected error during upload: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error during file upload"
        )

@router.get("/status")
async def get_processing_status():
    """
    Get PDF processing service status
    Returns service health and statistics
    """
    try:
        # Get upload directory stats
        import os
        upload_dir = "data/uploads"
        
        if os.path.exists(upload_dir):
            # Count files in upload directory (O(n) where n = number of files)
            files = os.listdir(upload_dir)
            pdf_files = [f for f in files if f.lower().endswith('.pdf')]
            total_size = sum(
                os.path.getsize(os.path.join(upload_dir, f)) 
                for f in pdf_files
            )
        else:
            pdf_files = []
            total_size = 0
        
        # Return service statistics
        status_data = {
            "service": "pdf_processor",
            "status": "healthy",
            "statistics": {
                "total_files": len(pdf_files),
                "total_size_bytes": total_size,
                "upload_directory": upload_dir
            }
        }
        
        logger.info(f"📊 Status check: {len(pdf_files)} files, {total_size} bytes")
        return status_data
        
    except Exception as e:
        logger.error(f"❌ Status check failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to get service status"
        )