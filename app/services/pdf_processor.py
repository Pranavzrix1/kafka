#!/usr/bin/env python3
"""
PDF Processing Service
Optimized text extraction and chunking with O(n) complexity
"""

import PyPDF2
import pdfplumber
import os
import hashlib
import logging
from typing import List, Dict, Any
from datetime import datetime
from app.models.schemas import TextChunk, PDFIngestEvent
from app.core.kafka_client import kafka_manager

# Configure logging for debugging
logger = logging.getLogger(__name__)

class PDFProcessor:
    """PDF processor with optimized chunking using sliding window technique"""
    
    def __init__(self, chunk_size: int = 1000, overlap: int = 200):
        # Store chunking parameters for O(1) access
        self.chunk_size = chunk_size  # Target characters per chunk
        self.overlap = overlap        # Overlap between chunks for context
        self.upload_dir = "data/uploads"  # Directory for uploaded files
        
        # Ensure upload directory exists
        os.makedirs(self.upload_dir, exist_ok=True)
        logger.info(f"📁 PDF processor initialized (chunk_size={chunk_size}, overlap={overlap})")
    
    def extract_text(self, file_path: str) -> str:
        """Extract text from PDF using dual-method approach for reliability"""
        logger.info(f"📖 Starting text extraction from {file_path}")
        
        try:
            # Method 1: Try pdfplumber first (better for complex layouts)
            text = self._extract_with_pdfplumber(file_path)
            
            # Fallback to PyPDF2 if pdfplumber fails or returns empty
            if not text.strip():
                logger.warning("⚠️ pdfplumber returned empty text, trying PyPDF2")
                text = self._extract_with_pypdf2(file_path)
            
            # Log extraction results
            char_count = len(text)
            word_count = len(text.split())
            logger.info(f"✅ Text extracted: {char_count} chars, {word_count} words")
            
            return text
            
        except Exception as e:
            logger.error(f"❌ Text extraction failed: {e}")
            raise
    
    def _extract_with_pdfplumber(self, file_path: str) -> str:
        """Extract text using pdfplumber (primary method)"""
        text_parts = []  # Use list for O(1) append operations
        
        with pdfplumber.open(file_path) as pdf:
            # Process pages sequentially for memory efficiency
            for page_num, page in enumerate(pdf.pages, 1):
                page_text = page.extract_text()
                
                if page_text:  # Only add non-empty pages
                    text_parts.append(page_text)
                    logger.debug(f"📄 Page {page_num}: {len(page_text)} characters")
        
        # Join with newlines for proper text flow
        return "\n".join(text_parts)
    
    def _extract_with_pypdf2(self, file_path: str) -> str:
        """Extract text using PyPDF2 (fallback method)"""
        text_parts = []  # Use list for O(1) append operations
        
        with open(file_path, 'rb') as file:
            pdf_reader = PyPDF2.PdfReader(file)
            
            # Process pages sequentially
            for page_num, page in enumerate(pdf_reader.pages, 1):
                page_text = page.extract_text()
                
                if page_text:  # Only add non-empty pages
                    text_parts.append(page_text)
                    logger.debug(f"📄 Page {page_num}: {len(page_text)} characters")
        
        # Join with newlines for proper text flow
        return "\n".join(text_parts)
    
    def chunk_text(self, text: str, source_file: str) -> List[TextChunk]:
        """
        Chunk text using sliding window technique - O(n) complexity
        Maintains context overlap between chunks for better retrieval
        """
        logger.info(f"✂️ Starting text chunking for {source_file}")
        
        if not text.strip():
            logger.warning("⚠️ Empty text provided for chunking")
            return []
        
        chunks = []  # Use list for O(1) append operations
        text_length = len(text)
        start_pos = 0
        chunk_index = 0
        
        # Sliding window approach - O(n) time complexity
        while start_pos < text_length:
            # Calculate chunk boundaries
            end_pos = min(start_pos + self.chunk_size, text_length)
            
            # Extract chunk text
            chunk_text = text[start_pos:end_pos].strip()
            
            # Only create chunk if it has meaningful content
            if len(chunk_text) > 50:  # Minimum chunk size threshold
                chunk = TextChunk(
                    text=chunk_text,
                    chunk_index=chunk_index,
                    source_file=source_file
                )
                chunks.append(chunk)
                
                logger.debug(f"📝 Chunk {chunk_index}: {len(chunk_text)} chars")
                chunk_index += 1
            
            # Move window forward with overlap for context preservation
            start_pos += (self.chunk_size - self.overlap)
        
        logger.info(f"✅ Created {len(chunks)} chunks from {text_length} characters")
        return chunks
    
    def save_uploaded_file(self, file_content: bytes, filename: str) -> str:
        """Save uploaded file with hash-based naming to prevent conflicts"""
        
        # Generate unique filename using hash (O(1) collision probability)
        file_hash = hashlib.md5(file_content).hexdigest()[:8]
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        safe_filename = f"{timestamp}_{file_hash}_{filename}"
        
        # Construct full file path
        file_path = os.path.join(self.upload_dir, safe_filename)
        
        # Write file to disk
        with open(file_path, 'wb') as f:
            f.write(file_content)
        
        logger.info(f"💾 File saved: {safe_filename} ({len(file_content)} bytes)")
        return file_path
    
    async def process_pdf_async(self, file_content: bytes, filename: str, user_context: dict = None) -> bool:
        """
        Asynchronous PDF processing pipeline
        Returns success status for error handling
        """
        try:
            logger.info(f"🚀 Starting PDF processing pipeline for {filename}")
            
            # Step 1: Save uploaded file
            file_path = self.save_uploaded_file(file_content, filename)
            
            # Step 2: Extract text from PDF
            text = self.extract_text(file_path)
            
            # Step 3: Chunk text for processing
            chunks = self.chunk_text(text, filename)
            
            # Step 4: Create Kafka event for downstream processing with user context
            event = PDFIngestEvent(
                filename=filename,
                file_path=file_path,
                timestamp=datetime.utcnow(),
                user_id=user_context.get("user_id") if user_context else None
            )
            
            # Step 5: Send event to Kafka topic
            producer = kafka_manager.get_producer()
            if producer:
                try:
                    future = producer.send(
                        "pdf_ingest",
                        value=event.model_dump(mode='json'),
                        key=filename
                    )
                    producer.flush()  # Ensure message is sent
                    success = True
                    logger.info(f"📤 Kafka event sent for {filename}")
                except Exception as e:
                    logger.error(f"❌ Kafka send failed: {e}")
                    success = False
            else:
                logger.error(f"❌ Kafka producer unavailable")
                success = False
            
            if success:
                logger.info(f"✅ PDF processing completed: {filename} -> {len(chunks)} chunks")
                return True
            else:
                logger.error(f"❌ Failed to send Kafka event for {filename}")
                return False
                
        except Exception as e:
            logger.error(f"❌ PDF processing failed for {filename}: {e}")
            return False

# Global processor instance (singleton pattern)
pdf_processor = PDFProcessor()