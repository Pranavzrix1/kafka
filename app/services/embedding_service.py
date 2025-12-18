#!/usr/bin/env python3
"""
Embedding Service
OpenAI text-embedding-3-small integration with FAISS vector store
"""

import openai
import numpy as np
import os
import logging
from typing import List, Dict, Any
from dotenv import load_dotenv
from app.core.vector_store import FAISSVectorStore
from app.models.schemas import TextChunk

# Load environment variables
load_dotenv()

# Configure logging for debugging
logger = logging.getLogger(__name__)

class EmbeddingService:
    """OpenAI embedding service with optimized batch processing"""
    
    def __init__(self):
        # Initialize OpenAI client with API key from environment
        self.api_key = os.getenv('OPENAI_API_KEY')
        if not self.api_key:
            raise ValueError("OPENAI_API_KEY not found in environment variables")
        
        # Initialize OpenAI client
        self.client = openai.OpenAI(api_key=self.api_key)
        
        # Embedding model configuration
        self.model = os.getenv('EMBEDDING_MODEL', 'text-embedding-3-small')
        self.dimension = int(os.getenv('EMBEDDING_DIMENSION', '1536'))
        
        # Initialize FAISS vector store with correct dimension
        self.vector_store = FAISSVectorStore(dimension=self.dimension)
        
        # Batch processing configuration for efficiency
        self.batch_size = 100  # Process embeddings in batches
        
        logger.info(f"🤖 Embedding service initialized (model={self.model}, dim={self.dimension})")
    
    def generate_embeddings(self, texts: List[str]) -> np.ndarray:
        """
        Generate embeddings using OpenAI API with batch processing
        Returns numpy array of shape (n_texts, embedding_dimension)
        """
        logger.info(f"🔢 Generating embeddings for {len(texts)} texts")
        
        if not texts:
            logger.warning("⚠️ Empty text list provided")
            return np.array([])
        
        try:
            # Process texts in batches for API efficiency
            all_embeddings = []  # Use list for O(1) append operations
            
            # Batch processing loop - O(n/batch_size) API calls
            for i in range(0, len(texts), self.batch_size):
                batch_texts = texts[i:i + self.batch_size]
                logger.debug(f"📦 Processing batch {i//self.batch_size + 1}: {len(batch_texts)} texts")
                
                # Call OpenAI API for batch
                response = self.client.embeddings.create(
                    model=self.model,
                    input=batch_texts,
                    encoding_format="float"  # Ensure float format for numpy
                )
                
                # Extract embeddings from response
                batch_embeddings = [item.embedding for item in response.data]
                all_embeddings.extend(batch_embeddings)
                
                logger.debug(f"✅ Batch completed: {len(batch_embeddings)} embeddings")
            
            # Convert to numpy array for FAISS compatibility
            embeddings_array = np.array(all_embeddings, dtype=np.float32)
            
            logger.info(f"✅ Generated embeddings: shape {embeddings_array.shape}")
            return embeddings_array
            
        except Exception as e:
            logger.error(f"❌ Embedding generation failed: {e}")
            raise
    
    def process_text_chunks(self, chunks: List[TextChunk]) -> bool:
        """
        Process text chunks: generate embeddings and store in FAISS
        Returns success status for error handling
        """
        try:
            logger.info(f"🔄 Processing {len(chunks)} text chunks")
            
            if not chunks:
                logger.warning("⚠️ No chunks to process")
                return True
            
            # Extract text content from chunks (O(n) operation)
            texts = [chunk.text for chunk in chunks]
            
            # Generate embeddings for all texts
            embeddings = self.generate_embeddings(texts)
            
            if embeddings.size == 0:
                logger.error("❌ No embeddings generated")
                return False
            
            # Prepare metadata for vector store (O(n) operation)
            metadata = []
            for chunk in chunks:
                chunk_metadata = {
                    "chunk_id": chunk.chunk_id,
                    "text": chunk.text,
                    "chunk_index": chunk.chunk_index,
                    "source_file": chunk.source_file,
                    "page_number": chunk.page_number
                }
                metadata.append(chunk_metadata)
            
            # Add vectors to FAISS index
            self.vector_store.add_vectors(embeddings, metadata)
            
            logger.info(f"✅ Successfully processed {len(chunks)} chunks")
            return True
            
        except Exception as e:
            logger.error(f"❌ Chunk processing failed: {e}")
            return False
    
    def search_similar_chunks(self, query: str, k: int = 5) -> List[Dict[str, Any]]:
        """
        Search for similar text chunks using query embedding
        Returns list of similar chunks with scores
        """
        try:
            logger.info(f"🔍 Searching for similar chunks: '{query[:50]}...'")
            
            # Generate embedding for query
            query_embeddings = self.generate_embeddings([query])
            
            if query_embeddings.size == 0:
                logger.error("❌ Failed to generate query embedding")
                return []
            
            # Search in FAISS index
            results = self.vector_store.search(query_embeddings[0], k=k)
            
            # Format results for API response
            formatted_results = []
            for score, metadata in results:
                result = {
                    "chunk_id": metadata.get("chunk_id"),
                    "text": metadata.get("text"),
                    "similarity_score": float(score),
                    "source_file": metadata.get("source_file"),
                    "chunk_index": metadata.get("chunk_index"),
                    "page_number": metadata.get("page_number")
                }
                formatted_results.append(result)
            
            logger.info(f"✅ Found {len(formatted_results)} similar chunks")
            return formatted_results
            
        except Exception as e:
            logger.error(f"❌ Similarity search failed: {e}")
            return []
    
    def get_vector_store_stats(self) -> Dict[str, Any]:
        """Get vector store statistics for monitoring"""
        try:
            stats = self.vector_store.get_stats()
            stats["embedding_model"] = self.model
            stats["service_status"] = "healthy"
            
            logger.info(f"📊 Vector store stats: {stats['total_vectors']} vectors")
            return stats
            
        except Exception as e:
            logger.error(f"❌ Failed to get stats: {e}")
            return {"service_status": "error", "error": str(e)}

# Global embedding service instance (singleton pattern)
embedding_service = EmbeddingService()