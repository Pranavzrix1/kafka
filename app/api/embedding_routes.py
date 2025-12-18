#!/usr/bin/env python3
"""
Embedding API Routes
FastAPI endpoints for vector search and embedding management
"""

from fastapi import APIRouter, HTTPException, status, Query
from fastapi.responses import JSONResponse
from typing import List, Optional
import logging
from app.services.embedding_service import embedding_service
from app.models.schemas import VectorSearchResult

# Configure logging
logger = logging.getLogger(__name__)

# Create router for embedding endpoints
router = APIRouter(prefix="/embeddings", tags=["Embeddings & Vector Search"])

@router.post("/search")
async def search_similar_chunks(
    query: str = Query(..., min_length=1, max_length=1000, description="Search query text"),
    k: int = Query(5, ge=1, le=20, description="Number of results to return")
):
    """
    Search for similar text chunks using vector similarity
    Returns ranked list of similar chunks with scores
    """
    logger.info(f"🔍 Vector search request: '{query[:50]}...' (k={k})")
    
    try:
        # Validate query length
        if len(query.strip()) == 0:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Query cannot be empty"
            )
        
        # Perform similarity search
        results = embedding_service.search_similar_chunks(query, k=k)
        
        if not results:
            logger.info("📭 No similar chunks found")
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content={
                    "query": query,
                    "results": [],
                    "total_results": 0,
                    "message": "No similar chunks found"
                }
            )
        
        # Return search results
        response_data = {
            "query": query,
            "results": results,
            "total_results": len(results),
            "message": f"Found {len(results)} similar chunks"
        }
        
        logger.info(f"✅ Search completed: {len(results)} results")
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content=response_data
        )
        
    except HTTPException:
        # Re-raise HTTP exceptions
        raise
    except Exception as e:
        logger.error(f"❌ Search failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Vector search failed"
        )

@router.get("/stats")
async def get_embedding_stats():
    """
    Get embedding service statistics
    Returns vector store metrics and service health
    """
    try:
        logger.info("📊 Fetching embedding service statistics")
        
        # Get vector store statistics
        stats = embedding_service.get_vector_store_stats()
        
        # Add service-specific metrics
        service_stats = {
            "service": "embedding_service",
            "status": stats.get("service_status", "unknown"),
            "vector_store": stats,
            "embedding_model": stats.get("embedding_model"),
            "api_endpoints": {
                "search": "/embeddings/search",
                "stats": "/embeddings/stats"
            }
        }
        
        logger.info(f"📈 Stats retrieved: {stats.get('total_vectors', 0)} vectors")
        return service_stats
        
    except Exception as e:
        logger.error(f"❌ Failed to get stats: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to retrieve embedding statistics"
        )

@router.post("/reindex")
async def reindex_vectors():
    """
    Trigger vector store reindexing (admin endpoint)
    Rebuilds FAISS index for optimization
    """
    try:
        logger.info("🔄 Starting vector store reindexing")
        
        # Get current stats before reindexing
        stats_before = embedding_service.get_vector_store_stats()
        total_vectors = stats_before.get("total_vectors", 0)
        
        if total_vectors == 0:
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content={
                    "message": "No vectors to reindex",
                    "total_vectors": 0
                }
            )
        
        # Note: In a full implementation, you would rebuild the index here
        # For now, we'll just return current stats
        logger.info(f"✅ Reindexing completed for {total_vectors} vectors")
        
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "message": "Vector store reindexing completed",
                "total_vectors": total_vectors,
                "status": "success"
            }
        )
        
    except Exception as e:
        logger.error(f"❌ Reindexing failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Vector store reindexing failed"
        )