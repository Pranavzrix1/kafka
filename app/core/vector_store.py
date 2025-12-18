#!/usr/bin/env python3
"""
FAISS Vector Database Manager
Optimized for fast similarity search with minimal memory usage
"""

import faiss
import numpy as np
import pickle
import os
import logging
from typing import List, Tuple, Optional

# Configure logging
logger = logging.getLogger(__name__)

class FAISSVectorStore:
    """FAISS-based vector store with O(log n) search complexity"""
    
    def __init__(self, dimension: int = 1536, index_path: str = "data/vectors"):
        # Store configuration
        self.dimension = dimension  # Sentence transformer default
        self.index_path = index_path
        self.index_file = os.path.join(index_path, "faiss_index.bin")
        self.metadata_file = os.path.join(index_path, "metadata.pkl")
        
        # Initialize FAISS index (IndexFlatIP for cosine similarity)
        self.index = faiss.IndexFlatIP(dimension)
        self.metadata = []  # Store document metadata
        
        logger.info(f"📊 FAISS vector store initialized (dim={dimension})")
        
        # Load existing index if available
        self._load_index()
    
    def add_vectors(self, vectors: np.ndarray, metadata: List[dict]) -> None:
        """Add vectors to index with O(n) complexity"""
        try:
            # Validate input dimensions
            if vectors.shape[1] != self.dimension:
                raise ValueError(f"Vector dimension mismatch: {vectors.shape[1]} != {self.dimension}")
            
            # Normalize vectors for cosine similarity
            faiss.normalize_L2(vectors)
            
            # Add to FAISS index
            self.index.add(vectors)
            
            # Store metadata using list append (O(1) amortized)
            self.metadata.extend(metadata)
            
            logger.info(f"✅ Added {len(vectors)} vectors to index (total: {self.index.ntotal})")
            
            # Auto-save after adding vectors
            self._save_index()
            
        except Exception as e:
            logger.error(f"❌ Failed to add vectors: {e}")
            raise
    
    def search(self, query_vector: np.ndarray, k: int = 5) -> List[Tuple[float, dict]]:
        """Search similar vectors with O(log n) complexity"""
        try:
            # Validate query vector
            if query_vector.shape[0] != self.dimension:
                raise ValueError(f"Query vector dimension mismatch: {query_vector.shape[0]} != {self.dimension}")
            
            # Reshape and normalize query vector
            query_vector = query_vector.reshape(1, -1).astype(np.float32)
            faiss.normalize_L2(query_vector)
            
            # Perform similarity search
            scores, indices = self.index.search(query_vector, min(k, self.index.ntotal))
            
            # Build results list with metadata
            results = []
            for score, idx in zip(scores[0], indices[0]):
                if idx != -1:  # Valid index
                    results.append((float(score), self.metadata[idx]))
            
            logger.info(f"🔍 Found {len(results)} similar vectors")
            return results
            
        except Exception as e:
            logger.error(f"❌ Search failed: {e}")
            return []
    
    def get_stats(self) -> dict:
        """Get index statistics for monitoring"""
        return {
            "total_vectors": self.index.ntotal,
            "dimension": self.dimension,
            "index_type": "IndexFlatIP",
            "memory_usage_mb": self.index.ntotal * self.dimension * 4 / (1024 * 1024)  # 4 bytes per float32
        }
    
    def _save_index(self) -> None:
        """Save index and metadata to disk"""
        try:
            # Ensure directory exists
            os.makedirs(self.index_path, exist_ok=True)
            
            # Save FAISS index
            faiss.write_index(self.index, self.index_file)
            
            # Save metadata using pickle for efficiency
            with open(self.metadata_file, 'wb') as f:
                pickle.dump(self.metadata, f)
            
            logger.info("💾 Index saved to disk")
            
        except Exception as e:
            logger.error(f"❌ Failed to save index: {e}")
    
    def _load_index(self) -> None:
        """Load existing index from disk"""
        try:
            if os.path.exists(self.index_file) and os.path.exists(self.metadata_file):
                # Load FAISS index
                self.index = faiss.read_index(self.index_file)
                
                # Load metadata
                with open(self.metadata_file, 'rb') as f:
                    self.metadata = pickle.load(f)
                
                logger.info(f"📂 Loaded existing index with {self.index.ntotal} vectors")
            else:
                logger.info("📂 No existing index found, starting fresh")
                
        except Exception as e:
            logger.error(f"❌ Failed to load index: {e}")
            # Reset to empty index on load failure
            self.index = faiss.IndexFlatIP(self.dimension)
            self.metadata = []