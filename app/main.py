#!/usr/bin/env python3
"""
FastAPI Backend for RAG Chatbot
Minimal setup with health check and basic routing
"""

import logging
import os

# Configure comprehensive logging for debugging
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s - %(name)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s',
    handlers=[
        logging.StreamHandler(),  # Console output
        logging.FileHandler('/app/logs/app.log', mode='a') if os.path.exists('/app/logs') else logging.NullHandler()
    ]
)
logger = logging.getLogger(__name__)

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from app.api.pdf_routes import router as pdf_router
from app.api.embedding_routes import router as embedding_router
from app.api.query_routes import router as query_router
from app.api.chat_routes import router as chat_router
from app.api.gateway_routes import router as gateway_router
from app.api.websocket_routes import router as websocket_router
from app.api.frontend_routes import router as frontend_router
from app.services.kafka_consumer import consumer_service
from app.services.agent_manager import agent_manager
from app.core.kafka_client import kafka_manager
import asyncio
from datetime import datetime

# Set specific log levels for different components
logging.getLogger('kafka').setLevel(logging.WARNING)  # Reduce Kafka noise
logging.getLogger('urllib3').setLevel(logging.WARNING)  # Reduce HTTP noise
logging.getLogger('asyncio').setLevel(logging.WARNING)  # Reduce asyncio noise

# Load environment variables
from dotenv import load_dotenv
load_dotenv()

# Initialize FastAPI app with minimal config
app = FastAPI(
    title="RAG Chatbot API",
    description="Kafka-powered document Q&A system",
    version="1.0.0"
)

# Add CORS middleware for frontend access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure properly in production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.on_event("startup")
async def startup_event():
    """Initialize basic services - no external dependencies"""
    logger.info("🚀 [STARTUP] Starting RAG Chatbot API (independent mode)")
    
    try:
        # Step 1: Create log directory
        logger.debug("📁 [STARTUP] Creating log directory...")
        os.makedirs("/app/logs", exist_ok=True)
        logger.debug("✅ [STARTUP] Log directory created")
        
        # Step 2: Create data directories
        logger.debug("📁 [STARTUP] Creating data directories...")
        os.makedirs("data/vectors", exist_ok=True)
        os.makedirs("data/uploads", exist_ok=True)
        logger.debug("✅ [STARTUP] Data directories created")
        
        # Step 3: Log environment info
        logger.info(f"🔧 [STARTUP] Environment: KAFKA_BOOTSTRAP_SERVERS={os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')}")
        logger.info(f"🔧 [STARTUP] Vector DB Path: {os.getenv('VECTOR_DB_PATH', '/app/data/vectors')}")
        
        # Step 4: Start optional background services
        logger.debug("🔄 [STARTUP] Starting optional background services...")
        asyncio.create_task(_start_optional_services())
        
        logger.info("✅ [STARTUP] API startup complete - ready to serve requests")
        
    except Exception as e:
        logger.error(f"❌ [STARTUP] Startup error: {e}")
        logger.exception("Full startup error traceback:")
        raise

async def _start_optional_services():
    """Start services with proper Kafka readiness check"""
    logger.info("🔄 [BACKGROUND] Starting services...")
    
    await asyncio.sleep(3)
    
    max_retries = 5
    base_delay = 2
    
    for attempt in range(max_retries):
        try:
            logger.info(f"🔄 [BACKGROUND] Service startup attempt {attempt + 1}/{max_retries}")
            
            producer = kafka_manager.get_producer()
            if producer:
                logger.info("✅ [BACKGROUND] Kafka connectivity verified")
                
                logger.info("🔄 [BACKGROUND] Starting PDF ingest consumer...")
                await consumer_service.start_async()
                logger.info("✅ [BACKGROUND] PDF ingest consumer started")
                
                await asyncio.sleep(2)
                
                logger.info("🔄 [BACKGROUND] Starting RAG agents...")
                agent_manager.start_all_agents_background()
                logger.info("✅ [BACKGROUND] RAG agents started")
                
                logger.info("✅ [BACKGROUND] All services started successfully")
                return
                
            else:
                logger.warning(f"⚠️ [BACKGROUND] Kafka not ready, attempt {attempt + 1}")
                
        except Exception as e:
            logger.warning(f"⚠️ [BACKGROUND] Startup attempt {attempt + 1} failed: {e}")
        
        if attempt < max_retries - 1:
            delay = base_delay * (2 ** attempt)
            logger.info(f"⏳ [BACKGROUND] Waiting {delay}s before retry...")
            await asyncio.sleep(delay)
    
    logger.error("❌ [BACKGROUND] Failed to start services after all retries")



@app.get("/api")
async def api_root():
    """API health check endpoint (always available)"""
    return {
        "message": "RAG Chatbot API is running", 
        "status": "ready",
        "mode": "independent"
    }

# Include frontend routes first (for root path)
app.include_router(frontend_router)  # Frontend static files

# Include API routes
app.include_router(pdf_router)
app.include_router(embedding_router)
app.include_router(query_router)
app.include_router(chat_router)
app.include_router(gateway_router)  # Secure gateway endpoints
app.include_router(websocket_router)  # WebSocket chat endpoints

@app.get("/health")
async def health_check():
    """Detailed health check (always available)"""
    try:
        agent_status = agent_manager.get_agent_status()
        
        return {
            "status": "healthy",
            "api": "running",
            "agent_manager": agent_status,
            "mode": "independent"
        }
    except Exception as e:
        logger.debug(f"Health check error: {e}")
        return {
            "status": "healthy",
            "api": "running",
            "mode": "standalone"
        }

@app.post("/admin/restart-services")
async def restart_services():
    """Manually restart Kafka services and agents"""
    try:
        logger.info("🔄 [ADMIN] Manual service restart requested")
        
        logger.info("🚫 [ADMIN] Stopping existing services...")
        agent_manager.stop_all_agents()
        consumer_service.stop()
        await asyncio.sleep(3)
        
        logger.info("🚀 [ADMIN] Restarting services...")
        await _start_optional_services()
        
        logger.info("✅ [ADMIN] Services restarted successfully")
        return {"status": "success", "message": "Services restarted"}
        
    except Exception as e:
        logger.error(f"❌ [ADMIN] Service restart failed: {e}")
        return {"status": "error", "message": str(e)}



@app.get("/debug")
async def debug_info():
    """Debug information for troubleshooting"""
    try:
        # Test Kafka connectivity
        kafka_status = "unknown"
        try:
            producer = kafka_manager.get_producer()
            kafka_status = "available" if producer else "unavailable"
        except Exception as e:
            kafka_status = f"error: {str(e)[:100]}"
        
        # Get agent status
        try:
            agent_status = agent_manager.get_agent_status()
        except Exception as e:
            agent_status = {"error": str(e)}
        
        # Environment info
        env_info = {
            "KAFKA_BOOTSTRAP_SERVERS": os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'not_set'),
            "VECTOR_DB_PATH": os.getenv('VECTOR_DB_PATH', 'not_set'),
            "working_directory": os.getcwd(),
            "data_dirs_exist": {
                "vectors": os.path.exists("data/vectors"),
                "uploads": os.path.exists("data/uploads"),
                "logs": os.path.exists("/app/logs")
            }
        }
        
        return {
            "timestamp": datetime.utcnow().isoformat(),
            "api_status": "running",
            "kafka_status": kafka_status,
            "agent_status": agent_status,
            "environment": env_info,
            "mode": "independent"
        }
        
    except Exception as e:
        logger.exception("Debug endpoint error:")
        return {
            "error": str(e),
            "timestamp": datetime.utcnow().isoformat()
        }

@app.on_event("shutdown")
async def shutdown_event():
    """Clean up resources on shutdown (graceful)"""
    logger.info("🔄 Shutting down RAG Chatbot API")
    
    # Try to stop services gracefully
    try:
        agent_manager.stop_all_agents()
        logger.debug("🚫 Agents stopped")
    except Exception as e:
        logger.debug(f"Agent cleanup: {e}")
    
    try:
        consumer_service.stop()
        logger.debug("🚫 Consumer stopped")
    except Exception as e:
        logger.debug(f"Consumer cleanup: {e}")
    
    logger.info("✅ Shutdown complete")

if __name__ == "__main__":
    import uvicorn
    # Run with auto-reload for development
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)