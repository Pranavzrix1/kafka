#!/usr/bin/env python3
"""
Frontend Routes
Serve static frontend files with optimal caching
"""

from fastapi import APIRouter, Request
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles
import os
import logging

logger = logging.getLogger(__name__)

# Create router for frontend endpoints
router = APIRouter(tags=["Frontend"])

# Mount static files directory - O(1) file serving
@router.get("/", response_class=HTMLResponse)
async def serve_frontend():
    """Serve main frontend HTML - O(1) file read"""
    try:
        frontend_path = "frontend/index.html"
        
        # Check if frontend file exists
        if not os.path.exists(frontend_path):
            logger.error(f"❌ Frontend file not found: {frontend_path}")
            return HTMLResponse(
                content="<h1>Frontend not found</h1><p>Please build the frontend first.</p>",
                status_code=404
            )
        
        logger.info("📄 Serving frontend HTML")
        return FileResponse(frontend_path, media_type="text/html")
        
    except Exception as e:
        logger.error(f"❌ Error serving frontend: {e}")
        return HTMLResponse(
            content="<h1>Error</h1><p>Failed to load frontend.</p>",
            status_code=500
        )

@router.get("/static/css/{file_path}")
async def serve_css(file_path: str):
    """Serve CSS files - O(1) file serving"""
    try:
        css_path = f"frontend/static/css/{file_path}"
        
        if not os.path.exists(css_path):
            logger.warning(f"⚠️ CSS file not found: {css_path}")
            return HTMLResponse(content="/* CSS file not found */", status_code=404)
        
        logger.debug(f"🎨 Serving CSS: {file_path}")
        return FileResponse(css_path, media_type="text/css")
        
    except Exception as e:
        logger.error(f"❌ Error serving CSS: {e}")
        return HTMLResponse(content="/* CSS error */", status_code=500)

@router.get("/static/js/{file_path}")
async def serve_js(file_path: str):
    """Serve JavaScript files - O(1) file serving"""
    try:
        js_path = f"frontend/static/js/{file_path}"
        
        if not os.path.exists(js_path):
            logger.warning(f"⚠️ JS file not found: {js_path}")
            return HTMLResponse(content="// JS file not found", status_code=404)
        
        logger.debug(f"📜 Serving JS: {file_path}")
        return FileResponse(js_path, media_type="application/javascript")
        
    except Exception as e:
        logger.error(f"❌ Error serving JS: {e}")
        return HTMLResponse(content="// JS error", status_code=500)