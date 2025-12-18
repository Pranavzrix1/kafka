#!/usr/bin/env python3
"""
Authentication Middleware
JWT-based auth with session management using optimal DSA
"""

import jwt
import logging
from datetime import datetime, timedelta
from typing import Dict, Optional, Set
from fastapi import HTTPException, status, Request
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi import Depends
import hashlib
import os

logger = logging.getLogger(__name__)

class AuthManager:
    def __init__(self):
        # JWT secret key from environment
        self.secret_key = os.getenv("JWT_SECRET_KEY", "dev-secret-key-change-in-prod")
        self.algorithm = "HS256"  # HMAC SHA-256 algorithm
        self.token_expire_hours = 24  # Token validity period
        
        # Active sessions using set for O(1) lookups
        self.active_sessions: Set[str] = set()
        # User sessions using dict for O(1) user->session mapping
        self.user_sessions: Dict[str, str] = {}
        
        logger.info("🔐 Auth manager initialized")
    
    def generate_token(self, user_id: str, session_id: str) -> str:
        """Generate JWT token - O(1) token creation"""
        try:
            # Token payload with expiration
            payload = {
                "user_id": user_id,
                "session_id": session_id,
                "exp": datetime.utcnow() + timedelta(hours=self.token_expire_hours),
                "iat": datetime.utcnow()
            }
            
            # Generate JWT token
            token = jwt.encode(payload, self.secret_key, algorithm=self.algorithm)
            
            # Add to active sessions - O(1) set operation
            self.active_sessions.add(session_id)
            self.user_sessions[user_id] = session_id
            
            logger.debug(f"🎫 Token generated for user: {user_id}")
            return token
            
        except Exception as e:
            logger.error(f"❌ Token generation failed: {e}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Token generation failed"
            )
    
    def verify_token(self, token: str) -> Dict[str, str]:
        """Verify JWT token - O(1) verification"""
        try:
            # Decode and verify token
            payload = jwt.decode(token, self.secret_key, algorithms=[self.algorithm])
            
            user_id = payload.get("user_id")
            session_id = payload.get("session_id")
            
            # Check if session is still active - O(1) set lookup
            if session_id not in self.active_sessions:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Session expired or invalid"
                )
            
            logger.debug(f"✅ Token verified for user: {user_id}")
            return {"user_id": user_id, "session_id": session_id}
            
        except jwt.ExpiredSignatureError:
            logger.warning("⏰ Token expired")
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Token expired"
            )
        except jwt.InvalidTokenError:
            logger.warning("🚫 Invalid token")
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid token"
            )
    
    def create_guest_session(self, request: Request) -> Dict[str, str]:
        """Create guest session - O(1) session creation"""
        try:
            # Generate guest user ID from IP hash
            client_ip = request.client.host
            user_hash = hashlib.md5(f"{client_ip}_{datetime.utcnow()}".encode()).hexdigest()[:8]
            guest_user_id = f"guest_{user_hash}"
            
            # Generate session ID
            session_hash = hashlib.md5(f"{guest_user_id}_{datetime.utcnow()}".encode()).hexdigest()[:16]
            session_id = f"session_{session_hash}"
            
            # Generate token for guest
            token = self.generate_token(guest_user_id, session_id)
            
            logger.info(f"👤 Guest session created: {guest_user_id}")
            return {
                "user_id": guest_user_id,
                "session_id": session_id,
                "token": token,
                "user_type": "guest"
            }
            
        except Exception as e:
            logger.error(f"❌ Guest session creation failed: {e}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Session creation failed"
            )
    
    def revoke_session(self, session_id: str) -> bool:
        """Revoke session - O(1) session removal"""
        try:
            # Remove from active sessions - O(1) set operation
            if session_id in self.active_sessions:
                self.active_sessions.remove(session_id)
                
                # Remove from user sessions - O(n) but typically small
                user_to_remove = None
                for user_id, sess_id in self.user_sessions.items():
                    if sess_id == session_id:
                        user_to_remove = user_id
                        break
                
                if user_to_remove:
                    del self.user_sessions[user_to_remove]
                
                logger.info(f"🚪 Session revoked: {session_id}")
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"❌ Session revocation failed: {e}")
            return False

# Global auth manager instance
auth_manager = AuthManager()

# HTTP Bearer security scheme
security = HTTPBearer(auto_error=False)

async def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)) -> Dict[str, str]:
    """Get current authenticated user - O(1) user lookup"""
    # Verify token and return user info
    return auth_manager.verify_token(credentials.credentials)

async def optional_auth(credentials: Optional[HTTPAuthorizationCredentials] = None) -> Optional[Dict[str, str]]:
    """Optional authentication - returns None if no auth provided"""
    if credentials is None:
        return None
    
    try:
        return auth_manager.verify_token(credentials.credentials)
    except HTTPException:
        return None  # Invalid token, treat as unauthenticated