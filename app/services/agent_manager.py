#!/usr/bin/env python3
"""
Agent Manager Service
Manages the lifecycle of all RAG agents in the system
"""

import asyncio
import logging
from typing import Dict, Any
from app.agents.retriever_agent import retriever_agent
from app.agents.reasoning_agent import reasoning_agent
from app.agents.response_agent import response_agent
from app.agents.verification_agent import verification_agent

# Configure logging for debugging
logger = logging.getLogger(__name__)

class AgentManager:
    """Manages all agents in the RAG system"""
    
    def __init__(self):
        # Agent registry using dict for O(1) lookup
        self.agents = {
            "retriever": retriever_agent,
            "reasoning": reasoning_agent,
            "verification": verification_agent,
            "response": response_agent
        }
        
        # Agent tasks for async management
        self.agent_tasks = {}
        self.running = False
        
        logger.info(f"🤖 Agent manager initialized with {len(self.agents)} agents: {list(self.agents.keys())}")
    
    async def start_all_agents(self):
        """Start all registered agents asynchronously"""
        try:
            logger.info("🚀 Starting all RAG agents sequentially...")
            self.running = True
            
            # Start each agent in background (non-blocking)
            agent_order = ["retriever", "reasoning", "verification", "response"]
            
            for i, agent_name in enumerate(agent_order, 1):
                if agent_name in self.agents:
                    logger.info(f"▶️ [{i}/4] Starting {agent_name} agent...")
                    
                    agent = self.agents[agent_name]
                    task = asyncio.create_task(self._run_agent(agent_name, agent))
                    self.agent_tasks[agent_name] = task
                    
                    logger.info(f"✅ [{i}/4] {agent_name} agent task created")
            
            logger.info(f"🎯 All {len(self.agents)} agents started (retriever→reasoning→verification→response)")
            
        except Exception as e:
            logger.error(f"❌ Failed to start agents: {e}")
            raise
    
    def start_all_agents_background(self):
        """Start all agents in background with proper sequencing"""
        try:
            logger.info("🚀 Starting RAG agents in background...")
            self.running = True
            
            agent_order = ["retriever", "reasoning", "verification", "response"]
            
            for i, agent_name in enumerate(agent_order):
                if agent_name in self.agents:
                    try:
                        agent = self.agents[agent_name]
                        import threading
                        import time
                        
                        if i > 0:
                            time.sleep(1)
                        
                        thread = threading.Thread(
                            target=self._safe_start_agent, 
                            args=(agent_name, agent), 
                            daemon=True,
                            name=f"{agent_name}_thread"
                        )
                        thread.start()
                        logger.info(f"✅ {agent_name} agent thread started")
                        
                    except Exception as e:
                        logger.error(f"❌ {agent_name} agent thread creation failed: {e}")
            
            logger.info("✅ RAG agents startup initiated")
            
        except Exception as e:
            logger.error(f"❌ Agent startup failed: {e}")
    
    def _safe_start_agent(self, agent_name: str, agent):
        """Safely start agent with error handling and retry logic"""
        max_retries = 3
        retry_delay = 2
        
        for attempt in range(max_retries):
            try:
                logger.info(f"🚀 Starting {agent_name} agent (attempt {attempt + 1}/{max_retries})")
                agent.start_agent()
                logger.info(f"✅ {agent_name} agent started successfully")
                return
            except Exception as e:
                logger.warning(f"⚠️ Agent {agent_name} start attempt {attempt + 1} failed: {e}")
                if attempt < max_retries - 1:
                    import time
                    time.sleep(retry_delay)
                    retry_delay *= 2
        
        logger.error(f"❌ Agent {agent_name} failed to start after {max_retries} attempts")
    
    async def _run_agent(self, agent_name: str, agent):
        """Run agent in background task without blocking"""
        try:
            logger.info(f"🔄 {agent_name} agent starting background process...")
            # Run agent in separate thread to avoid blocking
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(None, agent.start_agent)
            logger.info(f"✅ {agent_name} agent completed")
        except Exception as e:
            logger.error(f"❌ Agent {agent_name} failed: {e}")
    
    def stop_all_agents(self):
        """Stop all running agents gracefully"""
        try:
            logger.info("🛑 Stopping all RAG agents")
            
            # Stop each agent
            for agent_name, agent in self.agents.items():
                logger.info(f"⏹️ Stopping {agent_name} agent")
                agent.stop_agent()
            
            # Cancel async tasks
            for agent_name, task in self.agent_tasks.items():
                if task and not task.done():
                    task.cancel()
                    logger.info(f"🚫 Cancelled {agent_name} task")
            
            self.agent_tasks.clear()
            self.running = False
            logger.info("✅ All agents stopped")
            
        except Exception as e:
            logger.error(f"❌ Error stopping agents: {e}")
    
    def get_agent_status(self) -> Dict[str, Any]:
        """Get status of all agents for monitoring"""
        try:
            agent_status = {}
            
            # Get status from each agent
            for agent_name, agent in self.agents.items():
                try:
                    # Get agent-specific stats
                    if hasattr(agent, 'get_stats'):
                        stats = agent.get_stats()
                    else:
                        stats = agent.get_agent_stats()
                    agent_status[agent_name] = stats
                except Exception as e:
                    # Handle agent status errors gracefully
                    agent_status[agent_name] = {
                        "status": "error",
                        "error": str(e)
                    }
            
            # Add manager-level information
            active_tasks = len([t for t in self.agent_tasks.values() if t and not t.done()])
            manager_status = {
                "manager_status": "running" if self.running else "stopped",
                "total_agents": len(self.agents),
                "active_tasks": active_tasks,
                "agents": agent_status,
                "all_agents_ready": active_tasks == len(self.agents)
            }
            
            return manager_status
            
        except Exception as e:
            logger.error(f"❌ Failed to get agent status: {e}")
            return {"error": str(e)}

    def is_ready(self) -> bool:
        """Check if all agents are ready"""
        return self.running

# Global agent manager instance
agent_manager = AgentManager()