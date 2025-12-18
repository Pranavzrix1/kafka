#!/usr/bin/env python3
"""
Kafka Topic Setup for RAG Chatbot Project
Creates required topics with optimal configurations
"""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import logging

# Configure logging for debugging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class KafkaTopicManager:
    """Manages Kafka topic creation with best practices"""
    
    def __init__(self, bootstrap_servers='kafka:29092'):
        # Initialize Kafka admin client
        self.admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='rag_chatbot_setup'
        )
        logger.info(f"Connected to Kafka at {bootstrap_servers}")
    
    def create_topics(self):
        """Create all required topics for RAG chatbot system"""
        
        # Topic configurations using dict for O(1) lookup
        topics_config = {
            'pdf_ingest': {
                'partitions': 3,      # Multiple partitions for parallel PDF processing
                'replication': 1,     # Single node setup
                'retention_ms': 604800000  # 7 days retention
            },
            'user_query': {
                'partitions': 2,      # Moderate load expected
                'replication': 1,
                'retention_ms': 86400000   # 1 day retention
            },
            'chatbot_response': {
                'partitions': 2,      # Match user_query partitions
                'replication': 1,
                'retention_ms': 86400000   # 1 day retention
            },
            'agent_communication': {
                'partitions': 4,      # High throughput for inter-agent messages
                'replication': 1,
                'retention_ms': 3600000    # 1 hour retention (short-lived)
            }
        }
        
        # Create NewTopic objects using list comprehension
        topic_list = [
            NewTopic(
                name=topic_name,
                num_partitions=config['partitions'],
                replication_factor=config['replication'],
                topic_configs={'retention.ms': str(config['retention_ms'])}
            )
            for topic_name, config in topics_config.items()
        ]
        
        try:
            # Batch create all topics for efficiency
            result = self.admin_client.create_topics(topic_list, validate_only=False)
            
            # Wait for topic creation and log results
            for topic_name, future in result.items():
                try:
                    future.result()  # Block until topic is created
                    logger.info(f"✅ Topic '{topic_name}' created successfully")
                except TopicAlreadyExistsError:
                    logger.warning(f"⚠️  Topic '{topic_name}' already exists")
                except Exception as e:
                    logger.error(f"❌ Failed to create topic '{topic_name}': {e}")
                    
        except Exception as e:
            logger.error(f"❌ Batch topic creation failed: {e}")
    
    def list_topics(self):
        """List all existing topics for verification"""
        try:
            # Get topic metadata
            metadata = self.admin_client.list_topics()
            logger.info("📋 Existing topics:")
            
            # Sort topics for consistent output
            for topic in sorted(metadata):
                logger.info(f"   - {topic}")
                
        except Exception as e:
            logger.error(f"❌ Failed to list topics: {e}")
    
    def close(self):
        """Clean up admin client connection"""
        self.admin_client.close()
        logger.info("🔌 Kafka admin client connection closed")

def main():
    """Main execution function"""
    logger.info("🚀 Starting Kafka topic setup for RAG Chatbot")
    
    # Initialize topic manager
    topic_manager = KafkaTopicManager()
    
    try:
        # Show existing topics before creation
        logger.info("📋 Current topic state:")
        topic_manager.list_topics()
        
        # Create required topics
        logger.info("🔧 Creating RAG chatbot topics...")
        topic_manager.create_topics()
        
        # Verify topics were created
        logger.info("✅ Topic creation completed. Final state:")
        topic_manager.list_topics()
        
    except Exception as e:
        logger.error(f"❌ Setup failed: {e}")
    finally:
        # Always clean up resources
        topic_manager.close()
    
    logger.info("🎉 Kafka setup completed!")

if __name__ == "__main__":
    main()