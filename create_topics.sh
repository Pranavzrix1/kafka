#!/bin/bash

# Simple Kafka topic creation using Docker exec
# Creates topics directly in the running Kafka container

echo "🔧 Creating Kafka topics for RAG Chatbot..."

# Wait for Kafka to be ready
echo "⏳ Waiting for Kafka to be ready..."
sleep 45

# Topic creation function with error handling
create_topic() {
    local topic_name=$1
    local partitions=$2
    local retention_ms=$3
    
    echo "📝 Creating topic: $topic_name"
    
    docker exec kafka-simple kafka-topics \
        --create \
        --topic "$topic_name" \
        --partitions "$partitions" \
        --replication-factor 1 \
        --config retention.ms="$retention_ms" \
        --bootstrap-server localhost:9092 \
        --if-not-exists
    
    if [ $? -eq 0 ]; then
        echo "✅ Topic '$topic_name' created successfully"
    else
        echo "❌ Failed to create topic '$topic_name'"
    fi
}

# Create all required topics
create_topic "pdf_ingest" 3 604800000        # 7 days retention
create_topic "user_query" 2 86400000         # 1 day retention  
create_topic "chatbot_response" 1 86400000    # 1 day retention
create_topic "agent_communication" 4 3600000 # 1 hour retention

echo ""
echo "📋 Listing all topics:"
docker exec kafka-simple kafka-topics --list --bootstrap-server localhost:9092

echo ""
echo "🎉 Kafka topic setup completed!"
echo "💡 Access Kafka UI at: http://localhost:8080"