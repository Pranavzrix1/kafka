#!/bin/bash

# RAG Chatbot Kafka Setup Script
# Ensures Kafka is running and creates required topics

echo "🚀 Starting RAG Chatbot Kafka Setup..."

# Check if Kafka is running on port 9092
echo "🔍 Checking Kafka status..."
if ! nc -z localhost 9092; then
    echo "❌ Kafka is not running on port 9092"
    echo "💡 Please start Kafka first using your existing setup"
    exit 1
fi

echo "✅ Kafka is running on port 9092"

# Install Python dependencies
echo "📦 Installing Python dependencies..."
pip install -r requirements.txt

# Run topic setup
echo "🔧 Creating Kafka topics..."
python kafka_setup.py

echo "🎉 Setup completed! Topics are ready for RAG chatbot."
echo ""
echo "📋 Next steps:"
echo "   1. Verify topics in Kafka UI (http://localhost:8080)"
echo "   2. Ready to implement Phase 2: Core Services"