# RAG Chatbot with Kafka

A real-time document Q&A system built with FastAPI, Kafka, and AI agents. Upload PDFs and ask questions about their content through a WebSocket-powered chat interface.

## 🏗️ Architecture

```
Frontend (HTML/JS) → FastAPI API → Kafka Topics → AI Agents → Vector Store
                                      ↓
                              WebSocket Real-time Chat
```

### Core Components

- **FastAPI Backend**: REST API and WebSocket server
- **Kafka Message Bus**: Asynchronous communication between services
- **AI Agent System**: Retrieval, reasoning, verification, and response agents
- **Vector Store**: FAISS-based document embeddings
- **Frontend**: Real-time chat interface with PDF upload

### Kafka Topics

| Topic | Purpose | Partitions | Retention |
|-------|---------|------------|-----------|
| `pdf_ingest` | PDF processing events | 3 | 7 days |
| `user_query` | User questions | 2 | 1 day |
| `chatbot_response` | AI responses | 2 | 1 day |
| `agent_communication` | Inter-agent messages | 4 | 1 hour |

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- Python 3.11+
- OpenAI API key

### 1. Environment Setup

Create `.env` file with your OpenAI API key:

```bash
# OpenAI API Configuration
OPENAI_API_KEY=your_openai_api_key_here

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=kafka:29092

# Vector Database Configuration
VECTOR_DB_PATH=/app/data/vectors
EMBEDDING_MODEL=text-embedding-3-small

# LLM Configuration
LLM_MODEL=gpt-4o-mini
LLM_MAX_TOKENS=1000
```

### 2. Start Services

```bash
# Start Kafka, Zookeeper, Kafka UI, and API
docker-compose -f docker-compose-simple.yml up -d

# Wait for services to be ready (45 seconds)
sleep 45

# Create Kafka topics
bash create_topics.sh
```

### 3. Verify Setup

- **API**: http://localhost:8000
- **Chat Interface**: http://localhost:8000 (frontend)
- **Kafka UI**: http://localhost:8080
- **Health Check**: http://localhost:8000/health

## 📱 Usage Flow

### Query to Response Flow

```
1. User uploads PDF → pdf_ingest topic → PDF processing → Vector embeddings
2. User asks question → user_query topic → AI agents → chatbot_response topic
3. WebSocket delivers response → Real-time chat update
```

### Step-by-Step Usage

1. **Open Chat Interface**
   - Navigate to http://localhost:8000
   - Click the chat bubble (bottom right)

2. **Upload PDF Document**
   - Click "📄 Upload PDF" button
   - Select your PDF file
   - Wait for "✅ Upload successful!" message

3. **Ask Questions**
   - Type your question in the chat input
   - Press Enter or click Send
   - Receive AI-powered answers in real-time

4. **Monitor System**
   - Check Kafka UI at http://localhost:8080
   - View API logs: `docker logs rag-api`
   - Debug endpoint: http://localhost:8000/debug

## 🛠️ Development

### Local Development Setup

```bash
# Install dependencies
pip install -r requirements.txt

# Start only Kafka services
docker-compose -f docker-compose-simple.yml up -d zookeeper kafka kafka-ui

# Create topics
bash create_topics.sh

# Run API locally
cd app
python main.py
```

### Project Structure

```
KAFKA/
├── app/                    # FastAPI application
│   ├── agents/            # AI agents (retriever, reasoning, verification, response)
│   ├── api/               # API routes (chat, PDF, WebSocket)
│   ├── core/              # Core services (Kafka, vector store)
│   ├── middleware/        # Authentication middleware
│   ├── models/            # Pydantic schemas
│   ├── services/          # Business logic services
│   └── main.py           # FastAPI app entry point
├── frontend/              # Web interface
│   ├── static/           # CSS and JavaScript
│   └── index.html        # Chat interface
├── data/                  # Data storage
│   ├── uploads/          # Uploaded PDFs
│   └── vectors/          # Vector embeddings
├── docker-compose-simple.yml  # Docker services
├── create_topics.sh      # Kafka topic creation
├── Dockerfile           # API container build
└── requirements.txt     # Python dependencies
```

### Key Files

- **`app/main.py`**: FastAPI application with startup/shutdown logic
- **`app/api/websocket_routes.py`**: Real-time WebSocket chat
- **`app/core/kafka_client.py`**: Kafka producer/consumer management
- **`app/services/agent_manager.py`**: AI agent lifecycle management
- **`frontend/static/js/app.js`**: Chat interface logic
- **`create_topics.sh`**: Kafka topic setup script

## 🔧 Configuration

### Kafka Settings

```yaml
# docker-compose-simple.yml
kafka:
  environment:
    KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
    KAFKA_LOG_RETENTION_HOURS: 24
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

### API Configuration

```python
# app/main.py
app = FastAPI(
    title="RAG Chatbot API",
    description="Kafka-powered document Q&A system",
    version="1.0.0"
)
```

## 🐛 Troubleshooting

### Common Issues

1. **Kafka Connection Failed**
   ```bash
   # Check Kafka status
   docker logs kafka-simple
   
   # Verify port 9092 is accessible
   nc -z localhost 9092
   ```

2. **Topics Not Created**
   ```bash
   # Manually create topics
   bash create_topics.sh
   
   # Verify in Kafka UI
   open http://localhost:8080
   ```

3. **API Not Starting**
   ```bash
   # Check API logs
   docker logs rag-api
   
   # Restart services
   docker-compose -f docker-compose-simple.yml restart
   ```

4. **WebSocket Connection Issues**
   ```bash
   # Check authentication
   curl http://localhost:8000/gateway/auth/guest
   
   # Test WebSocket endpoint
   curl http://localhost:8000/health
   ```

### Debug Endpoints

- **Health Check**: `GET /health` - Service status
- **Debug Info**: `GET /debug` - Detailed system information
- **Restart Services**: `POST /admin/restart-services` - Manual restart

## 📊 Monitoring

### Kafka UI Dashboard

Access http://localhost:8080 to monitor:
- Topic message counts
- Consumer lag
- Partition distribution
- Message throughput

### API Metrics

```bash
# View real-time logs
docker logs -f rag-api

# Check agent status
curl http://localhost:8000/debug | jq '.agent_status'

# Monitor WebSocket connections
curl http://localhost:8000/health | jq '.agent_manager'
```

## 🔒 Security

- JWT-based authentication for WebSocket connections
- Guest user system for demo purposes
- CORS configured for frontend access
- File upload validation and sanitization

## 🚀 Production Deployment

### Environment Variables

```bash
# Production settings
KAFKA_BOOTSTRAP_SERVERS=your-kafka-cluster:9092
OPENAI_API_KEY=your-production-key
JWT_SECRET_KEY=your-secure-secret-key
```

### Docker Production Build

```bash
# Build production image
docker build -t rag-chatbot:latest .

# Run with production settings
docker run -d \
  -p 8000:8000 \
  -e KAFKA_BOOTSTRAP_SERVERS=your-kafka:9092 \
  -e OPENAI_API_KEY=your-key \
  rag-chatbot:latest
```

## 📝 API Documentation

Once running, visit:
- **Swagger UI**: http://localhost:8000/docs
- **ReDoc**: http://localhost:8000/redoc

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License.

---

**Built with ❤️ using FastAPI, Kafka, and OpenAI**