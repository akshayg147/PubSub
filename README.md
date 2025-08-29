# In-Memory Pub/Sub System

A high-performance, Python-based in-memory Pub/Sub system with WebSocket and REST API support. Built for real-time messaging with features like message replay, backpressure handling, and graceful shutdown.

## Features

- **WebSocket Endpoint** (`/ws`) for real-time messaging
- **REST API** for topic management and system monitoring
- **Message Replay** with configurable history (ring buffer per topic)
- **Concurrency Safe** for multiple publishers/subscribers
- **Fan-out Delivery** - each subscriber receives every message exactly once
- **Topic Isolation** - no cross-topic message leakage
- **Backpressure Handling** - bounded queues with overflow protection
- **Graceful Shutdown** - stops accepting new operations, flushes pending messages
- **Structured Logging** and metrics

## Architecture

### Core Components

- **Topic**: Manages subscribers and message history (ring buffer)
- **Client**: Represents WebSocket connections with bounded message queues
- **PubSubServer**: Main server orchestrating all operations

### Design Choices

- **Backpressure Policy**: Drop oldest message on queue overflow (configurable queue size: 100)
- **Message Storage**: In-memory ring buffer per topic (configurable: 100 messages)
- **Concurrency**: Async/await with proper locking for thread safety
- **Error Handling**: Comprehensive error codes and graceful degradation

## Quick Start

### Prerequisites

- Python 3.11+
- Docker (optional)

### Local Development

1. **Clone and setup:**
   ```bash
   git clone <repository-url>
   cd PlivoTest
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   pip install -r requirements.txt
   ```

2. **Run the server:**
   ```bash
   python pubsub_server.py
   ```

3. **Server will start on:** `http://localhost:8080`

### Docker Deployment

1. **Build the image:**
   ```bash
   docker build -t pubsub-server .
   ```

2. **Run the container:**
   ```bash
   docker run -d -p 8080:8080 --name pubsub pubsub-server
   ```

3. **View logs:**
   ```bash
   docker logs -f pubsub
   ```

4. **Stop the container:**
   ```bash
   docker stop pubsub
   docker rm pubsub
   ```

## API Reference

### WebSocket Endpoint (`/ws`)

Connect to `ws://localhost:8080/ws` for real-time messaging.

#### Client → Server Messages

**Subscribe to Topic:**
```json
{
  "type": "subscribe",
  "topic": "orders",
  "client_id": "client1",
  "last_n": 5,
  "request_id": "uuid-optional"
}
```

**Unsubscribe from Topic:**
```json
{
  "type": "unsubscribe",
  "topic": "orders",
  "client_id": "client1",
  "request_id": "uuid-optional"
}
```

**Publish Message:**
```json
{
  "type": "publish",
  "topic": "orders",
  "message": {
    "order_id": "ORD-123",
    "amount": 99.50,
    "currency": "USD"
  },
  "request_id": "uuid-optional"
}
```

**Ping:**
```json
{
  "type": "ping",
  "request_id": "uuid-optional"
}
```

#### Server → Client Messages

**Acknowledgment:**
```json
{
  "type": "ack",
  "request_id": "uuid-optional",
  "topic": "orders",
  "status": "ok",
  "ts": "2025-01-27T10:00:00Z"
}
```

**Event (Published Message):**
```json
{
  "type": "event",
  "topic": "orders",
  "message": {
    "id": "msg-uuid",
    "payload": {
      "order_id": "ORD-123",
      "amount": 99.50,
      "currency": "USD"
    },
    "ts": "2025-01-27T10:00:00Z"
  },
  "ts": "2025-01-27T10:00:00Z"
}
```

**Error:**
```json
{
  "type": "error",
  "request_id": "uuid-optional",
  "error": {
    "code": "BAD_REQUEST",
    "message": "Topic and client_id are required"
  },
  "ts": "2025-01-27T10:00:00Z"
}
```

**Pong (Ping Response):**
```json
{
  "type": "pong",
  "request_id": "uuid-optional",
  "ts": "2025-01-27T10:00:00Z"
}
```

**Info (Server Notices):**
```json
{
  "type": "info",
  "topic": "orders",
  "msg": "topic_deleted",
  "ts": "2025-01-27T10:00:00Z"
}
```

### REST API Endpoints

#### Create Topic
```bash
POST /topics
Content-Type: application/json

{
  "name": "orders"
}
```

**Response:**
- `201 Created`: Topic created successfully
- `409 Conflict`: Topic already exists

#### Delete Topic
```bash
DELETE /topics/{name}
```

**Response:**
- `200 OK`: Topic deleted successfully
- `404 Not Found`: Topic doesn't exist

#### List Topics
```bash
GET /topics
```

**Response:**
```json
{
  "topics": [
    {
      "name": "orders",
      "subscribers": 3
    }
  ]
}
```

#### Health Check
```bash
GET /health
```

**Response:**
```json
{
  "uptime_sec": 123,
  "topics": 2,
  "subscribers": 4
}
```

#### Statistics
```bash
GET /stats
```

**Response:**
```json
{
  "topics": {
    "orders": {
      "messages": 42,
      "subscribers": 3
    }
  }
}
```

## Error Codes

- `BAD_REQUEST`: Invalid request format or missing required fields
- `TOPIC_NOT_FOUND`: Topic doesn't exist for publish/subscribe
- `SLOW_CONSUMER`: Subscriber queue overflow (backpressure triggered)
- `UNAUTHORIZED`: Authentication required (if implemented)
- `INTERNAL`: Unexpected server error

## Configuration

### Environment Variables

- `HOST`: Server host (default: `0.0.0.0`)
- `PORT`: Server port (default: `8080`)

### Runtime Configuration

- **Message History**: 100 messages per topic (configurable in `Topic` class)
- **Client Queue Size**: 100 messages per client (configurable in `Client` class)
- **Graceful Shutdown Timeout**: Immediate with best-effort message delivery

## Testing

### WebSocket Client Example

```python
import asyncio
import websockets
import json

async def test_client():
    uri = "ws://localhost:8080/ws"
    async with websockets.connect(uri) as websocket:
        # Subscribe to topic
        subscribe_msg = {
            "type": "subscribe",
            "topic": "test",
            "client_id": "test_client",
            "request_id": "sub-1"
        }
        await websocket.send(json.dumps(subscribe_msg))
        
        # Listen for messages
        async for message in websocket:
            data = json.loads(message)
            print(f"Received: {data}")
            
            if data.get("type") == "ack" and data.get("request_id") == "sub-1":
                # Subscription confirmed, publish a message
                publish_msg = {
                    "type": "publish",
                    "topic": "test",
                    "message": {"text": "Hello, World!"},
                    "request_id": "pub-1"
                }
                await websocket.send(json.dumps(publish_msg))

asyncio.run(test_client())
```

### REST API Testing

```bash
# Create topic
curl -X POST http://localhost:8080/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "test"}'

# List topics
curl http://localhost:8080/topics

# Health check
curl http://localhost:8080/health

# Stats
curl http://localhost:8080/stats

# Delete topic
curl -X DELETE http://localhost:8080/topics/test
```

## Performance Characteristics

- **Latency**: Sub-millisecond message delivery
- **Throughput**: 10,000+ messages/second (depends on hardware)
- **Memory Usage**: ~1KB per message + overhead per subscriber
- **Scalability**: Limited by available RAM (in-memory storage)

## Monitoring and Observability

- **Structured Logging**: JSON-formatted logs with timestamps
- **Health Endpoint**: System uptime and basic metrics
- **Statistics Endpoint**: Per-topic message and subscriber counts
- **Error Tracking**: Comprehensive error logging with context

## Security Considerations

- **Input Validation**: All JSON inputs are validated
- **Rate Limiting**: Not implemented (consider for production)
- **Authentication**: Not implemented (consider for production)
- **TLS/SSL**: Not implemented (consider for production)

## Production Deployment

### Docker Compose

```yaml
version: '3.8'
services:
  pubsub:
    build: .
    ports:
      - "8080:8080"
    environment:
      - HOST=0.0.0.0
      - PORT=8080
    restart: unless-stopped
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8080/health"]
      interval: 30s
      timeout: 10s
      retries: 3
```

### Kubernetes

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: pubsub-server
spec:
  replicas: 1
  selector:
    matchLabels:
      app: pubsub-server
  template:
    metadata:
      labels:
        app: pubsub-server
    spec:
      containers:
      - name: pubsub
        image: pubsub-server:latest
        ports:
        - containerPort: 8080
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 5
          periodSeconds: 5
```

## Troubleshooting

### Common Issues

1. **Port already in use**: Change port in server configuration
2. **Memory issues**: Reduce message history size or client queue size
3. **WebSocket connection drops**: Check client reconnection logic
4. **High latency**: Monitor system resources and network conditions

### Log Analysis

```bash
# View server logs
docker logs pubsub

# Filter error logs
docker logs pubsub 2>&1 | grep ERROR

# Monitor real-time logs
docker logs -f pubsub
```

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## License

This project is licensed under the MIT License - see the LICENSE file for details.

## Support

For issues and questions:
- Create an issue in the repository
- Check the troubleshooting section
- Review the API documentation

---

**Note**: This is an in-memory implementation suitable for development, testing, and small-scale production use. For large-scale production deployments, consider implementing persistence, clustering, and additional security measures.

