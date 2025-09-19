# In-Memory Pub/Sub System

A high-performance, thread-safe pub/sub system built in Go that supports WebSocket-based publishing/subscribing and REST API management.

## Table of Contents

- [Features](#features)
- [Architecture](#architecture)
- [API Reference](#api-reference)
- [Getting Started](#getting-started)
- [Configuration](#configuration)
- [Docker Support](#docker-support)
- [Design Decisions](#design-decisions)
- [Performance Considerations](#performance-considerations)
- [Testing](#testing)

## Features

### Core Features
- **WebSocket-based pub/sub** - Real-time message publishing and subscription
- **REST API management** - Create, delete, and list topics via HTTP
- **Thread-safe operations** - Concurrent publisher/subscriber support
- **Message isolation** - Topics are completely isolated from each other
- **Fan-out messaging** - Each subscriber receives every message once
- **Historical message replay** - Configurable ring buffer for `last_n` messages

### Advanced Features
- **Backpressure handling** - Bounded queues with slow consumer detection
- **Graceful shutdown** - Clean connection termination and message flushing
- **Health monitoring** - Health check and statistics endpoints
- **Authentication** - Optional API key authentication
- **Heartbeat system** - Automatic connection health monitoring
- **CORS support** - Cross-origin resource sharing for web clients

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    HTTP Server                              │
├─────────────────┬─────────────────────┬─────────────────────┤
│   WebSocket     │    REST API         │    Middleware       │
│   Handler       │    Handler          │    (Auth, CORS,     │
│   (/ws)         │    (/topics, etc)   │     Logging)        │
└─────────────────┴─────────────────────┴─────────────────────┘
                           │
┌─────────────────────────────────────────────────────────────┐
│                    Pub/Sub Hub                              │
├─────────────────────────────────────────────────────────────┤
│  • Topic Management     • Client Management                 │
│  • Message Routing      • Subscription Management          │
│  • Statistics           • Backpressure Handling            │
└─────────────────────────────────────────────────────────────┘
                           │
┌─────────────────────────────────────────────────────────────┐
│                    Data Layer                               │
├─────────────────────────────────────────────────────────────┤
│  Topics (Ring Buffer)   Clients (Connections)              │
│  Subscriptions          Message Queues                     │
└─────────────────────────────────────────────────────────────┘
```

### Key Components

1. **Hub** - Central coordinator managing topics, clients, and message routing
2. **Topic** - Contains subscribers and message history with thread-safe operations
3. **Client Connection** - Represents a WebSocket connection with subscription management
4. **Subscription** - Links a client to a topic with a dedicated message queue

## API Reference

### WebSocket Protocol (`/ws`)

#### Client → Server Messages

**Subscribe**
```json
{
  "type": "subscribe",
  "topic": "orders",
  "client_id": "subscriber-1",
  "last_n": 5,
  "request_id": "req-123"
}
```

**Unsubscribe**
```json
{
  "type": "unsubscribe",
  "topic": "orders",
  "client_id": "subscriber-1",
  "request_id": "req-124"
}
```

**Publish**
```json
{
  "type": "publish",
  "topic": "orders",
  "message": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "payload": {
      "order_id": "ORD-123",
      "amount": 99.50,
      "currency": "USD"
    }
  },
  "request_id": "req-125"
}
```

**Ping**
```json
{
  "type": "ping",
  "request_id": "req-126"
}
```

#### Server → Client Messages

**Acknowledgment**
```json
{
  "type": "ack",
  "request_id": "req-123",
  "topic": "orders",
  "status": "subscribed",
  "ts": "2025-08-25T10:00:00Z"
}
```

**Event**
```json
{
  "type": "event",
  "topic": "orders",
  "message": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "payload": {
      "order_id": "ORD-123",
      "amount": 99.50,
      "currency": "USD"
    }
  },
  "ts": "2025-08-25T10:01:00Z"
}
```

**Error**
```json
{
  "type": "error",
  "request_id": "req-123",
  "error": {
    "code": "TOPIC_NOT_FOUND",
    "message": "topic does not exist"
  },
  "ts": "2025-08-25T10:02:00Z"
}
```

### REST API

#### Topic Management

**Create Topic**
```http
POST /topics
Content-Type: application/json

{
  "name": "orders"
}
```

Response: `201 Created`
```json
{
  "status": "created",
  "topic": "orders"
}
```

**Delete Topic**
```http
DELETE /topics/orders
```

Response: `200 OK`
```json
{
  "status": "deleted",
  "topic": "orders"
}
```

**List Topics**
```http
GET /topics
```

Response: `200 OK`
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

#### Monitoring

**Health Check**
```http
GET /health
```

Response: `200 OK`
```json
{
  "uptime_sec": 3600,
  "topics": 5,
  "subscribers": 12
}
```

**Statistics**
```http
GET /stats
```

Response: `200 OK`
```json
{
  "topics": {
    "orders": {
      "messages": 1250,
      "subscribers": 3
    }
  }
}
```

## Getting Started

### Prerequisites
- Go 1.21 or higher
- Docker (optional)

### Local Development

1. **Clone and setup**
```bash
git clone <repository>
cd pub-sub-2
go mod download
```

2. **Run the server**
```bash
go run cmd/server/main.go
```

3. **Test with curl**

Create a topic:
```bash
curl -X POST http://localhost:8080/topics \
  -H "Content-Type: application/json" \
  -d '{"name":"test"}'
```

Check health:
```bash
curl http://localhost:8080/health
```

### WebSocket Testing

Use a WebSocket client to connect to `ws://localhost:8080/ws` and send:

```json
{
  "type": "subscribe",
  "topic": "test",
  "client_id": "test-client",
  "request_id": "req-1"
}
```

## Configuration

### Command Line Flags

```bash
./server \
  --port 8080 \
  --host 0.0.0.0 \
  --max-topics 1000 \
  --max-subscribers-per-topic 1000 \
  --message-queue-size 256 \
  --message-history-size 100 \
  --enable-slow-consumer-disconnect true \
  --log-level info
```

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | 8080 | Server port |
| `HOST` | 0.0.0.0 | Server host |
| `MAX_TOPICS` | 1000 | Maximum number of topics |
| `MAX_SUBSCRIBERS_PER_TOPIC` | 1000 | Maximum subscribers per topic |
| `MESSAGE_QUEUE_SIZE` | 256 | Size of per-subscriber message queue |
| `MESSAGE_HISTORY_SIZE` | 100 | Number of historical messages to retain |
| `API_KEY` | - | API key for authentication (enables auth) |
| `ENABLE_AUTHENTICATION` | false | Enable API key authentication |
| `ENABLE_SLOW_CONSUMER_DISCONNECT` | true | Disconnect slow consumers |
| `LOG_LEVEL` | info | Log level (debug, info, warn, error) |

### Authentication

Enable authentication by setting an API key:

```bash
export API_KEY="your-secret-key"
./server --enable-auth
```

Include the key in requests:
```bash
curl -H "X-API-Key: your-secret-key" http://localhost:8080/topics
```

## Docker Support

### Build and Run

```bash
# Build the image
docker build -t pubsub-server .

# Run the container
docker run -p 8080:8080 pubsub-server
```

### Docker Compose

```bash
# Start the service
docker-compose up -d

# View logs
docker-compose logs -f pubsub-server

# Stop the service
docker-compose down
```

### Configuration with Docker

```bash
docker run -p 8080:8080 \
  -e MAX_TOPICS=500 \
  -e API_KEY=secret123 \
  -e ENABLE_AUTHENTICATION=true \
  pubsub-server
```

## Design Decisions

### 1. Architecture Patterns

**Hub Pattern**: Central coordinator manages all topics and clients, providing a single point of control and coordination.

**Observer Pattern**: Subscribers are notified of messages without publishers needing to know about them.

**Producer-Consumer Pattern**: Message queues buffer between publishers and subscribers.

### 2. Concurrency Strategy

- **Read-Write Mutexes**: Separate read/write access for better concurrent read performance
- **Per-Subscription Queues**: Isolate slow consumers from affecting others
- **Goroutines per Connection**: Each WebSocket connection has dedicated read/write goroutines

### 3. Backpressure Policy

**Bounded Queues**: Each subscriber has a fixed-size message queue (default: 256 messages)

**Slow Consumer Handling**: Two options configurable via `ENABLE_SLOW_CONSUMER_DISCONNECT`:
- **Disconnect**: Send `SLOW_CONSUMER` error and disconnect the client
- **Drop**: Drop oldest messages to make room (not implemented in stretch goals)

**Rationale**: Prevents memory exhaustion and maintains system stability under load.

### 4. Message Storage

**Ring Buffer**: Fixed-size circular buffer per topic for historical messages
- Memory-efficient with predictable usage
- O(1) insertion and retrieval
- Configurable size via `MESSAGE_HISTORY_SIZE`

**Trade-offs**: 
- ✅ Predictable memory usage
- ✅ Fast access to recent messages  
- ❌ Limited history size
- ❌ No persistence across restarts

### 5. Client Identification

**Auto-generated IDs**: Server generates unique client IDs on connection
- Prevents client ID conflicts
- Simplifies client implementation
- Could be extended to support custom IDs with validation

### 6. Error Handling

**Structured Errors**: Consistent error codes and messages across WebSocket and REST
**Graceful Degradation**: Failed operations don't crash the system
**Client Notification**: Clients receive detailed error information

## Performance Considerations

### Scalability Limits

- **Memory Usage**: O(topics × history_size + subscribers × queue_size)
- **Connection Limits**: Limited by OS file descriptor limits and memory
- **Message Throughput**: Bounded by goroutine scheduling and network I/O

### Optimization Strategies

1. **Connection Pooling**: Reuse WebSocket connections where possible
2. **Message Batching**: Group multiple messages in single frames (not implemented)
3. **Compression**: Enable WebSocket compression for large payloads
4. **Monitoring**: Use `/stats` endpoint to monitor system health

### Resource Management

- **Automatic Cleanup**: Background goroutines clean up inactive connections
- **Graceful Shutdown**: Proper resource cleanup on server termination  
- **Bounded Resources**: All queues and buffers have size limits

## Testing

### Manual Testing

1. **Start the server**
```bash
go run cmd/server/main.go
```

2. **Create a topic**
```bash
curl -X POST http://localhost:8080/topics -H "Content-Type: application/json" -d '{"name":"test"}'
```

3. **Use a WebSocket client** to connect to `ws://localhost:8080/ws`

4. **Subscribe to the topic**
```json
{"type":"subscribe","topic":"test","client_id":"test-1","request_id":"req-1"}
```

5. **Publish a message**
```json
{"type":"publish","topic":"test","message":{"id":"msg-1","payload":"Hello World"},"request_id":"req-2"}
```

### Load Testing

Use tools like [websocat](https://github.com/vi/websocat) or custom scripts to simulate multiple concurrent connections.

### Health Monitoring

Monitor the system using:
- `GET /health` - Basic health information
- `GET /stats` - Detailed statistics
- Server logs for errors and performance metrics

---

## Error Codes Reference

| Code | Description | HTTP Status |
|------|-------------|-------------|
| `BAD_REQUEST` | Invalid request format | 400 |
| `UNAUTHORIZED` | Missing/invalid API key | 401 |
| `TOPIC_NOT_FOUND` | Topic doesn't exist | 404 |
| `TOPIC_ALREADY_EXISTS` | Topic already exists | 409 |
| `SLOW_CONSUMER` | Subscriber queue overflow | - |
| `INTERNAL` | Server error | 500 |

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## License

This project is licensed under the MIT License - see the LICENSE file for details.
