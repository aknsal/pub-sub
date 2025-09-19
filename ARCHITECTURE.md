# Architecture Overview

## System Design

The pub/sub system follows a hub-and-spoke architecture with the following key components:

```
┌─────────────────────────────────────────────────────────────┐
│                    HTTP Server (main.go)                    │
│  ┌─────────────────┬─────────────────────┬─────────────────┐  │
│  │   WebSocket     │    REST API         │    Middleware   │  │
│  │   Handler       │    Handler          │    (Auth/CORS)  │  │
│  │   (/ws)         │    (/topics, etc)   │                 │  │
│  └─────────────────┴─────────────────────┴─────────────────┘  │
└─────────────────────────────────────────────────────────────┘
                           │
┌─────────────────────────────────────────────────────────────┐
│                    Pub/Sub Hub                              │
│  ┌───────────────────────────────────────────────────────┐  │
│  │  Topic Management  │  Client Management               │  │
│  │  Message Routing   │  Subscription Management         │  │
│  │  Statistics        │  Backpressure Handling          │  │
│  └───────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
                           │
┌─────────────────────────────────────────────────────────────┐
│                    Data Layer                               │
│  ┌───────────────────────────────────────────────────────┐  │
│  │  Topics           │  Clients                          │  │
│  │  (Ring Buffer)    │  (WebSocket Connections)         │  │
│  │  Subscriptions    │  Message Queues                   │  │
│  └───────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

## Core Components

### 1. HTTP Server (`cmd/server/main.go`)
- **Role**: Entry point and HTTP server management
- **Responsibilities**:
  - Server lifecycle management
  - Route setup and middleware configuration
  - Graceful shutdown handling
  - CORS and logging middleware

### 2. WebSocket Handler (`internal/websocket/handler.go`)
- **Role**: WebSocket connection management
- **Responsibilities**:
  - WebSocket upgrade and connection lifecycle
  - Message parsing and validation
  - Client read/write goroutines
  - Protocol compliance (subscribe/unsubscribe/publish/ping)

### 3. REST Handler (`internal/handlers/rest.go`)
- **Role**: HTTP API management
- **Responsibilities**:
  - Topic CRUD operations
  - Health and statistics endpoints
  - Authentication middleware
  - Error response formatting

### 4. Pub/Sub Hub (`internal/pubsub/hub.go`)
- **Role**: Central message broker and coordinator
- **Responsibilities**:
  - Topic and client registry management
  - Message routing and fan-out
  - Subscription lifecycle management
  - Backpressure and slow consumer handling
  - System statistics aggregation

### 5. Data Models (`internal/models/`)
- **Topic** (`topic.go`): Thread-safe topic with subscriber management and message history
- **Client Connection** (`client.go`): WebSocket connection wrapper with subscription tracking
- **Messages** (`message.go`): Protocol message structures and JSON marshaling

### 6. Configuration (`internal/config/config.go`)
- **Role**: System configuration management
- **Responsibilities**:
  - Command-line flag parsing
  - Environment variable loading
  - Configuration validation
  - Default value management

## Design Patterns

### 1. Hub Pattern
- **Implementation**: Central Hub coordinates all operations
- **Benefits**: Single point of control, easier to manage state consistency
- **Trade-offs**: Potential bottleneck, but acceptable for in-memory solution

### 2. Observer Pattern
- **Implementation**: Subscribers register for topic notifications
- **Benefits**: Loose coupling between publishers and subscribers
- **Usage**: Topic.subscribers map maintains observer relationships

### 3. Producer-Consumer Pattern
- **Implementation**: Buffered channels between message production and consumption
- **Benefits**: Decouples message processing rates
- **Usage**: Per-subscription message queues

### 4. Factory Pattern
- **Implementation**: Model constructors (NewTopic, NewClientConnection, etc.)
- **Benefits**: Consistent object initialization
- **Usage**: Ensures proper default values and channel initialization

## Concurrency Strategy

### Thread Safety
- **Read-Write Mutexes**: Used throughout for optimal concurrent read performance
- **Granular Locking**: Per-topic and per-client locking to minimize contention
- **Lock Ordering**: Consistent lock acquisition order prevents deadlocks

### Goroutine Management
- **Per-Connection**: Each WebSocket connection gets dedicated read/write goroutines
- **Per-Subscription**: Each subscription gets a message forwarding goroutine
- **Background Tasks**: Cleanup and heartbeat routines run as background goroutines

### Channel Usage
- **Buffered Channels**: Used for message queues to handle rate differences
- **Unbuffered Channels**: Used for synchronization (shutdown signals)
- **Channel Direction**: Proper use of send-only and receive-only channels

## Message Flow

### 1. Publish Flow
```
Publisher → WebSocket → Hub.Publish → Topic.PublishMessage → Subscription.Queue → Consumer
```

### 2. Subscribe Flow
```
Client → WebSocket → Hub.Subscribe → Topic.AddSubscriber → Subscription.Queue Creation
```

### 3. Message Delivery Flow
```
Topic.PublishMessage → All Subscription.Queue → forwardMessages goroutine → Client.Send → WebSocket
```

## Scalability Considerations

### Memory Usage
- **Bounded**: All queues and buffers have configurable limits
- **Predictable**: O(topics × history_size + subscribers × queue_size)
- **Efficient**: Ring buffers for message history

### Connection Limits
- **OS Limited**: Constrained by file descriptor limits
- **Memory Limited**: Each connection requires goroutines and buffers
- **Configurable**: Subscription and topic limits are configurable

### Performance Optimizations
- **Non-blocking Operations**: Message delivery doesn't block publishers
- **Efficient Data Structures**: Maps for O(1) lookups
- **Minimal Copying**: Message forwarding avoids unnecessary data copying

## Error Handling Strategy

### Structured Errors
- **Consistent Codes**: Standardized error codes across WebSocket and REST
- **Context Preservation**: Error messages include relevant context
- **Client Notification**: Structured error responses to clients

### Graceful Degradation
- **Partial Failures**: System continues operating with partial failures
- **Resource Protection**: Bounded queues prevent resource exhaustion
- **Client Isolation**: Client failures don't affect others

## Monitoring and Observability

### Health Checks
- **Basic Health**: `/health` endpoint for load balancers
- **Detailed Stats**: `/stats` endpoint for monitoring systems
- **Real-time**: WebSocket heartbeats for connection health

### Logging Strategy
- **Structured Logging**: JSON format for machine parsing
- **Request Logging**: HTTP request/response logging middleware
- **Error Logging**: Comprehensive error logging throughout system

## Security Considerations

### Authentication
- **API Key**: Simple API key authentication for REST endpoints
- **Configurable**: Authentication can be enabled/disabled
- **Header/Query**: API key accepted in header or query parameter

### Input Validation
- **Message Validation**: All incoming messages are validated
- **Topic Name Validation**: Topic names must follow allowed patterns
- **UUID Validation**: Message IDs must be valid UUIDs

### Resource Protection
- **Rate Limiting**: Implicit through bounded queues
- **Resource Limits**: Configurable limits on topics and subscribers
- **Connection Limits**: OS-level connection limits

## Configuration Management

### Flexibility
- **Multiple Sources**: Command-line flags, environment variables
- **Defaults**: Sensible defaults for all configuration options
- **Validation**: Configuration validation on startup

### Operational Concerns
- **Docker-friendly**: Environment variable configuration
- **Development-friendly**: Command-line flag configuration
- **Production-ready**: Comprehensive configuration options
