# Pub-Sub System Test Suite

This document describes the comprehensive test suite for the pub-sub system, covering unit tests, integration tests, performance tests, and benchmarks.

## 📋 Test Overview

The test suite is organized into several categories:

### 🔬 Unit Tests
- **Models Tests** (`internal/models/`) - Tests for core data structures
- **Configuration Tests** (`internal/config/`) - Configuration loading and validation
- **Hub Tests** (`internal/pubsub/`) - Core pub-sub functionality
- **WebSocket Handler Tests** (`internal/websocket/`) - WebSocket message processing
- **REST Handler Tests** (`internal/handlers/`) - HTTP API endpoints
- **Error Handling Tests** (`internal/pubsub/`) - Custom error types and handling

### 🔗 Integration Tests
- **End-to-End Workflow** - Complete pub-sub operations via WebSocket and REST
- **Multiple Subscribers** - Message broadcasting to multiple clients
- **Message History** - Historical message replay functionality
- **Ping-Pong** - WebSocket keepalive functionality
- **Error Scenarios** - Error handling in real conditions
- **Concurrent Operations** - Multi-client concurrent operations

### ⚡ Performance Tests
- **Benchmarks** - Performance measurements for core operations
- **High Load Tests** - System behavior under heavy load
- **Memory Usage Tests** - Memory consumption patterns
- **Slow Consumer Tests** - Backpressure handling
- **Concurrent Publishing** - Multi-threaded performance

## 🚀 Running Tests

### Quick Start
```bash
# Run all tests
./scripts/run-tests.sh

# Run specific test categories
go test -v ./internal/models          # Unit tests for models
go test -v ./internal/pubsub          # Hub functionality tests
go test -v ./test                     # Integration and performance tests
```

### Individual Test Commands
```bash
# Unit tests with coverage
go test -v -race -coverprofile=coverage.out ./internal/...

# Integration tests
go test -v -run="TestCompleteWorkflow" ./test

# Performance benchmarks
go test -v -bench=. -benchmem ./test

# Load tests (takes longer)
go test -v -run="TestHighLoad" ./test

# Race condition detection
go test -race ./...
```

## 📊 Test Coverage

The test suite aims for comprehensive coverage across:

- ✅ **Models Package**: 95%+ coverage
  - Topic creation, subscription management
  - Client connection handling
  - Message serialization/deserialization
  - Concurrent operations safety

- ✅ **Configuration Package**: 100% coverage
  - Default configuration values
  - Environment variable loading
  - Configuration validation
  - Error handling

- ✅ **Pub-Sub Hub**: 90%+ coverage
  - Topic lifecycle management
  - Client registration/disconnection
  - Subscription operations
  - Message publishing and delivery
  - Stats and health reporting
  - Slow consumer handling

- ✅ **WebSocket Handler**: 90%+ coverage
  - Message type handling
  - Subscribe/unsubscribe operations
  - Publishing via WebSocket
  - Error response generation
  - Client ID validation
  - UUID validation

- ✅ **REST Handler**: 95%+ coverage
  - Topic CRUD operations
  - Authentication middleware
  - Error handling
  - Content type handling
  - Route handling

- ✅ **Integration Tests**: End-to-end scenarios
  - Complete pub-sub workflows
  - Multi-client scenarios
  - Error conditions
  - Concurrent operations

## 🔧 Test Structure

### Models Tests (`internal/models/*_test.go`)
```go
func TestTopicAddRemoveSubscriber(t *testing.T)
func TestClientSendMessage(t *testing.T)  
func TestMessageSerialization(t *testing.T)
```

### Hub Tests (`internal/pubsub/hub_test.go`)
```go
func TestHubCreateTopic(t *testing.T)
func TestHubSubscribe(t *testing.T)
func TestHubPublish(t *testing.T)
func TestHubConcurrentOperations(t *testing.T)
```

### Integration Tests (`test/integration_test.go`)
```go
func TestCompleteWorkflow(t *testing.T)
func TestMultipleSubscribers(t *testing.T)
func TestMessageHistory(t *testing.T)
```

### Performance Tests (`test/performance_test.go`)
```go
func BenchmarkMessagePublishing(b *testing.B)
func TestHighLoadScenario(t *testing.T)
func TestMemoryUsage(t *testing.T)
```

## 📈 Performance Benchmarks

Expected performance characteristics:

- **Topic Creation**: >10,000 topics/second
- **Client Registration**: >5,000 clients/second  
- **Subscription**: >3,000 subscriptions/second
- **Message Publishing**: >50,000 messages/second (no subscribers)
- **Message Publishing with Subscribers**: >10,000 messages/second (10 subscribers)
- **Concurrent Publishing**: Scales linearly with CPU cores

## 🐛 Testing Edge Cases

The test suite covers various edge cases:

### Boundary Conditions
- Maximum number of topics/subscribers
- Empty messages and payloads
- Very large messages
- Rapid connect/disconnect cycles

### Error Conditions  
- Invalid JSON in WebSocket messages
- Non-existent topics/clients
- Duplicate subscriptions
- Network disconnections
- Queue overflows (slow consumers)

### Concurrency Issues
- Race conditions in topic creation
- Concurrent subscription/unsubscription  
- Message ordering guarantees
- Thread safety of data structures

### Resource Limits
- Memory usage under load
- CPU usage patterns
- Connection limits
- Message queue limits

## 🏗️ Mock Objects

The test suite uses mock objects for:

- **MockClientConnection**: Simulates WebSocket connections
- **TestServer**: HTTP/WebSocket test server
- **In-memory configurations**: Isolated test environments

## 📋 Test Data

Tests use predictable test data:

- **Client IDs**: Sequential patterns (client1, client2, etc.)
- **Topic Names**: Descriptive names (test-topic, broadcast-topic)
- **Message IDs**: Valid UUIDs for testing
- **Payloads**: Various data types (strings, objects, arrays)

## 🔍 Test Assertions

Comprehensive assertions verify:

- **Functional correctness**: Operations work as expected
- **Error handling**: Proper error codes and messages
- **State consistency**: Internal state remains valid
- **Performance bounds**: Operations complete within time limits
- **Resource cleanup**: No memory leaks or dangling resources

## 🎯 Continuous Integration

For CI/CD pipelines:

```bash
# Fast test suite (for PR checks)
go test -short ./...

# Full test suite (for releases)  
./scripts/run-tests.sh

# Coverage requirements
go test -coverprofile=coverage.out ./... 
go tool cover -func=coverage.out | grep total
```

## 📚 Test Documentation

Each test file includes:

- Test purpose and scope
- Setup and teardown procedures  
- Expected behavior descriptions
- Performance characteristics
- Known limitations or assumptions

## 🛠️ Debugging Tests

For debugging failing tests:

```bash
# Verbose output
go test -v ./internal/models

# Run specific test
go test -v -run="TestTopicPublishMessage" ./internal/models

# Race condition debugging
go test -race -v ./internal/pubsub

# Memory profiling
go test -memprofile=mem.prof -bench=. ./test
go tool pprof mem.prof
```

## 📝 Adding New Tests

When adding new functionality:

1. **Write unit tests first** (TDD approach)
2. **Add integration tests** for end-to-end scenarios
3. **Include performance benchmarks** for critical paths
4. **Test error conditions** and edge cases
5. **Update test documentation**

### Test Naming Convention
```go
// Unit tests
func TestFunctionName(t *testing.T)
func TestStructMethod(t *testing.T)

// Benchmarks  
func BenchmarkOperation(b *testing.B)

// Integration tests
func TestCompleteScenario(t *testing.T)
```

This comprehensive test suite ensures the pub-sub system is robust, performant, and reliable in production environments.
