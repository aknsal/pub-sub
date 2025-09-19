#!/bin/bash

# Test script for pub/sub system
set -e

SERVER_URL="http://localhost:8080"
WS_URL="ws://localhost:8080/ws"

echo "🧪 Testing Pub/Sub System"
echo "========================="

# Check if server is running
echo "📡 Checking server health..."
if ! curl -s "$SERVER_URL/health" > /dev/null; then
    echo "❌ Server is not running at $SERVER_URL"
    echo "   Start with: go run cmd/server/main.go"
    exit 1
fi

echo "✅ Server is healthy"

# Test REST API
echo ""
echo "🔧 Testing REST API..."

# Create topics
echo "Creating topics..."
curl -s -X POST "$SERVER_URL/topics" \
    -H "Content-Type: application/json" \
    -d '{"name":"orders"}' | jq .

curl -s -X POST "$SERVER_URL/topics" \
    -H "Content-Type: application/json" \
    -d '{"name":"notifications"}' | jq .

# List topics
echo ""
echo "Listing topics..."
curl -s "$SERVER_URL/topics" | jq .

# Get stats
echo ""
echo "Getting statistics..."
curl -s "$SERVER_URL/stats" | jq .

# Test topic deletion
echo ""
echo "Deleting topic..."
curl -s -X DELETE "$SERVER_URL/topics/notifications" | jq .

echo ""
echo "Topics after deletion:"
curl -s "$SERVER_URL/topics" | jq .

echo ""
echo "✅ REST API tests completed"

echo ""
echo "🔌 WebSocket Testing"
echo "==================="
echo "For WebSocket testing, use a WebSocket client to connect to:"
echo "   $WS_URL"
echo ""
echo "Example subscribe message:"
echo '{"type":"subscribe","topic":"orders","client_id":"test-client","request_id":"req-1"}'
echo ""
echo "Example publish message:"
echo '{"type":"publish","topic":"orders","message":{"id":"550e8400-e29b-41d4-a716-446655440000","payload":{"order_id":"ORD-123","amount":99.5}},"request_id":"req-2"}'

echo ""
echo "🎉 All tests completed successfully!"
