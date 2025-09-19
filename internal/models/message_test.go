package models

import (
	"encoding/json"
	"testing"
	"time"
)

func TestMessageTypes(t *testing.T) {
	// Test client message types
	clientTypes := []MessageType{
		TypeSubscribe,
		TypeUnsubscribe,
		TypePublish,
		TypePing,
	}

	expectedClientTypes := []string{
		"subscribe",
		"unsubscribe",
		"publish",
		"ping",
	}

	for i, msgType := range clientTypes {
		if string(msgType) != expectedClientTypes[i] {
			t.Errorf("Expected client message type %s, got %s", expectedClientTypes[i], string(msgType))
		}
	}

	// Test server message types
	serverTypes := []MessageType{
		TypeAck,
		TypeEvent,
		TypeError,
		TypePong,
		TypeInfo,
	}

	expectedServerTypes := []string{
		"ack",
		"event",
		"error",
		"pong",
		"info",
	}

	for i, msgType := range serverTypes {
		if string(msgType) != expectedServerTypes[i] {
			t.Errorf("Expected server message type %s, got %s", expectedServerTypes[i], string(msgType))
		}
	}
}

func TestErrorCodes(t *testing.T) {
	errorCodes := map[string]string{
		ErrorBadRequest:    "BAD_REQUEST",
		ErrorTopicNotFound: "TOPIC_NOT_FOUND",
		ErrorSlowConsumer:  "SLOW_CONSUMER",
		ErrorUnauthorized:  "UNAUTHORIZED",
		ErrorInternal:      "INTERNAL",
	}

	for constant, expected := range errorCodes {
		if constant != expected {
			t.Errorf("Expected error code %s, got %s", expected, constant)
		}
	}
}

func TestClientMessageSerialization(t *testing.T) {
	publishMsg := &PublishMessage{
		ID:      "msg123",
		Payload: map[string]interface{}{"text": "Hello World", "priority": 1},
	}

	clientMsg := ClientMessage{
		Type:      TypePublish,
		Topic:     "test-topic",
		Message:   publishMsg,
		ClientID:  "client123",
		LastN:     10,
		RequestID: "req456",
	}

	// Test JSON marshaling
	jsonData, err := json.Marshal(clientMsg)
	if err != nil {
		t.Fatalf("Failed to marshal client message: %v", err)
	}

	// Test JSON unmarshaling
	var unmarshaled ClientMessage
	err = json.Unmarshal(jsonData, &unmarshaled)
	if err != nil {
		t.Fatalf("Failed to unmarshal client message: %v", err)
	}

	// Verify fields
	if unmarshaled.Type != TypePublish {
		t.Errorf("Expected type %s, got %s", TypePublish, unmarshaled.Type)
	}

	if unmarshaled.Topic != "test-topic" {
		t.Errorf("Expected topic 'test-topic', got %s", unmarshaled.Topic)
	}

	if unmarshaled.ClientID != "client123" {
		t.Errorf("Expected client ID 'client123', got %s", unmarshaled.ClientID)
	}

	if unmarshaled.LastN != 10 {
		t.Errorf("Expected LastN 10, got %d", unmarshaled.LastN)
	}

	if unmarshaled.RequestID != "req456" {
		t.Errorf("Expected request ID 'req456', got %s", unmarshaled.RequestID)
	}

	// Verify nested message
	if unmarshaled.Message == nil {
		t.Error("Expected message to be present")
	} else {
		if unmarshaled.Message.ID != "msg123" {
			t.Errorf("Expected message ID 'msg123', got %s", unmarshaled.Message.ID)
		}

		// Check payload (interface{} becomes map[string]interface{} in JSON)
		payload, ok := unmarshaled.Message.Payload.(map[string]interface{})
		if !ok {
			t.Error("Expected payload to be map[string]interface{}")
		} else {
			if payload["text"] != "Hello World" {
				t.Errorf("Expected payload text 'Hello World', got %v", payload["text"])
			}
			// JSON numbers become float64
			if payload["priority"] != float64(1) {
				t.Errorf("Expected payload priority 1, got %v", payload["priority"])
			}
		}
	}
}

func TestServerMessageSerialization(t *testing.T) {
	timestamp := time.Now()

	errorResp := &ErrorResponse{
		Code:    ErrorBadRequest,
		Message: "Invalid request format",
	}

	serverMsg := ServerMessage{
		Type:      TypeError,
		RequestID: "req456",
		Topic:     "test-topic",
		Error:     errorResp,
		Status:    "failed",
		Msg:       "Processing failed",
		Timestamp: timestamp,
	}

	// Test JSON marshaling
	jsonData, err := json.Marshal(serverMsg)
	if err != nil {
		t.Fatalf("Failed to marshal server message: %v", err)
	}

	// Parse JSON to verify structure
	var jsonMap map[string]interface{}
	err = json.Unmarshal(jsonData, &jsonMap)
	if err != nil {
		t.Fatalf("Failed to unmarshal to map: %v", err)
	}

	// Verify timestamp formatting (should be RFC3339)
	tsStr, exists := jsonMap["ts"].(string)
	if !exists {
		t.Error("Expected timestamp field 'ts' to be present and string")
	} else {
		// Verify it's valid RFC3339 format
		_, err := time.Parse(time.RFC3339, tsStr)
		if err != nil {
			t.Errorf("Expected RFC3339 timestamp format, got error: %v", err)
		}
	}

	// Verify other fields
	if jsonMap["type"] != "error" {
		t.Errorf("Expected type 'error', got %v", jsonMap["type"])
	}

	if jsonMap["request_id"] != "req456" {
		t.Errorf("Expected request_id 'req456', got %v", jsonMap["request_id"])
	}

	if jsonMap["topic"] != "test-topic" {
		t.Errorf("Expected topic 'test-topic', got %v", jsonMap["topic"])
	}

	if jsonMap["status"] != "failed" {
		t.Errorf("Expected status 'failed', got %v", jsonMap["status"])
	}

	if jsonMap["msg"] != "Processing failed" {
		t.Errorf("Expected msg 'Processing failed', got %v", jsonMap["msg"])
	}

	// Verify error object
	errorObj, exists := jsonMap["error"].(map[string]interface{})
	if !exists {
		t.Error("Expected error object to be present")
	} else {
		if errorObj["code"] != "BAD_REQUEST" {
			t.Errorf("Expected error code 'BAD_REQUEST', got %v", errorObj["code"])
		}
		if errorObj["message"] != "Invalid request format" {
			t.Errorf("Expected error message 'Invalid request format', got %v", errorObj["message"])
		}
	}
}

func TestPublishMessageSerialization(t *testing.T) {
	publishMsg := PublishMessage{
		ID:      "msg789",
		Payload: "Simple string payload",
	}

	// Test JSON marshaling
	jsonData, err := json.Marshal(publishMsg)
	if err != nil {
		t.Fatalf("Failed to marshal publish message: %v", err)
	}

	// Test JSON unmarshaling
	var unmarshaled PublishMessage
	err = json.Unmarshal(jsonData, &unmarshaled)
	if err != nil {
		t.Fatalf("Failed to unmarshal publish message: %v", err)
	}

	if unmarshaled.ID != "msg789" {
		t.Errorf("Expected ID 'msg789', got %s", unmarshaled.ID)
	}

	if unmarshaled.Payload != "Simple string payload" {
		t.Errorf("Expected payload 'Simple string payload', got %v", unmarshaled.Payload)
	}
}

func TestStoredMessageSerialization(t *testing.T) {
	timestamp := time.Now()

	storedMsg := StoredMessage{
		ID:        "stored123",
		Topic:     "test-topic",
		Payload:   map[string]string{"key": "value"},
		Timestamp: timestamp,
	}

	// Test JSON marshaling
	jsonData, err := json.Marshal(storedMsg)
	if err != nil {
		t.Fatalf("Failed to marshal stored message: %v", err)
	}

	// Test JSON unmarshaling
	var unmarshaled StoredMessage
	err = json.Unmarshal(jsonData, &unmarshaled)
	if err != nil {
		t.Fatalf("Failed to unmarshal stored message: %v", err)
	}

	if unmarshaled.ID != "stored123" {
		t.Errorf("Expected ID 'stored123', got %s", unmarshaled.ID)
	}

	if unmarshaled.Topic != "test-topic" {
		t.Errorf("Expected topic 'test-topic', got %s", unmarshaled.Topic)
	}

	// Verify payload
	payload, ok := unmarshaled.Payload.(map[string]interface{})
	if !ok {
		t.Error("Expected payload to be map[string]interface{}")
	} else {
		if payload["key"] != "value" {
			t.Errorf("Expected payload key 'value', got %v", payload["key"])
		}
	}

	// Verify timestamp is preserved (within reasonable precision)
	timeDiff := unmarshaled.Timestamp.Sub(timestamp)
	if timeDiff > time.Millisecond || timeDiff < -time.Millisecond {
		t.Errorf("Timestamp precision lost: original %v, unmarshaled %v", timestamp, unmarshaled.Timestamp)
	}
}

func TestErrorResponseSerialization(t *testing.T) {
	errorResp := ErrorResponse{
		Code:    ErrorTopicNotFound,
		Message: "The requested topic does not exist",
	}

	// Test JSON marshaling
	jsonData, err := json.Marshal(errorResp)
	if err != nil {
		t.Fatalf("Failed to marshal error response: %v", err)
	}

	// Test JSON unmarshaling
	var unmarshaled ErrorResponse
	err = json.Unmarshal(jsonData, &unmarshaled)
	if err != nil {
		t.Fatalf("Failed to unmarshal error response: %v", err)
	}

	if unmarshaled.Code != ErrorTopicNotFound {
		t.Errorf("Expected code '%s', got %s", ErrorTopicNotFound, unmarshaled.Code)
	}

	if unmarshaled.Message != "The requested topic does not exist" {
		t.Errorf("Expected message 'The requested topic does not exist', got %s", unmarshaled.Message)
	}
}

func TestComplexPayloadSerialization(t *testing.T) {
	// Test with complex nested payload
	complexPayload := map[string]interface{}{
		"string":  "value",
		"number":  42,
		"boolean": true,
		"array":   []interface{}{1, 2, 3},
		"object": map[string]interface{}{
			"nested": "data",
		},
		"null": nil,
	}

	publishMsg := PublishMessage{
		ID:      "complex123",
		Payload: complexPayload,
	}

	// Test JSON marshaling
	jsonData, err := json.Marshal(publishMsg)
	if err != nil {
		t.Fatalf("Failed to marshal complex message: %v", err)
	}

	// Test JSON unmarshaling
	var unmarshaled PublishMessage
	err = json.Unmarshal(jsonData, &unmarshaled)
	if err != nil {
		t.Fatalf("Failed to unmarshal complex message: %v", err)
	}

	// Verify complex payload structure
	payload, ok := unmarshaled.Payload.(map[string]interface{})
	if !ok {
		t.Fatal("Expected payload to be map[string]interface{}")
	}

	if payload["string"] != "value" {
		t.Errorf("Expected string value, got %v", payload["string"])
	}

	if payload["number"] != float64(42) { // JSON numbers become float64
		t.Errorf("Expected number 42, got %v", payload["number"])
	}

	if payload["boolean"] != true {
		t.Errorf("Expected boolean true, got %v", payload["boolean"])
	}

	if payload["null"] != nil {
		t.Errorf("Expected null value, got %v", payload["null"])
	}

	// Check array
	array, ok := payload["array"].([]interface{})
	if !ok {
		t.Error("Expected array to be []interface{}")
	} else if len(array) != 3 {
		t.Errorf("Expected array length 3, got %d", len(array))
	}

	// Check nested object
	obj, ok := payload["object"].(map[string]interface{})
	if !ok {
		t.Error("Expected object to be map[string]interface{}")
	} else if obj["nested"] != "data" {
		t.Errorf("Expected nested value 'data', got %v", obj["nested"])
	}
}
