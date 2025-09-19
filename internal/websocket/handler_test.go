package websocket

import (
	"testing"
	"time"

	"github.com/plivo/pub-sub-system/internal/config"
	"github.com/plivo/pub-sub-system/internal/models"
	"github.com/plivo/pub-sub-system/internal/pubsub"
)

// MockClientConnection is a mock implementation for testing
func NewMockClientConnection(id string) *models.ClientConnection {
	return &models.ClientConnection{
		ID:            id,
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}
}

func TestNewHandler(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)

	handler := NewHandler(cfg, hub)

	if handler.config != cfg {
		t.Error("Expected handler config to match provided config")
	}

	if handler.hub != hub {
		t.Error("Expected handler hub to match provided hub")
	}
}

func TestHandleSubscribe(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewHandler(cfg, hub)

	// Create topic
	hub.CreateTopic("test-topic")

	// Create mock client
	mockClient := NewMockClientConnection("client1")
	hub.RegisterClient(mockClient)

	tests := []struct {
		name        string
		message     models.ClientMessage
		expectError bool
		errorCode   string
		expectAck   bool
	}{
		{
			name: "valid subscribe",
			message: models.ClientMessage{
				Type:      models.TypeSubscribe,
				Topic:     "test-topic",
				ClientID:  "client1",
				RequestID: "req1",
				LastN:     0,
			},
			expectError: false,
			expectAck:   true,
		},
		{
			name: "missing topic",
			message: models.ClientMessage{
				Type:      models.TypeSubscribe,
				Topic:     "",
				ClientID:  "client1",
				RequestID: "req2",
			},
			expectError: true,
			errorCode:   models.ErrorBadRequest,
		},
		{
			name: "missing client ID",
			message: models.ClientMessage{
				Type:      models.TypeSubscribe,
				Topic:     "test-topic",
				ClientID:  "",
				RequestID: "req3",
			},
			expectError: true,
			errorCode:   models.ErrorBadRequest,
		},
		{
			name: "client ID mismatch",
			message: models.ClientMessage{
				Type:      models.TypeSubscribe,
				Topic:     "test-topic",
				ClientID:  "wrong-client",
				RequestID: "req4",
			},
			expectError: true,
			errorCode:   models.ErrorBadRequest,
		},
		{
			name: "nonexistent topic",
			message: models.ClientMessage{
				Type:      models.TypeSubscribe,
				Topic:     "nonexistent-topic",
				ClientID:  "client1",
				RequestID: "req5",
			},
			expectError: true,
			errorCode:   pubsub.ErrTopicNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear previous messages from Send channel
			select {
			case <-mockClient.Send:
			default:
			}

			handler.handleSubscribe(mockClient, &tt.message)

			// Check for message in Send channel
			timeout := time.After(50 * time.Millisecond)
			select {
			case msg := <-mockClient.Send:
				if tt.expectError {
					if msg.Type != models.TypeError {
						t.Errorf("Expected error message type, got %s", msg.Type)
					}

					if msg.RequestID != tt.message.RequestID {
						t.Errorf("Expected request ID %s, got %s", tt.message.RequestID, msg.RequestID)
					}

					if msg.Error == nil {
						t.Error("Expected error details in message")
					} else if msg.Error.Code != tt.errorCode {
						t.Errorf("Expected error code %s, got %s", tt.errorCode, msg.Error.Code)
					}
				} else if tt.expectAck {
					if msg.Type != models.TypeAck {
						t.Errorf("Expected ack message type, got %s", msg.Type)
					}

					if msg.RequestID != tt.message.RequestID {
						t.Errorf("Expected request ID %s, got %s", tt.message.RequestID, msg.RequestID)
					}

					if msg.Topic != tt.message.Topic {
						t.Errorf("Expected topic %s, got %s", tt.message.Topic, msg.Topic)
					}

					if msg.Status != "subscribed" {
						t.Errorf("Expected status 'subscribed', got %s", msg.Status)
					}
				}
			case <-timeout:
				if tt.expectError || tt.expectAck {
					t.Fatal("Expected message but none received")
				}
			}
		})
	}
}

func TestHandleUnsubscribe(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewHandler(cfg, hub)

	// Create topic and subscribe client first
	hub.CreateTopic("test-topic")

	mockClient := NewMockClientConnection("client1")
	hub.RegisterClient(mockClient)
	hub.Subscribe("client1", "test-topic", 0)

	tests := []struct {
		name        string
		message     models.ClientMessage
		expectError bool
		errorCode   string
		expectAck   bool
	}{
		{
			name: "valid unsubscribe",
			message: models.ClientMessage{
				Type:      models.TypeUnsubscribe,
				Topic:     "test-topic",
				ClientID:  "client1",
				RequestID: "req1",
			},
			expectError: false,
			expectAck:   true,
		},
		{
			name: "missing topic",
			message: models.ClientMessage{
				Type:      models.TypeUnsubscribe,
				Topic:     "",
				ClientID:  "client1",
				RequestID: "req2",
			},
			expectError: true,
			errorCode:   models.ErrorBadRequest,
		},
		{
			name: "missing client ID",
			message: models.ClientMessage{
				Type:      models.TypeUnsubscribe,
				Topic:     "test-topic",
				ClientID:  "",
				RequestID: "req3",
			},
			expectError: true,
			errorCode:   models.ErrorBadRequest,
		},
		{
			name: "client ID mismatch",
			message: models.ClientMessage{
				Type:      models.TypeUnsubscribe,
				Topic:     "test-topic",
				ClientID:  "wrong-client",
				RequestID: "req4",
			},
			expectError: true,
			errorCode:   models.ErrorBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear previous messages from Send channel
			select {
			case <-mockClient.Send:
			default:
			}

			handler.handleUnsubscribe(mockClient, &tt.message)

			// Check for message in Send channel
			timeout := time.After(50 * time.Millisecond)
			select {
			case msg := <-mockClient.Send:
				if tt.expectError {
					if msg.Type != models.TypeError {
						t.Errorf("Expected error message type, got %s", msg.Type)
					}

					if msg.Error == nil {
						t.Error("Expected error details in message")
					} else if msg.Error.Code != tt.errorCode {
						t.Errorf("Expected error code %s, got %s", tt.errorCode, msg.Error.Code)
					}
				} else if tt.expectAck {
					if msg.Type != models.TypeAck {
						t.Errorf("Expected ack message type, got %s", msg.Type)
					}

					if msg.Status != "unsubscribed" {
						t.Errorf("Expected status 'unsubscribed', got %s", msg.Status)
					}
				}
			case <-timeout:
				if tt.expectError || tt.expectAck {
					t.Fatal("Expected message but none received")
				}
			}
		})
	}
}

func TestHandlePublish(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewHandler(cfg, hub)

	// Create topic
	hub.CreateTopic("test-topic")

	mockClient := NewMockClientConnection("client1")
	hub.RegisterClient(mockClient)

	tests := []struct {
		name        string
		message     models.ClientMessage
		expectError bool
		errorCode   string
		expectAck   bool
	}{
		{
			name: "valid publish",
			message: models.ClientMessage{
				Type:      models.TypePublish,
				Topic:     "test-topic",
				RequestID: "req1",
				Message: &models.PublishMessage{
					ID:      "550e8400-e29b-41d4-a716-446655440000", // Valid UUID
					Payload: "Hello World",
				},
			},
			expectError: false,
			expectAck:   true,
		},
		{
			name: "missing topic",
			message: models.ClientMessage{
				Type:      models.TypePublish,
				Topic:     "",
				RequestID: "req2",
				Message: &models.PublishMessage{
					ID:      "550e8400-e29b-41d4-a716-446655440000",
					Payload: "Hello World",
				},
			},
			expectError: true,
			errorCode:   models.ErrorBadRequest,
		},
		{
			name: "missing message",
			message: models.ClientMessage{
				Type:      models.TypePublish,
				Topic:     "test-topic",
				RequestID: "req3",
				Message:   nil,
			},
			expectError: true,
			errorCode:   models.ErrorBadRequest,
		},
		{
			name: "missing message ID",
			message: models.ClientMessage{
				Type:      models.TypePublish,
				Topic:     "test-topic",
				RequestID: "req4",
				Message: &models.PublishMessage{
					ID:      "",
					Payload: "Hello World",
				},
			},
			expectError: true,
			errorCode:   models.ErrorBadRequest,
		},
		{
			name: "invalid UUID format",
			message: models.ClientMessage{
				Type:      models.TypePublish,
				Topic:     "test-topic",
				RequestID: "req5",
				Message: &models.PublishMessage{
					ID:      "not-a-uuid",
					Payload: "Hello World",
				},
			},
			expectError: true,
			errorCode:   models.ErrorBadRequest,
		},
		{
			name: "nonexistent topic",
			message: models.ClientMessage{
				Type:      models.TypePublish,
				Topic:     "nonexistent-topic",
				RequestID: "req6",
				Message: &models.PublishMessage{
					ID:      "550e8400-e29b-41d4-a716-446655440000",
					Payload: "Hello World",
				},
			},
			expectError: true,
			errorCode:   pubsub.ErrTopicNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear previous messages from Send channel
			select {
			case <-mockClient.Send:
			default:
			}

			handler.handlePublish(mockClient, &tt.message)

			// Check for message in Send channel
			timeout := time.After(50 * time.Millisecond)
			select {
			case msg := <-mockClient.Send:
				if tt.expectError {
					if msg.Type != models.TypeError {
						t.Errorf("Expected error message type, got %s", msg.Type)
					}

					if msg.Error == nil {
						t.Error("Expected error details in message")
					} else if msg.Error.Code != tt.errorCode {
						t.Errorf("Expected error code %s, got %s", tt.errorCode, msg.Error.Code)
					}
				} else if tt.expectAck {
					if msg.Type != models.TypeAck {
						t.Errorf("Expected ack message type, got %s", msg.Type)
					}

					if msg.Status != "published" {
						t.Errorf("Expected status 'published', got %s", msg.Status)
					}
				}
			case <-timeout:
				if tt.expectError || tt.expectAck {
					t.Fatal("Expected message but none received")
				}
			}
		})
	}
}

func TestHandlePing(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewHandler(cfg, hub)

	mockClient := NewMockClientConnection("client1")

	msg := models.ClientMessage{
		Type:      models.TypePing,
		RequestID: "ping-req-1",
	}

	handler.handlePing(mockClient, &msg)

	// Should have received a pong response
	timeout := time.After(50 * time.Millisecond)
	select {
	case response := <-mockClient.Send:
		if response.Type != models.TypePong {
			t.Errorf("Expected pong message type, got %s", response.Type)
		}

		if response.RequestID != msg.RequestID {
			t.Errorf("Expected request ID %s, got %s", msg.RequestID, response.RequestID)
		}
	case <-timeout:
		t.Fatal("Expected pong message but none received")
	}
}

func TestHandleClientMessage(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewHandler(cfg, hub)

	mockClient := NewMockClientConnection("client1")

	// Test unknown message type
	msg := models.ClientMessage{
		Type:      "unknown",
		RequestID: "req1",
	}

	handler.handleClientMessage(mockClient, &msg)

	// Should have received an error message
	timeout := time.After(50 * time.Millisecond)
	select {
	case response := <-mockClient.Send:
		if response.Type != models.TypeError {
			t.Errorf("Expected error message type, got %s", response.Type)
		}

		if response.Error == nil {
			t.Error("Expected error details in message")
		} else if response.Error.Code != models.ErrorBadRequest {
			t.Errorf("Expected error code %s, got %s", models.ErrorBadRequest, response.Error.Code)
		}
	case <-timeout:
		t.Fatal("Expected error message but none received")
	}
}

func TestSendErrorResponse(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewHandler(cfg, hub)

	mockClient := NewMockClientConnection("client1")

	handler.sendErrorResponse(mockClient, "req123", models.ErrorBadRequest, "Test error message")

	// Should have received an error message
	timeout := time.After(50 * time.Millisecond)
	select {
	case response := <-mockClient.Send:
		if response.Type != models.TypeError {
			t.Errorf("Expected error message type, got %s", response.Type)
		}

		if response.RequestID != "req123" {
			t.Errorf("Expected request ID 'req123', got %s", response.RequestID)
		}

		if response.Error == nil {
			t.Error("Expected error details in message")
		} else {
			if response.Error.Code != models.ErrorBadRequest {
				t.Errorf("Expected error code %s, got %s", models.ErrorBadRequest, response.Error.Code)
			}
			if response.Error.Message != "Test error message" {
				t.Errorf("Expected error message 'Test error message', got %s", response.Error.Message)
			}
		}
	case <-timeout:
		t.Fatal("Expected error message but none received")
	}
}

func TestSendAckResponse(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewHandler(cfg, hub)

	mockClient := NewMockClientConnection("client1")

	handler.sendAckResponse(mockClient, "req456", "test-topic", "subscribed")

	// Should have received an ack message
	timeout := time.After(50 * time.Millisecond)
	select {
	case response := <-mockClient.Send:
		if response.Type != models.TypeAck {
			t.Errorf("Expected ack message type, got %s", response.Type)
		}

		if response.RequestID != "req456" {
			t.Errorf("Expected request ID 'req456', got %s", response.RequestID)
		}

		if response.Topic != "test-topic" {
			t.Errorf("Expected topic 'test-topic', got %s", response.Topic)
		}

		if response.Status != "subscribed" {
			t.Errorf("Expected status 'subscribed', got %s", response.Status)
		}
	case <-timeout:
		t.Fatal("Expected ack message but none received")
	}
}

func TestGenerateClientID(t *testing.T) {
	id1 := generateClientID()
	id2 := generateClientID()

	// IDs should be different
	if id1 == id2 {
		t.Error("Generated client IDs should be unique")
	}

	// Should start with "client_"
	if len(id1) < 8 || id1[:7] != "client_" {
		t.Errorf("Expected client ID to start with 'client_', got %s", id1)
	}

	// Should have reasonable length (timestamp + random part)
	if len(id1) < 20 {
		t.Errorf("Expected client ID to be longer, got %s (length %d)", id1, len(id1))
	}
}

func TestRandomString(t *testing.T) {
	str1 := randomString(8)
	str2 := randomString(8)

	// Should be different (very high probability)
	if str1 == str2 {
		t.Error("Random strings should be different")
	}

	// Should have correct length
	if len(str1) != 8 {
		t.Errorf("Expected length 8, got %d", len(str1))
	}

	if len(str2) != 8 {
		t.Errorf("Expected length 8, got %d", len(str2))
	}

	// Should only contain valid characters
	validChars := "abcdefghijklmnopqrstuvwxyz0123456789"
	for _, char := range str1 {
		found := false
		for _, validChar := range validChars {
			if char == validChar {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("Invalid character %c in random string %s", char, str1)
		}
	}

	// Test different lengths
	for length := 1; length <= 20; length++ {
		str := randomString(length)
		if len(str) != length {
			t.Errorf("Expected length %d, got %d for randomString(%d)", length, len(str), length)
		}
	}
}

func TestIsValidUUID(t *testing.T) {
	validUUIDs := []string{
		"550e8400-e29b-41d4-a716-446655440000",
		"6ba7b810-9dad-11d1-80b4-00c04fd430c8",
		"6ba7b811-9dad-11d1-80b4-00c04fd430c8",
		"01234567-89ab-cdef-0123-456789abcdef",
		"00000000-0000-0000-0000-000000000000",
		"ffffffff-ffff-ffff-ffff-ffffffffffff",
	}

	for _, uuid := range validUUIDs {
		if !isValidUUID(uuid) {
			t.Errorf("Expected UUID %s to be valid", uuid)
		}
	}

	invalidUUIDs := []string{
		"",                        // Empty
		"550e8400-e29b-41d4-a716", // Too short
		"550e8400-e29b-41d4-a716-446655440000-extra", // Too long
		"550e8400e29b41d4a716446655440000",           // No hyphens
		"550e8400-e29b-41d4-a716_446655440000",       // Wrong separator
		"550e8400-e29b-41d4-a716-44665544000g",       // Invalid hex character
		"550e8400-e29b-41d4-a71-6446655440000",       // Hyphen in wrong position
		"not-a-uuid-at-all",                          // Completely wrong
		"550e8400-e29b-41d4-a716-44665544000",        // Missing one character
	}

	for _, uuid := range invalidUUIDs {
		if isValidUUID(uuid) {
			t.Errorf("Expected UUID %s to be invalid", uuid)
		}
	}
}

func TestMessageTypeHandling(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewHandler(cfg, hub)

	// Create topic for testing
	hub.CreateTopic("test-topic")

	mockClient := NewMockClientConnection("client1")
	hub.RegisterClient(mockClient)

	// Test all valid message types
	messageTypes := []models.MessageType{
		models.TypeSubscribe,
		models.TypeUnsubscribe,
		models.TypePublish,
		models.TypePing,
	}

	for _, msgType := range messageTypes {
		// Clear previous messages from Send channel
		select {
		case <-mockClient.Send:
		default:
		}

		var msg models.ClientMessage
		switch msgType {
		case models.TypeSubscribe:
			msg = models.ClientMessage{
				Type:      msgType,
				Topic:     "test-topic",
				ClientID:  "client1",
				RequestID: "req1",
			}
		case models.TypeUnsubscribe:
			// First subscribe, then unsubscribe
			hub.Subscribe("client1", "test-topic", 0)
			msg = models.ClientMessage{
				Type:      msgType,
				Topic:     "test-topic",
				ClientID:  "client1",
				RequestID: "req2",
			}
		case models.TypePublish:
			msg = models.ClientMessage{
				Type:      msgType,
				Topic:     "test-topic",
				RequestID: "req3",
				Message: &models.PublishMessage{
					ID:      "550e8400-e29b-41d4-a716-446655440000",
					Payload: "Test message",
				},
			}
		case models.TypePing:
			msg = models.ClientMessage{
				Type:      msgType,
				RequestID: "req4",
			}
		}

		handler.handleClientMessage(mockClient, &msg)

		// Should have received some response (ack, pong, or error)
		timeout := time.After(50 * time.Millisecond)
		select {
		case response := <-mockClient.Send:
			// Should not be an unknown message type error
			if response.Type == models.TypeError && response.Error != nil {
				if response.Error.Message == "Unknown message type" {
					t.Errorf("Message type %s should be handled, not treated as unknown", msgType)
				}
			}
		case <-timeout:
			t.Errorf("Expected response for message type %s", msgType)
		}
	}
}

func TestComplexPublishPayload(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewHandler(cfg, hub)

	// Create topic
	hub.CreateTopic("test-topic")

	mockClient := NewMockClientConnection("client1")
	hub.RegisterClient(mockClient)

	// Test with complex payload
	complexPayload := map[string]interface{}{
		"text":    "Hello World",
		"number":  42,
		"boolean": true,
		"array":   []interface{}{1, 2, 3},
		"object": map[string]interface{}{
			"nested": "value",
		},
		"null": nil,
	}

	msg := models.ClientMessage{
		Type:      models.TypePublish,
		Topic:     "test-topic",
		RequestID: "req1",
		Message: &models.PublishMessage{
			ID:      "550e8400-e29b-41d4-a716-446655440000",
			Payload: complexPayload,
		},
	}

	handler.handlePublish(mockClient, &msg)

	// Should have received an acknowledgment
	timeout := time.After(50 * time.Millisecond)
	select {
	case response := <-mockClient.Send:
		if response.Type != models.TypeAck {
			t.Errorf("Expected ack message type, got %s", response.Type)
		}

		if response.Status != "published" {
			t.Errorf("Expected status 'published', got %s", response.Status)
		}
	case <-timeout:
		t.Fatal("Expected ack message but none received")
	}
}
