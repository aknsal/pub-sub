package models

import (
	"encoding/json"
	"time"
)

// MessageType represents the type of WebSocket message
type MessageType string

const (
	// Client -> Server message types
	TypeSubscribe   MessageType = "subscribe"
	TypeUnsubscribe MessageType = "unsubscribe"
	TypePublish     MessageType = "publish"
	TypePing        MessageType = "ping"

	// Server -> Client message types
	TypeAck   MessageType = "ack"
	TypeEvent MessageType = "event"
	TypeError MessageType = "error"
	TypePong  MessageType = "pong"
	TypeInfo  MessageType = "info"
)

// ClientMessage represents messages sent from client to server
type ClientMessage struct {
	Type      MessageType     `json:"type"`
	Topic     string          `json:"topic,omitempty"`
	Message   *PublishMessage `json:"message,omitempty"`
	ClientID  string          `json:"client_id,omitempty"`
	LastN     int             `json:"last_n,omitempty"`
	RequestID string          `json:"request_id,omitempty"`
}

// ServerMessage represents messages sent from server to client
type ServerMessage struct {
	Type      MessageType      `json:"type"`
	RequestID string           `json:"request_id,omitempty"`
	Topic     string           `json:"topic,omitempty"`
	Message   *PublishMessage  `json:"message,omitempty"`
	Error     *ErrorResponse   `json:"error,omitempty"`
	Status    string           `json:"status,omitempty"`
	Msg       string           `json:"msg,omitempty"`
	Timestamp time.Time        `json:"ts"`
}

// PublishMessage represents the message content being published
type PublishMessage struct {
	ID      string      `json:"id"`
	Payload interface{} `json:"payload"`
}

// ErrorResponse represents error details in server responses
type ErrorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ErrorCode constants
const (
	ErrorBadRequest     = "BAD_REQUEST"
	ErrorTopicNotFound  = "TOPIC_NOT_FOUND"
	ErrorSlowConsumer   = "SLOW_CONSUMER"
	ErrorUnauthorized   = "UNAUTHORIZED"
	ErrorInternal       = "INTERNAL"
)

// StoredMessage represents a message stored in the system with metadata
type StoredMessage struct {
	ID        string      `json:"id"`
	Topic     string      `json:"topic"`
	Payload   interface{} `json:"payload"`
	Timestamp time.Time   `json:"timestamp"`
}

// MarshalJSON implements custom JSON marshaling for ServerMessage
func (sm *ServerMessage) MarshalJSON() ([]byte, error) {
	type Alias ServerMessage
	return json.Marshal(&struct {
		Timestamp string `json:"ts"`
		*Alias
	}{
		Timestamp: sm.Timestamp.Format(time.RFC3339),
		Alias:     (*Alias)(sm),
	})
}
