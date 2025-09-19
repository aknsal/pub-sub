package websocket

import (
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	"github.com/plivo/pub-sub-system/internal/config"
	"github.com/plivo/pub-sub-system/internal/models"
	"github.com/plivo/pub-sub-system/internal/pubsub"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // Allow connections from any origin
	},
}

// Handler handles WebSocket connections for the pub/sub system
type Handler struct {
	config *config.Config
	hub    *pubsub.Hub
}

// NewHandler creates a new WebSocket handler
func NewHandler(cfg *config.Config, hub *pubsub.Hub) *Handler {
	upgrader.ReadBufferSize = cfg.ReadBufferSize
	upgrader.WriteBufferSize = cfg.WriteBufferSize
	upgrader.HandshakeTimeout = cfg.HandshakeTimeout

	return &Handler{
		config: cfg,
		hub:    hub,
	}
}

// HandleWebSocket handles WebSocket connection requests
func (h *Handler) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	// Upgrade HTTP connection to WebSocket
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("Failed to upgrade connection: %v", err)
		return
	}

	// Generate client ID (in production, might come from auth or query params)
	clientID := generateClientID()

	// Create client connection
	client := models.NewClientConnection(clientID, conn, r)

	// Register client with hub
	if err := h.hub.RegisterClient(client); err != nil {
		log.Printf("Failed to register client %s: %v", clientID, err)
		conn.Close()
		return
	}

	// Start client handling goroutines
	go h.handleClientWrite(client)
	go h.handleClientRead(client)

	log.Printf("Client %s connected", clientID)
}

// handleClientRead handles incoming messages from the client
func (h *Handler) handleClientRead(client *models.ClientConnection) {
	defer func() {
		h.hub.DisconnectClient(client.ID)
		log.Printf("Client %s disconnected", client.ID)
	}()

	// Set read timeout
	client.Conn.SetReadDeadline(time.Now().Add(h.config.ReadTimeout))
	client.Conn.SetPongHandler(func(string) error {
		client.Conn.SetReadDeadline(time.Now().Add(h.config.ReadTimeout))
		return nil
	})

	for {
		// Read message from WebSocket
		_, messageBytes, err := client.Conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("WebSocket error for client %s: %v", client.ID, err)
			}
			break
		}

		// Update client activity
		client.UpdateActivity()

		// Parse client message
		var clientMsg models.ClientMessage
		if err := json.Unmarshal(messageBytes, &clientMsg); err != nil {
			h.sendErrorResponse(client, "", models.ErrorBadRequest, "Invalid JSON: "+err.Error())
			continue
		}

		// Handle the message
		h.handleClientMessage(client, &clientMsg)
	}
}

// handleClientWrite handles outgoing messages to the client
func (h *Handler) handleClientWrite(client *models.ClientConnection) {
	ticker := time.NewTicker(h.config.PingPeriod)
	defer func() {
		ticker.Stop()
		client.Conn.Close()
	}()

	for {
		select {
		case message, ok := <-client.Send:
			client.Conn.SetWriteDeadline(time.Now().Add(h.config.WriteTimeout))
			if !ok {
				// The hub closed the channel
				client.Conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			// Send message to client
			if err := client.Conn.WriteJSON(message); err != nil {
				log.Printf("Failed to write message to client %s: %v", client.ID, err)
				return
			}

		case <-ticker.C:
			client.Conn.SetWriteDeadline(time.Now().Add(h.config.WriteTimeout))
			if err := client.Conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// handleClientMessage processes incoming client messages
func (h *Handler) handleClientMessage(client *models.ClientConnection, msg *models.ClientMessage) {
	switch msg.Type {
	case models.TypeSubscribe:
		h.handleSubscribe(client, msg)
	case models.TypeUnsubscribe:
		h.handleUnsubscribe(client, msg)
	case models.TypePublish:
		h.handlePublish(client, msg)
	case models.TypePing:
		h.handlePing(client, msg)
	default:
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "Unknown message type")
	}
}

// handleSubscribe processes subscribe requests
func (h *Handler) handleSubscribe(client *models.ClientConnection, msg *models.ClientMessage) {
	// Validate request
	if msg.Topic == "" {
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "topic is required")
		return
	}

	if msg.ClientID == "" {
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "client_id is required")
		return
	}

	// Check if client ID matches the connection
	if msg.ClientID != client.ID {
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "client_id mismatch")
		return
	}

	// Subscribe to topic
	_, err := h.hub.Subscribe(client.ID, msg.Topic, msg.LastN)
	if err != nil {
		if hubErr, ok := err.(*pubsub.HubError); ok {
			h.sendErrorResponse(client, msg.RequestID, hubErr.Code, hubErr.Message)
		} else {
			h.sendErrorResponse(client, msg.RequestID, models.ErrorInternal, "Internal server error")
		}
		return
	}

	// Send acknowledgment
	h.sendAckResponse(client, msg.RequestID, msg.Topic, "subscribed")
}

// handleUnsubscribe processes unsubscribe requests
func (h *Handler) handleUnsubscribe(client *models.ClientConnection, msg *models.ClientMessage) {
	// Validate request
	if msg.Topic == "" {
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "topic is required")
		return
	}

	if msg.ClientID == "" {
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "client_id is required")
		return
	}

	// Check if client ID matches the connection
	if msg.ClientID != client.ID {
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "client_id mismatch")
		return
	}

	// Unsubscribe from topic
	err := h.hub.Unsubscribe(client.ID, msg.Topic)
	if err != nil {
		if hubErr, ok := err.(*pubsub.HubError); ok {
			h.sendErrorResponse(client, msg.RequestID, hubErr.Code, hubErr.Message)
		} else {
			h.sendErrorResponse(client, msg.RequestID, models.ErrorInternal, "Internal server error")
		}
		return
	}

	// Send acknowledgment
	h.sendAckResponse(client, msg.RequestID, msg.Topic, "unsubscribed")
}

// handlePublish processes publish requests
func (h *Handler) handlePublish(client *models.ClientConnection, msg *models.ClientMessage) {
	// Validate request
	if msg.Topic == "" {
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "topic is required")
		return
	}

	if msg.Message == nil {
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "message is required")
		return
	}

	if msg.Message.ID == "" {
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "message.id is required")
		return
	}

	// Validate UUID format (basic check)
	if !isValidUUID(msg.Message.ID) {
		h.sendErrorResponse(client, msg.RequestID, models.ErrorBadRequest, "message.id must be a valid UUID")
		return
	}

	// Publish message
	err := h.hub.Publish(msg.Topic, *msg.Message)
	if err != nil {
		if hubErr, ok := err.(*pubsub.HubError); ok {
			h.sendErrorResponse(client, msg.RequestID, hubErr.Code, hubErr.Message)
		} else {
			h.sendErrorResponse(client, msg.RequestID, models.ErrorInternal, "Internal server error")
		}
		return
	}

	// Send acknowledgment
	h.sendAckResponse(client, msg.RequestID, msg.Topic, "published")
}

// handlePing processes ping requests
func (h *Handler) handlePing(client *models.ClientConnection, msg *models.ClientMessage) {
	// Send pong response
	response := models.ServerMessage{
		Type:      models.TypePong,
		RequestID: msg.RequestID,
		Timestamp: time.Now(),
	}

	client.SendMessage(response)
}

// Helper methods

// sendErrorResponse sends an error response to the client
func (h *Handler) sendErrorResponse(client *models.ClientConnection, requestID, code, message string) {
	response := models.ServerMessage{
		Type:      models.TypeError,
		RequestID: requestID,
		Error: &models.ErrorResponse{
			Code:    code,
			Message: message,
		},
		Timestamp: time.Now(),
	}

	client.SendMessage(response)
}

// sendAckResponse sends an acknowledgment response to the client
func (h *Handler) sendAckResponse(client *models.ClientConnection, requestID, topic, status string) {
	response := models.ServerMessage{
		Type:      models.TypeAck,
		RequestID: requestID,
		Topic:     topic,
		Status:    status,
		Timestamp: time.Now(),
	}

	client.SendMessage(response)
}

// generateClientID generates a unique client ID
func generateClientID() string {
	return "client_" + time.Now().Format("20060102150405") + "_" + randomString(8)
}

// randomString generates a random string of specified length
func randomString(length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, length)
	for i := range b {
		b[i] = charset[time.Now().UnixNano()%int64(len(charset))]
	}
	return string(b)
}

// isValidUUID performs basic UUID validation
func isValidUUID(uuid string) bool {
	if len(uuid) != 36 {
		return false
	}

	// Check format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
	if uuid[8] != '-' || uuid[13] != '-' || uuid[18] != '-' || uuid[23] != '-' {
		return false
	}

	// Check that all non-hyphen characters are valid hex
	for i, char := range uuid {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue // Skip hyphens
		}
		if !((char >= '0' && char <= '9') || (char >= 'a' && char <= 'f') || (char >= 'A' && char <= 'F')) {
			return false
		}
	}

	return true
}
