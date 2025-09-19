package models

import (
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// ClientConnection represents a WebSocket client connection
type ClientConnection struct {
	ID            string                   `json:"id"`
	Conn          *websocket.Conn          `json:"-"`
	Request       *http.Request            `json:"-"`
	Send          chan ServerMessage       `json:"-"`
	Subscriptions map[string]*Subscription `json:"-"`
	ConnectedAt   time.Time                `json:"connected_at"`
	LastActivity  time.Time                `json:"last_activity"`
	Active        bool                     `json:"active"`
	mu            sync.RWMutex             `json:"-"`
}

// NewClientConnection creates a new client connection
func NewClientConnection(id string, conn *websocket.Conn, req *http.Request) *ClientConnection {
	return &ClientConnection{
		ID:            id,
		Conn:          conn,
		Request:       req,
		Send:          make(chan ServerMessage, 256), // Buffered channel for outgoing messages
		Subscriptions: make(map[string]*Subscription),
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
		Active:        true,
	}
}

// AddSubscription adds a subscription to the client
func (c *ClientConnection) AddSubscription(subscription *Subscription) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Subscriptions[subscription.Topic] = subscription
	c.LastActivity = time.Now()
}

// RemoveSubscription removes a subscription from the client
func (c *ClientConnection) RemoveSubscription(topic string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.Subscriptions, topic)
	c.LastActivity = time.Now()
}

// GetSubscriptions returns all active subscriptions for the client
func (c *ClientConnection) GetSubscriptions() map[string]*Subscription {
	c.mu.RLock()
	defer c.mu.RUnlock()

	result := make(map[string]*Subscription)
	for topic, sub := range c.Subscriptions {
		result[topic] = sub
	}
	return result
}

// IsSubscribedTo checks if the client is subscribed to a specific topic
func (c *ClientConnection) IsSubscribedTo(topic string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, exists := c.Subscriptions[topic]
	return exists
}

// SendMessage sends a message to the client
func (c *ClientConnection) SendMessage(msg ServerMessage) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if !c.Active {
		return false
	}

	select {
	case c.Send <- msg:
		return true
	default:
		return false // Channel is full
	}
}

// Close closes the client connection and cleans up resources
func (c *ClientConnection) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.Active {
		return
	}

	c.Active = false

	// Close the WebSocket connection
	if c.Conn != nil {
		c.Conn.Close()
	}

	// Close the send channel
	close(c.Send)

	// Mark all subscriptions as inactive
	for _, sub := range c.Subscriptions {
		sub.mu.Lock()
		sub.Active = false
		sub.mu.Unlock()
	}
}

// UpdateActivity updates the last activity timestamp
func (c *ClientConnection) UpdateActivity() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.LastActivity = time.Now()
}

// IsActive returns whether the connection is active
func (c *ClientConnection) IsActive() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Active
}

// GetSubscriptionCount returns the number of active subscriptions
func (c *ClientConnection) GetSubscriptionCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.Subscriptions)
}
