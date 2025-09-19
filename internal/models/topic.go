package models

import (
	"sync"
	"time"
)

// Topic represents a pub/sub topic with its subscribers and message history
type Topic struct {
	Name        string                    `json:"name"`
	subscribers map[string]*Subscription  `json:"-"`
	messages    []StoredMessage           `json:"-"`
	stats       TopicStats                `json:"-"`
	mu          sync.RWMutex              `json:"-"`
	maxMessages int                       `json:"-"` // Ring buffer size
}

// TopicStats holds statistics for a topic
type TopicStats struct {
	MessageCount    int64     `json:"messages"`
	SubscriberCount int       `json:"subscribers"`
	LastActivity    time.Time `json:"last_activity"`
}

// Subscription represents a client's subscription to a topic
type Subscription struct {
	ClientID   string              `json:"client_id"`
	Topic      string              `json:"topic"`
	Connection *ClientConnection   `json:"-"`
	Queue      chan StoredMessage  `json:"-"`
	Active     bool                `json:"active"`
	CreatedAt  time.Time           `json:"created_at"`
	mu         sync.RWMutex        `json:"-"`
}

// NewTopic creates a new topic with the specified ring buffer size
func NewTopic(name string, maxMessages int) *Topic {
	return &Topic{
		Name:        name,
		subscribers: make(map[string]*Subscription),
		messages:    make([]StoredMessage, 0, maxMessages),
		maxMessages: maxMessages,
		stats: TopicStats{
			LastActivity: time.Now(),
		},
	}
}

// AddSubscriber adds a new subscriber to the topic
func (t *Topic) AddSubscriber(clientID string, conn *ClientConnection, queueSize int) *Subscription {
	t.mu.Lock()
	defer t.mu.Unlock()

	// If subscription already exists, update it
	if existing, exists := t.subscribers[clientID]; exists {
		existing.Connection = conn
		existing.Active = true
		return existing
	}

	subscription := &Subscription{
		ClientID:   clientID,
		Topic:      t.Name,
		Connection: conn,
		Queue:      make(chan StoredMessage, queueSize),
		Active:     true,
		CreatedAt:  time.Now(),
	}

	t.subscribers[clientID] = subscription
	t.stats.SubscriberCount = len(t.subscribers)
	return subscription
}

// RemoveSubscriber removes a subscriber from the topic
func (t *Topic) RemoveSubscriber(clientID string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if subscription, exists := t.subscribers[clientID]; exists {
		subscription.mu.Lock()
		subscription.Active = false
		close(subscription.Queue)
		subscription.mu.Unlock()
		
		delete(t.subscribers, clientID)
		t.stats.SubscriberCount = len(t.subscribers)
		return true
	}
	return false
}

// PublishMessage publishes a message to all subscribers
func (t *Topic) PublishMessage(msg StoredMessage) []string {
	t.mu.Lock()
	
	// Add to message history (ring buffer)
	if len(t.messages) >= t.maxMessages && t.maxMessages > 0 {
		copy(t.messages, t.messages[1:])
		t.messages[len(t.messages)-1] = msg
	} else {
		t.messages = append(t.messages, msg)
	}
	
	t.stats.MessageCount++
	t.stats.LastActivity = time.Now()
	
	// Get active subscribers
	activeSubscribers := make([]*Subscription, 0, len(t.subscribers))
	for _, sub := range t.subscribers {
		if sub.Active {
			activeSubscribers = append(activeSubscribers, sub)
		}
	}
	t.mu.Unlock()

	// Send to subscribers (non-blocking)
	slowConsumers := make([]string, 0)
	for _, sub := range activeSubscribers {
		sub.mu.RLock()
		if !sub.Active {
			sub.mu.RUnlock()
			continue
		}
		
		select {
		case sub.Queue <- msg:
			// Message sent successfully
		default:
			// Queue is full - slow consumer
			slowConsumers = append(slowConsumers, sub.ClientID)
		}
		sub.mu.RUnlock()
	}
	
	return slowConsumers
}

// GetLastNMessages returns the last N messages from the topic
func (t *Topic) GetLastNMessages(n int) []StoredMessage {
	t.mu.RLock()
	defer t.mu.RUnlock()
	
	if n <= 0 || len(t.messages) == 0 {
		return nil
	}
	
	start := len(t.messages) - n
	if start < 0 {
		start = 0
	}
	
	result := make([]StoredMessage, len(t.messages)-start)
	copy(result, t.messages[start:])
	return result
}

// GetStats returns current topic statistics
func (t *Topic) GetStats() TopicStats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.stats
}

// GetSubscriberCount returns the current number of subscribers
func (t *Topic) GetSubscriberCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.subscribers)
}

// HasSubscribers returns true if the topic has any active subscribers
func (t *Topic) HasSubscribers() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.subscribers) > 0
}
