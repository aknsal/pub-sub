package pubsub

import (
	"sync"
	"time"

	"github.com/plivo/pub-sub-system/internal/config"
	"github.com/plivo/pub-sub-system/internal/models"
)

// Hub represents the central pub/sub system
type Hub struct {
	config    *config.Config
	topics    map[string]*models.Topic
	clients   map[string]*models.ClientConnection
	stats     SystemStats
	mu        sync.RWMutex
	startTime time.Time
	shutdown  chan struct{}
	done      chan struct{}
}

// SystemStats holds global system statistics
type SystemStats struct {
	TotalMessages     int64                        `json:"total_messages"`
	TotalTopics       int                          `json:"total_topics"`
	TotalClients      int                          `json:"total_clients"`
	TotalSubscriptions int                         `json:"total_subscriptions"`
	TopicStats        map[string]models.TopicStats `json:"topics"`
	UptimeSeconds     int64                        `json:"uptime_sec"`
}

// NewHub creates a new pub/sub hub
func NewHub(cfg *config.Config) *Hub {
	return &Hub{
		config:    cfg,
		topics:    make(map[string]*models.Topic),
		clients:   make(map[string]*models.ClientConnection),
		startTime: time.Now(),
		shutdown:  make(chan struct{}),
		done:      make(chan struct{}),
	}
}

// Start starts the hub and background processes
func (h *Hub) Start() {
	go h.cleanupRoutine()
	if h.config.EnableHeartbeat {
		go h.heartbeatRoutine()
	}
}

// Stop gracefully stops the hub
func (h *Hub) Stop() {
	close(h.shutdown)
	
	// Close all client connections
	h.mu.RLock()
	clients := make([]*models.ClientConnection, 0, len(h.clients))
	for _, client := range h.clients {
		clients = append(clients, client)
	}
	h.mu.RUnlock()
	
	for _, client := range clients {
		h.DisconnectClient(client.ID)
	}
	
	// Wait for cleanup to complete
	select {
	case <-h.done:
	case <-time.After(h.config.GracefulShutdownTimeout):
	}
}

// CreateTopic creates a new topic
func (h *Hub) CreateTopic(name string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	
	if len(h.topics) >= h.config.MaxTopics {
		return NewHubError(ErrMaxTopicsReached, "maximum number of topics reached")
	}
	
	if _, exists := h.topics[name]; exists {
		return NewHubError(ErrTopicAlreadyExists, "topic already exists")
	}
	
	topic := models.NewTopic(name, h.config.MessageHistorySize)
	h.topics[name] = topic
	
	return nil
}

// DeleteTopic deletes a topic and notifies all subscribers
func (h *Hub) DeleteTopic(name string) error {
	h.mu.Lock()
	topic, exists := h.topics[name]
	if !exists {
		h.mu.Unlock()
		return NewHubError(ErrTopicNotFound, "topic not found")
	}
	
	delete(h.topics, name)
	h.mu.Unlock()
	
	// Notify all subscribers about topic deletion
	subscribers := topic.GetStats()
	if subscribers.SubscriberCount > 0 {
		h.notifyTopicDeleted(name)
	}
	
	return nil
}

// GetTopics returns all topics with their subscriber counts
func (h *Hub) GetTopics() []TopicInfo {
	h.mu.RLock()
	defer h.mu.RUnlock()
	
	topics := make([]TopicInfo, 0, len(h.topics))
	for _, topic := range h.topics {
		topics = append(topics, TopicInfo{
			Name:        topic.Name,
			Subscribers: topic.GetSubscriberCount(),
		})
	}
	
	return topics
}

// RegisterClient registers a new client connection
func (h *Hub) RegisterClient(client *models.ClientConnection) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	
	// Check if client already exists and disconnect the old one
	if existingClient, exists := h.clients[client.ID]; exists {
		existingClient.Close()
	}
	
	h.clients[client.ID] = client
	return nil
}

// DisconnectClient disconnects a client and cleans up its subscriptions
func (h *Hub) DisconnectClient(clientID string) error {
	h.mu.Lock()
	client, exists := h.clients[clientID]
	if !exists {
		h.mu.Unlock()
		return NewHubError(ErrClientNotFound, "client not found")
	}
	
	delete(h.clients, clientID)
	h.mu.Unlock()
	
	// Unsubscribe from all topics
	subscriptions := client.GetSubscriptions()
	for topicName := range subscriptions {
		h.unsubscribeClientFromTopic(clientID, topicName)
	}
	
	// Close client connection
	client.Close()
	
	return nil
}

// Subscribe subscribes a client to a topic
func (h *Hub) Subscribe(clientID, topicName string, lastN int) (*models.Subscription, error) {
	h.mu.RLock()
	client, clientExists := h.clients[clientID]
	topic, topicExists := h.topics[topicName]
	h.mu.RUnlock()
	
	if !clientExists {
		return nil, NewHubError(ErrClientNotFound, "client not found")
	}
	
	if !topicExists {
		return nil, NewHubError(ErrTopicNotFound, "topic not found")
	}
	
	// Check if already subscribed
	if client.IsSubscribedTo(topicName) {
		return nil, NewHubError(ErrAlreadySubscribed, "client already subscribed to topic")
	}
	
	// Check subscriber limit
	if topic.GetSubscriberCount() >= h.config.MaxSubscribersPerTopic {
		return nil, NewHubError(ErrMaxSubscribersReached, "maximum subscribers per topic reached")
	}
	
	// Create subscription
	subscription := topic.AddSubscriber(clientID, client, h.config.MessageQueueSize)
	client.AddSubscription(subscription)
	
	// Send historical messages if requested
	if lastN > 0 {
		historicalMessages := topic.GetLastNMessages(lastN)
		for _, msg := range historicalMessages {
			select {
			case subscription.Queue <- msg:
			default:
				// Queue full, skip historical messages
				break
			}
		}
	}
	
	// Start message forwarding goroutine for this subscription
	go h.forwardMessages(subscription)
	
	return subscription, nil
}

// Unsubscribe unsubscribes a client from a topic
func (h *Hub) Unsubscribe(clientID, topicName string) error {
	return h.unsubscribeClientFromTopic(clientID, topicName)
}

// Publish publishes a message to a topic
func (h *Hub) Publish(topicName string, message models.PublishMessage) error {
	h.mu.RLock()
	topic, exists := h.topics[topicName]
	h.mu.RUnlock()
	
	if !exists {
		return NewHubError(ErrTopicNotFound, "topic not found")
	}
	
	// Create stored message
	storedMsg := models.StoredMessage{
		ID:        message.ID,
		Topic:     topicName,
		Payload:   message.Payload,
		Timestamp: time.Now(),
	}
	
	// Publish to topic and handle slow consumers
	slowConsumers := topic.PublishMessage(storedMsg)
	
	// Handle slow consumers
	if h.config.EnableSlowConsumerDisconnect {
		for _, slowClientID := range slowConsumers {
			go h.handleSlowConsumer(slowClientID, topicName)
		}
	}
	
	// Update stats
	h.mu.Lock()
	h.stats.TotalMessages++
	h.mu.Unlock()
	
	return nil
}

// GetStats returns system statistics
func (h *Hub) GetStats() SystemStats {
	h.mu.RLock()
	defer h.mu.RUnlock()
	
	stats := SystemStats{
		TotalMessages:      h.stats.TotalMessages,
		TotalTopics:        len(h.topics),
		TotalClients:       len(h.clients),
		TotalSubscriptions: h.getTotalSubscriptions(),
		TopicStats:         make(map[string]models.TopicStats),
		UptimeSeconds:      int64(time.Since(h.startTime).Seconds()),
	}
	
	for name, topic := range h.topics {
		stats.TopicStats[name] = topic.GetStats()
	}
	
	return stats
}

// GetHealth returns health information
func (h *Hub) GetHealth() HealthInfo {
	h.mu.RLock()
	defer h.mu.RUnlock()
	
	return HealthInfo{
		UptimeSeconds: int(time.Since(h.startTime).Seconds()),
		Topics:        len(h.topics),
		Subscribers:   h.getTotalSubscriptions(),
	}
}

// Helper methods

func (h *Hub) unsubscribeClientFromTopic(clientID, topicName string) error {
	h.mu.RLock()
	client, clientExists := h.clients[clientID]
	topic, topicExists := h.topics[topicName]
	h.mu.RUnlock()
	
	if !clientExists {
		return NewHubError(ErrClientNotFound, "client not found")
	}
	
	if !topicExists {
		return NewHubError(ErrTopicNotFound, "topic not found")
	}
	
	if !client.IsSubscribedTo(topicName) {
		return NewHubError(ErrNotSubscribed, "client not subscribed to topic")
	}
	
	// Remove subscription
	topic.RemoveSubscriber(clientID)
	client.RemoveSubscription(topicName)
	
	return nil
}

func (h *Hub) getTotalSubscriptions() int {
	count := 0
	for _, client := range h.clients {
		count += client.GetSubscriptionCount()
	}
	return count
}

func (h *Hub) forwardMessages(subscription *models.Subscription) {
	defer func() {
		if r := recover(); r != nil {
			// Log the panic and continue
		}
	}()
	
	for {
		select {
		case msg, ok := <-subscription.Queue:
			if !ok {
				return // Channel closed
			}
			
			if !subscription.Active {
				return
			}
			
			// Create server message
			serverMsg := models.ServerMessage{
				Type:    models.TypeEvent,
				Topic:   subscription.Topic,
				Message: &models.PublishMessage{
					ID:      msg.ID,
					Payload: msg.Payload,
				},
				Timestamp: time.Now(),
			}
			
			// Send to client
			if !subscription.Connection.SendMessage(serverMsg) {
				// Failed to send, client might be disconnected
				return
			}
			
		case <-h.shutdown:
			return
		}
	}
}

func (h *Hub) handleSlowConsumer(clientID, topicName string) {
	// Send slow consumer error
	h.mu.RLock()
	client, exists := h.clients[clientID]
	h.mu.RUnlock()
	
	if !exists {
		return
	}
	
	errorMsg := models.ServerMessage{
		Type:  models.TypeError,
		Topic: topicName,
		Error: &models.ErrorResponse{
			Code:    models.ErrorSlowConsumer,
			Message: "subscriber queue overflow",
		},
		Timestamp: time.Now(),
	}
	
	client.SendMessage(errorMsg)
	
	// Disconnect the client
	go h.DisconnectClient(clientID)
}

func (h *Hub) notifyTopicDeleted(topicName string) {
	infoMsg := models.ServerMessage{
		Type:      models.TypeInfo,
		Topic:     topicName,
		Msg:       "topic_deleted",
		Timestamp: time.Now(),
	}
	
	h.mu.RLock()
	clients := make([]*models.ClientConnection, 0, len(h.clients))
	for _, client := range h.clients {
		if client.IsSubscribedTo(topicName) {
			clients = append(clients, client)
		}
	}
	h.mu.RUnlock()
	
	for _, client := range clients {
		client.SendMessage(infoMsg)
	}
}

func (h *Hub) cleanupRoutine() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	
	for {
		select {
		case <-ticker.C:
			h.performCleanup()
		case <-h.shutdown:
			close(h.done)
			return
		}
	}
}

func (h *Hub) performCleanup() {
	h.mu.Lock()
	defer h.mu.Unlock()
	
	// Clean up inactive clients
	for clientID, client := range h.clients {
		if !client.IsActive() {
			delete(h.clients, clientID)
		}
	}
	
	// Clean up empty topics (optional)
	for topicName, topic := range h.topics {
		if !topic.HasSubscribers() {
			// Optionally remove empty topics after some time
			_ = topicName // Keep for potential cleanup logic
		}
	}
}

func (h *Hub) heartbeatRoutine() {
	ticker := time.NewTicker(h.config.HeartbeatInterval)
	defer ticker.Stop()
	
	for {
		select {
		case <-ticker.C:
			h.sendHeartbeat()
		case <-h.shutdown:
			return
		}
	}
}

func (h *Hub) sendHeartbeat() {
	heartbeatMsg := models.ServerMessage{
		Type:      models.TypeInfo,
		Msg:       "ping",
		Timestamp: time.Now(),
	}
	
	h.mu.RLock()
	clients := make([]*models.ClientConnection, 0, len(h.clients))
	for _, client := range h.clients {
		clients = append(clients, client)
	}
	h.mu.RUnlock()
	
	for _, client := range clients {
		client.SendMessage(heartbeatMsg)
	}
}

// Supporting types

type TopicInfo struct {
	Name        string `json:"name"`
	Subscribers int    `json:"subscribers"`
}

type HealthInfo struct {
	UptimeSeconds int `json:"uptime_sec"`
	Topics        int `json:"topics"`
	Subscribers   int `json:"subscribers"`
}
