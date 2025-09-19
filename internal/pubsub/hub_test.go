package pubsub

import (
	"sync"
	"testing"
	"time"

	"github.com/plivo/pub-sub-system/internal/config"
	"github.com/plivo/pub-sub-system/internal/models"
)

func TestNewHub(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := NewHub(cfg)

	if hub.config != cfg {
		t.Error("Expected hub config to match provided config")
	}

	if len(hub.topics) != 0 {
		t.Errorf("Expected empty topics map, got %d topics", len(hub.topics))
	}

	if len(hub.clients) != 0 {
		t.Errorf("Expected empty clients map, got %d clients", len(hub.clients))
	}

	// Check that channels are properly initialized
	if hub.shutdown == nil {
		t.Error("Expected shutdown channel to be initialized")
	}

	if hub.done == nil {
		t.Error("Expected done channel to be initialized")
	}
}

func TestHubCreateTopic(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.MaxTopics = 2 // Limit for testing
	hub := NewHub(cfg)

	// Test successful topic creation
	err := hub.CreateTopic("test-topic")
	if err != nil {
		t.Errorf("Expected no error creating topic, got: %v", err)
	}

	// Verify topic exists
	topics := hub.GetTopics()
	if len(topics) != 1 {
		t.Errorf("Expected 1 topic, got %d", len(topics))
	}

	if topics[0].Name != "test-topic" {
		t.Errorf("Expected topic name 'test-topic', got %s", topics[0].Name)
	}

	// Test creating duplicate topic
	err = hub.CreateTopic("test-topic")
	if err == nil {
		t.Error("Expected error when creating duplicate topic")
	}

	hubErr, ok := err.(*HubError)
	if !ok {
		t.Error("Expected HubError for duplicate topic")
	} else if hubErr.Code != ErrTopicAlreadyExists {
		t.Errorf("Expected error code %s, got %s", ErrTopicAlreadyExists, hubErr.Code)
	}

	// Test max topics limit
	err = hub.CreateTopic("topic2")
	if err != nil {
		t.Errorf("Expected no error creating second topic, got: %v", err)
	}

	err = hub.CreateTopic("topic3")
	if err == nil {
		t.Error("Expected error when exceeding max topics limit")
	}

	hubErr, ok = err.(*HubError)
	if !ok {
		t.Error("Expected HubError for max topics reached")
	} else if hubErr.Code != ErrMaxTopicsReached {
		t.Errorf("Expected error code %s, got %s", ErrMaxTopicsReached, hubErr.Code)
	}
}

func TestHubDeleteTopic(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := NewHub(cfg)

	// Test deleting non-existent topic
	err := hub.DeleteTopic("nonexistent")
	if err == nil {
		t.Error("Expected error when deleting non-existent topic")
	}

	hubErr, ok := err.(*HubError)
	if !ok {
		t.Error("Expected HubError for non-existent topic")
	} else if hubErr.Code != ErrTopicNotFound {
		t.Errorf("Expected error code %s, got %s", ErrTopicNotFound, hubErr.Code)
	}

	// Create topic
	hub.CreateTopic("test-topic")

	// Test successful deletion
	err = hub.DeleteTopic("test-topic")
	if err != nil {
		t.Errorf("Expected no error deleting topic, got: %v", err)
	}

	// Verify topic is gone
	topics := hub.GetTopics()
	if len(topics) != 0 {
		t.Errorf("Expected no topics after deletion, got %d", len(topics))
	}
}

func TestHubRegisterClient(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := NewHub(cfg)

	// Create mock client
	client := &models.ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}

	// Test registering client
	err := hub.RegisterClient(client)
	if err != nil {
		t.Errorf("Expected no error registering client, got: %v", err)
	}

	// Verify client is registered
	stats := hub.GetStats()
	if stats.TotalClients != 1 {
		t.Errorf("Expected 1 client, got %d", stats.TotalClients)
	}

	// Test registering client with same ID (should replace old one)
	newClient := &models.ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}

	err = hub.RegisterClient(newClient)
	if err != nil {
		t.Errorf("Expected no error re-registering client, got: %v", err)
	}

	// Should still have 1 client
	stats = hub.GetStats()
	if stats.TotalClients != 1 {
		t.Errorf("Expected 1 client after re-registration, got %d", stats.TotalClients)
	}
}

func TestHubDisconnectClient(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := NewHub(cfg)

	// Test disconnecting non-existent client
	err := hub.DisconnectClient("nonexistent")
	if err == nil {
		t.Error("Expected error when disconnecting non-existent client")
	}

	hubErr, ok := err.(*HubError)
	if !ok {
		t.Error("Expected HubError for non-existent client")
	} else if hubErr.Code != ErrClientNotFound {
		t.Errorf("Expected error code %s, got %s", ErrClientNotFound, hubErr.Code)
	}

	// Register and disconnect client
	client := &models.ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}

	hub.RegisterClient(client)

	err = hub.DisconnectClient("client1")
	if err != nil {
		t.Errorf("Expected no error disconnecting client, got: %v", err)
	}

	// Verify client is gone
	stats := hub.GetStats()
	if stats.TotalClients != 0 {
		t.Errorf("Expected 0 clients after disconnection, got %d", stats.TotalClients)
	}
}

func TestHubSubscribe(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.MaxSubscribersPerTopic = 2 // Limit for testing
	hub := NewHub(cfg)

	// Create topic and client
	hub.CreateTopic("test-topic")

	client := &models.ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}

	hub.RegisterClient(client)

	// Test successful subscription
	subscription, err := hub.Subscribe("client1", "test-topic", 0)
	if err != nil {
		t.Errorf("Expected no error subscribing, got: %v", err)
	}

	if subscription == nil {
		t.Error("Expected subscription to be returned")
	} else {
		if subscription.ClientID != "client1" {
			t.Errorf("Expected client ID 'client1', got %s", subscription.ClientID)
		}
		if subscription.Topic != "test-topic" {
			t.Errorf("Expected topic 'test-topic', got %s", subscription.Topic)
		}
	}

	// Test subscribing non-existent client
	_, err = hub.Subscribe("nonexistent", "test-topic", 0)
	if err == nil {
		t.Error("Expected error subscribing non-existent client")
	}

	hubErr, ok := err.(*HubError)
	if !ok {
		t.Error("Expected HubError for non-existent client")
	} else if hubErr.Code != ErrClientNotFound {
		t.Errorf("Expected error code %s, got %s", ErrClientNotFound, hubErr.Code)
	}

	// Test subscribing to non-existent topic
	_, err = hub.Subscribe("client1", "nonexistent-topic", 0)
	if err == nil {
		t.Error("Expected error subscribing to non-existent topic")
	}

	hubErr, ok = err.(*HubError)
	if !ok {
		t.Error("Expected HubError for non-existent topic")
	} else if hubErr.Code != ErrTopicNotFound {
		t.Errorf("Expected error code %s, got %s", ErrTopicNotFound, hubErr.Code)
	}

	// Test duplicate subscription
	_, err = hub.Subscribe("client1", "test-topic", 0)
	if err == nil {
		t.Error("Expected error for duplicate subscription")
	}

	hubErr, ok = err.(*HubError)
	if !ok {
		t.Error("Expected HubError for duplicate subscription")
	} else if hubErr.Code != ErrAlreadySubscribed {
		t.Errorf("Expected error code %s, got %s", ErrAlreadySubscribed, hubErr.Code)
	}
}

func TestHubSubscribeWithHistory(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := NewHub(cfg)

	// Create topic and add some messages
	hub.CreateTopic("test-topic")

	for i := 1; i <= 5; i++ {
		msg := models.PublishMessage{
			ID:      string(rune('0' + i)),
			Payload: "Message " + string(rune('0'+i)),
		}
		hub.Publish("test-topic", msg)
	}

	// Create client and subscribe with history
	client := &models.ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}

	hub.RegisterClient(client)
	_, err := hub.Subscribe("client1", "test-topic", 3)
	if err != nil {
		t.Errorf("Expected no error subscribing with history, got: %v", err)
	}

	// Should receive last 3 messages through the client's Send channel
	receivedCount := 0
	timeout := time.After(200 * time.Millisecond) // Increased timeout for async processing

	for receivedCount < 3 {
		select {
		case serverMsg := <-client.Send:
			if serverMsg.Type == models.TypeEvent && serverMsg.Message != nil {
				receivedCount++
				expectedID := string(rune('0' + receivedCount + 2)) // Messages 3, 4, 5
				if serverMsg.Message.ID != expectedID {
					t.Errorf("Expected message ID %s, got %s", expectedID, serverMsg.Message.ID)
				}
			}
		case <-timeout:
			t.Errorf("Expected 3 historical messages, got %d", receivedCount)
			return
		}
	}
}

func TestHubUnsubscribe(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := NewHub(cfg)

	// Setup topic and client
	hub.CreateTopic("test-topic")

	client := &models.ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}

	hub.RegisterClient(client)
	hub.Subscribe("client1", "test-topic", 0)

	// Test successful unsubscribe
	err := hub.Unsubscribe("client1", "test-topic")
	if err != nil {
		t.Errorf("Expected no error unsubscribing, got: %v", err)
	}

	// Test unsubscribing non-existent client
	err = hub.Unsubscribe("nonexistent", "test-topic")
	if err == nil {
		t.Error("Expected error unsubscribing non-existent client")
	}

	hubErr, ok := err.(*HubError)
	if !ok {
		t.Error("Expected HubError for non-existent client")
	} else if hubErr.Code != ErrClientNotFound {
		t.Errorf("Expected error code %s, got %s", ErrClientNotFound, hubErr.Code)
	}

	// Test unsubscribing from non-existent topic
	err = hub.Unsubscribe("client1", "nonexistent")
	if err == nil {
		t.Error("Expected error unsubscribing from non-existent topic")
	}

	hubErr, ok = err.(*HubError)
	if !ok {
		t.Error("Expected HubError for non-existent topic")
	} else if hubErr.Code != ErrTopicNotFound {
		t.Errorf("Expected error code %s, got %s", ErrTopicNotFound, hubErr.Code)
	}

	// Test unsubscribing when not subscribed
	err = hub.Unsubscribe("client1", "test-topic")
	if err == nil {
		t.Error("Expected error unsubscribing when not subscribed")
	}

	hubErr, ok = err.(*HubError)
	if !ok {
		t.Error("Expected HubError for not subscribed")
	} else if hubErr.Code != ErrNotSubscribed {
		t.Errorf("Expected error code %s, got %s", ErrNotSubscribed, hubErr.Code)
	}
}

func TestHubPublish(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := NewHub(cfg)

	// Test publishing to non-existent topic
	msg := models.PublishMessage{
		ID:      "msg1",
		Payload: "Hello World",
	}

	err := hub.Publish("nonexistent", msg)
	if err == nil {
		t.Error("Expected error publishing to non-existent topic")
	}

	hubErr, ok := err.(*HubError)
	if !ok {
		t.Error("Expected HubError for non-existent topic")
	} else if hubErr.Code != ErrTopicNotFound {
		t.Errorf("Expected error code %s, got %s", ErrTopicNotFound, hubErr.Code)
	}

	// Create topic and test successful publish
	hub.CreateTopic("test-topic")

	err = hub.Publish("test-topic", msg)
	if err != nil {
		t.Errorf("Expected no error publishing, got: %v", err)
	}

	// Verify message count increased
	stats := hub.GetStats()
	if stats.TotalMessages != 1 {
		t.Errorf("Expected 1 total message, got %d", stats.TotalMessages)
	}
}

func TestHubPublishToSubscribers(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := NewHub(cfg)

	// Setup topic with subscribers
	hub.CreateTopic("test-topic")

	clients := make([]*models.ClientConnection, 3)
	for i := 0; i < 3; i++ {
		clients[i] = &models.ClientConnection{
			ID:            string(rune('A' + i)),
			Subscriptions: make(map[string]*models.Subscription),
			Send:          make(chan models.ServerMessage, 256),
			Active:        true,
			ConnectedAt:   time.Now(),
			LastActivity:  time.Now(),
		}
		hub.RegisterClient(clients[i])
		hub.Subscribe(string(rune('A'+i)), "test-topic", 0)
	}

	// Publish message
	msg := models.PublishMessage{
		ID:      "msg1",
		Payload: "Broadcast message",
	}

	err := hub.Publish("test-topic", msg)
	if err != nil {
		t.Errorf("Expected no error publishing, got: %v", err)
	}

	// Verify all subscribers received the message through their Send channel
	for i, client := range clients {
		select {
		case serverMsg := <-client.Send:
			if serverMsg.Type == models.TypeEvent && serverMsg.Message != nil {
				if serverMsg.Message.ID != "msg1" {
					t.Errorf("Expected message ID 'msg1', got %s", serverMsg.Message.ID)
				}
			} else {
				t.Errorf("Client %d received unexpected message type %s", i, serverMsg.Type)
			}
		case <-time.After(200 * time.Millisecond): // Increased timeout for async processing
			t.Errorf("Client %d did not receive message", i)
		}
	}
}

func TestHubSlowConsumerHandling(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnableSlowConsumerDisconnect = true
	hub := NewHub(cfg)

	// Setup topic
	hub.CreateTopic("test-topic")

	// Create client with small queue
	client := &models.ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}

	hub.RegisterClient(client)
	subscription, _ := hub.Subscribe("client1", "test-topic", 0)

	// Fill up the subscriber queue (queue size is set in Subscribe method)
	for i := 0; i < cfg.MessageQueueSize+5; i++ {
		msg := models.PublishMessage{
			ID:      string(rune('0' + i%10)),
			Payload: "Message " + string(rune('0'+i%10)),
		}
		hub.Publish("test-topic", msg)
	}

	// Slow consumer should have been handled (exact behavior depends on implementation)
	// This is more of an integration test to ensure the mechanism doesn't crash
	stats := hub.GetStats()
	if stats.TotalMessages == 0 {
		t.Error("Expected some messages to be published")
	}

	// Verify subscription queue status
	if len(subscription.Queue) > cfg.MessageQueueSize {
		t.Error("Subscription queue should not exceed its capacity")
	}
}

func TestHubGetStats(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := NewHub(cfg)

	// Initial stats
	stats := hub.GetStats()
	if stats.TotalTopics != 0 {
		t.Errorf("Expected 0 topics, got %d", stats.TotalTopics)
	}
	if stats.TotalClients != 0 {
		t.Errorf("Expected 0 clients, got %d", stats.TotalClients)
	}
	if stats.TotalMessages != 0 {
		t.Errorf("Expected 0 messages, got %d", stats.TotalMessages)
	}
	if stats.TotalSubscriptions != 0 {
		t.Errorf("Expected 0 subscriptions, got %d", stats.TotalSubscriptions)
	}

	// Add topic and client
	hub.CreateTopic("test-topic")

	client := &models.ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}

	hub.RegisterClient(client)
	hub.Subscribe("client1", "test-topic", 0)

	// Publish message
	msg := models.PublishMessage{
		ID:      "msg1",
		Payload: "Test message",
	}
	hub.Publish("test-topic", msg)

	// Updated stats
	stats = hub.GetStats()
	if stats.TotalTopics != 1 {
		t.Errorf("Expected 1 topic, got %d", stats.TotalTopics)
	}
	if stats.TotalClients != 1 {
		t.Errorf("Expected 1 client, got %d", stats.TotalClients)
	}
	if stats.TotalMessages != 1 {
		t.Errorf("Expected 1 message, got %d", stats.TotalMessages)
	}
	if stats.TotalSubscriptions != 1 {
		t.Errorf("Expected 1 subscription, got %d", stats.TotalSubscriptions)
	}

	// Check topic stats
	topicStats, exists := stats.TopicStats["test-topic"]
	if !exists {
		t.Error("Expected topic stats to exist")
	} else {
		if topicStats.MessageCount != 1 {
			t.Errorf("Expected topic message count 1, got %d", topicStats.MessageCount)
		}
		if topicStats.SubscriberCount != 1 {
			t.Errorf("Expected topic subscriber count 1, got %d", topicStats.SubscriberCount)
		}
	}
}

func TestHubGetHealth(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := NewHub(cfg)

	health := hub.GetHealth()

	if health.Topics != 0 {
		t.Errorf("Expected 0 topics in health, got %d", health.Topics)
	}

	if health.Subscribers != 0 {
		t.Errorf("Expected 0 subscribers in health, got %d", health.Subscribers)
	}

	if health.UptimeSeconds < 0 {
		t.Errorf("Expected non-negative uptime, got %d", health.UptimeSeconds)
	}

	// Add some content
	hub.CreateTopic("test-topic")
	client := &models.ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}
	hub.RegisterClient(client)
	hub.Subscribe("client1", "test-topic", 0)

	health = hub.GetHealth()

	if health.Topics != 1 {
		t.Errorf("Expected 1 topic in health, got %d", health.Topics)
	}

	if health.Subscribers != 1 {
		t.Errorf("Expected 1 subscriber in health, got %d", health.Subscribers)
	}
}

func TestHubConcurrentOperations(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.MaxTopics = 100
	cfg.MaxSubscribersPerTopic = 100
	hub := NewHub(cfg)

	var wg sync.WaitGroup
	numWorkers := 10
	numOperations := 50

	// Concurrent topic creation
	wg.Add(numWorkers)
	for i := 0; i < numWorkers; i++ {
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				topicName := string(rune('A'+workerID)) + string(rune('0'+j%10))
				hub.CreateTopic(topicName) // Some will fail due to duplicates - that's expected
			}
		}(i)
	}
	wg.Wait()

	// Concurrent client registration and subscription
	wg.Add(numWorkers)
	for i := 0; i < numWorkers; i++ {
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				clientID := string(rune('A'+workerID)) + string(rune('0'+j%10))
				client := &models.ClientConnection{
					ID:            clientID,
					Subscriptions: make(map[string]*models.Subscription),
					Send:          make(chan models.ServerMessage, 256),
					Active:        true,
					ConnectedAt:   time.Now(),
					LastActivity:  time.Now(),
				}

				hub.RegisterClient(client)

				// Try to subscribe to some topics
				topicName := string(rune('A'+(workerID+j)%10)) + "0"
				hub.Subscribe(clientID, topicName, 0) // Some will fail - that's expected
			}
		}(i)
	}
	wg.Wait()

	// Concurrent publishing
	wg.Add(numWorkers)
	for i := 0; i < numWorkers; i++ {
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				msg := models.PublishMessage{
					ID:      string(rune('A'+workerID)) + string(rune('0'+j%10)),
					Payload: "Concurrent message",
				}

				topicName := string(rune('A'+(workerID+j)%10)) + "0"
				hub.Publish(topicName, msg) // Some will fail if topic doesn't exist
			}
		}(i)
	}
	wg.Wait()

	// Verify final state is consistent
	stats := hub.GetStats()
	if stats.TotalTopics < 0 || stats.TotalClients < 0 || stats.TotalMessages < 0 {
		t.Error("Stats should not be negative after concurrent operations")
	}

	// The exact numbers will vary due to race conditions and failures, but should be reasonable
	if stats.TotalTopics > cfg.MaxTopics {
		t.Errorf("Total topics (%d) should not exceed max topics (%d)", stats.TotalTopics, cfg.MaxTopics)
	}
}

func TestHubStartStop(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnableHeartbeat = false // Disable heartbeat for cleaner test
	hub := NewHub(cfg)

	// Test start
	hub.Start()

	// Add some clients
	clients := make([]*models.ClientConnection, 3)
	for i := 0; i < 3; i++ {
		clients[i] = &models.ClientConnection{
			ID:            string(rune('A' + i)),
			Subscriptions: make(map[string]*models.Subscription),
			Send:          make(chan models.ServerMessage, 256),
			Active:        true,
			ConnectedAt:   time.Now(),
			LastActivity:  time.Now(),
		}
		hub.RegisterClient(clients[i])
	}

	// Verify clients are active
	stats := hub.GetStats()
	if stats.TotalClients != 3 {
		t.Errorf("Expected 3 clients before stop, got %d", stats.TotalClients)
	}

	// Test stop
	stopComplete := make(chan bool, 1)
	go func() {
		hub.Stop()
		stopComplete <- true
	}()

	// Should complete within reasonable time
	select {
	case <-stopComplete:
		// Success
	case <-time.After(5 * time.Second):
		t.Error("Hub stop did not complete within timeout")
	}

	// Verify clients are disconnected
	for i, client := range clients {
		if client.IsActive() {
			t.Errorf("Client %d should be inactive after hub stop", i)
		}
	}
}

func TestHubMaxSubscribersLimit(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.MaxSubscribersPerTopic = 2 // Small limit for testing
	hub := NewHub(cfg)

	// Create topic
	hub.CreateTopic("test-topic")

	// Create clients and subscribe up to limit
	for i := 0; i < cfg.MaxSubscribersPerTopic; i++ {
		client := &models.ClientConnection{
			ID:            string(rune('A' + i)),
			Subscriptions: make(map[string]*models.Subscription),
			Send:          make(chan models.ServerMessage, 256),
			Active:        true,
			ConnectedAt:   time.Now(),
			LastActivity:  time.Now(),
		}
		hub.RegisterClient(client)

		_, err := hub.Subscribe(string(rune('A'+i)), "test-topic", 0)
		if err != nil {
			t.Errorf("Expected no error subscribing client %d, got: %v", i, err)
		}
	}

	// Try to exceed limit
	extraClient := &models.ClientConnection{
		ID:            "ExtraClient",
		Subscriptions: make(map[string]*models.Subscription),
		Send:          make(chan models.ServerMessage, 256),
		Active:        true,
		ConnectedAt:   time.Now(),
		LastActivity:  time.Now(),
	}
	hub.RegisterClient(extraClient)

	_, err := hub.Subscribe("ExtraClient", "test-topic", 0)
	if err == nil {
		t.Error("Expected error when exceeding max subscribers limit")
	}

	hubErr, ok := err.(*HubError)
	if !ok {
		t.Error("Expected HubError for max subscribers reached")
	} else if hubErr.Code != ErrMaxSubscribersReached {
		t.Errorf("Expected error code %s, got %s", ErrMaxSubscribersReached, hubErr.Code)
	}
}
