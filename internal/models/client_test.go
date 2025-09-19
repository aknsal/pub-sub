package models

import (
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestNewClientConnection(t *testing.T) {
	// Create a mock HTTP request
	req, _ := http.NewRequest("GET", "/ws", nil)

	// Create mock websocket connection (nil for testing - we won't use it)
	var conn *websocket.Conn

	client := NewClientConnection("test-client", conn, req)

	if client.ID != "test-client" {
		t.Errorf("Expected client ID 'test-client', got %s", client.ID)
	}

	if client.Conn != conn {
		t.Error("Expected connection to match")
	}

	if client.Request != req {
		t.Error("Expected request to match")
	}

	if !client.Active {
		t.Error("Expected client to be active initially")
	}

	if len(client.Subscriptions) != 0 {
		t.Errorf("Expected empty subscriptions map, got %d", len(client.Subscriptions))
	}

	if cap(client.Send) != 256 {
		t.Errorf("Expected Send channel capacity 256, got %d", cap(client.Send))
	}

	// Check timestamps are recent
	now := time.Now()
	if client.ConnectedAt.After(now) {
		t.Error("ConnectedAt timestamp is in the future")
	}

	if client.LastActivity.After(now) {
		t.Error("LastActivity timestamp is in the future")
	}
}

func TestClientAddRemoveSubscription(t *testing.T) {
	client := NewClientConnection("test-client", nil, nil)

	// Create a mock subscription
	subscription := &Subscription{
		ClientID:  "test-client",
		Topic:     "test-topic",
		Active:    true,
		CreatedAt: time.Now(),
		Queue:     make(chan StoredMessage, 10),
	}

	// Test adding subscription
	initialActivity := client.LastActivity
	time.Sleep(1 * time.Millisecond) // Ensure time difference

	client.AddSubscription(subscription)

	if !client.LastActivity.After(initialActivity) {
		t.Error("LastActivity should be updated when adding subscription")
	}

	if !client.IsSubscribedTo("test-topic") {
		t.Error("Client should be subscribed to test-topic")
	}

	subscriptions := client.GetSubscriptions()
	if len(subscriptions) != 1 {
		t.Errorf("Expected 1 subscription, got %d", len(subscriptions))
	}

	if subscriptions["test-topic"] != subscription {
		t.Error("Subscription not properly stored")
	}

	if client.GetSubscriptionCount() != 1 {
		t.Errorf("Expected subscription count 1, got %d", client.GetSubscriptionCount())
	}

	// Test removing subscription
	lastActivity := client.LastActivity
	time.Sleep(1 * time.Millisecond)

	client.RemoveSubscription("test-topic")

	if !client.LastActivity.After(lastActivity) {
		t.Error("LastActivity should be updated when removing subscription")
	}

	if client.IsSubscribedTo("test-topic") {
		t.Error("Client should not be subscribed to test-topic after removal")
	}

	if client.GetSubscriptionCount() != 0 {
		t.Errorf("Expected subscription count 0, got %d", client.GetSubscriptionCount())
	}
}

func TestClientSendMessage(t *testing.T) {
	client := NewClientConnection("test-client", nil, nil)

	message := ServerMessage{
		Type:      TypeEvent,
		Topic:     "test-topic",
		Timestamp: time.Now(),
	}

	// Test sending message to active client
	success := client.SendMessage(message)
	if !success {
		t.Error("Expected message send to succeed for active client")
	}

	// Verify message is in channel
	select {
	case receivedMsg := <-client.Send:
		if receivedMsg.Type != TypeEvent {
			t.Errorf("Expected message type %s, got %s", TypeEvent, receivedMsg.Type)
		}
		if receivedMsg.Topic != "test-topic" {
			t.Errorf("Expected topic 'test-topic', got %s", receivedMsg.Topic)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("Message not received in Send channel")
	}

	// Test sending message to inactive client
	client.Close()
	success2 := client.SendMessage(message)
	if success2 {
		t.Error("Expected message send to fail for inactive client")
	}
}

func TestClientSendMessageFullChannel(t *testing.T) {
	client := NewClientConnection("test-client", nil, nil)

	// Fill up the send channel (capacity is 256)
	message := ServerMessage{
		Type:      TypeEvent,
		Topic:     "test-topic",
		Timestamp: time.Now(),
	}

	// Fill the channel
	for i := 0; i < 256; i++ {
		success := client.SendMessage(message)
		if !success {
			t.Errorf("Expected message %d to succeed", i)
		}
	}

	// Next message should fail (channel full)
	success := client.SendMessage(message)
	if success {
		t.Error("Expected message send to fail when channel is full")
	}
}

func TestClientUpdateActivity(t *testing.T) {
	client := NewClientConnection("test-client", nil, nil)

	initialActivity := client.LastActivity
	time.Sleep(1 * time.Millisecond)

	client.UpdateActivity()

	if !client.LastActivity.After(initialActivity) {
		t.Error("LastActivity should be updated")
	}
}

func TestClientIsActive(t *testing.T) {
	client := NewClientConnection("test-client", nil, nil)

	if !client.IsActive() {
		t.Error("Client should be active initially")
	}

	client.Close()

	if client.IsActive() {
		t.Error("Client should not be active after closing")
	}
}

func TestClientClose(t *testing.T) {
	client := NewClientConnection("test-client", nil, nil)

	// Add a subscription
	subscription := &Subscription{
		ClientID:  "test-client",
		Topic:     "test-topic",
		Active:    true,
		CreatedAt: time.Now(),
		Queue:     make(chan StoredMessage, 10),
	}
	client.AddSubscription(subscription)

	// Verify initial state
	if !client.IsActive() {
		t.Error("Client should be active before closing")
	}

	if !subscription.Active {
		t.Error("Subscription should be active before client close")
	}

	// Close the client
	client.Close()

	// Verify client is inactive
	if client.IsActive() {
		t.Error("Client should be inactive after closing")
	}

	// Verify subscription is inactive
	subscription.mu.RLock()
	subscriptionActive := subscription.Active
	subscription.mu.RUnlock()

	if subscriptionActive {
		t.Error("Subscription should be inactive after client close")
	}

	// Verify Send channel is closed
	select {
	case _, ok := <-client.Send:
		if ok {
			t.Error("Send channel should be closed")
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("Should be able to receive from closed channel immediately")
	}

	// Test closing already closed client (should not panic)
	client.Close() // Should be safe to call multiple times
}

func TestClientConcurrentOperations(t *testing.T) {
	client := NewClientConnection("test-client", nil, nil)

	// Test concurrent subscription operations
	done := make(chan bool, 2)

	// Goroutine 1: Add subscriptions
	go func() {
		for i := 0; i < 100; i++ {
			subscription := &Subscription{
				ClientID:  "test-client",
				Topic:     string(rune('A' + (i % 26))),
				Active:    true,
				CreatedAt: time.Now(),
				Queue:     make(chan StoredMessage, 10),
			}
			client.AddSubscription(subscription)
		}
		done <- true
	}()

	// Goroutine 2: Send messages
	go func() {
		for i := 0; i < 100; i++ {
			message := ServerMessage{
				Type:      TypeEvent,
				Topic:     "test-topic",
				Timestamp: time.Now(),
			}
			client.SendMessage(message)
		}
		done <- true
	}()

	// Wait for both goroutines
	<-done
	<-done

	// Verify client state
	if !client.IsActive() {
		t.Error("Client should still be active")
	}

	// Should have some subscriptions (exact count depends on timing)
	if client.GetSubscriptionCount() == 0 {
		t.Error("Expected some subscriptions to be added")
	}
}

func TestClientGetSubscriptions(t *testing.T) {
	client := NewClientConnection("test-client", nil, nil)

	// Add multiple subscriptions
	topics := []string{"topic1", "topic2", "topic3"}
	for _, topic := range topics {
		subscription := &Subscription{
			ClientID:  "test-client",
			Topic:     topic,
			Active:    true,
			CreatedAt: time.Now(),
			Queue:     make(chan StoredMessage, 10),
		}
		client.AddSubscription(subscription)
	}

	subscriptions := client.GetSubscriptions()

	if len(subscriptions) != 3 {
		t.Errorf("Expected 3 subscriptions, got %d", len(subscriptions))
	}

	// Verify all topics are present
	for _, topic := range topics {
		if _, exists := subscriptions[topic]; !exists {
			t.Errorf("Expected subscription for topic %s", topic)
		}
	}

	// Verify it's a copy (modifying returned map shouldn't affect client)
	delete(subscriptions, "topic1")

	if !client.IsSubscribedTo("topic1") {
		t.Error("Client should still be subscribed to topic1 (GetSubscriptions should return copy)")
	}
}
