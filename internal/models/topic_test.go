package models

import (
	"sync"
	"testing"
	"time"
)

func TestNewTopic(t *testing.T) {
	topic := NewTopic("test-topic", 100)

	if topic.Name != "test-topic" {
		t.Errorf("Expected topic name 'test-topic', got %s", topic.Name)
	}

	if topic.maxMessages != 100 {
		t.Errorf("Expected maxMessages 100, got %d", topic.maxMessages)
	}

	if topic.GetSubscriberCount() != 0 {
		t.Errorf("Expected 0 subscribers, got %d", topic.GetSubscriberCount())
	}

	if len(topic.messages) != 0 {
		t.Errorf("Expected empty messages slice, got %d messages", len(topic.messages))
	}
}

func TestTopicAddRemoveSubscriber(t *testing.T) {
	topic := NewTopic("test-topic", 100)

	// Create a mock client connection
	client := &ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*Subscription),
		Active:        true,
	}

	// Test adding subscriber
	subscription := topic.AddSubscriber("client1", client, 10)

	if subscription.ClientID != "client1" {
		t.Errorf("Expected client ID 'client1', got %s", subscription.ClientID)
	}

	if subscription.Topic != "test-topic" {
		t.Errorf("Expected topic 'test-topic', got %s", subscription.Topic)
	}

	if !subscription.Active {
		t.Error("Expected subscription to be active")
	}

	if topic.GetSubscriberCount() != 1 {
		t.Errorf("Expected 1 subscriber, got %d", topic.GetSubscriberCount())
	}

	// Test adding same subscriber again (should update existing)
	subscription2 := topic.AddSubscriber("client1", client, 10)

	if subscription2 != subscription {
		t.Error("Expected same subscription object when adding existing subscriber")
	}

	if topic.GetSubscriberCount() != 1 {
		t.Errorf("Expected 1 subscriber after re-adding, got %d", topic.GetSubscriberCount())
	}

	// Test removing subscriber
	removed := topic.RemoveSubscriber("client1")

	if !removed {
		t.Error("Expected RemoveSubscriber to return true")
	}

	if topic.GetSubscriberCount() != 0 {
		t.Errorf("Expected 0 subscribers after removal, got %d", topic.GetSubscriberCount())
	}

	// Test removing non-existent subscriber
	removed2 := topic.RemoveSubscriber("nonexistent")

	if removed2 {
		t.Error("Expected RemoveSubscriber to return false for non-existent subscriber")
	}
}

func TestTopicPublishMessage(t *testing.T) {
	topic := NewTopic("test-topic", 3) // Small buffer for ring buffer test

	// Create mock client connection
	client := &ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*Subscription),
		Active:        true,
	}

	// Add subscriber
	subscription := topic.AddSubscriber("client1", client, 10)

	// Test publishing message
	msg := StoredMessage{
		ID:        "msg1",
		Topic:     "test-topic",
		Payload:   "Hello World",
		Timestamp: time.Now(),
	}

	slowConsumers := topic.PublishMessage(msg)

	if len(slowConsumers) != 0 {
		t.Errorf("Expected no slow consumers, got %d", len(slowConsumers))
	}

	// Check message was added to history
	stats := topic.GetStats()
	if stats.MessageCount != 1 {
		t.Errorf("Expected message count 1, got %d", stats.MessageCount)
	}

	// Check message was sent to subscriber queue
	select {
	case receivedMsg := <-subscription.Queue:
		if receivedMsg.ID != "msg1" {
			t.Errorf("Expected message ID 'msg1', got %s", receivedMsg.ID)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("Expected message in subscriber queue")
	}

	// Test ring buffer behavior
	for i := 2; i <= 5; i++ {
		msg := StoredMessage{
			ID:        string(rune('0' + i)),
			Topic:     "test-topic",
			Payload:   "Message " + string(rune('0'+i)),
			Timestamp: time.Now(),
		}
		topic.PublishMessage(msg)
		// Drain the subscription queue to prevent blocking
		select {
		case <-subscription.Queue:
		default:
		}
	}

	// Should only have last 3 messages due to ring buffer
	if len(topic.messages) != 3 {
		t.Errorf("Expected 3 messages in ring buffer, got %d", len(topic.messages))
	}

	// Check the messages are the latest ones
	if topic.messages[0].ID != "3" || topic.messages[2].ID != "5" {
		t.Error("Ring buffer not working correctly")
	}
}

func TestTopicSlowConsumer(t *testing.T) {
	topic := NewTopic("test-topic", 100)

	// Create mock client connection
	client := &ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*Subscription),
		Active:        true,
	}

	// Add subscriber with small queue
	subscription := topic.AddSubscriber("client1", client, 2)

	// Fill up the queue
	msg1 := StoredMessage{ID: "msg1", Topic: "test-topic", Payload: "Message 1", Timestamp: time.Now()}
	msg2 := StoredMessage{ID: "msg2", Topic: "test-topic", Payload: "Message 2", Timestamp: time.Now()}
	msg3 := StoredMessage{ID: "msg3", Topic: "test-topic", Payload: "Message 3", Timestamp: time.Now()}

	// First two should succeed
	slowConsumers := topic.PublishMessage(msg1)
	if len(slowConsumers) != 0 {
		t.Errorf("Expected no slow consumers for first message, got %d", len(slowConsumers))
	}

	slowConsumers = topic.PublishMessage(msg2)
	if len(slowConsumers) != 0 {
		t.Errorf("Expected no slow consumers for second message, got %d", len(slowConsumers))
	}

	// Third should cause slow consumer
	slowConsumers = topic.PublishMessage(msg3)
	if len(slowConsumers) != 1 {
		t.Errorf("Expected 1 slow consumer, got %d", len(slowConsumers))
	}

	if slowConsumers[0] != "client1" {
		t.Errorf("Expected slow consumer 'client1', got %s", slowConsumers[0])
	}

	// Verify queue is full
	if len(subscription.Queue) != 2 {
		t.Errorf("Expected queue length 2, got %d", len(subscription.Queue))
	}
}

func TestTopicGetLastNMessages(t *testing.T) {
	topic := NewTopic("test-topic", 100)

	// Add some messages
	for i := 1; i <= 5; i++ {
		msg := StoredMessage{
			ID:        string(rune('0' + i)),
			Topic:     "test-topic",
			Payload:   "Message " + string(rune('0'+i)),
			Timestamp: time.Now(),
		}
		topic.PublishMessage(msg)
	}

	// Test getting last 3 messages
	lastMessages := topic.GetLastNMessages(3)

	if len(lastMessages) != 3 {
		t.Errorf("Expected 3 messages, got %d", len(lastMessages))
	}

	// Should be messages 3, 4, 5
	if lastMessages[0].ID != "3" || lastMessages[2].ID != "5" {
		t.Error("GetLastNMessages not returning correct messages")
	}

	// Test getting more messages than available
	allMessages := topic.GetLastNMessages(10)

	if len(allMessages) != 5 {
		t.Errorf("Expected 5 messages when requesting more than available, got %d", len(allMessages))
	}

	// Test getting 0 messages
	noMessages := topic.GetLastNMessages(0)

	if noMessages != nil {
		t.Error("Expected nil for 0 messages request")
	}

	// Test negative number
	negativeMessages := topic.GetLastNMessages(-1)

	if negativeMessages != nil {
		t.Error("Expected nil for negative messages request")
	}
}

func TestTopicConcurrency(t *testing.T) {
	topic := NewTopic("test-topic", 1000)

	// Create multiple subscribers
	numSubscribers := 10
	numMessages := 100

	var wg sync.WaitGroup

	// Add subscribers concurrently
	for i := 0; i < numSubscribers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			client := &ClientConnection{
				ID:            string(rune('A' + id)),
				Subscriptions: make(map[string]*Subscription),
				Active:        true,
			}
			topic.AddSubscriber(string(rune('A'+id)), client, 100)
		}(i)
	}

	// Publish messages concurrently
	for i := 0; i < numMessages; i++ {
		wg.Add(1)
		go func(msgNum int) {
			defer wg.Done()
			msg := StoredMessage{
				ID:        string(rune('0' + msgNum%10)),
				Topic:     "test-topic",
				Payload:   "Message",
				Timestamp: time.Now(),
			}
			topic.PublishMessage(msg)
		}(i)
	}

	wg.Wait()

	// Verify final state
	if topic.GetSubscriberCount() != numSubscribers {
		t.Errorf("Expected %d subscribers, got %d", numSubscribers, topic.GetSubscriberCount())
	}

	stats := topic.GetStats()
	if stats.MessageCount != int64(numMessages) {
		t.Errorf("Expected %d messages, got %d", numMessages, stats.MessageCount)
	}
}

func TestTopicStats(t *testing.T) {
	topic := NewTopic("test-topic", 100)

	initialStats := topic.GetStats()
	if initialStats.MessageCount != 0 {
		t.Errorf("Expected 0 initial messages, got %d", initialStats.MessageCount)
	}

	if initialStats.SubscriberCount != 0 {
		t.Errorf("Expected 0 initial subscribers, got %d", initialStats.SubscriberCount)
	}

	// Add subscriber and publish message
	client := &ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*Subscription),
		Active:        true,
	}

	topic.AddSubscriber("client1", client, 10)

	msg := StoredMessage{
		ID:        "msg1",
		Topic:     "test-topic",
		Payload:   "Hello",
		Timestamp: time.Now(),
	}

	topic.PublishMessage(msg)

	updatedStats := topic.GetStats()
	if updatedStats.MessageCount != 1 {
		t.Errorf("Expected 1 message, got %d", updatedStats.MessageCount)
	}

	if updatedStats.SubscriberCount != 1 {
		t.Errorf("Expected 1 subscriber, got %d", updatedStats.SubscriberCount)
	}
}

func TestTopicHasSubscribers(t *testing.T) {
	topic := NewTopic("test-topic", 100)

	// Initially should have no subscribers
	if topic.HasSubscribers() {
		t.Error("Expected no subscribers initially")
	}

	// Add subscriber
	client := &ClientConnection{
		ID:            "client1",
		Subscriptions: make(map[string]*Subscription),
		Active:        true,
	}

	topic.AddSubscriber("client1", client, 10)

	if !topic.HasSubscribers() {
		t.Error("Expected to have subscribers after adding one")
	}

	// Remove subscriber
	topic.RemoveSubscriber("client1")

	if topic.HasSubscribers() {
		t.Error("Expected no subscribers after removing all")
	}
}
