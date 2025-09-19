package handlers

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/plivo/pub-sub-system/internal/config"
	"github.com/plivo/pub-sub-system/internal/pubsub"
)

func TestNewRestHandler(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)

	handler := NewRestHandler(cfg, hub)

	if handler.config != cfg {
		t.Error("Expected handler config to match provided config")
	}

	if handler.hub != hub {
		t.Error("Expected handler hub to match provided hub")
	}
}

func TestCreateTopic(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.MaxTopics = 2 // Limit for testing
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	tests := []struct {
		name         string
		requestBody  interface{}
		expectedCode int
		expectTopic  string
	}{
		{
			name: "valid topic creation",
			requestBody: CreateTopicRequest{
				Name: "test-topic",
			},
			expectedCode: http.StatusCreated,
			expectTopic:  "test-topic",
		},
		{
			name:         "empty request body",
			requestBody:  CreateTopicRequest{Name: ""},
			expectedCode: http.StatusBadRequest,
		},
		{
			name:         "invalid JSON",
			requestBody:  "invalid json",
			expectedCode: http.StatusBadRequest,
		},
		{
			name: "invalid topic name with special characters",
			requestBody: CreateTopicRequest{
				Name: "test@topic!",
			},
			expectedCode: http.StatusBadRequest,
		},
		{
			name: "topic name too long",
			requestBody: CreateTopicRequest{
				Name: strings.Repeat("a", 256), // Longer than 255 characters
			},
			expectedCode: http.StatusBadRequest,
		},
		{
			name: "duplicate topic",
			requestBody: CreateTopicRequest{
				Name: "test-topic", // Same as first test
			},
			expectedCode: http.StatusConflict,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var body []byte
			var err error

			if str, ok := tt.requestBody.(string); ok {
				body = []byte(str)
			} else {
				body, err = json.Marshal(tt.requestBody)
				if err != nil {
					t.Fatalf("Failed to marshal request body: %v", err)
				}
			}

			req := httptest.NewRequest(http.MethodPost, "/topics", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")

			rr := httptest.NewRecorder()
			handler.createTopic(rr, req)

			if rr.Code != tt.expectedCode {
				t.Errorf("Expected status code %d, got %d", tt.expectedCode, rr.Code)
			}

			if tt.expectedCode == http.StatusCreated {
				var response CreateTopicResponse
				err := json.Unmarshal(rr.Body.Bytes(), &response)
				if err != nil {
					t.Fatalf("Failed to unmarshal response: %v", err)
				}

				if response.Status != "created" {
					t.Errorf("Expected status 'created', got %s", response.Status)
				}

				if response.Topic != tt.expectTopic {
					t.Errorf("Expected topic %s, got %s", tt.expectTopic, response.Topic)
				}

				// Verify topic was actually created
				topics := hub.GetTopics()
				found := false
				for _, topic := range topics {
					if topic.Name == tt.expectTopic {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("Topic %s was not created in hub", tt.expectTopic)
				}
			} else {
				// Should have error response
				var errorResp ErrorResponse
				err := json.Unmarshal(rr.Body.Bytes(), &errorResp)
				if err != nil {
					t.Fatalf("Failed to unmarshal error response: %v", err)
				}

				if errorResp.Error == "" {
					t.Error("Expected error field in error response")
				}

				if errorResp.Message == "" {
					t.Error("Expected message field in error response")
				}
			}
		})
	}
}

func TestCreateTopicMaxLimit(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.MaxTopics = 1 // Only allow 1 topic
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	// Create first topic (should succeed)
	req1 := CreateTopicRequest{Name: "topic1"}
	body1, _ := json.Marshal(req1)

	request1 := httptest.NewRequest(http.MethodPost, "/topics", bytes.NewReader(body1))
	request1.Header.Set("Content-Type", "application/json")

	rr1 := httptest.NewRecorder()
	handler.createTopic(rr1, request1)

	if rr1.Code != http.StatusCreated {
		t.Errorf("Expected first topic to be created, got status %d", rr1.Code)
	}

	// Try to create second topic (should fail)
	req2 := CreateTopicRequest{Name: "topic2"}
	body2, _ := json.Marshal(req2)

	request2 := httptest.NewRequest(http.MethodPost, "/topics", bytes.NewReader(body2))
	request2.Header.Set("Content-Type", "application/json")

	rr2 := httptest.NewRecorder()
	handler.createTopic(rr2, request2)

	if rr2.Code != http.StatusTooManyRequests {
		t.Errorf("Expected status %d for max topics reached, got %d", http.StatusTooManyRequests, rr2.Code)
	}
}

func TestDeleteTopic(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	// Create topic first
	hub.CreateTopic("test-topic")

	tests := []struct {
		name         string
		topicName    string
		expectedCode int
	}{
		{
			name:         "valid topic deletion",
			topicName:    "test-topic",
			expectedCode: http.StatusOK,
		},
		{
			name:         "nonexistent topic",
			topicName:    "nonexistent",
			expectedCode: http.StatusNotFound,
		},
		{
			name:         "empty topic name",
			topicName:    "",
			expectedCode: http.StatusBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := "/topics/" + tt.topicName
			req := httptest.NewRequest(http.MethodDelete, url, nil)

			rr := httptest.NewRecorder()
			handler.deleteTopic(rr, req, tt.topicName)

			if rr.Code != tt.expectedCode {
				t.Errorf("Expected status code %d, got %d", tt.expectedCode, rr.Code)
			}

			if tt.expectedCode == http.StatusOK {
				var response DeleteTopicResponse
				err := json.Unmarshal(rr.Body.Bytes(), &response)
				if err != nil {
					t.Fatalf("Failed to unmarshal response: %v", err)
				}

				if response.Status != "deleted" {
					t.Errorf("Expected status 'deleted', got %s", response.Status)
				}

				if response.Topic != tt.topicName {
					t.Errorf("Expected topic %s, got %s", tt.topicName, response.Topic)
				}
			}
		})
	}
}

func TestListTopics(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	// Initially no topics
	req := httptest.NewRequest(http.MethodGet, "/topics", nil)
	rr := httptest.NewRecorder()

	handler.listTopics(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("Expected status code %d, got %d", http.StatusOK, rr.Code)
	}

	var response ListTopicsResponse
	err := json.Unmarshal(rr.Body.Bytes(), &response)
	if err != nil {
		t.Fatalf("Failed to unmarshal response: %v", err)
	}

	if len(response.Topics) != 0 {
		t.Errorf("Expected 0 topics, got %d", len(response.Topics))
	}

	// Add some topics
	hub.CreateTopic("topic1")
	hub.CreateTopic("topic2")
	hub.CreateTopic("topic3")

	req2 := httptest.NewRequest(http.MethodGet, "/topics", nil)
	rr2 := httptest.NewRecorder()

	handler.listTopics(rr2, req2)

	if rr2.Code != http.StatusOK {
		t.Errorf("Expected status code %d, got %d", http.StatusOK, rr2.Code)
	}

	var response2 ListTopicsResponse
	err = json.Unmarshal(rr2.Body.Bytes(), &response2)
	if err != nil {
		t.Fatalf("Failed to unmarshal response: %v", err)
	}

	if len(response2.Topics) != 3 {
		t.Errorf("Expected 3 topics, got %d", len(response2.Topics))
	}

	// Verify topic names
	expectedTopics := map[string]bool{"topic1": true, "topic2": true, "topic3": true}
	for _, topic := range response2.Topics {
		if !expectedTopics[topic.Name] {
			t.Errorf("Unexpected topic name: %s", topic.Name)
		}
		delete(expectedTopics, topic.Name)
	}

	if len(expectedTopics) != 0 {
		t.Errorf("Missing topics: %v", expectedTopics)
	}
}

func TestHandleHealth(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	tests := []struct {
		name         string
		method       string
		expectedCode int
	}{
		{
			name:         "valid GET request",
			method:       http.MethodGet,
			expectedCode: http.StatusOK,
		},
		{
			name:         "invalid POST request",
			method:       http.MethodPost,
			expectedCode: http.StatusMethodNotAllowed,
		},
		{
			name:         "invalid PUT request",
			method:       http.MethodPut,
			expectedCode: http.StatusMethodNotAllowed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, "/health", nil)
			rr := httptest.NewRecorder()

			handler.handleHealth(rr, req)

			if rr.Code != tt.expectedCode {
				t.Errorf("Expected status code %d, got %d", tt.expectedCode, rr.Code)
			}

			if tt.expectedCode == http.StatusOK {
				var health pubsub.HealthInfo
				err := json.Unmarshal(rr.Body.Bytes(), &health)
				if err != nil {
					t.Fatalf("Failed to unmarshal health response: %v", err)
				}

				if health.UptimeSeconds < 0 {
					t.Errorf("Expected non-negative uptime, got %d", health.UptimeSeconds)
				}

				if health.Topics != 0 {
					t.Errorf("Expected 0 topics, got %d", health.Topics)
				}

				if health.Subscribers != 0 {
					t.Errorf("Expected 0 subscribers, got %d", health.Subscribers)
				}
			}
		})
	}
}

func TestHandleStats(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	tests := []struct {
		name         string
		method       string
		expectedCode int
	}{
		{
			name:         "valid GET request",
			method:       http.MethodGet,
			expectedCode: http.StatusOK,
		},
		{
			name:         "invalid POST request",
			method:       http.MethodPost,
			expectedCode: http.StatusMethodNotAllowed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, "/stats", nil)
			rr := httptest.NewRecorder()

			handler.handleStats(rr, req)

			if rr.Code != tt.expectedCode {
				t.Errorf("Expected status code %d, got %d", tt.expectedCode, rr.Code)
			}

			if tt.expectedCode == http.StatusOK {
				var stats pubsub.SystemStats
				err := json.Unmarshal(rr.Body.Bytes(), &stats)
				if err != nil {
					t.Fatalf("Failed to unmarshal stats response: %v", err)
				}

				if stats.TotalMessages < 0 {
					t.Errorf("Expected non-negative message count, got %d", stats.TotalMessages)
				}

				if stats.TotalTopics < 0 {
					t.Errorf("Expected non-negative topic count, got %d", stats.TotalTopics)
				}

				if stats.TotalClients < 0 {
					t.Errorf("Expected non-negative client count, got %d", stats.TotalClients)
				}
			}
		})
	}
}

func TestHandleTopicsRouting(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	tests := []struct {
		name         string
		method       string
		url          string
		expectedCode int
	}{
		{
			name:         "POST /topics",
			method:       http.MethodPost,
			url:          "/topics",
			expectedCode: http.StatusBadRequest, // Will fail due to empty body, but route works
		},
		{
			name:         "GET /topics",
			method:       http.MethodGet,
			url:          "/topics",
			expectedCode: http.StatusOK,
		},
		{
			name:         "DELETE /topics/test-topic",
			method:       http.MethodDelete,
			url:          "/topics/test-topic",
			expectedCode: http.StatusNotFound, // Topic doesn't exist, but route works
		},
		{
			name:         "DELETE /topics/ (empty topic name)",
			method:       http.MethodDelete,
			url:          "/topics/",
			expectedCode: http.StatusBadRequest,
		},
		{
			name:         "PUT /topics (unsupported method)",
			method:       http.MethodPut,
			url:          "/topics",
			expectedCode: http.StatusMethodNotAllowed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.url, nil)
			rr := httptest.NewRecorder()

			handler.handleTopics(rr, req)

			if rr.Code != tt.expectedCode {
				t.Errorf("Expected status code %d, got %d", tt.expectedCode, rr.Code)
			}
		})
	}
}

func TestAuthMiddleware(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnableAuthentication = true
	cfg.APIKey = "test-api-key-123"
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	// Create a test handler that will be wrapped
	testHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("authorized"))
	})

	authHandler := handler.authMiddleware(testHandler)

	tests := []struct {
		name         string
		apiKey       string
		keyLocation  string // "header" or "query"
		expectedCode int
		expectedBody string
	}{
		{
			name:         "valid API key in header",
			apiKey:       "test-api-key-123",
			keyLocation:  "header",
			expectedCode: http.StatusOK,
			expectedBody: "authorized",
		},
		{
			name:         "valid API key in query",
			apiKey:       "test-api-key-123",
			keyLocation:  "query",
			expectedCode: http.StatusOK,
			expectedBody: "authorized",
		},
		{
			name:         "invalid API key",
			apiKey:       "wrong-key",
			keyLocation:  "header",
			expectedCode: http.StatusUnauthorized,
		},
		{
			name:         "missing API key",
			apiKey:       "",
			keyLocation:  "header",
			expectedCode: http.StatusUnauthorized,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var req *http.Request

			if tt.keyLocation == "query" {
				req = httptest.NewRequest(http.MethodGet, "/test?api_key="+tt.apiKey, nil)
			} else {
				req = httptest.NewRequest(http.MethodGet, "/test", nil)
				if tt.apiKey != "" {
					req.Header.Set("X-API-Key", tt.apiKey)
				}
			}

			rr := httptest.NewRecorder()
			authHandler.ServeHTTP(rr, req)

			if rr.Code != tt.expectedCode {
				t.Errorf("Expected status code %d, got %d", tt.expectedCode, rr.Code)
			}

			if tt.expectedCode == http.StatusOK && rr.Body.String() != tt.expectedBody {
				t.Errorf("Expected body '%s', got '%s'", tt.expectedBody, rr.Body.String())
			}

			if tt.expectedCode == http.StatusUnauthorized {
				var errorResp ErrorResponse
				err := json.Unmarshal(rr.Body.Bytes(), &errorResp)
				if err != nil {
					t.Fatalf("Failed to unmarshal error response: %v", err)
				}

				if errorResp.Error != "Unauthorized" {
					t.Errorf("Expected error 'Unauthorized', got %s", errorResp.Error)
				}
			}
		})
	}
}

func TestSendError(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	rr := httptest.NewRecorder()
	handler.sendError(rr, http.StatusBadRequest, "Bad Request", "Invalid input")

	if rr.Code != http.StatusBadRequest {
		t.Errorf("Expected status code %d, got %d", http.StatusBadRequest, rr.Code)
	}

	contentType := rr.Header().Get("Content-Type")
	if contentType != "application/json" {
		t.Errorf("Expected Content-Type 'application/json', got %s", contentType)
	}

	var errorResp ErrorResponse
	err := json.Unmarshal(rr.Body.Bytes(), &errorResp)
	if err != nil {
		t.Fatalf("Failed to unmarshal error response: %v", err)
	}

	if errorResp.Error != "Bad Request" {
		t.Errorf("Expected error 'Bad Request', got %s", errorResp.Error)
	}

	if errorResp.Message != "Invalid input" {
		t.Errorf("Expected message 'Invalid input', got %s", errorResp.Message)
	}
}

func TestIsValidTopicName(t *testing.T) {
	validNames := []string{
		"test",
		"test-topic",
		"test_topic",
		"test.topic",
		"Test123",
		"UPPER_CASE",
		"mixed-Case_123.test",
		strings.Repeat("a", 255), // Max length
	}

	for _, name := range validNames {
		if !isValidTopicName(name) {
			t.Errorf("Expected topic name '%s' to be valid", name)
		}
	}

	invalidNames := []string{
		"",                       // Empty
		strings.Repeat("a", 256), // Too long
		"test@topic",             // Invalid character @
		"test topic",             // Space
		"test#topic",             // Invalid character #
		"test$topic",             // Invalid character $
		"test%topic",             // Invalid character %
		"test&topic",             // Invalid character &
		"test*topic",             // Invalid character *
		"test+topic",             // Invalid character +
		"test=topic",             // Invalid character =
		"test?topic",             // Invalid character ?
		"test/topic",             // Invalid character /
		"test\\topic",            // Invalid character \
		"test|topic",             // Invalid character |
		"test<topic",             // Invalid character <
		"test>topic",             // Invalid character >
		"test:topic",             // Invalid character :
		"test;topic",             // Invalid character ;
		"test\"topic",            // Invalid character "
		"test'topic",             // Invalid character '
		"test[topic",             // Invalid character [
		"test]topic",             // Invalid character ]
		"test{topic",             // Invalid character {
		"test}topic",             // Invalid character }
		"test(topic",             // Invalid character (
		"test)topic",             // Invalid character )
	}

	for _, name := range invalidNames {
		if isValidTopicName(name) {
			t.Errorf("Expected topic name '%s' to be invalid", name)
		}
	}
}

func TestSetupRoutes(t *testing.T) {
	cfg := config.DefaultConfig()
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	mux := http.NewServeMux()
	handler.SetupRoutes(mux)

	// Test that routes are set up correctly
	testRequests := []struct {
		path         string
		method       string
		expectStatus int
	}{
		{"/health", http.MethodGet, http.StatusOK},
		{"/stats", http.MethodGet, http.StatusOK},
		{"/topics", http.MethodGet, http.StatusOK},
	}

	for _, test := range testRequests {
		req := httptest.NewRequest(test.method, test.path, nil)
		rr := httptest.NewRecorder()

		mux.ServeHTTP(rr, req)

		if rr.Code != test.expectStatus {
			t.Errorf("Route %s %s: expected status %d, got %d", test.method, test.path, test.expectStatus, rr.Code)
		}
	}
}

func TestSetupRoutesWithAuth(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnableAuthentication = true
	cfg.APIKey = "test-key"
	hub := pubsub.NewHub(cfg)
	handler := NewRestHandler(cfg, hub)

	mux := http.NewServeMux()
	handler.SetupRoutes(mux)

	// Test authenticated endpoints require auth
	authRequests := []struct {
		path   string
		method string
	}{
		{"/topics", http.MethodGet},
		{"/stats", http.MethodGet},
	}

	for _, test := range authRequests {
		// Without auth - should fail
		req := httptest.NewRequest(test.method, test.path, nil)
		rr := httptest.NewRecorder()

		mux.ServeHTTP(rr, req)

		if rr.Code != http.StatusUnauthorized {
			t.Errorf("Route %s %s without auth: expected status %d, got %d", test.method, test.path, http.StatusUnauthorized, rr.Code)
		}

		// With auth - should succeed
		req2 := httptest.NewRequest(test.method, test.path, nil)
		req2.Header.Set("X-API-Key", "test-key")
		rr2 := httptest.NewRecorder()

		mux.ServeHTTP(rr2, req2)

		if rr2.Code == http.StatusUnauthorized {
			t.Errorf("Route %s %s with auth: should not be unauthorized", test.method, test.path)
		}
	}

	// Health endpoint should not require auth
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rr := httptest.NewRecorder()

	mux.ServeHTTP(rr, req)

	if rr.Code == http.StatusUnauthorized {
		t.Error("Health endpoint should not require authentication")
	}
}
