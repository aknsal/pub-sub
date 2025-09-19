package handlers

import (
	"encoding/json"
	"log"
	"net/http"
	"strings"

	"github.com/plivo/pub-sub-system/internal/config"
	"github.com/plivo/pub-sub-system/internal/pubsub"
)

// RestHandler handles HTTP REST API requests
type RestHandler struct {
	config *config.Config
	hub    *pubsub.Hub
}

// NewRestHandler creates a new REST API handler
func NewRestHandler(cfg *config.Config, hub *pubsub.Hub) *RestHandler {
	return &RestHandler{
		config: cfg,
		hub:    hub,
	}
}

// SetupRoutes sets up HTTP routes for the REST API
func (h *RestHandler) SetupRoutes(mux *http.ServeMux) {
	// Apply authentication middleware if enabled
	if h.config.EnableAuthentication {
		mux.Handle("/topics", h.authMiddleware(http.HandlerFunc(h.handleTopics)))
		mux.Handle("/topics/", h.authMiddleware(http.HandlerFunc(h.handleTopics)))
		mux.Handle("/health", http.HandlerFunc(h.handleHealth)) // Health endpoint is typically not authenticated
		mux.Handle("/stats", h.authMiddleware(http.HandlerFunc(h.handleStats)))
	} else {
		mux.HandleFunc("/topics", h.handleTopics)
		mux.HandleFunc("/topics/", h.handleTopics)
		mux.HandleFunc("/health", h.handleHealth)
		mux.HandleFunc("/stats", h.handleStats)
	}
}

// handleTopics handles topic management endpoints
func (h *RestHandler) handleTopics(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		h.createTopic(w, r)
	case http.MethodGet:
		if strings.HasPrefix(r.URL.Path, "/topics/") {
			// This could be extended for individual topic operations
			h.sendError(w, http.StatusNotFound, "Not Found", "Endpoint not implemented")
		} else {
			h.listTopics(w, r)
		}
	case http.MethodDelete:
		if strings.HasPrefix(r.URL.Path, "/topics/") {
			topicName := strings.TrimPrefix(r.URL.Path, "/topics/")
			if topicName == "" {
				h.sendError(w, http.StatusBadRequest, "Bad Request", "Topic name is required")
				return
			}
			h.deleteTopic(w, r, topicName)
		} else {
			h.sendError(w, http.StatusMethodNotAllowed, "Method Not Allowed", "DELETE requires topic name")
		}
	default:
		h.sendError(w, http.StatusMethodNotAllowed, "Method Not Allowed", "Method not supported")
	}
}

// createTopic handles POST /topics
func (h *RestHandler) createTopic(w http.ResponseWriter, r *http.Request) {
	var request CreateTopicRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		h.sendError(w, http.StatusBadRequest, "Bad Request", "Invalid JSON: "+err.Error())
		return
	}

	if request.Name == "" {
		h.sendError(w, http.StatusBadRequest, "Bad Request", "Topic name is required")
		return
	}

	// Validate topic name (basic validation)
	if !isValidTopicName(request.Name) {
		h.sendError(w, http.StatusBadRequest, "Bad Request", "Invalid topic name")
		return
	}

	err := h.hub.CreateTopic(request.Name)
	if err != nil {
		if hubErr, ok := err.(*pubsub.HubError); ok {
			switch hubErr.Code {
			case pubsub.ErrTopicAlreadyExists:
				h.sendError(w, http.StatusConflict, "Conflict", hubErr.Message)
			case pubsub.ErrMaxTopicsReached:
				h.sendError(w, http.StatusTooManyRequests, "Too Many Requests", hubErr.Message)
			default:
				h.sendError(w, http.StatusInternalServerError, "Internal Server Error", hubErr.Message)
			}
		} else {
			h.sendError(w, http.StatusInternalServerError, "Internal Server Error", err.Error())
		}
		return
	}

	response := CreateTopicResponse{
		Status: "created",
		Topic:  request.Name,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(response)
}

// deleteTopic handles DELETE /topics/{name}
func (h *RestHandler) deleteTopic(w http.ResponseWriter, r *http.Request, topicName string) {
	// Validate topic name
	if topicName == "" {
		h.sendError(w, http.StatusBadRequest, "Bad Request", "Topic name cannot be empty")
		return
	}

	err := h.hub.DeleteTopic(topicName)
	if err != nil {
		if hubErr, ok := err.(*pubsub.HubError); ok {
			switch hubErr.Code {
			case pubsub.ErrTopicNotFound:
				h.sendError(w, http.StatusNotFound, "Not Found", hubErr.Message)
			default:
				h.sendError(w, http.StatusInternalServerError, "Internal Server Error", hubErr.Message)
			}
		} else {
			h.sendError(w, http.StatusInternalServerError, "Internal Server Error", err.Error())
		}
		return
	}

	response := DeleteTopicResponse{
		Status: "deleted",
		Topic:  topicName,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

// listTopics handles GET /topics
func (h *RestHandler) listTopics(w http.ResponseWriter, r *http.Request) {
	topics := h.hub.GetTopics()

	response := ListTopicsResponse{
		Topics: topics,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

// handleHealth handles GET /health
func (h *RestHandler) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.sendError(w, http.StatusMethodNotAllowed, "Method Not Allowed", "Only GET method is supported")
		return
	}

	health := h.hub.GetHealth()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(health)
}

// handleStats handles GET /stats
func (h *RestHandler) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.sendError(w, http.StatusMethodNotAllowed, "Method Not Allowed", "Only GET method is supported")
		return
	}

	stats := h.hub.GetStats()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

// authMiddleware provides API key authentication
func (h *RestHandler) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiKey := r.Header.Get("X-API-Key")
		if apiKey == "" {
			apiKey = r.URL.Query().Get("api_key")
		}

		if apiKey != h.config.APIKey {
			h.sendError(w, http.StatusUnauthorized, "Unauthorized", "Invalid or missing API key")
			return
		}

		next.ServeHTTP(w, r)
	})
}

// sendError sends a JSON error response
func (h *RestHandler) sendError(w http.ResponseWriter, statusCode int, error, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)

	response := ErrorResponse{
		Error:   error,
		Message: message,
	}

	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Printf("Failed to encode error response: %v", err)
	}
}

// isValidTopicName validates topic name format
func isValidTopicName(name string) bool {
	if len(name) == 0 || len(name) > 255 {
		return false
	}

	// Topic name should not contain special characters
	for _, char := range name {
		if !((char >= 'a' && char <= 'z') ||
			(char >= 'A' && char <= 'Z') ||
			(char >= '0' && char <= '9') ||
			char == '_' || char == '-' || char == '.') {
			return false
		}
	}

	return true
}

// Request/Response types

type CreateTopicRequest struct {
	Name string `json:"name"`
}

type CreateTopicResponse struct {
	Status string `json:"status"`
	Topic  string `json:"topic"`
}

type DeleteTopicResponse struct {
	Status string `json:"status"`
	Topic  string `json:"topic"`
}

type ListTopicsResponse struct {
	Topics []pubsub.TopicInfo `json:"topics"`
}

type ErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}
