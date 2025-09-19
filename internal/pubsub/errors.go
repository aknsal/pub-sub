package pubsub

import "fmt"

// Error types
const (
	ErrTopicNotFound         = "TOPIC_NOT_FOUND"
	ErrTopicAlreadyExists    = "TOPIC_ALREADY_EXISTS"
	ErrClientNotFound        = "CLIENT_NOT_FOUND"
	ErrAlreadySubscribed     = "ALREADY_SUBSCRIBED"
	ErrNotSubscribed         = "NOT_SUBSCRIBED"
	ErrMaxTopicsReached      = "MAX_TOPICS_REACHED"
	ErrMaxSubscribersReached = "MAX_SUBSCRIBERS_REACHED"
	ErrSlowConsumer          = "SLOW_CONSUMER"
	ErrInternalError         = "INTERNAL_ERROR"
	ErrBadRequest            = "BAD_REQUEST"
	ErrUnauthorized          = "UNAUTHORIZED"
)

// HubError represents an error from the pub/sub hub
type HubError struct {
	Code    string
	Message string
}

// NewHubError creates a new hub error
func NewHubError(code, message string) *HubError {
	return &HubError{
		Code:    code,
		Message: message,
	}
}

// Error implements the error interface
func (e *HubError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// IsType checks if the error is of a specific type
func (e *HubError) IsType(code string) bool {
	if e == nil {
		return false
	}
	return e.Code == code
}
