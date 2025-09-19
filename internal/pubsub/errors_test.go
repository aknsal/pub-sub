package pubsub

import (
	"testing"
)

func TestHubErrorCreation(t *testing.T) {
	err := NewHubError(ErrTopicNotFound, "Topic 'test' does not exist")

	if err.Code != ErrTopicNotFound {
		t.Errorf("Expected error code %s, got %s", ErrTopicNotFound, err.Code)
	}

	if err.Message != "Topic 'test' does not exist" {
		t.Errorf("Expected message 'Topic 'test' does not exist', got %s", err.Message)
	}
}

func TestHubErrorString(t *testing.T) {
	err := NewHubError(ErrMaxTopicsReached, "Cannot create more topics")

	expected := "MAX_TOPICS_REACHED: Cannot create more topics"
	if err.Error() != expected {
		t.Errorf("Expected error string '%s', got '%s'", expected, err.Error())
	}
}

func TestHubErrorIsType(t *testing.T) {
	err := NewHubError(ErrAlreadySubscribed, "Client already subscribed")

	// Test positive case
	if !err.IsType(ErrAlreadySubscribed) {
		t.Error("Expected IsType to return true for matching error code")
	}

	// Test negative case
	if err.IsType(ErrTopicNotFound) {
		t.Error("Expected IsType to return false for non-matching error code")
	}

	if err.IsType(ErrClientNotFound) {
		t.Error("Expected IsType to return false for non-matching error code")
	}
}

func TestErrorConstants(t *testing.T) {
	// Test that all error constants have expected values
	expectedErrors := map[string]string{
		ErrTopicNotFound:         "TOPIC_NOT_FOUND",
		ErrTopicAlreadyExists:    "TOPIC_ALREADY_EXISTS",
		ErrClientNotFound:        "CLIENT_NOT_FOUND",
		ErrAlreadySubscribed:     "ALREADY_SUBSCRIBED",
		ErrNotSubscribed:         "NOT_SUBSCRIBED",
		ErrMaxTopicsReached:      "MAX_TOPICS_REACHED",
		ErrMaxSubscribersReached: "MAX_SUBSCRIBERS_REACHED",
		ErrSlowConsumer:          "SLOW_CONSUMER",
		ErrInternalError:         "INTERNAL_ERROR",
		ErrBadRequest:            "BAD_REQUEST",
		ErrUnauthorized:          "UNAUTHORIZED",
	}

	for constant, expectedValue := range expectedErrors {
		if constant != expectedValue {
			t.Errorf("Expected error constant %s to equal %s, got %s", expectedValue, expectedValue, constant)
		}
	}
}

func TestHubErrorInterface(t *testing.T) {
	// Test that HubError implements the error interface
	var err error = NewHubError(ErrInternalError, "Something went wrong")

	if err == nil {
		t.Error("Expected HubError to implement error interface")
	}

	errorString := err.Error()
	if errorString == "" {
		t.Error("Expected non-empty error string")
	}
}

func TestHubErrorWithEmptyMessage(t *testing.T) {
	err := NewHubError(ErrBadRequest, "")

	expected := "BAD_REQUEST: "
	if err.Error() != expected {
		t.Errorf("Expected error string '%s', got '%s'", expected, err.Error())
	}
}

func TestHubErrorWithEmptyCode(t *testing.T) {
	err := NewHubError("", "Message with empty code")

	expected := ": Message with empty code"
	if err.Error() != expected {
		t.Errorf("Expected error string '%s', got '%s'", expected, err.Error())
	}
}

func TestAllErrorCodesCovered(t *testing.T) {
	// Test that we can create HubError with all defined error codes
	errorCodes := []string{
		ErrTopicNotFound,
		ErrTopicAlreadyExists,
		ErrClientNotFound,
		ErrAlreadySubscribed,
		ErrNotSubscribed,
		ErrMaxTopicsReached,
		ErrMaxSubscribersReached,
		ErrSlowConsumer,
		ErrInternalError,
		ErrBadRequest,
		ErrUnauthorized,
	}

	for _, code := range errorCodes {
		err := NewHubError(code, "Test message")

		if err.Code != code {
			t.Errorf("Expected error code %s, got %s", code, err.Code)
		}

		if err.Message != "Test message" {
			t.Errorf("Expected message 'Test message', got %s", err.Message)
		}

		if !err.IsType(code) {
			t.Errorf("Expected IsType to return true for code %s", code)
		}
	}
}

func TestHubErrorComparisons(t *testing.T) {
	err1 := NewHubError(ErrTopicNotFound, "Topic A not found")
	err2 := NewHubError(ErrTopicNotFound, "Topic B not found")
	err3 := NewHubError(ErrClientNotFound, "Client not found")

	// Test that errors with same code but different messages have same type
	if !err1.IsType(err2.Code) {
		t.Error("Expected errors with same code to have same type")
	}

	// Test that errors with different codes have different types
	if err1.IsType(err3.Code) {
		t.Error("Expected errors with different codes to have different types")
	}
}

func TestHubErrorNilPointer(t *testing.T) {
	// Test that we don't panic with nil HubError
	var err *HubError

	// This shouldn't panic, but will return empty string
	defer func() {
		if r := recover(); r != nil {
			t.Error("HubError methods should handle nil pointer gracefully")
		}
	}()

	// These calls should not panic
	_ = err.IsType(ErrTopicNotFound) // Will return false for nil
}
