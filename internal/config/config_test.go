package config

import (
	"os"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	// Test server defaults
	if cfg.Port != 8080 {
		t.Errorf("Expected default port 8080, got %d", cfg.Port)
	}

	if cfg.Host != "0.0.0.0" {
		t.Errorf("Expected default host '0.0.0.0', got %s", cfg.Host)
	}

	// Test WebSocket defaults
	if cfg.ReadBufferSize != 1024 {
		t.Errorf("Expected default ReadBufferSize 1024, got %d", cfg.ReadBufferSize)
	}

	if cfg.WriteBufferSize != 1024 {
		t.Errorf("Expected default WriteBufferSize 1024, got %d", cfg.WriteBufferSize)
	}

	if cfg.HandshakeTimeout != 10*time.Second {
		t.Errorf("Expected default HandshakeTimeout 10s, got %v", cfg.HandshakeTimeout)
	}

	if cfg.WriteTimeout != 10*time.Second {
		t.Errorf("Expected default WriteTimeout 10s, got %v", cfg.WriteTimeout)
	}

	if cfg.ReadTimeout != 60*time.Second {
		t.Errorf("Expected default ReadTimeout 60s, got %v", cfg.ReadTimeout)
	}

	if cfg.PingPeriod != 54*time.Second {
		t.Errorf("Expected default PingPeriod 54s, got %v", cfg.PingPeriod)
	}

	// Test pub/sub defaults
	if cfg.MaxTopics != 1000 {
		t.Errorf("Expected default MaxTopics 1000, got %d", cfg.MaxTopics)
	}

	if cfg.MaxSubscribersPerTopic != 1000 {
		t.Errorf("Expected default MaxSubscribersPerTopic 1000, got %d", cfg.MaxSubscribersPerTopic)
	}

	if cfg.MessageQueueSize != 256 {
		t.Errorf("Expected default MessageQueueSize 256, got %d", cfg.MessageQueueSize)
	}

	if cfg.MessageHistorySize != 100 {
		t.Errorf("Expected default MessageHistorySize 100, got %d", cfg.MessageHistorySize)
	}

	// Test backpressure defaults
	if cfg.SlowConsumerTimeout != 5*time.Second {
		t.Errorf("Expected default SlowConsumerTimeout 5s, got %v", cfg.SlowConsumerTimeout)
	}

	if !cfg.EnableSlowConsumerDisconnect {
		t.Error("Expected default EnableSlowConsumerDisconnect to be true")
	}

	// Test operational defaults
	if !cfg.EnableHeartbeat {
		t.Error("Expected default EnableHeartbeat to be true")
	}

	if cfg.HeartbeatInterval != 30*time.Second {
		t.Errorf("Expected default HeartbeatInterval 30s, got %v", cfg.HeartbeatInterval)
	}

	if cfg.GracefulShutdownTimeout != 30*time.Second {
		t.Errorf("Expected default GracefulShutdownTimeout 30s, got %v", cfg.GracefulShutdownTimeout)
	}

	// Test security defaults
	if cfg.EnableAuthentication {
		t.Error("Expected default EnableAuthentication to be false")
	}

	if cfg.APIKey != "" {
		t.Error("Expected default APIKey to be empty")
	}

	// Test logging defaults
	if cfg.LogLevel != "info" {
		t.Errorf("Expected default LogLevel 'info', got %s", cfg.LogLevel)
	}

	if cfg.LogFormat != "json" {
		t.Errorf("Expected default LogFormat 'json', got %s", cfg.LogFormat)
	}
}

func TestLoadConfigWithEnvironmentVariables(t *testing.T) {
	// Save original environment variables
	originalVars := map[string]string{
		"PORT":                            os.Getenv("PORT"),
		"HOST":                            os.Getenv("HOST"),
		"MAX_TOPICS":                      os.Getenv("MAX_TOPICS"),
		"MAX_SUBSCRIBERS_PER_TOPIC":       os.Getenv("MAX_SUBSCRIBERS_PER_TOPIC"),
		"MESSAGE_QUEUE_SIZE":              os.Getenv("MESSAGE_QUEUE_SIZE"),
		"MESSAGE_HISTORY_SIZE":            os.Getenv("MESSAGE_HISTORY_SIZE"),
		"API_KEY":                         os.Getenv("API_KEY"),
		"ENABLE_AUTHENTICATION":           os.Getenv("ENABLE_AUTHENTICATION"),
		"ENABLE_SLOW_CONSUMER_DISCONNECT": os.Getenv("ENABLE_SLOW_CONSUMER_DISCONNECT"),
		"LOG_LEVEL":                       os.Getenv("LOG_LEVEL"),
	}

	// Clean up function to restore environment
	defer func() {
		for key, value := range originalVars {
			if value == "" {
				os.Unsetenv(key)
			} else {
				os.Setenv(key, value)
			}
		}
	}()

	// Set test environment variables
	os.Setenv("PORT", "9090")
	os.Setenv("HOST", "localhost")
	os.Setenv("MAX_TOPICS", "500")
	os.Setenv("MAX_SUBSCRIBERS_PER_TOPIC", "200")
	os.Setenv("MESSAGE_QUEUE_SIZE", "128")
	os.Setenv("MESSAGE_HISTORY_SIZE", "50")
	os.Setenv("API_KEY", "test-api-key-123")
	os.Setenv("ENABLE_AUTHENTICATION", "true")
	os.Setenv("ENABLE_SLOW_CONSUMER_DISCONNECT", "false")
	os.Setenv("LOG_LEVEL", "debug")

	cfg := LoadConfigFromEnv(nil)

	// Verify environment variable overrides
	if cfg.Port != 9090 {
		t.Errorf("Expected PORT override 9090, got %d", cfg.Port)
	}

	if cfg.Host != "localhost" {
		t.Errorf("Expected HOST override 'localhost', got %s", cfg.Host)
	}

	if cfg.MaxTopics != 500 {
		t.Errorf("Expected MAX_TOPICS override 500, got %d", cfg.MaxTopics)
	}

	if cfg.MaxSubscribersPerTopic != 200 {
		t.Errorf("Expected MAX_SUBSCRIBERS_PER_TOPIC override 200, got %d", cfg.MaxSubscribersPerTopic)
	}

	if cfg.MessageQueueSize != 128 {
		t.Errorf("Expected MESSAGE_QUEUE_SIZE override 128, got %d", cfg.MessageQueueSize)
	}

	if cfg.MessageHistorySize != 50 {
		t.Errorf("Expected MESSAGE_HISTORY_SIZE override 50, got %d", cfg.MessageHistorySize)
	}

	if cfg.APIKey != "test-api-key-123" {
		t.Errorf("Expected API_KEY override 'test-api-key-123', got %s", cfg.APIKey)
	}

	if !cfg.EnableAuthentication {
		t.Error("Expected ENABLE_AUTHENTICATION override to be true")
	}

	if cfg.EnableSlowConsumerDisconnect {
		t.Error("Expected ENABLE_SLOW_CONSUMER_DISCONNECT override to be false")
	}

	if cfg.LogLevel != "debug" {
		t.Errorf("Expected LOG_LEVEL override 'debug', got %s", cfg.LogLevel)
	}
}

func TestLoadConfigWithAPIKey(t *testing.T) {
	// Save original environment
	originalAPIKey := os.Getenv("API_KEY")
	originalAuth := os.Getenv("ENABLE_AUTHENTICATION")

	defer func() {
		if originalAPIKey == "" {
			os.Unsetenv("API_KEY")
		} else {
			os.Setenv("API_KEY", originalAPIKey)
		}
		if originalAuth == "" {
			os.Unsetenv("ENABLE_AUTHENTICATION")
		} else {
			os.Setenv("ENABLE_AUTHENTICATION", originalAuth)
		}
	}()

	// Test: API key sets authentication to true automatically
	os.Setenv("API_KEY", "secret-key")
	os.Unsetenv("ENABLE_AUTHENTICATION")

	cfg := LoadConfigFromEnv(nil)

	if cfg.APIKey != "secret-key" {
		t.Errorf("Expected API key 'secret-key', got %s", cfg.APIKey)
	}

	if !cfg.EnableAuthentication {
		t.Error("Expected authentication to be enabled when API key is set")
	}
}

func TestLoadConfigInvalidEnvironmentVariables(t *testing.T) {
	// Save original environment
	originalVars := map[string]string{
		"PORT":                            os.Getenv("PORT"),
		"MAX_TOPICS":                      os.Getenv("MAX_TOPICS"),
		"ENABLE_AUTHENTICATION":           os.Getenv("ENABLE_AUTHENTICATION"),
		"ENABLE_SLOW_CONSUMER_DISCONNECT": os.Getenv("ENABLE_SLOW_CONSUMER_DISCONNECT"),
	}

	defer func() {
		for key, value := range originalVars {
			if value == "" {
				os.Unsetenv(key)
			} else {
				os.Setenv(key, value)
			}
		}
	}()

	// Set invalid environment variables (should fall back to defaults)
	os.Setenv("PORT", "invalid-port")
	os.Setenv("MAX_TOPICS", "not-a-number")
	os.Setenv("ENABLE_AUTHENTICATION", "maybe")
	os.Setenv("ENABLE_SLOW_CONSUMER_DISCONNECT", "yes-please")

	cfg := LoadConfigFromEnv(nil)
	defaultCfg := DefaultConfig()

	// Should use defaults when environment variables are invalid
	if cfg.Port != defaultCfg.Port {
		t.Errorf("Expected default port when invalid PORT env, got %d", cfg.Port)
	}

	if cfg.MaxTopics != defaultCfg.MaxTopics {
		t.Errorf("Expected default MaxTopics when invalid env, got %d", cfg.MaxTopics)
	}

	if cfg.EnableAuthentication != defaultCfg.EnableAuthentication {
		t.Errorf("Expected default EnableAuthentication when invalid env, got %v", cfg.EnableAuthentication)
	}

	if cfg.EnableSlowConsumerDisconnect != defaultCfg.EnableSlowConsumerDisconnect {
		t.Errorf("Expected default EnableSlowConsumerDisconnect when invalid env, got %v", cfg.EnableSlowConsumerDisconnect)
	}
}

func TestConfigValidation(t *testing.T) {
	tests := []struct {
		name      string
		config    *Config
		expectErr bool
		errMsg    string
	}{
		{
			name:      "valid default config",
			config:    DefaultConfig(),
			expectErr: false,
		},
		{
			name: "invalid port - too low",
			config: &Config{
				Port:                   0,
				MaxTopics:              1000,
				MaxSubscribersPerTopic: 1000,
				MessageQueueSize:       256,
				MessageHistorySize:     100,
				LogLevel:               "info",
			},
			expectErr: true,
			errMsg:    "port must be between 1 and 65535",
		},
		{
			name: "invalid port - too high",
			config: &Config{
				Port:                   99999,
				MaxTopics:              1000,
				MaxSubscribersPerTopic: 1000,
				MessageQueueSize:       256,
				MessageHistorySize:     100,
				LogLevel:               "info",
			},
			expectErr: true,
			errMsg:    "port must be between 1 and 65535",
		},
		{
			name: "invalid max topics",
			config: &Config{
				Port:                   8080,
				MaxTopics:              0,
				MaxSubscribersPerTopic: 1000,
				MessageQueueSize:       256,
				MessageHistorySize:     100,
				LogLevel:               "info",
			},
			expectErr: true,
			errMsg:    "max_topics must be greater than 0",
		},
		{
			name: "invalid max subscribers per topic",
			config: &Config{
				Port:                   8080,
				MaxTopics:              1000,
				MaxSubscribersPerTopic: 0,
				MessageQueueSize:       256,
				MessageHistorySize:     100,
				LogLevel:               "info",
			},
			expectErr: true,
			errMsg:    "max_subscribers_per_topic must be greater than 0",
		},
		{
			name: "invalid message queue size",
			config: &Config{
				Port:                   8080,
				MaxTopics:              1000,
				MaxSubscribersPerTopic: 1000,
				MessageQueueSize:       0,
				MessageHistorySize:     100,
				LogLevel:               "info",
			},
			expectErr: true,
			errMsg:    "message_queue_size must be greater than 0",
		},
		{
			name: "invalid message history size - negative",
			config: &Config{
				Port:                   8080,
				MaxTopics:              1000,
				MaxSubscribersPerTopic: 1000,
				MessageQueueSize:       256,
				MessageHistorySize:     -1,
				LogLevel:               "info",
			},
			expectErr: true,
			errMsg:    "message_history_size must be non-negative",
		},
		{
			name: "valid zero message history size",
			config: &Config{
				Port:                   8080,
				MaxTopics:              1000,
				MaxSubscribersPerTopic: 1000,
				MessageQueueSize:       256,
				MessageHistorySize:     0,
				LogLevel:               "info",
			},
			expectErr: false,
		},
		{
			name: "invalid log level",
			config: &Config{
				Port:                   8080,
				MaxTopics:              1000,
				MaxSubscribersPerTopic: 1000,
				MessageQueueSize:       256,
				MessageHistorySize:     100,
				LogLevel:               "verbose",
			},
			expectErr: true,
			errMsg:    "log_level must be one of: debug, info, warn, error",
		},
		{
			name: "valid debug log level",
			config: &Config{
				Port:                   8080,
				MaxTopics:              1000,
				MaxSubscribersPerTopic: 1000,
				MessageQueueSize:       256,
				MessageHistorySize:     100,
				LogLevel:               "debug",
			},
			expectErr: false,
		},
		{
			name: "valid warn log level",
			config: &Config{
				Port:                   8080,
				MaxTopics:              1000,
				MaxSubscribersPerTopic: 1000,
				MessageQueueSize:       256,
				MessageHistorySize:     100,
				LogLevel:               "warn",
			},
			expectErr: false,
		},
		{
			name: "valid error log level",
			config: &Config{
				Port:                   8080,
				MaxTopics:              1000,
				MaxSubscribersPerTopic: 1000,
				MessageQueueSize:       256,
				MessageHistorySize:     100,
				LogLevel:               "error",
			},
			expectErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()

			if tt.expectErr {
				if err == nil {
					t.Errorf("Expected validation error, got none")
				} else if err.Error() != "configuration validation error: "+tt.errMsg {
					t.Errorf("Expected error message '%s', got '%s'", tt.errMsg, err.Error())
				}
			} else {
				if err != nil {
					t.Errorf("Expected no validation error, got: %v", err)
				}
			}
		})
	}
}

func TestValidationError(t *testing.T) {
	err := NewValidationError("test error message")

	if err.Error() != "configuration validation error: test error message" {
		t.Errorf("Expected 'configuration validation error: test error message', got '%s'", err.Error())
	}
}

func TestConfigFieldTypes(t *testing.T) {
	cfg := DefaultConfig()

	// Test that all duration fields are time.Duration
	var _ time.Duration = cfg.HandshakeTimeout
	var _ time.Duration = cfg.WriteTimeout
	var _ time.Duration = cfg.ReadTimeout
	var _ time.Duration = cfg.PingPeriod
	var _ time.Duration = cfg.PongWait
	var _ time.Duration = cfg.SlowConsumerTimeout
	var _ time.Duration = cfg.HeartbeatInterval
	var _ time.Duration = cfg.GracefulShutdownTimeout

	// Test that all int fields are int
	var _ int = cfg.Port
	var _ int = cfg.ReadBufferSize
	var _ int = cfg.WriteBufferSize
	var _ int = cfg.MaxTopics
	var _ int = cfg.MaxSubscribersPerTopic
	var _ int = cfg.MessageQueueSize
	var _ int = cfg.MessageHistorySize

	// Test that all bool fields are bool
	var _ bool = cfg.EnableSlowConsumerDisconnect
	var _ bool = cfg.EnableAuthentication
	var _ bool = cfg.EnableHeartbeat

	// Test that all string fields are string
	var _ string = cfg.Host
	var _ string = cfg.APIKey
	var _ string = cfg.LogLevel
	var _ string = cfg.LogFormat
}

func TestConfigWithMinimalValues(t *testing.T) {
	cfg := &Config{
		Port:                   1,
		Host:                   "",
		MaxTopics:              1,
		MaxSubscribersPerTopic: 1,
		MessageQueueSize:       1,
		MessageHistorySize:     0,
		LogLevel:               "debug",
	}

	err := cfg.Validate()
	if err != nil {
		t.Errorf("Minimal valid config should pass validation, got error: %v", err)
	}
}

func TestConfigWithMaximalValues(t *testing.T) {
	cfg := &Config{
		Port:                   65535,
		Host:                   "very.long.hostname.example.com",
		MaxTopics:              999999,
		MaxSubscribersPerTopic: 999999,
		MessageQueueSize:       999999,
		MessageHistorySize:     999999,
		APIKey:                 "very-long-api-key-with-special-characters-!@#$%^&*()",
		LogLevel:               "error",
	}

	err := cfg.Validate()
	if err != nil {
		t.Errorf("Maximal valid config should pass validation, got error: %v", err)
	}
}
