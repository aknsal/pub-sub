package config

import (
	"flag"
	"os"
	"strconv"
	"time"
)

// Config holds all configuration for the pub/sub system
type Config struct {
	// Server configuration
	Port int    `json:"port"`
	Host string `json:"host"`

	// WebSocket configuration
	ReadBufferSize   int           `json:"read_buffer_size"`
	WriteBufferSize  int           `json:"write_buffer_size"`
	HandshakeTimeout time.Duration `json:"handshake_timeout"`
	WriteTimeout     time.Duration `json:"write_timeout"`
	ReadTimeout      time.Duration `json:"read_timeout"`
	PingPeriod       time.Duration `json:"ping_period"`
	PongWait         time.Duration `json:"pong_wait"`

	// Pub/Sub configuration
	MaxTopics              int `json:"max_topics"`
	MaxSubscribersPerTopic int `json:"max_subscribers_per_topic"`
	MessageQueueSize       int `json:"message_queue_size"`
	MessageHistorySize     int `json:"message_history_size"`

	// Backpressure configuration
	SlowConsumerTimeout          time.Duration `json:"slow_consumer_timeout"`
	EnableSlowConsumerDisconnect bool          `json:"enable_slow_consumer_disconnect"`

	// Security configuration
	APIKey               string `json:"api_key,omitempty"`
	EnableAuthentication bool   `json:"enable_authentication"`

	// Operational configuration
	EnableHeartbeat         bool          `json:"enable_heartbeat"`
	HeartbeatInterval       time.Duration `json:"heartbeat_interval"`
	GracefulShutdownTimeout time.Duration `json:"graceful_shutdown_timeout"`

	// Logging configuration
	LogLevel  string `json:"log_level"`
	LogFormat string `json:"log_format"`
}

// DefaultConfig returns a configuration with sensible defaults
func DefaultConfig() *Config {
	return &Config{
		Port:                         8080,
		Host:                         "0.0.0.0",
		ReadBufferSize:               1024,
		WriteBufferSize:              1024,
		HandshakeTimeout:             10 * time.Second,
		WriteTimeout:                 10 * time.Second,
		ReadTimeout:                  60 * time.Second,
		PingPeriod:                   54 * time.Second,
		PongWait:                     60 * time.Second,
		MaxTopics:                    1000,
		MaxSubscribersPerTopic:       1000,
		MessageQueueSize:             256,
		MessageHistorySize:           100,
		SlowConsumerTimeout:          5 * time.Second,
		EnableSlowConsumerDisconnect: true,
		EnableAuthentication:         false,
		EnableHeartbeat:              true,
		HeartbeatInterval:            30 * time.Second,
		GracefulShutdownTimeout:      30 * time.Second,
		LogLevel:                     "info",
		LogFormat:                    "json",
	}
}

// LoadConfig loads configuration from environment variables and command line flags
func LoadConfig() *Config {
	return LoadConfigWithFlags()
}

// LoadConfigWithFlags loads configuration from environment variables and command line flags
func LoadConfigWithFlags() *Config {
	cfg := DefaultConfig()

	// Use a separate FlagSet to avoid conflicts during testing
	fs := flag.NewFlagSet("config", flag.ContinueOnError)

	// Define command line flags
	fs.IntVar(&cfg.Port, "port", cfg.Port, "Server port")
	fs.StringVar(&cfg.Host, "host", cfg.Host, "Server host")
	fs.IntVar(&cfg.MaxTopics, "max-topics", cfg.MaxTopics, "Maximum number of topics")
	fs.IntVar(&cfg.MaxSubscribersPerTopic, "max-subscribers-per-topic", cfg.MaxSubscribersPerTopic, "Maximum subscribers per topic")
	fs.IntVar(&cfg.MessageQueueSize, "message-queue-size", cfg.MessageQueueSize, "Size of message queue per subscriber")
	fs.IntVar(&cfg.MessageHistorySize, "message-history-size", cfg.MessageHistorySize, "Number of historical messages to keep per topic")
	fs.BoolVar(&cfg.EnableSlowConsumerDisconnect, "enable-slow-consumer-disconnect", cfg.EnableSlowConsumerDisconnect, "Disconnect slow consumers")
	fs.StringVar(&cfg.APIKey, "api-key", cfg.APIKey, "API key for authentication")
	fs.BoolVar(&cfg.EnableAuthentication, "enable-auth", cfg.EnableAuthentication, "Enable API key authentication")
	fs.BoolVar(&cfg.EnableHeartbeat, "enable-heartbeat", cfg.EnableHeartbeat, "Enable heartbeat messages")
	fs.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "Log level (debug, info, warn, error)")

	// Only parse flags if we're not in test mode (check if flag.Parsed() to avoid conflicts)
	if !flag.Parsed() {
		fs.Parse(os.Args[1:])
	}

	return LoadConfigFromEnv(cfg)
}

// LoadConfigFromEnv loads configuration from environment variables only (test-friendly)
func LoadConfigFromEnv(cfg *Config) *Config {
	if cfg == nil {
		cfg = DefaultConfig()
	}

	// Override with environment variables if present
	if port := os.Getenv("PORT"); port != "" {
		if p, err := strconv.Atoi(port); err == nil {
			cfg.Port = p
		}
	}

	if host := os.Getenv("HOST"); host != "" {
		cfg.Host = host
	}

	if maxTopics := os.Getenv("MAX_TOPICS"); maxTopics != "" {
		if mt, err := strconv.Atoi(maxTopics); err == nil {
			cfg.MaxTopics = mt
		}
	}

	if maxSubs := os.Getenv("MAX_SUBSCRIBERS_PER_TOPIC"); maxSubs != "" {
		if ms, err := strconv.Atoi(maxSubs); err == nil {
			cfg.MaxSubscribersPerTopic = ms
		}
	}

	if queueSize := os.Getenv("MESSAGE_QUEUE_SIZE"); queueSize != "" {
		if qs, err := strconv.Atoi(queueSize); err == nil {
			cfg.MessageQueueSize = qs
		}
	}

	if historySize := os.Getenv("MESSAGE_HISTORY_SIZE"); historySize != "" {
		if hs, err := strconv.Atoi(historySize); err == nil {
			cfg.MessageHistorySize = hs
		}
	}

	if apiKey := os.Getenv("API_KEY"); apiKey != "" {
		cfg.APIKey = apiKey
		cfg.EnableAuthentication = true
	}

	if enableAuth := os.Getenv("ENABLE_AUTHENTICATION"); enableAuth != "" {
		if ea, err := strconv.ParseBool(enableAuth); err == nil {
			cfg.EnableAuthentication = ea
		}
	}

	if slowConsumerDisconnect := os.Getenv("ENABLE_SLOW_CONSUMER_DISCONNECT"); slowConsumerDisconnect != "" {
		if scd, err := strconv.ParseBool(slowConsumerDisconnect); err == nil {
			cfg.EnableSlowConsumerDisconnect = scd
		}
	}

	if logLevel := os.Getenv("LOG_LEVEL"); logLevel != "" {
		cfg.LogLevel = logLevel
	}

	return cfg
}

// Validate validates the configuration
func (c *Config) Validate() error {
	if c.Port < 1 || c.Port > 65535 {
		return NewValidationError("port must be between 1 and 65535")
	}

	if c.MaxTopics < 1 {
		return NewValidationError("max_topics must be greater than 0")
	}

	if c.MaxSubscribersPerTopic < 1 {
		return NewValidationError("max_subscribers_per_topic must be greater than 0")
	}

	if c.MessageQueueSize < 1 {
		return NewValidationError("message_queue_size must be greater than 0")
	}

	if c.MessageHistorySize < 0 {
		return NewValidationError("message_history_size must be non-negative")
	}

	validLogLevels := map[string]bool{
		"debug": true,
		"info":  true,
		"warn":  true,
		"error": true,
	}

	if !validLogLevels[c.LogLevel] {
		return NewValidationError("log_level must be one of: debug, info, warn, error")
	}

	return nil
}

// ValidationError represents a configuration validation error
type ValidationError struct {
	message string
}

func NewValidationError(message string) *ValidationError {
	return &ValidationError{message: message}
}

func (e *ValidationError) Error() string {
	return "configuration validation error: " + e.message
}
