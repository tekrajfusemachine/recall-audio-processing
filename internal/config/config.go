package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

// Config holds all application configuration loaded from environment variables.
type Config struct {
	Server ServerConfig
	Recall RecallConfig
	Auth   AuthConfig
}

type ServerConfig struct {
	Port            string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	ShutdownTimeout time.Duration
}

type RecallConfig struct {
	APIBaseURL         string
	APIKey             string
	AuthScheme         string
	PublicWebSocketURL string
	WebSocketToken     string
	WebhookSecret      string
	RequestTimeout     time.Duration
	RealtimeEvents     []string
	AudioDir           string
	NATSEnabled        bool
	NATSURL            string
	NATSStreamName     string
	NATSSubjectPrefix  string
	NATSConnectTimeout time.Duration
	NATSPublishTimeout time.Duration
}

type AuthConfig struct {
	APIKeyHeader string
	APIKey       string
}

// Load reads configuration from environment variables and returns a Config.
// Required variables missing will cause an error.
func Load() (*Config, error) {
	// Best-effort local env loading. Existing exported vars keep precedence.
	_ = godotenv.Load()

	recallAPIKey := os.Getenv("RECALL_API_KEY")
	if recallAPIKey == "" {
		return nil, fmt.Errorf("RECALL_API_KEY is required")
	}

	publicWSURL := os.Getenv("RECALL_PUBLIC_WS_URL")
	if publicWSURL == "" {
		return nil, fmt.Errorf("RECALL_PUBLIC_WS_URL is required")
	}

	serverAPIKey := os.Getenv("API_KEY")
	if serverAPIKey == "" {
		return nil, fmt.Errorf("API_KEY is required")
	}

	recallTimeout, err := time.ParseDuration(getEnv("RECALL_REQUEST_TIMEOUT", "15s"))
	if err != nil {
		return nil, fmt.Errorf("invalid RECALL_REQUEST_TIMEOUT: %w", err)
	}

	realtimeEvents := parseCSV(
		getEnv(
			"RECALL_REALTIME_EVENTS",
			"audio_mixed_raw.data,transcript.data,participant_events.join,participant_events.leave,participant_events.speech_on,participant_events.speech_off,participant_events.chat_message",
		),
	)
	if len(realtimeEvents) == 0 {
		return nil, fmt.Errorf("RECALL_REALTIME_EVENTS cannot be empty")
	}

	return &Config{
		Server: ServerConfig{
			Port:            getEnv("PORT", "8080"),
			ReadTimeout:     parseDuration("SERVER_READ_TIMEOUT", 30*time.Second),
			WriteTimeout:    parseDuration("SERVER_WRITE_TIMEOUT", 30*time.Second),
			ShutdownTimeout: parseDuration("SERVER_SHUTDOWN_TIMEOUT", 10*time.Second),
		},
		Recall: RecallConfig{
			APIBaseURL:         getEnv("RECALL_API_BASE_URL", "https://api.recall.ai/api/v1"),
			APIKey:             recallAPIKey,
			AuthScheme:         getEnv("RECALL_AUTH_SCHEME", "Token"),
			PublicWebSocketURL: publicWSURL,
			WebSocketToken:     os.Getenv("RECALL_WS_INGEST_TOKEN"),
			WebhookSecret:      os.Getenv("RECALL_WEBHOOK_SECRET"),
			RequestTimeout:     recallTimeout,
			RealtimeEvents:     realtimeEvents,
			AudioDir:           getEnv("AUDIO_DIR", "recordings"),
			NATSEnabled:        parseBoolEnv("NATS_ENABLED", true),
			NATSURL:            getEnv("NATS_URL", "nats://localhost:4222"),
			NATSStreamName:     getEnv("NATS_STREAM_NAME", "AUDIO_EVENTS"),
			NATSSubjectPrefix:  getEnv("NATS_SUBJECT_PREFIX", "audio.chunk"),
			NATSConnectTimeout: parseDuration("NATS_CONNECT_TIMEOUT", 2*time.Second),
			NATSPublishTimeout: parseDuration("NATS_PUBLISH_TIMEOUT", 3*time.Second),
		},
		Auth: AuthConfig{
			APIKeyHeader: getEnv("API_KEY_HEADER", "X-API-Key"),
			APIKey:       serverAPIKey,
		},
	}, nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func parseDuration(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}

func parseCSV(v string) []string {
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func parseBoolEnv(key string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}
