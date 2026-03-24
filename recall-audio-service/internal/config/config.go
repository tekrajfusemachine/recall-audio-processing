package config

import (
	"fmt"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

// Config holds all application configuration loaded from environment variables.
type Config struct {
	Server ServerConfig
	Recall RecallConfig
}

type ServerConfig struct {
	Port            string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	ShutdownTimeout time.Duration
}

type RecallConfig struct {
	RecallAPIBaseURL   string // recall api base url
	RecallAPIKey       string // this is recall api key
	APIAuthKey         string // our api auth key, get it from x-api-token header and compare with our env value
	WebSocketURL       string // our server endpoint
	WebhookAuthKey     string // auth key for websocket authentication, it should match with our env value of websocket secret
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

// Load reads configuration from environment variables and returns a Config.
// Required variables missing will cause an error.
func Load() (*Config, error) {
	// Best-effort local env loading. Existing exported vars keep precedence.
	_ = godotenv.Load()

	recallAPIKey := os.Getenv("RECALL_API_KEY")
	if recallAPIKey == "" {
		return nil, fmt.Errorf("RECALL_API_KEY is required")
	}

	publicWSURL := os.Getenv("PUBLIC_WS_URL")
	if publicWSURL == "" {
		return nil, fmt.Errorf("PUBLIC_WS_URL is required")
	}

	serverAPIKey := os.Getenv("AUTH_API_KEY")
	if serverAPIKey == "" {
		return nil, fmt.Errorf("AUTH_API_KEY is required")
	}

	recallTimeout, err := time.ParseDuration(getEnv("RECALL_REQUEST_TIMEOUT", "15s"))
	if err != nil {
		return nil, fmt.Errorf("invalid RECALL_REQUEST_TIMEOUT: %w", err)
	}

	realtimeEvents := []string{"transcript.data"}

	return &Config{
		Server: ServerConfig{
			Port:            getEnv("PORT", "8080"),
			ReadTimeout:     parseDuration("SERVER_READ_TIMEOUT", 30*time.Second),
			WriteTimeout:    parseDuration("SERVER_WRITE_TIMEOUT", 30*time.Second),
			ShutdownTimeout: parseDuration("SERVER_SHUTDOWN_TIMEOUT", 10*time.Second),
		},
		Recall: RecallConfig{
			RecallAPIBaseURL:   normalizeRecallAPIBaseURL(getEnv("RECALL_API_BASE_URL", "https://api.recall.ai/api/v1")),
			RecallAPIKey:       recallAPIKey,
			APIAuthKey:         serverAPIKey,
			WebSocketURL:       publicWSURL,
			WebhookAuthKey:     os.Getenv("RECALL_WEBHOOK_SECRET"),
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

func normalizeRecallAPIBaseURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "https://api.recall.ai/api/v1"
	}

	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return strings.TrimRight(trimmed, "/")
	}

	if u.Path == "" || u.Path == "/" {
		u.Path = "/api/v1"
	} else {
		u.Path = path.Clean(u.Path)
	}

	return strings.TrimRight(u.String(), "/")
}
