package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// Config represents strongly-typed, validated application configuration.
type Config struct {
	Port                 string
	DatabaseURL          string
	APISecret            string
	AllowedOrigins       []string
	HeartbeatSecs        int
	SelfPingURL          string
	SelfPingIntervalSecs int
	Environment          string
	RedisURL             string
	RedisNamespace       string
	EventRetention       int
	ListenerLeaderKey    int64
	PickupEventsEnabled  bool
	PickupPushURL        string
	OrderCreatedPushURL  string
	MaxStreams           int
	MaxStreamsPerSubject int
}

// Load reads and parses configuration from environment variables with safe defaults.
func Load() (*Config, error) {
	port := getEnv("PORT", "8080")
	dbURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	apiSecret := strings.TrimSpace(os.Getenv("API_SECRET"))
	env := getEnv("ENVIRONMENT", "production")

	originsRaw := getEnv("ALLOWED_ORIGINS", "*")
	var allowedOrigins []string
	for _, o := range strings.Split(originsRaw, ",") {
		trimmed := strings.TrimSpace(o)
		if trimmed != "" {
			allowedOrigins = append(allowedOrigins, trimmed)
		}
	}

	heartbeatSecs := getEnvInt("HEARTBEAT_SECS", 15)
	if heartbeatSecs <= 0 {
		heartbeatSecs = 15
	}

	selfPingURL := strings.TrimSpace(os.Getenv("SELF_PING_URL"))
	if selfPingURL == "" {
		// Render sets this for web services; pinging it keeps a free instance awake.
		selfPingURL = strings.TrimSpace(os.Getenv("RENDER_EXTERNAL_URL"))
	}
	selfPingInterval := getEnvInt("SELF_PING_INTERVAL_SECS", 540) // 9 minutes
	if selfPingInterval <= 60 {
		selfPingInterval = 540
	}

	cfg := &Config{
		Port:                 port,
		DatabaseURL:          dbURL,
		APISecret:            apiSecret,
		AllowedOrigins:       allowedOrigins,
		HeartbeatSecs:        heartbeatSecs,
		SelfPingURL:          selfPingURL,
		SelfPingIntervalSecs: selfPingInterval,
		Environment:          env,
		RedisURL:             strings.TrimSpace(os.Getenv("REDIS_URL")),
		RedisNamespace:       getEnv("REDIS_NAMESPACE", "serva"),
		EventRetention:       getEnvInt("EVENT_RETENTION", 10000),
		ListenerLeaderKey:    int64(getEnvInt("LISTENER_LEADER_KEY", 7365821)),
		PickupEventsEnabled:  strings.EqualFold(strings.TrimSpace(os.Getenv("PICKUP_EVENTS_ENABLED")), "true"),
		PickupPushURL:        strings.TrimSpace(os.Getenv("PICKUP_PUSH_URL")),
		OrderCreatedPushURL:  strings.TrimSpace(os.Getenv("ORDER_CREATED_PUSH_URL")),
		// A 512 MB instance holds thousands of idle SSE streams; the cap keeps
		// a reconnect storm from exhausting memory.
		MaxStreams: getEnvInt("MAX_STREAMS", 4000),
		// A staff member or owner has a few devices and tabs, not dozens.
		MaxStreamsPerSubject: getEnvInt("MAX_STREAMS_PER_SUBJECT", 16),
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("configuration validation failed: %w", err)
	}

	return cfg, nil
}

// Validate ensures core configuration parameters are satisfied.
func (c *Config) Validate() error {
	if c.RedisURL != "" && (c.EventRetention < 100 || c.EventRetention > 100000 || c.ListenerLeaderKey == 0) {
		return fmt.Errorf("shared mode requires EVENT_RETENTION between 100 and 100000 and nonzero LISTENER_LEADER_KEY")
	}
	if c.MaxStreams <= 0 || c.MaxStreamsPerSubject <= 0 {
		return fmt.Errorf("MAX_STREAMS and MAX_STREAMS_PER_SUBJECT must be positive")
	}
	if c.Port == "" {
		return fmt.Errorf("PORT environment variable must not be empty")
	}
	if c.APISecret == "" {
		return fmt.Errorf("API_SECRET must be set for authenticated streams and broadcasts")
	}
	if c.PickupEventsEnabled && c.DatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL must be set when PICKUP_EVENTS_ENABLED is true")
	}
	if c.OrderCreatedPushURL != "" {
		if c.DatabaseURL == "" {
			return fmt.Errorf("DATABASE_URL must be set when ORDER_CREATED_PUSH_URL is configured")
		}
		parsed, err := url.Parse(c.OrderCreatedPushURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
			return fmt.Errorf("ORDER_CREATED_PUSH_URL must be an absolute http(s) URL without credentials or a fragment")
		}
	}
	if c.PickupPushURL != "" {
		parsed, err := url.Parse(c.PickupPushURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("PICKUP_PUSH_URL must be an absolute http(s) URL")
		}
	}
	return nil
}

func getEnv(key, defaultVal string) string {
	if val, ok := os.LookupEnv(key); ok && strings.TrimSpace(val) != "" {
		return strings.TrimSpace(val)
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	if val, ok := os.LookupEnv(key); ok {
		if parsed, err := strconv.Atoi(strings.TrimSpace(val)); err == nil {
			return parsed
		}
	}
	return defaultVal
}
