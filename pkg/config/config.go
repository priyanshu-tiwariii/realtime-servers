package config

import (
	"fmt"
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
}

// Load reads and parses configuration from environment variables with safe defaults.
func Load() (*Config, error) {
	port := getEnv("PORT", "8080")
	dbURL := os.Getenv("DATABASE_URL")
	apiSecret := os.Getenv("API_SECRET")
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

	selfPingURL := os.Getenv("SELF_PING_URL")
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
		RedisURL:             os.Getenv("REDIS_URL"),
		RedisNamespace:       getEnv("REDIS_NAMESPACE", "serva"),
		EventRetention:       getEnvInt("EVENT_RETENTION", 10000),
		ListenerLeaderKey:    int64(getEnvInt("LISTENER_LEADER_KEY", 7365821)),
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
	if c.Port == "" {
		return fmt.Errorf("PORT environment variable must not be empty")
	}
	if c.APISecret == "" {
		return fmt.Errorf("API_SECRET must be set for authenticated streams and broadcasts")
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
