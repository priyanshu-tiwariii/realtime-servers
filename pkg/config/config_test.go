package config

import "testing"

func TestLoadValidation(t *testing.T) {
	t.Setenv("PORT", "8080")
	t.Setenv("API_SECRET", "super-secret-value")
	t.Setenv("DATABASE_URL", "")
	t.Setenv("REDIS_URL", "")
	t.Setenv("PICKUP_EVENTS_ENABLED", "false")
	t.Setenv("PICKUP_PUSH_URL", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected valid baseline config, got error: %v", err)
	}
	if cfg.PickupEventsEnabled {
		t.Fatal("expected PickupEventsEnabled=false")
	}

	t.Setenv("PICKUP_EVENTS_ENABLED", "true")
	if _, err := Load(); err == nil {
		t.Fatal("expected error when PICKUP_EVENTS_ENABLED=true without DATABASE_URL")
	}

	t.Setenv("DATABASE_URL", "postgres://postgres:pass@localhost:5432/postgres?sslmode=disable")
	t.Setenv("PICKUP_PUSH_URL", "ftp://invalid.example.com/push")
	if _, err := Load(); err == nil {
		t.Fatal("expected error for non-http PICKUP_PUSH_URL")
	}

	t.Setenv("PICKUP_PUSH_URL", "https://pos.example.com/api/internal/pickup-relay-push")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("expected valid pickup config, got error: %v", err)
	}
	if !cfg.PickupEventsEnabled || cfg.PickupPushURL != "https://pos.example.com/api/internal/pickup-relay-push" {
		t.Fatalf("unexpected pickup config: %+v", cfg)
	}
}
