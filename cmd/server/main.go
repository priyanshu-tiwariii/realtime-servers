package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/havren/serva-realtime/internal/application/ports"
	"github.com/havren/serva-realtime/internal/application/usecase"
	delivery "github.com/havren/serva-realtime/internal/delivery/http"
	"github.com/havren/serva-realtime/internal/delivery/http/v1/handlers"
	"github.com/havren/serva-realtime/internal/infrastructure/broker"
	"github.com/havren/serva-realtime/internal/infrastructure/pinger"
	"github.com/havren/serva-realtime/internal/infrastructure/postgres"
	"github.com/havren/serva-realtime/internal/infrastructure/presence"
	"github.com/havren/serva-realtime/internal/infrastructure/shared"
	"github.com/havren/serva-realtime/pkg/config"
	"github.com/redis/go-redis/v9"
)

func main() {
	log.Println("==========================================================")
	log.Println("  SERVA REALTIME DISPATCH ENGINE")
	log.Println("  Enterprise High-Speed Microservice (Go 1.23)")
	log.Println("  Architecture: Clean / Hexagonal (Ports & Adapters)")
	log.Println("==========================================================")

	// 1. Load strongly-typed configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("[main] Fatal configuration error: %v", err)
	}

	log.Printf("[main] Environment: %s | Port: %s", cfg.Environment, cfg.Port)

	// 2. Initialize Infrastructure Layer (Adapters)
	localBroker := broker.NewMemoryBroker()
	var eventBroker ports.EventBroker = localBroker
	var presenceMgr ports.PresenceManager = presence.NewMemoryPresenceManager()
	var redisClient *redis.Client
	if cfg.RedisURL != "" {
		opts, err := redis.ParseURL(cfg.RedisURL)
		if err != nil {
			log.Fatal("[main] invalid REDIS_URL")
		}
		opts.DialTimeout = 3 * time.Second
		opts.ReadTimeout = 3 * time.Second
		opts.WriteTimeout = 3 * time.Second
		opts.ContextTimeoutEnabled = true
		// Retrying an ambiguous append can duplicate an event. Clients may retry explicitly.
		opts.MaxRetries = -1
		redisClient = redis.NewClient(opts)
		localBroker.DisableLocalPresence()
		sharedBroker, err := shared.NewBroker(redisClient, localBroker, cfg.RedisNamespace, int64(cfg.EventRetention))
		if err != nil {
			log.Fatalf("[main] shared broker startup failed: %v", err)
		}
		eventBroker = sharedBroker
		presenceMgr.Close()
		presenceMgr = shared.NewPresence(redisClient, cfg.RedisNamespace)
	}
	// The durable event log replays reconnect gaps for clients and the listener.
	var eventStore *postgres.EventStore
	if cfg.DatabaseURL != "" {
		eventStore, err = postgres.NewEventStore(context.Background(), cfg.DatabaseURL)
		if err != nil {
			log.Fatalf("[main] invalid event store configuration: %v", err)
		}
		defer eventStore.Close()
	}
	var store ports.EventStore
	if eventStore != nil {
		store = eventStore
	}
	dbListener := postgres.NewPostgresListener(cfg.DatabaseURL, eventBroker, store)
	if redisClient != nil {
		dbListener.LeaderKey = cfg.ListenerLeaderKey
	}
	keepAlivePinger := pinger.NewHTTPPinger(cfg.SelfPingURL, cfg.SelfPingIntervalSecs)

	// 3. Initialize Application Layer (Use Cases)
	healthUseCase := usecase.NewHealthUseCase(eventBroker, dbListener)
	streamUseCase := usecase.NewStreamUseCase(eventBroker, dbListener).WithEventStore(store)
	broadcastUseCase := usecase.NewBroadcastUseCase(eventBroker)
	presenceUseCase := usecase.NewPresenceUseCase(presenceMgr, eventBroker)

	pickupCtx, stopPickup := context.WithCancel(context.Background())
	defer stopPickup()
	var pickupStream *handlers.PickupStream
	var pickupRelay *postgres.PickupRelay
	if cfg.PickupEventsEnabled {
		var err error
		pickupRelay, err = postgres.NewPickupRelay(pickupCtx, cfg.DatabaseURL, eventBroker, cfg.PickupPushURL, cfg.APISecret)
		if err != nil {
			log.Fatalf("[main] invalid pickup relay configuration: %v", err)
		}
		pickupStream = &handlers.PickupStream{Access: pickupRelay, Branch: streamUseCase, Broker: eventBroker, Secret: cfg.APISecret}
		pickupRelay.Start(pickupCtx, cfg.DatabaseURL)
	}

	var orderPushRelay *postgres.OrderPushRelay
	if cfg.OrderCreatedPushURL != "" {
		orderPushRelay, err = postgres.NewOrderPushRelay(pickupCtx, cfg.DatabaseURL, cfg.OrderCreatedPushURL, cfg.APISecret)
		if err != nil {
			log.Fatal("[main] invalid new-order push relay configuration")
		}
		orderPushRelay.Start(pickupCtx)
	}

	// 4. Initialize Delivery Layer (HTTP Router & Server)
	router := delivery.NewRouter(&delivery.RouterDeps{
		Config:           cfg,
		HealthUseCase:    healthUseCase,
		StreamUseCase:    streamUseCase,
		BroadcastUseCase: broadcastUseCase,
		PresenceUseCase:  presenceUseCase,
		PickupStream:     pickupStream,
	})
	srv := delivery.NewServer(cfg, router)

	// 5. Start background worker loops
	dbListener.Start()
	keepAlivePinger.Start()

	go func() {
		log.Printf("[main] Realtime Server actively listening on :%s", cfg.Port)
		if err := srv.Start(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[main] Server failed to start: %v", err)
		}
	}()

	// 6. Graceful Shutdown on OS termination signals (SIGINT, SIGTERM)
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

	sig := <-quit
	log.Printf("[main] Received OS termination signal (%v). Commencing graceful shutdown...", sig)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Stop admitting requests before closing dependencies. Closing broker clients
	// releases long-lived SSE handlers while Shutdown waits for active requests.
	httpStopped := make(chan error, 1)
	go func() { httpStopped <- srv.Shutdown(shutdownCtx) }()

	keepAlivePinger.Stop()
	stopPickup()
	dbListener.Stop()
	presenceMgr.Close()
	eventBroker.Close()
	if redisClient != nil {
		_ = redisClient.Close()
	}

	if err := <-httpStopped; err != nil {
		log.Printf("[main] Force shutdown due to timeout: %v", err)
	} else {
		log.Println("[main] Server shutdown cleanly.")
	}
	if orderPushRelay != nil {
		orderPushRelay.Close()
	}
	if pickupRelay != nil {
		pickupRelay.Close()
	}

	log.Println("[main] Goodbye.")
}
