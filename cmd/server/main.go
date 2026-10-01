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

	"github.com/havren/thaliq-realtime/internal/application/usecase"
	delivery "github.com/havren/thaliq-realtime/internal/delivery/http"
	"github.com/havren/thaliq-realtime/internal/infrastructure/broker"
	"github.com/havren/thaliq-realtime/internal/infrastructure/buffer"
	"github.com/havren/thaliq-realtime/internal/infrastructure/pinger"
	"github.com/havren/thaliq-realtime/internal/infrastructure/postgres"
	"github.com/havren/thaliq-realtime/internal/infrastructure/presence"
	"github.com/havren/thaliq-realtime/internal/infrastructure/push"
	"github.com/havren/thaliq-realtime/pkg/config"
)

func main() {
	log.Println("==========================================================")
	log.Println("  THALIQ REALTIME DISPATCH ENGINE")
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
	eventBuffer := buffer.NewRingBuffer(50) // 50 events per channel memory buffer
	eventBroker := broker.NewMemoryBroker(eventBuffer)
	dbListener := postgres.NewPostgresListener(cfg.DatabaseURL, eventBroker)
	keepAlivePinger := pinger.NewHTTPPinger(cfg.SelfPingURL, cfg.SelfPingIntervalSecs)
	presenceMgr := presence.NewMemoryPresenceManager()
	pushDispatcher := push.NewWorkerPool(20)

	// 3. Initialize Application Layer (Use Cases)
	healthUseCase := usecase.NewHealthUseCase(eventBroker, dbListener)
	streamUseCase := usecase.NewStreamUseCase(eventBroker, dbListener)
	broadcastUseCase := usecase.NewBroadcastUseCase(eventBroker)
	presenceUseCase := usecase.NewPresenceUseCase(presenceMgr, eventBroker)
	pushUseCase := usecase.NewPushUseCase(pushDispatcher)

	// 4. Initialize Delivery Layer (HTTP Router & Server)
	router := delivery.NewRouter(&delivery.RouterDeps{
		Config:           cfg,
		HealthUseCase:    healthUseCase,
		StreamUseCase:    streamUseCase,
		BroadcastUseCase: broadcastUseCase,
		PresenceUseCase:  presenceUseCase,
		PushUseCase:      pushUseCase,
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

	keepAlivePinger.Stop()
	dbListener.Stop()
	presenceMgr.Close()
	pushDispatcher.Close()
	eventBroker.Close()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("[main] Force shutdown due to timeout: %v", err)
	} else {
		log.Println("[main] Server shutdown cleanly.")
	}

	log.Println("[main] Goodbye.")
}
