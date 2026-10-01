package http

import (
	"net/http"

	"github.com/havren/thaliq-realtime/internal/application/usecase"
	"github.com/havren/thaliq-realtime/internal/delivery/http/v1/handlers"
	"github.com/havren/thaliq-realtime/internal/delivery/http/v1/middleware"
	"github.com/havren/thaliq-realtime/pkg/config"
)

// RouterDeps holds all usecase dependencies required to build the HTTP router.
type RouterDeps struct {
	Config           *config.Config
	HealthUseCase    *usecase.HealthUseCase
	StreamUseCase    *usecase.StreamUseCase
	BroadcastUseCase *usecase.BroadcastUseCase
	PresenceUseCase  *usecase.PresenceUseCase
	PushUseCase      *usecase.PushUseCase
}

// NewRouter constructs the complete HTTP handler pipeline.
func NewRouter(deps *RouterDeps) http.Handler {
	mux := http.NewServeMux()

	// 1. Health & Readiness
	healthHandler := handlers.NewHealthHandler(deps.HealthUseCase)
	mux.Handle("GET /health", healthHandler)
	mux.Handle("GET /healthz", healthHandler)

	// 2. Server-Sent Events (both /stream and /api/stream supported)
	streamHandler := handlers.NewStreamHandler(deps.StreamUseCase, deps.Config.HeartbeatSecs)
	mux.Handle("GET /stream", streamHandler)
	mux.Handle("GET /api/stream", streamHandler)

	// 3. Fast-Path Broadcast API (protected with API secret)
	broadcastHandler := handlers.NewBroadcastHandler(deps.BroadcastUseCase)
	mux.Handle("POST /api/v1/broadcast", middleware.RequireAPIKey(deps.Config.APISecret)(broadcastHandler))

	// 4. Live Table Presence & Lock Management (Uber-style concurrency)
	if deps.PresenceUseCase != nil {
		presenceHandler := handlers.NewPresenceHandler(deps.PresenceUseCase)
		mux.HandleFunc("POST /api/v1/presence/lock", presenceHandler.HandleLock)
		mux.HandleFunc("POST /api/v1/presence/unlock", presenceHandler.HandleUnlock)
		mux.HandleFunc("GET /api/v1/presence", presenceHandler.HandleList)
	}

	// 5. Asynchronous Push Worker Pool (Zero-Wait Checkout)
	if deps.PushUseCase != nil {
		pushHandler := handlers.NewPushHandler(deps.PushUseCase)
		mux.Handle("POST /api/v1/push/dispatch", middleware.RequireAPIKey(deps.Config.APISecret)(pushHandler))
	}

	// 4. Global Middleware Stack: Recovery -> Logging -> CORS -> Mux
	return middleware.Recoverer(
		middleware.RequestLogger(
			middleware.CORS(deps.Config.AllowedOrigins)(mux),
		),
	)
}
