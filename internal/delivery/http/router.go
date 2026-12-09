package http

import (
	"net/http"

	"github.com/havren/serva-realtime/internal/application/usecase"
	"github.com/havren/serva-realtime/internal/delivery/http/v1/handlers"
	"github.com/havren/serva-realtime/internal/delivery/http/v1/middleware"
	"github.com/havren/serva-realtime/pkg/config"
	"github.com/havren/serva-realtime/pkg/response"
	"github.com/havren/serva-realtime/pkg/validator"
)

// RouterDeps holds all usecase dependencies required to build the HTTP router.
type RouterDeps struct {
	Config           *config.Config
	HealthUseCase    *usecase.HealthUseCase
	StreamUseCase    *usecase.StreamUseCase
	BroadcastUseCase *usecase.BroadcastUseCase
	PresenceUseCase  *usecase.PresenceUseCase
	PushUseCase      *usecase.PushUseCase
	PickupStream     *handlers.PickupStream
}

// NewRouter constructs the complete HTTP handler pipeline.
func NewRouter(deps *RouterDeps) http.Handler {
	mux := http.NewServeMux()

	// 1. Health & Readiness
	healthHandler := handlers.NewHealthHandler(deps.HealthUseCase)
	// Public liveness must not expose customer tokens from channel statistics.
	liveness := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { response.Success(w, map[string]string{"status": "ok"}) })
	mux.Handle("GET /health", liveness)
	mux.Handle("GET /healthz", liveness)
	mux.Handle("GET /readyz", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !deps.StreamUseCase.IsReady() {
			response.Error(w, http.StatusServiceUnavailable, "not ready")
			return
		}
		response.Success(w, map[string]string{"status": "ok"})
	}))
	mux.Handle("GET /api/v1/metrics", middleware.RequireAPIKey(deps.Config.APISecret)(healthHandler))
	mux.Handle("GET /api/v1/branches/{branch}/presence", middleware.RequireAPIKey(deps.Config.APISecret)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		branch := r.PathValue("branch")
		if validator.ValidateChannel("branch:"+branch+":cashier") != nil {
			response.Error(w, 400, "invalid branch")
			return
		}
		response.Success(w, deps.StreamUseCase.BranchPresence(branch))
	})))

	// 2. Server-Sent Events (both /stream and /api/stream supported)
	streamHandler := handlers.NewStreamHandler(deps.StreamUseCase, deps.Config.HeartbeatSecs)
	mux.Handle("GET /stream", middleware.RequireStreamTicket(deps.Config.APISecret)(streamHandler))
	mux.Handle("GET /api/stream", middleware.RequireStreamTicket(deps.Config.APISecret)(streamHandler))
	mux.Handle("GET /staff/stream", middleware.RequireStaffStreamTicket(deps.Config.APISecret)(handlers.NewStaffStreamHandler(deps.StreamUseCase)))
	if deps.PickupStream != nil {
		mux.Handle("GET /staff/pickup-stream", deps.PickupStream)
		mux.HandleFunc("POST /staff/pickup-stream/renew", deps.PickupStream.Renew)
	}

	// 3. Fast-Path Broadcast API (protected with API secret)
	broadcastHandler := handlers.NewBroadcastHandler(deps.BroadcastUseCase)
	mux.Handle("POST /api/v1/broadcast", middleware.RequireAPIKey(deps.Config.APISecret)(broadcastHandler))

	// 4. Live Table Presence & Lock Management (Uber-style concurrency)
	if deps.PresenceUseCase != nil {
		presenceHandler := handlers.NewPresenceHandler(deps.PresenceUseCase)
		mux.Handle("POST /api/v1/presence/lock", middleware.RequireAPIKey(deps.Config.APISecret)(http.HandlerFunc(presenceHandler.HandleLock)))
		mux.Handle("POST /api/v1/presence/unlock", middleware.RequireAPIKey(deps.Config.APISecret)(http.HandlerFunc(presenceHandler.HandleUnlock)))
		mux.Handle("GET /api/v1/presence", middleware.RequireAPIKey(deps.Config.APISecret)(http.HandlerFunc(presenceHandler.HandleList)))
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
