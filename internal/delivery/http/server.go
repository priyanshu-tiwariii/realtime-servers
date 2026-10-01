package http

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/havren/thaliq-realtime/pkg/config"
)

// Server wraps http.Server with lifecycle controls.
type Server struct {
	httpServer *http.Server
}

// NewServer initializes the HTTP server on the configured port.
func NewServer(cfg *config.Config, handler http.Handler) *Server {
	return &Server{
		httpServer: &http.Server{
			Addr:              fmt.Sprintf(":%s", cfg.Port),
			Handler:           handler,
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       120 * time.Second,
		},
	}
}

// Start initiates listening for incoming connections.
func (s *Server) Start() error {
	return s.httpServer.ListenAndServe()
}

// Shutdown executes a graceful shutdown within the supplied context deadline.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}
