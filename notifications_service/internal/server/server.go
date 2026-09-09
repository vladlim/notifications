package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"
)

type server struct {
	server *http.Server
}

type ServerConfig struct {
	Addr              string
	Handler           http.Handler
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
}

func NewServer(cfg ServerConfig) (*server, error) {
	if cfg.Handler == nil {
		return nil, fmt.Errorf("HTTP handler is required")
	}
	if cfg.Addr == "" {
		return nil, fmt.Errorf("HTTP address is required")
	}
	if cfg.ReadHeaderTimeout <= 0 {
		return nil, fmt.Errorf("HTTP read header timeout must be positive")
	}
	if cfg.ReadTimeout <= 0 {
		return nil, fmt.Errorf("HTTP read timeout must be positive")
	}
	if cfg.WriteTimeout <= 0 {
		return nil, fmt.Errorf("HTTP write timeout must be positive")
	}
	if cfg.IdleTimeout <= 0 {
		return nil, fmt.Errorf("HTTP idle timeout must be positive")
	}

	return &server{
		server: &http.Server{
			Addr:              cfg.Addr,
			Handler:           cfg.Handler,
			ReadHeaderTimeout: cfg.ReadHeaderTimeout,
			ReadTimeout:       cfg.ReadTimeout,
			WriteTimeout:      cfg.WriteTimeout,
			IdleTimeout:       cfg.IdleTimeout,
		},
	}, nil
}

func (s *server) Run() error {
	if err := s.server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve HTTP: %w", err)
	}

	return nil
}

func (s *server) Shutdown(ctx context.Context) error {
	if err := s.server.Shutdown(ctx); err != nil {
		return fmt.Errorf("shutdown HTTP server: %w", err)
	}

	return nil
}
