package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"

	"github.com/vladlim/notifications/notifications_service/internal/requestctx"
	"github.com/vladlim/notifications/notifications_service/internal/service/notification"
)

type NotificationService interface {
	SendPush(ctx context.Context, msg *notification.PushMessage) error
	SendEmail(ctx context.Context, msg *notification.EmailMessage) error
}

type HandlerConfig struct {
	NotificationService NotificationService
	Logger              *slog.Logger
}

type handler struct {
	notificationService NotificationService
	logger              *slog.Logger
}

func NewHandler(cfg HandlerConfig) (*handler, error) {
	if cfg.NotificationService == nil {
		return nil, fmt.Errorf("notification service is required")
	}
	if cfg.Logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	return &handler{
		notificationService: cfg.NotificationService,
		logger:              cfg.Logger,
	}, nil
}

func (h *handler) Routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /v1/notifications/push", h.SendPushHandler)
	mux.HandleFunc("POST /v1/notifications/email", h.SendEmailHandler)
	mux.HandleFunc("GET /health", h.Health)

	return h.logRequests(h.recoverPanic(mux))
}

func (h *handler) Health(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("healthy"))
}

func (h *handler) SendPushHandler(w http.ResponseWriter, r *http.Request) {
	req, err := new(SendPushRequest).From(r)
	if err != nil {
		h.writeHTTPError(r.Context(), w, http.StatusBadRequest, err)
		return
	}

	request, err := req.ToServiceRequest()
	if err != nil {
		h.writeHTTPError(r.Context(), w, http.StatusBadRequest, err)
		return
	}

	if err := h.notificationService.SendPush(r.Context(), request); err != nil {
		h.writeHTTPError(r.Context(), w, h.handleServiceError(err), err)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) SendEmailHandler(w http.ResponseWriter, r *http.Request) {
	req, err := new(SendEmailRequest).From(r)
	if err != nil {
		h.writeHTTPError(r.Context(), w, http.StatusBadRequest, err)
		return
	}

	request, err := req.ToServiceRequest()
	if err != nil {
		h.writeHTTPError(r.Context(), w, http.StatusBadRequest, err)
		return
	}

	if err := h.notificationService.SendEmail(r.Context(), request); err != nil {
		h.writeHTTPError(r.Context(), w, h.handleServiceError(err), err)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) recoverPanic(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				h.logger.ErrorContext(
					r.Context(),
					"HTTP handler panicked",
					slog.String("request_id", requestctx.RequestID(r.Context())),
					slog.Any("panic", recovered),
					slog.String("stack", string(debug.Stack())),
				)

				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(UnifiedError{
					StatusCode: http.StatusInternalServerError,
					Error:      "internal server error",
				})
			}
		}()

		next.ServeHTTP(w, r)
	})
}
