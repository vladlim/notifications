package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/vladlim/notifications/notifications_service/internal/requestctx"
	"github.com/vladlim/notifications/notifications_service/internal/service/notification"
)

func (h *handler) writeHTTPError(
	ctx context.Context,
	w http.ResponseWriter,
	code int,
	err error,
	details ...interface{},
) {
	h.logger.ErrorContext(
		ctx,
		"HTTP request failed",
		slog.String("request_id", requestctx.RequestID(ctx)),
		slog.Int("status", code),
		slog.Any("error", err),
	)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(UnifiedError{
		StatusCode: code,
		Error:      err.Error(),
		Details:    details,
	})
}

func (h *handler) handleServiceError(err error) int {
	switch {
	case errors.Is(err, notification.ErrInvalidMessage),
		errors.Is(err, notification.ErrUnknownMsgType):
		return http.StatusBadRequest
	case errors.Is(err, notification.ErrIdempotencyConflict),
		errors.Is(err, notification.ErrAlreadyProcessing):
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}
