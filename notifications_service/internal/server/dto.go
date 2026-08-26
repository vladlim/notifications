package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/vladlim/notifications/notifications_service/internal/service/notification"
)

// Email

type SendEmailRequest struct {
	IdempotencyKey string
	To             []string `json:"to"`
	Subject        string   `json:"subject"`
	Body           string   `json:"body"`
}

func (*SendEmailRequest) From(r *http.Request) (*SendEmailRequest, error) {
	var req SendEmailRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		return nil, fmt.Errorf("error decoding request: %w", err)
	}

	idempotencyKey := r.Header.Get("Idempotency-Key")
	if strings.TrimSpace(idempotencyKey) == "" {
		return nil, errors.New("missing idempotency key")
	}

	req.IdempotencyKey = idempotencyKey

	return &req, nil
}

func (r *SendEmailRequest) ToServiceRequest() (*notification.EmailMessage, error) {
	key, err := uuid.Parse(r.IdempotencyKey)
	if err != nil {
		return nil, fmt.Errorf("error parsing idempotency key: %w", err)
	} else if key == uuid.Nil {
		return nil, errors.New("error nil idempotency key")
	}

	return &notification.EmailMessage{
		IdempotencyKey: key,
		To:             r.To,
		Subject:        r.Subject,
		Body:           r.Body,
	}, nil
}

// Push

type SendPushRequest struct {
	IdempotencyKey string
	To             []string `json:"to"`
	Title          string   `json:"title"`
	Body           string   `json:"body"`
	PhotoLink      string   `json:"photo_link"`
}

func (*SendPushRequest) From(r *http.Request) (*SendPushRequest, error) {
	var req SendPushRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		return nil, fmt.Errorf("error decoding request: %w", err)
	}

	idempotencyKey := r.Header.Get("Idempotency-Key")
	if strings.TrimSpace(idempotencyKey) == "" {
		return nil, errors.New("missing idempotency key")
	}

	req.IdempotencyKey = idempotencyKey

	return &req, nil
}

func (r *SendPushRequest) ToServiceRequest() (*notification.PushMessage, error) {
	key, err := uuid.Parse(r.IdempotencyKey)
	if err != nil {
		return nil, fmt.Errorf("error parsing idempotency key: %w", err)
	} else if key == uuid.Nil {
		return nil, errors.New("error nil idempotency key")
	}

	return &notification.PushMessage{
		IdempotencyKey: key,
		To:             r.To,
		Title:          r.Title,
		Body:           r.Body,
		PhotoLink:      r.PhotoLink,
	}, nil
}

func MessageTypeToService(msgType string) (notification.MessageType, error) {
	switch msgType {
	case string(notification.MessageTypeEmail):
		return notification.MessageTypeEmail, nil
	case string(notification.MessageTypePush):
		return notification.MessageTypePush, nil
	default:
		return notification.MessageTypeUnknown, fmt.Errorf("unknown message type: %s", msgType)
	}
}

type UnifiedError struct {
	StatusCode int           `json:"code"`
	Error      string        `json:"error"`
	Details    []interface{} `json:"details"`
}
