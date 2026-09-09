package notification

import (
	"encoding/json"

	"github.com/google/uuid"
)

type MessageType string

const (
	MessageTypeEmail   MessageType = "email"
	MessageTypePush    MessageType = "push"
	MessageTypeUnknown MessageType = "unknown"
)

type NotificationRawMessage struct {
	MessageType MessageType     `json:"message_type"`
	Payload     json.RawMessage `json:"payload"`
}

type NotificationMessage interface {
	Type() MessageType
	Key() uuid.UUID
}

type EmailMessage struct {
	IdempotencyKey uuid.UUID `json:"idempotency_key"`
	To             []string  `json:"to"`
	Subject        string    `json:"subject"`
	Body           string    `json:"body"`
}

type PushMessage struct {
	IdempotencyKey uuid.UUID `json:"idempotency_key"`
	To             []string  `json:"to"`
	Title          string    `json:"title"`
	Body           string    `json:"body"`
	PhotoLink      string    `json:"photo_link"`
}

func (*EmailMessage) Type() MessageType {
	return MessageTypeEmail
}

func (m *EmailMessage) Key() uuid.UUID {
	return m.IdempotencyKey
}

func (*PushMessage) Type() MessageType {
	return MessageTypePush
}

func (m *PushMessage) Key() uuid.UUID {
	return m.IdempotencyKey
}
