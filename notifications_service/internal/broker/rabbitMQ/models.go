package rabbitmq

import "encoding/json"

type NotificationMessage struct {
	MessageType string          `json:"message_type"`
	Payload     json.RawMessage `json:"payload"`
}
