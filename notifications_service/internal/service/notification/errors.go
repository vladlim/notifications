package notification

import "errors"

var (
	ErrUnknownMsgType = errors.New("unknown message type")
	ErrInvalidMessage = errors.New("invalid notification message")
)
