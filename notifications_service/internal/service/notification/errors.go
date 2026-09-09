package notification

import "errors"

var (
	ErrUnknownMsgType      = errors.New("unknown message type")
	ErrInvalidMessage      = errors.New("invalid notification message")
	ErrIdempotencyConflict = errors.New("idempotency key is already used for another notification")
	ErrPreviouslyFailed    = errors.New("notification processing previously failed")
	ErrAlreadyProcessing   = errors.New("notification is already being processed")
)
