package notification

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/vladlim/notifications/notifications_service/internal/service/senders/emailer"
	"github.com/vladlim/notifications/notifications_service/internal/service/senders/pusher"
)

type EmailSender interface {
	SendEmail(ctx context.Context, msg emailer.EmailMessage) error
}

type PushSender interface {
	SendPush(ctx context.Context, msg pusher.PushMessage) error
}

type InboxRepo interface {
}

type Config struct {
	EmailSender EmailSender
	PushSender  PushSender
	InboxRepo   InboxRepo

	Logger *slog.Logger

	RetryConfig RetryConfig
}

type RetryConfig struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

type notificationService struct {
	emailSender EmailSender
	pushSender  PushSender
	inboxRepo   InboxRepo

	logger *slog.Logger

	retryCfg *RetryConfig
}

func New(cfg Config) (*notificationService, error) {
	if cfg.EmailSender == nil {
		return nil, fmt.Errorf("email sender is required")
	}
	if cfg.PushSender == nil {
		return nil, fmt.Errorf("push sender is required")
	}
	if cfg.Logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	retryConfig := cfg.RetryConfig
	return &notificationService{
		emailSender: cfg.EmailSender,
		pushSender:  cfg.PushSender,
		inboxRepo:   cfg.InboxRepo,
		logger:      cfg.Logger,
		retryCfg:    &retryConfig,
	}, nil
}

func (s *notificationService) Send(ctx context.Context, msg NotificationRawMessage) error {
	switch msg.MessageType {
	case MessageTypeEmail:
		var emailMsg EmailMessage
		if err := json.Unmarshal(msg.Payload, &emailMsg); err != nil {
			return fmt.Errorf("error decoding message payload: %w", err)
		}

		return s.SendEmail(ctx, &emailMsg)
	case MessageTypePush:
		var pushMsg PushMessage
		if err := json.Unmarshal(msg.Payload, &pushMsg); err != nil {
			return fmt.Errorf("error decoding message payload: %w", err)
		}

		return s.SendPush(ctx, &pushMsg)
	default:
		return ErrUnknownMsgType
	}
}

func (s *notificationService) SendEmail(
	ctx context.Context,
	emailMsg *EmailMessage,
) error {
	if emailMsg == nil {
		return fmt.Errorf("%w: email message is nil", ErrInvalidMessage)
	}
	if emailMsg.IdempotencyKey.String() == "00000000-0000-0000-0000-000000000000" {
		return fmt.Errorf("%w: idempotency_key is required", ErrInvalidMessage)
	}
	if len(emailMsg.To) == 0 {
		return fmt.Errorf("%w: at least one recipient is required", ErrInvalidMessage)
	}
	if strings.TrimSpace(emailMsg.Subject) == "" {
		return fmt.Errorf("%w: subject is required", ErrInvalidMessage)
	}
	if strings.TrimSpace(emailMsg.Body) == "" {
		return fmt.Errorf("%w: body is required", ErrInvalidMessage)
	}

	// check idempotency key

	if err := s.processWithRetry(ctx, func(ctx context.Context) error {
		return s.emailSender.SendEmail(ctx, emailer.EmailMessage{
			To:      emailMsg.To,
			Subject: emailMsg.Subject,
			Body:    emailMsg.Body,
		})
	}, emailer.IsRetryable); err != nil {
		return err
	}

	return nil
}

func (s *notificationService) SendPush(
	ctx context.Context,
	pushMsg *PushMessage,
) error {
	if pushMsg == nil {
		return fmt.Errorf("%w: push message is nil", ErrInvalidMessage)
	}
	if pushMsg.IdempotencyKey.String() == "00000000-0000-0000-0000-000000000000" {
		return fmt.Errorf("%w: idempotency_key is required", ErrInvalidMessage)
	}
	if len(pushMsg.To) == 0 {
		return fmt.Errorf("%w: at least one recipient is required", ErrInvalidMessage)
	}
	if strings.TrimSpace(pushMsg.Title) == "" {
		return fmt.Errorf("%w: title is required", ErrInvalidMessage)
	}
	if strings.TrimSpace(pushMsg.Body) == "" {
		return fmt.Errorf("%w: body is required", ErrInvalidMessage)
	}

	// check idempotency key

	if err := s.processWithRetry(ctx, func(ctx context.Context) error {
		return s.pushSender.SendPush(ctx, pusher.PushMessage{
			To:        pushMsg.To,
			Title:     pushMsg.Title,
			Body:      pushMsg.Body,
			PhotoLink: pushMsg.PhotoLink,
		})
	}, func(error) bool { return false }); err != nil {
		return err
	}

	return nil
}

func (s *notificationService) processWithRetry(
	ctx context.Context,
	fn func(context.Context) error,
	shouldRetry func(error) bool,
) error {
	delay := s.retryCfg.InitialDelay
	var lastErr error

	for attempt := 1; attempt <= s.retryCfg.MaxAttempts; attempt++ {
		// ctx.Done() check
		if err := ctx.Err(); err != nil {
			return err
		}

		err := fn(ctx)
		if err == nil {
			return nil
		}

		lastErr = err
		if !shouldRetry(err) {
			return err
		}

		if attempt == s.retryCfg.MaxAttempts {
			return fmt.Errorf(
				"error process after %d attempts: %w",
				s.retryCfg.MaxAttempts,
				lastErr,
			)
		}

		wait := equalJitter(delay)

		if err := waitForRetry(ctx, wait); err != nil {
			return fmt.Errorf(
				"wait before retry: %w",
				err,
			)
		}

		if delay >= s.retryCfg.MaxDelay {
			delay = s.retryCfg.MaxDelay
		} else if delay > s.retryCfg.MaxDelay/2 {
			delay = s.retryCfg.MaxDelay
		} else {
			delay *= 2
		}
	}

	return lastErr
}

func equalJitter(delay time.Duration) time.Duration {
	half := delay / 2

	if half == 0 {
		return delay
	}

	jitter := time.Duration(
		rand.Int64N(int64(delay-half) + 1),
	)

	return half + jitter
}

func waitForRetry(
	ctx context.Context,
	delay time.Duration,
) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()

	case <-timer.C:
		return nil
	}
}
