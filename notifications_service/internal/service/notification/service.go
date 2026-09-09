package notification

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/google/uuid"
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
	ClaimNotification(
		ctx context.Context,
		idempotencyKey uuid.UUID,
		payloadHash string,
		leaseDuration time.Duration,
	) (processingToken uuid.UUID, acquired bool, err error)
	MarkNotificationSent(ctx context.Context, idempotencyKey, processingToken uuid.UUID) error
	MarkNotificationFailed(
		ctx context.Context,
		idempotencyKey uuid.UUID,
		processingToken uuid.UUID,
		processErr error,
	) error
	ReleaseNotification(ctx context.Context, idempotencyKey, processingToken uuid.UUID) error
}

type Config struct {
	EmailSender EmailSender
	PushSender  PushSender
	InboxRepo   InboxRepo

	Logger *slog.Logger

	RetryConfig RetryConfig
	InboxConfig InboxConfig
}

type RetryConfig struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

type InboxConfig struct {
	ProcessingTimeout time.Duration
	LeaseDuration     time.Duration
}

type notificationService struct {
	emailSender EmailSender
	pushSender  PushSender
	inboxRepo   InboxRepo

	logger *slog.Logger

	retryCfg *RetryConfig
	inboxCfg *InboxConfig
}

func New(cfg Config) (*notificationService, error) {
	if cfg.EmailSender == nil {
		return nil, fmt.Errorf("email sender is required")
	}
	if cfg.PushSender == nil {
		return nil, fmt.Errorf("push sender is required")
	}
	if cfg.InboxRepo == nil {
		return nil, fmt.Errorf("inbox repository is required")
	}
	if cfg.Logger == nil {
		return nil, fmt.Errorf("logger is required")
	}
	if cfg.InboxConfig.ProcessingTimeout <= 0 {
		return nil, fmt.Errorf("inbox processing timeout must be positive")
	}
	if cfg.InboxConfig.LeaseDuration <= cfg.InboxConfig.ProcessingTimeout {
		return nil, fmt.Errorf("inbox lease duration must be greater than processing timeout")
	}
	if cfg.RetryConfig.MaxAttempts <= 0 {
		return nil, fmt.Errorf("retry max attempts must be positive")
	}
	if cfg.RetryConfig.InitialDelay <= 0 {
		return nil, fmt.Errorf("retry initial delay must be positive")
	}
	if cfg.RetryConfig.MaxDelay < cfg.RetryConfig.InitialDelay {
		return nil, fmt.Errorf("retry max delay must not be less than initial delay")
	}

	retryConfig := cfg.RetryConfig
	inboxConfig := cfg.InboxConfig
	return &notificationService{
		emailSender: cfg.EmailSender,
		pushSender:  cfg.PushSender,
		inboxRepo:   cfg.InboxRepo,
		logger:      cfg.Logger,
		retryCfg:    &retryConfig,
		inboxCfg:    &inboxConfig,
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
	if emailMsg.IdempotencyKey == uuid.Nil {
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

	return s.processNotification(ctx, emailMsg, func(ctx context.Context) error {
		return s.emailSender.SendEmail(ctx, emailer.EmailMessage{
			To:      emailMsg.To,
			Subject: emailMsg.Subject,
			Body:    emailMsg.Body,
		})
	}, emailer.IsRetryable)
}

func (s *notificationService) SendPush(
	ctx context.Context,
	pushMsg *PushMessage,
) error {
	if pushMsg == nil {
		return fmt.Errorf("%w: push message is nil", ErrInvalidMessage)
	}
	if pushMsg.IdempotencyKey == uuid.Nil {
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

	return s.processNotification(ctx, pushMsg, func(ctx context.Context) error {
		return s.pushSender.SendPush(ctx, pusher.PushMessage{
			To:        pushMsg.To,
			Title:     pushMsg.Title,
			Body:      pushMsg.Body,
			PhotoLink: pushMsg.PhotoLink,
		})
	}, func(error) bool { return false })
}

func (s *notificationService) processNotification(
	ctx context.Context,
	msg NotificationMessage,
	process func(context.Context) error,
	shouldRetry func(error) bool,
) error {
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal notification for inbox: %w", err)
	}
	payloadHash := fmt.Sprintf("%x", sha256.Sum256(append([]byte(msg.Type()+"\x00"), payload...)))

	processingToken, acquired, err := s.inboxRepo.ClaimNotification(
		ctx,
		msg.Key(),
		payloadHash,
		s.inboxCfg.LeaseDuration,
	)
	if err != nil {
		return fmt.Errorf("claim notification in inbox: %w", err)
	}
	if !acquired {
		s.logger.InfoContext(
			ctx,
			"notification already claimed",
			slog.String("idempotency_key", msg.Key().String()),
		)
		return nil
	}

	processingCtx, cancel := context.WithTimeout(ctx, s.inboxCfg.ProcessingTimeout)
	defer cancel()

	processErr := s.processWithRetry(processingCtx, process, shouldRetry)
	finalizeCtx, finalizeCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer finalizeCancel()

	if processErr == nil {
		if err := s.inboxRepo.MarkNotificationSent(
			finalizeCtx,
			msg.Key(),
			processingToken,
		); err != nil {
			return fmt.Errorf("finalize sent notification: %w", err)
		}
		return nil
	}

	if errors.Is(processErr, context.Canceled) || errors.Is(processErr, context.DeadlineExceeded) {
		if err := s.inboxRepo.ReleaseNotification(
			finalizeCtx,
			msg.Key(),
			processingToken,
		); err != nil {
			return errors.Join(processErr, fmt.Errorf("release inbox claim: %w", err))
		}
		return processErr
	}

	if err := s.inboxRepo.MarkNotificationFailed(
		finalizeCtx,
		msg.Key(),
		processingToken,
		processErr,
	); err != nil {
		return errors.Join(processErr, fmt.Errorf("mark inbox notification failed: %w", err))
	}
	return processErr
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
