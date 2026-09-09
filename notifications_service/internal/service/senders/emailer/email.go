package emailer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	netmail "net/mail"
	"strings"
	"time"

	"github.com/vladlim/notifications/notifications_service/internal/requestctx"
	mail "github.com/wneessen/go-mail"
)

type Config struct {
	Host     string
	Username string
	Password string
	Port     int

	FromEmail string
	FromName  string

	Logger *slog.Logger
}

type emailSender struct {
	fromEmail string
	fromName  string
	host      string
	port      int

	smtpClient *mail.Client

	logger *slog.Logger
}

func New(cfg Config) (*emailSender, error) {
	if strings.TrimSpace(cfg.Host) == "" {
		return nil, fmt.Errorf("SMTP host is required")
	}
	if cfg.Port <= 0 || cfg.Port > 65535 {
		return nil, fmt.Errorf("invalid SMTP port: %d", cfg.Port)
	}
	if strings.TrimSpace(cfg.Username) == "" {
		return nil, fmt.Errorf("SMTP username is required")
	}
	if strings.TrimSpace(cfg.Password) == "" {
		return nil, fmt.Errorf("SMTP password is required")
	}
	if strings.TrimSpace(cfg.FromEmail) == "" {
		return nil, fmt.Errorf("sender email is required")
	}
	if _, err := netmail.ParseAddress(cfg.FromEmail); err != nil {
		return nil, fmt.Errorf("invalid sender email: %w", err)
	}
	if strings.TrimSpace(cfg.FromName) == "" {
		return nil, fmt.Errorf("sender name is required")
	}
	if cfg.Logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	client, err := mail.NewClient(
		cfg.Host,
		mail.WithPort(cfg.Port),
		mail.WithTLSPolicy(mail.TLSMandatory),
		mail.WithSMTPAuth(mail.SMTPAuthLogin),
		mail.WithUsername(cfg.Username),
		mail.WithPassword(cfg.Password),
	)
	if err != nil {
		return nil, fmt.Errorf("error init smtp client: %w", err)
	}

	return &emailSender{
		fromEmail: cfg.FromEmail,
		fromName:  cfg.FromName,
		host:      cfg.Host,
		port:      cfg.Port,

		smtpClient: client,

		logger: cfg.Logger,
	}, nil
}

func (s *emailSender) SendEmail(ctx context.Context, msg EmailMessage) error {
	startedAt := time.Now()
	requestID := requestctx.RequestID(ctx)
	s.logger.InfoContext(
		ctx,
		"SMTP send started",
		slog.String("request_id", requestID),
		slog.String("smtp_host", s.host),
		slog.Int("smtp_port", s.port),
		slog.Int("recipient_count", len(msg.To)),
	)

	message := mail.NewMsg()

	if err := message.FromFormat(
		s.fromName,
		s.fromEmail,
	); err != nil {
		return fmt.Errorf("set From header: %w", err)
	}

	if err := message.To(msg.To...); err != nil {
		return fmt.Errorf("set To header: %w", err)
	}

	message.Subject(msg.Subject)

	message.SetBodyString(mail.TypeTextHTML, msg.Body)

	if err := s.smtpClient.DialAndSendWithContext(
		ctx,
		message,
	); err != nil {
		s.logger.ErrorContext(
			ctx,
			"SMTP send failed",
			slog.String("request_id", requestID),
			slog.String("smtp_host", s.host),
			slog.Int("smtp_port", s.port),
			slog.Int("recipient_count", len(msg.To)),
			slog.Duration("duration", time.Since(startedAt)),
			slog.Bool("retryable", IsRetryable(err)),
			slog.Any("error", err),
		)
		return fmt.Errorf("send email: %w", err)
	}

	s.logger.InfoContext(
		ctx,
		"SMTP send completed",
		slog.String("request_id", requestID),
		slog.String("smtp_host", s.host),
		slog.Int("smtp_port", s.port),
		slog.Int("recipient_count", len(msg.To)),
		slog.Duration("duration", time.Since(startedAt)),
	)

	return nil
}

func IsRetryable(err error) bool {
	var sendErr *mail.SendError
	if errors.As(err, &sendErr) {
		return sendErr.IsTemp()
	}

	var netErr net.Error
	return errors.As(err, &netErr) && (netErr.Timeout() || netErr.Temporary())
}
