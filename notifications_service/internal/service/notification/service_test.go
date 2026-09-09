package notification

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/vladlim/notifications/notifications_service/internal/service/senders/emailer"
	"github.com/vladlim/notifications/notifications_service/internal/service/senders/pusher"
)

type inboxStub struct {
	acquired   bool
	claimErr   error
	markedSent int
	markedFail int
	released   int
}

func (s *inboxStub) ClaimNotification(
	context.Context,
	uuid.UUID,
	string,
	time.Duration,
) (uuid.UUID, bool, error) {
	return uuid.New(), s.acquired, s.claimErr
}

func (s *inboxStub) MarkNotificationSent(context.Context, uuid.UUID, uuid.UUID) error {
	s.markedSent++
	return nil
}

func (s *inboxStub) MarkNotificationFailed(context.Context, uuid.UUID, uuid.UUID, error) error {
	s.markedFail++
	return nil
}

func (s *inboxStub) ReleaseNotification(context.Context, uuid.UUID, uuid.UUID) error {
	s.released++
	return nil
}

type emailSenderStub struct {
	err   error
	calls int
}

func (s *emailSenderStub) SendEmail(context.Context, emailer.EmailMessage) error {
	s.calls++
	return s.err
}

type pushSenderStub struct{}

func (*pushSenderStub) SendPush(context.Context, pusher.PushMessage) error { return nil }

func newTestService(t *testing.T, inbox *inboxStub, sender *emailSenderStub) *notificationService {
	t.Helper()

	service, err := New(Config{
		EmailSender: sender,
		PushSender:  &pushSenderStub{},
		InboxRepo:   inbox,
		Logger:      slog.New(slog.DiscardHandler),
		RetryConfig: RetryConfig{
			MaxAttempts:  1,
			InitialDelay: time.Millisecond,
			MaxDelay:     time.Millisecond,
		},
		InboxConfig: InboxConfig{
			ProcessingTimeout: time.Second,
			LeaseDuration:     2 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return service
}

func testEmail() *EmailMessage {
	return &EmailMessage{
		IdempotencyKey: uuid.New(),
		To:             []string{"recipient@example.com"},
		Subject:        "test",
		Body:           "<p>test</p>",
	}
}

func TestSendEmailMarksAcquiredNotificationAsSent(t *testing.T) {
	inbox := &inboxStub{acquired: true}
	sender := &emailSenderStub{}
	service := newTestService(t, inbox, sender)

	if err := service.SendEmail(context.Background(), testEmail()); err != nil {
		t.Fatalf("SendEmail() error = %v", err)
	}
	if sender.calls != 1 {
		t.Fatalf("sender calls = %d, want 1", sender.calls)
	}
	if inbox.markedSent != 1 {
		t.Fatalf("MarkNotificationSent calls = %d, want 1", inbox.markedSent)
	}
}

func TestSendEmailSkipsExistingNotification(t *testing.T) {
	inbox := &inboxStub{acquired: false}
	sender := &emailSenderStub{}
	service := newTestService(t, inbox, sender)

	if err := service.SendEmail(context.Background(), testEmail()); err != nil {
		t.Fatalf("SendEmail() error = %v", err)
	}
	if sender.calls != 0 {
		t.Fatalf("sender calls = %d, want 0", sender.calls)
	}
}

func TestSendEmailReturnsAlreadyProcessing(t *testing.T) {
	inbox := &inboxStub{claimErr: ErrAlreadyProcessing}
	sender := &emailSenderStub{}
	service := newTestService(t, inbox, sender)

	err := service.SendEmail(context.Background(), testEmail())
	if !errors.Is(err, ErrAlreadyProcessing) {
		t.Fatalf("SendEmail() error = %v, want %v", err, ErrAlreadyProcessing)
	}
	if sender.calls != 0 {
		t.Fatalf("sender calls = %d, want 0", sender.calls)
	}
}

func TestSendEmailMarksProcessingFailure(t *testing.T) {
	processErr := errors.New("SMTP rejected message")
	inbox := &inboxStub{acquired: true}
	sender := &emailSenderStub{err: processErr}
	service := newTestService(t, inbox, sender)

	err := service.SendEmail(context.Background(), testEmail())
	if !errors.Is(err, processErr) {
		t.Fatalf("SendEmail() error = %v, want %v", err, processErr)
	}
	if inbox.markedFail != 1 {
		t.Fatalf("MarkNotificationFailed calls = %d, want 1", inbox.markedFail)
	}
	if inbox.markedSent != 0 {
		t.Fatalf("MarkNotificationSent calls = %d, want 0", inbox.markedSent)
	}
}
