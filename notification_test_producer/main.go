package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"net/mail"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/streadway/amqp"
)

const emailHTML = `<!doctype html>
<html lang="ru">
<head>
  <meta charset="UTF-8">
  <title>Новое обращение в поддержку</title>
</head>
<body style="margin:0;padding:0;background-color:#f5f7fb;font-family:Arial,sans-serif;color:#1f2937;">
  <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background-color:#f5f7fb;padding:24px 0;">
    <tr>
      <td align="center">
        <table role="presentation" width="600" cellspacing="0" cellpadding="0" style="background:#ffffff;border-radius:12px;padding:32px;box-shadow:0 4px 20px rgba(0,0,0,0.08);">
          <tr>
            <td>
              <h2 style="margin:0 0 24px;font-size:24px;color:#111827;">Новое обращение в поддержку</h2>

              <p style="margin:0 0 12px;font-size:14px;color:#6b7280;">Отправитель</p>
              <p style="margin:0 0 20px;font-size:16px;color:#111827;"><strong>{{.Sender}}</strong></p>

              <p style="margin:0 0 12px;font-size:14px;color:#6b7280;">Тема</p>
              <p style="margin:0 0 20px;font-size:16px;color:#111827;"><strong>{{.Topic}}</strong></p>

              <p style="margin:0 0 12px;font-size:14px;color:#6b7280;">Описание</p>
              <div style="margin:0 0 24px;font-size:15px;line-height:1.6;color:#111827;background:#f9fafb;border-radius:8px;padding:16px;white-space:pre-wrap;">{{.Description}}</div>

              <hr style="border:none;border-top:1px solid #e5e7eb;margin:24px 0;">
              <p style="margin:0;font-size:12px;color:#9ca3af;">Это письмо было сформировано автоматически.</p>
            </td>
          </tr>
        </table>
      </td>
    </tr>
  </table>
</body>
</html>`

type emailMessage struct {
	IdempotencyKey uuid.UUID `json:"idempotency_key"`
	To             []string  `json:"to"`
	Subject        string    `json:"subject"`
	Body           string    `json:"body"`
}

type brokerMessage struct {
	MessageType string          `json:"message_type"`
	Payload     json.RawMessage `json:"payload"`
}

type templateData struct {
	Sender      string
	Topic       string
	Description string
}

type publisher struct {
	channel *amqp.Channel
	queue   string
	mu      sync.Mutex
}

func newPublisher(amqpURL, queue string) (*publisher, func(), error) {
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to RabbitMQ: %w", err)
	}

	channel, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("open RabbitMQ channel: %w", err)
	}

	if err := declareTopology(channel, queue); err != nil {
		_ = channel.Close()
		_ = conn.Close()
		return nil, nil, err
	}

	closePublisher := func() {
		_ = channel.Close()
		_ = conn.Close()
	}
	return &publisher{channel: channel, queue: queue}, closePublisher, nil
}

func declareTopology(channel *amqp.Channel, queue string) error {
	const (
		deadLetterExchange = "notifications.dlx"
		deadLetterQueue    = "notifications.dlq"
	)

	if err := channel.ExchangeDeclare(deadLetterExchange, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dead-letter exchange: %w", err)
	}
	if _, err := channel.QueueDeclare(deadLetterQueue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dead-letter queue: %w", err)
	}
	if err := channel.QueueBind(deadLetterQueue, deadLetterQueue, deadLetterExchange, false, nil); err != nil {
		return fmt.Errorf("bind dead-letter queue: %w", err)
	}
	if _, err := channel.QueueDeclare(queue, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    deadLetterExchange,
		"x-dead-letter-routing-key": deadLetterQueue,
	}); err != nil {
		return fmt.Errorf("declare notification queue: %w", err)
	}
	return nil
}

func (p *publisher) publish(body []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.channel.Publish(
		"",
		p.queue,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Timestamp:    time.Now().UTC(),
			Body:         body,
		},
	); err != nil {
		return fmt.Errorf("publish notification: %w", err)
	}
	return nil
}

type application struct {
	publisher *publisher
	template  *template.Template
	logger    *slog.Logger
}

func (a *application) sendTestEmail(w http.ResponseWriter, r *http.Request) {
	recipient := r.URL.Query().Get("to")
	address, err := mail.ParseAddress(recipient)
	if err != nil || address.Address != recipient {
		http.Error(w, "query parameter 'to' must contain a valid email address", http.StatusBadRequest)
		return
	}

	data := templateData{
		Sender:      queryOrDefault(r, "sender", "TEST_SENDER"),
		Topic:       queryOrDefault(r, "topic", "TEST_TOPIC"),
		Description: queryOrDefault(r, "description", "TEST_DESCRIPTION"),
	}

	var rendered bytes.Buffer
	if err := a.template.Execute(&rendered, data); err != nil {
		a.writeError(w, "render email template", err)
		return
	}

	idempotencyKey := uuid.New()
	payload, err := json.Marshal(emailMessage{
		IdempotencyKey: idempotencyKey,
		To:             []string{recipient},
		Subject:        "Тестовое обращение в поддержку",
		Body:           rendered.String(),
	})
	if err != nil {
		a.writeError(w, "marshal email payload", err)
		return
	}

	message, err := json.Marshal(brokerMessage{
		MessageType: "email",
		Payload:     payload,
	})
	if err != nil {
		a.writeError(w, "marshal broker message", err)
		return
	}

	if err := a.publisher.publish(message); err != nil {
		a.writeError(w, "publish email", err)
		return
	}

	a.logger.InfoContext(
		r.Context(),
		"test email published",
		slog.String("idempotency_key", idempotencyKey.String()),
		slog.String("recipient", recipient),
	)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"status":          "published",
		"idempotency_key": idempotencyKey.String(),
	})
}

func (a *application) writeError(w http.ResponseWriter, operation string, err error) {
	a.logger.Error(operation, slog.Any("error", err))
	http.Error(w, operation, http.StatusInternalServerError)
}

func queryOrDefault(r *http.Request, key, fallback string) string {
	if value := r.URL.Query().Get(key); value != "" {
		return value
	}
	return fallback
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	amqpURL := envOrDefault("AMQP_URL", "amqp://notification:notification@rabbitmq:5672/")
	queue := envOrDefault("NOTIFICATION_QUEUE", "notifications")
	httpAddr := envOrDefault("HTTP_ADDR", ":8081")

	pub, closePublisher, err := newPublisher(amqpURL, queue)
	if err != nil {
		logger.Error("initialize publisher", slog.Any("error", err))
		os.Exit(1)
	}
	defer closePublisher()

	emailTemplate, err := template.New("email").Parse(emailHTML)
	if err != nil {
		logger.Error("parse email template", slog.Any("error", err))
		os.Exit(1)
	}

	app := &application{publisher: pub, template: emailTemplate, logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /send-test-email", app.sendTestEmail)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("healthy"))
	})

	server := &http.Server{
		Addr:              httpAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("test producer started", slog.String("address", httpAddr), slog.String("queue", queue))
		serverErrors <- server.ListenAndServe()
	}()

	signalCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	select {
	case <-signalCtx.Done():
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server stopped", slog.Any("error", err))
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown HTTP server", slog.Any("error", err))
	}
}

func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
