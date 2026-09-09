package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/streadway/amqp"
	"github.com/vladlim/notifications/notifications_service/internal/service/notification"
)

type RMQBroker interface {
	GetNotificationMessageStream() (<-chan amqp.Delivery, error)
}

type NotificationService interface {
	Send(ctx context.Context, msg notification.NotificationRawMessage) error
}

type WorkerPoolConfig struct {
	NumWorkers          int
	NotificationService NotificationService
	Logger              *slog.Logger
}

type workerPool struct {
	numWorkers          int
	notificationService NotificationService
	logger              *slog.Logger
}

func NewWorkerPool(cfg WorkerPoolConfig) (*workerPool, error) {
	if cfg.NumWorkers <= 0 {
		return nil, fmt.Errorf("worker count must be positive")
	}
	if cfg.NotificationService == nil {
		return nil, fmt.Errorf("notification service is required")
	}
	if cfg.Logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	return &workerPool{
		numWorkers:          cfg.NumWorkers,
		notificationService: cfg.NotificationService,
		logger:              cfg.Logger,
	}, nil
}

func (wp *workerPool) Run(ctx context.Context, deliveries <-chan amqp.Delivery) error {
	if deliveries == nil {
		return fmt.Errorf("delivery channel is required")
	}

	var workers sync.WaitGroup
	workers.Add(wp.numWorkers)

	for id := 0; id < wp.numWorkers; id++ {
		go func() {
			defer workers.Done()
			wp.worker(ctx, id, deliveries)
		}()
	}

	workers.Wait()
	return nil
}

func (wp *workerPool) worker(
	ctx context.Context,
	id int,
	deliveries <-chan amqp.Delivery,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case delivery, ok := <-deliveries:
			if !ok {
				return
			}

			wp.processDelivery(ctx, id, delivery)
		}
	}
}

func (wp *workerPool) processDelivery(
	ctx context.Context,
	workerID int,
	delivery amqp.Delivery,
) {
	defer func() {
		if recovered := recover(); recovered != nil {
			wp.logger.ErrorContext(
				ctx,
				"worker panicked while processing notification",
				slog.Int("worker_id", workerID),
				slog.Any("panic", recovered),
				slog.String("stack", string(debug.Stack())),
			)
			wp.reject(delivery, "reject notification after panic")
		}
	}()

	message, err := parseMessage(delivery.Body)
	if err != nil {
		wp.logger.ErrorContext(
			ctx,
			"parse broker message",
			slog.Int("worker_id", workerID),
			slog.String("error", err.Error()),
		)
		wp.reject(delivery, "reject malformed notification")
		return
	}

	err = wp.notificationService.Send(ctx, notification.NotificationRawMessage{
		MessageType: notification.MessageType(message.MessageType),
		Payload:     message.Payload,
	})
	if err != nil {
		if errors.Is(err, notification.ErrAlreadyProcessing) {
			wp.logger.InfoContext(
				ctx,
				"notification is already processing; returning delivery to queue",
				slog.Int("worker_id", workerID),
			)
			wp.requeueAfter(ctx, delivery, time.Second)
			return
		}

		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			wp.logger.InfoContext(
				ctx,
				"notification processing canceled; returning delivery to queue",
				slog.Int("worker_id", workerID),
			)
			wp.requeue(delivery)
			return
		}

		wp.logger.ErrorContext(
			ctx,
			"send notification",
			slog.Int("worker_id", workerID),
			slog.String("error", err.Error()),
		)
		wp.reject(delivery, "dead-letter failed notification")
		return
	}

	if err := delivery.Ack(false); err != nil {
		wp.logger.ErrorContext(
			ctx,
			"ack notification",
			slog.Int("worker_id", workerID),
			slog.String("error", err.Error()),
		)
	}
}

func (wp *workerPool) requeueAfter(ctx context.Context, delivery amqp.Delivery, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}
	wp.requeue(delivery)
}

func (wp *workerPool) requeue(delivery amqp.Delivery) {
	if err := delivery.Nack(false, true); err != nil {
		wp.logger.Error("requeue notification", slog.String("error", err.Error()))
	}
}

func (wp *workerPool) reject(delivery amqp.Delivery, message string) {
	if err := delivery.Nack(false, false); err != nil {
		wp.logger.Error(message, slog.String("error", err.Error()))
	}
}

func parseMessage(body []byte) (*NotificationMessage, error) {
	var message NotificationMessage
	if err := json.Unmarshal(body, &message); err != nil {
		return nil, fmt.Errorf("unmarshal notification message: %w", err)
	}
	if message.MessageType == "" {
		return nil, fmt.Errorf("message_type is required")
	}
	if len(message.Payload) == 0 || string(message.Payload) == "null" {
		return nil, fmt.Errorf("payload is required")
	}

	return &message, nil
}

type NotificationConsumerConfig struct {
	Broker RMQBroker
	WP     *workerPool
	Logger *slog.Logger
}

type notificationConsumer struct {
	broker RMQBroker
	wp     *workerPool
	logger *slog.Logger
}

func NewNotificationConsumer(cfg NotificationConsumerConfig) (*notificationConsumer, error) {
	if cfg.Broker == nil {
		return nil, fmt.Errorf("RabbitMQ broker is required")
	}
	if cfg.WP == nil {
		return nil, fmt.Errorf("worker pool is required")
	}
	if cfg.Logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	return &notificationConsumer{
		broker: cfg.Broker,
		wp:     cfg.WP,
		logger: cfg.Logger,
	}, nil
}

func (c *notificationConsumer) Run(ctx context.Context) error {
	deliveries, err := c.broker.GetNotificationMessageStream()
	if err != nil {
		return fmt.Errorf("get notification message stream: %w", err)
	}

	c.logger.Info("RabbitMQ notification consumer started")
	if err := c.wp.Run(ctx, deliveries); err != nil {
		return fmt.Errorf("run notification workers: %w", err)
	}

	return nil
}
