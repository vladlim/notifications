package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	rabbitmq "github.com/vladlim/notifications/notifications_service/internal/broker/rabbitMQ"
	"github.com/vladlim/notifications/notifications_service/internal/config"
	loggerpkg "github.com/vladlim/notifications/notifications_service/internal/logger"
	"github.com/vladlim/notifications/notifications_service/internal/repository"
	"github.com/vladlim/notifications/notifications_service/internal/server"
	"github.com/vladlim/notifications/notifications_service/internal/service/notification"
	"github.com/vladlim/notifications/notifications_service/internal/service/senders/emailer"
	"github.com/vladlim/notifications/notifications_service/internal/service/senders/pusher"
)

func main() {
	configPath := flag.String("config_path", "configs/config.yaml", "path to service config")
	flag.Parse()

	if err := run(*configPath); err != nil {
		log.Printf("notification service stopped: %v", err)
		os.Exit(1)
	}
}

func run(configPath string) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	appLogger, err := loggerpkg.New(cfg.Env)
	if err != nil {
		return fmt.Errorf("initialize logger: %w", err)
	}

	startupCtx, startupCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer startupCancel()

	inboxRepository, err := repository.New(startupCtx, repository.Config{
		Host:     cfg.DatabaseConfig.Host,
		Port:     cfg.DatabaseConfig.Port,
		Database: cfg.DatabaseConfig.Database,
		Username: cfg.DatabaseConfig.Username,
		Password: cfg.DatabaseConfig.Password,
	})
	if err != nil {
		return fmt.Errorf("initialize PostgreSQL repository: %w", err)
	}
	defer inboxRepository.Close()

	broker, err := rabbitmq.New(rabbitmq.Config{
		BrokerConfig: rabbitmq.BrokerConfig{
			Host:     cfg.BrokerConfig.RMQConfig.Host,
			Username: cfg.BrokerConfig.RMQConfig.Username,
			Password: cfg.BrokerConfig.RMQConfig.Password,
			Port:     cfg.BrokerConfig.RMQConfig.Port,
		},
		QueueConfig: rabbitmq.QueueConfig{
			NotificationQueueName: cfg.BrokerConfig.QueueConfig.NotificationQueueName,
			DeadLetterExchange:    cfg.BrokerConfig.QueueConfig.DeadLetterExchange,
			DeadLetterQueue:       cfg.BrokerConfig.QueueConfig.DeadLetterQueue,
			Prefetch:              cfg.BrokerConfig.QueueConfig.Prefetch,
		},
	})
	if err != nil {
		return fmt.Errorf("initialize RabbitMQ: %w", err)
	}
	defer broker.Close()

	emailSender, err := emailer.New(emailer.Config{
		Host:      cfg.EmailerConfig.Host,
		Username:  cfg.EmailerConfig.Username,
		Password:  cfg.EmailerConfig.Password,
		Port:      cfg.EmailerConfig.Port,
		FromEmail: cfg.EmailerConfig.FromEmail,
		FromName:  cfg.EmailerConfig.FromName,
		Logger:    appLogger,
	})
	if err != nil {
		return fmt.Errorf("initialize email sender: %w", err)
	}

	pushSender, err := pusher.New(pusher.Config{Logger: appLogger})
	if err != nil {
		return fmt.Errorf("initialize push sender: %w", err)
	}

	notificationService, err := notification.New(notification.Config{
		EmailSender: emailSender,
		PushSender:  pushSender,
		InboxRepo:   inboxRepository,
		Logger:      appLogger,
		RetryConfig: notification.RetryConfig{
			MaxAttempts:  cfg.RetryConfig.MaxAttempts,
			InitialDelay: cfg.RetryConfig.InitialDelay,
			MaxDelay:     cfg.RetryConfig.MaxDelay,
		},
		InboxConfig: notification.InboxConfig{
			ProcessingTimeout: cfg.InboxConfig.ProcessingTimeout,
			LeaseDuration:     cfg.InboxConfig.LeaseDuration,
		},
	})
	if err != nil {
		return fmt.Errorf("initialize notification service: %w", err)
	}

	workerPool, err := rabbitmq.NewWorkerPool(rabbitmq.WorkerPoolConfig{
		NumWorkers:          cfg.WPConfig.NumWorkers,
		NotificationService: notificationService,
		Logger:              appLogger,
	})
	if err != nil {
		return fmt.Errorf("initialize notification worker pool: %w", err)
	}

	consumer, err := rabbitmq.NewNotificationConsumer(rabbitmq.NotificationConsumerConfig{
		Broker: broker,
		WP:     workerPool,
		Logger: appLogger,
	})
	if err != nil {
		return fmt.Errorf("initialize notification consumer: %w", err)
	}

	handler, err := server.NewHandler(server.HandlerConfig{
		NotificationService: notificationService,
		Logger:              appLogger,
	})
	if err != nil {
		return fmt.Errorf("initialize HTTP handler: %w", err)
	}

	httpServer, err := server.NewServer(server.ServerConfig{
		Addr:              cfg.ServerConfig.Addr,
		Handler:           handler.Routes(),
		ReadHeaderTimeout: cfg.ServerConfig.ReadHeaderTimeout,
		ReadTimeout:       cfg.ServerConfig.ReadTimeout,
		WriteTimeout:      cfg.ServerConfig.WriteTimeout,
		IdleTimeout:       cfg.ServerConfig.IdleTimeout,
	})
	if err != nil {
		return fmt.Errorf("initialize HTTP server: %w", err)
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer stop()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type componentResult struct {
		name string
		err  error
	}
	results := make(chan componentResult, 2)

	go func() {
		results <- componentResult{name: "HTTP server", err: httpServer.Run()}
	}()
	go func() {
		results <- componentResult{name: "RabbitMQ consumer", err: consumer.Run(runCtx)}
	}()

	appLogger.Info("notification service started", slog.String("address", cfg.ServerConfig.Addr))

	var runErr error
	completedComponents := 0
	select {
	case <-ctx.Done():
		appLogger.Info("shutdown signal received")
	case result := <-results:
		completedComponents++
		if result.err != nil {
			runErr = fmt.Errorf("%s failed: %w", result.name, result.err)
		} else {
			runErr = fmt.Errorf("%s stopped unexpectedly", result.name)
		}
	}

	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(
		context.Background(),
		cfg.ServerConfig.ShutdownTimeout,
	)
	defer shutdownCancel()

	shutdownErr := httpServer.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		shutdownErr = fmt.Errorf("shutdown application: %w", shutdownErr)
	}

	for completedComponents < 2 {
		select {
		case result := <-results:
			completedComponents++
			if result.err != nil {
				runErr = errors.Join(
					runErr,
					fmt.Errorf("%s failed during shutdown: %w", result.name, result.err),
				)
			}
		case <-shutdownCtx.Done():
			return errors.Join(runErr, shutdownErr, shutdownCtx.Err())
		}
	}

	return errors.Join(runErr, shutdownErr)
}
