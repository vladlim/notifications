package rabbitmq

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/streadway/amqp"
)

type rmq struct {
	conn            *amqp.Connection
	consumerChannel *amqp.Channel
	cfg             Config
}

type BrokerConfig struct {
	Host     string
	Username string
	Password string
	Port     int
}

type QueueConfig struct {
	NotificationQueueName string
	DeadLetterExchange    string
	DeadLetterQueue       string
	Prefetch              int
}

type Config struct {
	BrokerConfig BrokerConfig
	QueueConfig  QueueConfig
}

func New(cfg Config) (*rmq, error) {
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}

	amqpURL := (&url.URL{
		Scheme: "amqp",
		User: url.UserPassword(
			cfg.BrokerConfig.Username,
			cfg.BrokerConfig.Password,
		),
		Host: net.JoinHostPort(
			cfg.BrokerConfig.Host,
			strconv.Itoa(cfg.BrokerConfig.Port),
		),
		Path: "/",
	}).String()

	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		return nil, fmt.Errorf("connect to RabbitMQ: %w", err)
	}

	rmq := &rmq{
		conn: conn,
		cfg:  cfg,
	}

	if err := rmq.declareQueues(); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("error declaring queues: %w", err)
	}

	return rmq, nil
}

func validateConfig(cfg Config) error {
	if strings.TrimSpace(cfg.BrokerConfig.Host) == "" {
		return fmt.Errorf("RabbitMQ host is required")
	}
	if cfg.BrokerConfig.Port <= 0 || cfg.BrokerConfig.Port > 65535 {
		return fmt.Errorf("invalid RabbitMQ port: %d", cfg.BrokerConfig.Port)
	}
	if strings.TrimSpace(cfg.BrokerConfig.Username) == "" {
		return fmt.Errorf("RabbitMQ username is required")
	}
	if strings.TrimSpace(cfg.BrokerConfig.Password) == "" {
		return fmt.Errorf("RabbitMQ password is required")
	}
	if strings.TrimSpace(cfg.QueueConfig.NotificationQueueName) == "" {
		return fmt.Errorf("notification queue name is required")
	}
	if strings.TrimSpace(cfg.QueueConfig.DeadLetterExchange) == "" {
		return fmt.Errorf("dead-letter exchange name is required")
	}
	if strings.TrimSpace(cfg.QueueConfig.DeadLetterQueue) == "" {
		return fmt.Errorf("dead-letter queue name is required")
	}
	if cfg.QueueConfig.Prefetch <= 0 {
		return fmt.Errorf("RabbitMQ prefetch must be positive")
	}
	return nil
}

func (rmq *rmq) declareQueues() error {
	ch, err := rmq.conn.Channel()
	if err != nil {
		return fmt.Errorf("error getting channel: %w", err)
	}

	defer ch.Close()

	if err := ch.ExchangeDeclare(
		rmq.cfg.QueueConfig.DeadLetterExchange,
		"direct",
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return fmt.Errorf("declare dead-letter exchange: %w", err)
	}

	if _, err := ch.QueueDeclare(
		rmq.cfg.QueueConfig.DeadLetterQueue,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return fmt.Errorf("declare dead-letter queue: %w", err)
	}

	if err := ch.QueueBind(
		rmq.cfg.QueueConfig.DeadLetterQueue,
		rmq.cfg.QueueConfig.DeadLetterQueue,
		rmq.cfg.QueueConfig.DeadLetterExchange,
		false,
		nil,
	); err != nil {
		return fmt.Errorf("bind dead-letter queue: %w", err)
	}

	if _, err := ch.QueueDeclare(
		rmq.cfg.QueueConfig.NotificationQueueName,
		true,
		false,
		false,
		false,
		amqp.Table{
			"x-dead-letter-exchange":    rmq.cfg.QueueConfig.DeadLetterExchange,
			"x-dead-letter-routing-key": rmq.cfg.QueueConfig.DeadLetterQueue,
		},
	); err != nil {
		return fmt.Errorf("error declaring notification queue: %w", err)
	}

	return nil
}

func (rmq *rmq) GetNotificationMessageStream() (<-chan amqp.Delivery, error) {
	ch, err := rmq.conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("error getting channel: %w", err)
	}
	if err := ch.Qos(rmq.cfg.QueueConfig.Prefetch, 0, false); err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("configure consumer QoS: %w", err)
	}

	deliveryCh, err := ch.Consume(
		rmq.cfg.QueueConfig.NotificationQueueName,
		"aloha_consumer",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("error start consuming notification messages: %w", err)
	}
	rmq.consumerChannel = ch

	return deliveryCh, nil
}

func (rmq *rmq) Close() error {
	if rmq.consumerChannel != nil {
		_ = rmq.consumerChannel.Close()
	}
	if rmq.conn == nil {
		return nil
	}

	return rmq.conn.Close()
}
