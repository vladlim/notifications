package config

import (
	"fmt"
	"strings"
	"time"
)

type Environment string

const (
	EnvLocal      Environment = "local"
	EnvStaging    Environment = "staging"
	EnvProduction Environment = "production"
)

// General config
type Config struct {
	Env            Environment    `yaml:"env"`
	ServerConfig   ServerConfig   `yaml:"server"`
	BrokerConfig   BrokerConfig   `yaml:"broker"`
	EmailerConfig  EmailerConfig  `yaml:"emailer"`
	RetryConfig    RetryConfig    `yaml:"retry"`
	WPConfig       WPConfig       `yaml:"wp"`
	DatabaseConfig DatabaseConfig `yaml:"database"`
	InboxConfig    InboxConfig    `yaml:"inbox"`
}

func (cfg *Config) Validate() error {
	if cfg == nil {
		return validationError("", ErrNilConfig)
	}
	if cfg.Env != EnvLocal && cfg.Env != EnvStaging && cfg.Env != EnvProduction {
		return validationError("env", fmt.Errorf("%w: %q", ErrIncorrectValue, cfg.Env))
	}

	if err := cfg.BrokerConfig.Validate(); err != nil {
		return prefixField(BrokerCfgName, err)
	}

	if err := cfg.EmailerConfig.Validate(); err != nil {
		return prefixField(EmailerCfgName, err)
	}

	if err := cfg.ServerConfig.Validate(); err != nil {
		return prefixField(ServerCfgName, err)
	}

	if err := cfg.RetryConfig.Validate(); err != nil {
		return prefixField(RetryCfgName, err)
	}

	if err := cfg.WPConfig.Validate(); err != nil {
		return prefixField(WPCfgName, err)
	}
	if err := cfg.DatabaseConfig.Validate(); err != nil {
		return prefixField(DatabaseCfgName, err)
	}
	if err := cfg.InboxConfig.Validate(); err != nil {
		return prefixField(InboxCfgName, err)
	}
	if cfg.ServerConfig.WriteTimeout <= cfg.InboxConfig.ProcessingTimeout {
		return validationError(
			"server.write_timeout",
			fmt.Errorf("%w: must be greater than inbox.processing_timeout", ErrIncorrectValue),
		)
	}

	return nil
}

// Database
type DatabaseConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	Database string `yaml:"database"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
}

func (cfg *DatabaseConfig) Validate() error {
	if strings.TrimSpace(cfg.Host) == "" {
		return validationError("host", ErrEmptyValue)
	}
	if cfg.Port <= 0 || cfg.Port > 65535 {
		return validationError("port", ErrIncorrectValue)
	}
	if strings.TrimSpace(cfg.Database) == "" {
		return validationError("database", ErrEmptyValue)
	}
	if strings.TrimSpace(cfg.Username) == "" {
		return validationError("username", ErrEmptyValue)
	}
	if strings.TrimSpace(cfg.Password) == "" {
		return validationError("password", ErrEmptyValue)
	}
	return nil
}

// Inbox
type InboxConfig struct {
	ProcessingTimeout time.Duration `yaml:"processing_timeout"`
	LeaseDuration     time.Duration `yaml:"lease_duration"`
}

func (cfg *InboxConfig) Validate() error {
	if cfg.ProcessingTimeout <= 0 {
		return validationError("processing_timeout", ErrIncorrectValue)
	}
	if cfg.LeaseDuration <= cfg.ProcessingTimeout {
		return validationError("lease_duration", fmt.Errorf("%w: must be greater than processing_timeout", ErrIncorrectValue))
	}
	return nil
}

// SMTP
type EmailerConfig struct {
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`

	FromEmail string `yaml:"from_email"`
	FromName  string `yaml:"from_name"`
}

func (cfg *EmailerConfig) Validate() error {
	if cfg == nil {
		return validationError("", ErrNilConfig)
	}

	if strings.TrimSpace(cfg.Username) == "" {
		return validationError("username", ErrEmptyValue)
	}

	if strings.TrimSpace(cfg.Password) == "" {
		return validationError("password", ErrEmptyValue)
	}

	if strings.TrimSpace(cfg.Host) == "" {
		return validationError("host", ErrEmptyValue)
	}

	if cfg.Port <= 0 || cfg.Port > 65535 {
		return validationError("port", ErrIncorrectValue)
	}

	if strings.TrimSpace(cfg.FromEmail) == "" {
		return validationError("from_email", ErrEmptyValue)
	}

	if strings.TrimSpace(cfg.FromName) == "" {
		return validationError("from_name", ErrEmptyValue)
	}

	return nil
}

// Broker
type BrokerConfig struct {
	RMQConfig   RMQConfig   `yaml:"rabbitmq"`
	QueueConfig QueueConfig `yaml:"queues"`
}

func (cfg *BrokerConfig) Validate() error {
	if cfg == nil {
		return validationError("", ErrNilConfig)
	}

	if err := cfg.RMQConfig.Validate(); err != nil {
		return prefixField(RMQCfgName, err)
	}

	if err := cfg.QueueConfig.Validate(); err != nil {
		return prefixField(QueueCfgName, err)
	}

	return nil
}

type RMQConfig struct {
	Host     string `yaml:"host"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	Port     int    `yaml:"port"`
}

func (cfg *RMQConfig) Validate() error {
	if cfg == nil {
		return validationError("", ErrNilConfig)
	}

	if strings.TrimSpace(cfg.Username) == "" {
		return validationError("username", ErrEmptyValue)
	}

	if strings.TrimSpace(cfg.Password) == "" {
		return validationError("password", ErrEmptyValue)
	}

	if strings.TrimSpace(cfg.Host) == "" {
		return validationError("host", ErrEmptyValue)
	}

	if cfg.Port <= 0 || cfg.Port > 65535 {
		return validationError("port", ErrIncorrectValue)
	}

	return nil
}

type QueueConfig struct {
	NotificationQueueName string `yaml:"notification"`
	DeadLetterExchange    string `yaml:"dead_letter_exchange"`
	DeadLetterQueue       string `yaml:"dead_letter_queue"`
	Prefetch              int    `yaml:"prefetch"`
}

func (cfg *QueueConfig) Validate() error {
	if cfg == nil {
		return validationError("", ErrNilConfig)
	}

	if strings.TrimSpace(cfg.NotificationQueueName) == "" {
		return validationError("notification", ErrEmptyValue)
	}
	if strings.TrimSpace(cfg.DeadLetterExchange) == "" {
		return validationError("dead_letter_exchange", ErrEmptyValue)
	}
	if strings.TrimSpace(cfg.DeadLetterQueue) == "" {
		return validationError("dead_letter_queue", ErrEmptyValue)
	}
	if cfg.Prefetch <= 0 {
		return validationError("prefetch", ErrIncorrectValue)
	}

	return nil
}

// WP
type WPConfig struct {
	NumWorkers int `yaml:"num_workers"`
}

func (cfg *WPConfig) Validate() error {
	if cfg == nil {
		return validationError("", ErrNilConfig)
	}

	if cfg.NumWorkers <= 0 {
		return validationError("num_workers", ErrIncorrectValue)
	}

	return nil
}

// Server
type ServerConfig struct {
	Addr              string        `yaml:"addr"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	ReadTimeout       time.Duration `yaml:"read_timeout"`
	WriteTimeout      time.Duration `yaml:"write_timeout"`
	IdleTimeout       time.Duration `yaml:"idle_timeout"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
}

func (cfg *ServerConfig) Validate() error {
	if cfg == nil {
		return validationError("", ErrNilConfig)
	}

	if strings.TrimSpace(cfg.Addr) == "" {
		return validationError("addr", ErrEmptyValue)
	}
	if cfg.ReadHeaderTimeout <= 0 {
		return validationError("read_header_timeout", ErrIncorrectValue)
	}
	if cfg.ReadTimeout <= 0 {
		return validationError("read_timeout", ErrIncorrectValue)
	}
	if cfg.WriteTimeout <= 0 {
		return validationError("write_timeout", ErrIncorrectValue)
	}
	if cfg.IdleTimeout <= 0 {
		return validationError("idle_timeout", ErrIncorrectValue)
	}
	if cfg.ShutdownTimeout <= 0 {
		return validationError("shutdown_timeout", ErrIncorrectValue)
	}

	return nil
}

// Retry
type RetryConfig struct {
	MaxAttempts  int           `yaml:"max_attempts"`
	InitialDelay time.Duration `yaml:"initial_delay"`
	MaxDelay     time.Duration `yaml:"max_delay"`
}

func (cfg *RetryConfig) Validate() error {
	if cfg == nil {
		return validationError("", ErrNilConfig)
	}

	if cfg.MaxAttempts <= 0 {
		return validationError("max_attempts", ErrIncorrectValue)
	}

	if cfg.InitialDelay <= 0 {
		return validationError("initial_delay", ErrIncorrectValue)
	}

	if cfg.MaxDelay <= 0 {
		return validationError("max_delay", ErrIncorrectValue)
	}
	if cfg.MaxDelay < cfg.InitialDelay {
		return validationError("max_delay", fmt.Errorf("%w: less than initial_delay", ErrIncorrectValue))
	}

	return nil
}

// cfg parts
const (
	ServerCfgName   = "server"
	BrokerCfgName   = "broker"
	RMQCfgName      = "rabbitmq"
	QueueCfgName    = "queues"
	EmailerCfgName  = "emailer"
	RetryCfgName    = "retry"
	WPCfgName       = "wp"
	DatabaseCfgName = "database"
	InboxCfgName    = "inbox"
)
