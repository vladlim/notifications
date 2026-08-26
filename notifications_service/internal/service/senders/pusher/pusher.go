package pusher

import (
	"context"
	"log/slog"
)

type Config struct {
	// ...
	Logger *slog.Logger
}

type pushSender struct {
	// ...
	logger *slog.Logger
}

func New(cfg Config) (*pushSender, error) {
	// init push client

	return &pushSender{
		logger: cfg.Logger,
	}, nil
}

func (s *pushSender) SendPush(ctx context.Context, msg PushMessage) error {
	// TODO: implement after provider will chosen
	return nil
}
