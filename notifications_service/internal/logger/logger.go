package logger

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/vladlim/notifications/notifications_service/internal/config"
)

func New(env config.Environment) (*slog.Logger, error) {
	switch env {
	case config.EnvLocal:
		return slog.New(slog.NewJSONHandler(
			os.Stdout,
			&slog.HandlerOptions{
				AddSource: true,
				Level:     slog.LevelDebug,
			},
		)), nil

	case config.EnvProduction:
		return slog.New(slog.NewJSONHandler(
			os.Stdout,
			&slog.HandlerOptions{
				AddSource: true,
				Level:     slog.LevelError,
			},
		)), nil

	case config.EnvStaging:
		return slog.New(slog.NewJSONHandler(
			os.Stdout,
			&slog.HandlerOptions{
				AddSource: true,
				Level:     slog.LevelError,
			},
		)), nil

	default:
		return nil, fmt.Errorf("incorrect env: %s", env)
	}
}
