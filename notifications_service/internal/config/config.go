package config

import (
	"fmt"

	"github.com/ilyakaznacheev/cleanenv"
)

func Load(configPath string) (*Config, error) {
	var cfg Config

	if err := cleanenv.ReadConfig(configPath, &cfg); err != nil {
		return nil, &ConfigError{
			Op:     OperationRead,
			Source: configPath,
			Err:    err,
		}
	}

	if err := cfg.Validate(); err != nil {
		return nil, withSource(configPath, err)
	}

	return &cfg, nil
}

// MustLoad loads and validates the configuration and panics on failure.
// It is intended for use during application startup only.
func MustLoad(configPath string) *Config {
	cfg, err := Load(configPath)
	if err != nil {
		panic(fmt.Sprintf("load application config: %v", err))
	}

	return cfg
}
