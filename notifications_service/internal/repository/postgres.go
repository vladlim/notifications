package repository

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

type postgres struct {
	pool *pgxpool.Pool
}

type Config struct {
	Host     string
	Port     int
	Database string
	Username string
	Password string
}

func New(
	ctx context.Context,
	cfg Config,
) (*postgres, error) {
	if strings.TrimSpace(cfg.Host) == "" {
		return nil, fmt.Errorf("PostgreSQL host is required")
	}
	if cfg.Port <= 0 || cfg.Port > 65535 {
		return nil, fmt.Errorf("invalid PostgreSQL port: %d", cfg.Port)
	}
	if strings.TrimSpace(cfg.Database) == "" {
		return nil, fmt.Errorf("PostgreSQL database is required")
	}
	if strings.TrimSpace(cfg.Username) == "" {
		return nil, fmt.Errorf("PostgreSQL username is required")
	}
	if strings.TrimSpace(cfg.Password) == "" {
		return nil, fmt.Errorf("PostgreSQL password is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("initialize PostgreSQL: %w", err)
	}

	dsn := (&url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.Username, cfg.Password),
		Host:   net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:   cfg.Database,
	}).String()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping PostgreSQL: %w", err)
	}

	return &postgres{
		pool: pool,
	}, nil
}

func (p *postgres) Close() {
	p.pool.Close()
}
