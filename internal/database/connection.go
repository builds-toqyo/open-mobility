package database

import (
	"context"
	"fmt"

	"github.com/builds-toqyo/open-mobility/pkg/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Connection struct {
	Pool *pgxpool.Pool
}

func NewConnection(cfg *config.DatabaseConfig) (*Connection, error) {
	url := fmt.Sprintf("postgres://%s:%s@%s:%d/%s",
		cfg.User,
		cfg.Password,
		cfg.Host,
		cfg.Port,
		cfg.DBName,
	)

	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		return nil, fmt.Errorf("failed to create database pool: %w", err)
	}

	return &Connection{Pool: pool}, nil
}

func (c *Connection) Close() {
	c.Pool.Close()
}

func (c *Connection) Ping(ctx context.Context) error {
	return c.Pool.Ping(ctx)
}
