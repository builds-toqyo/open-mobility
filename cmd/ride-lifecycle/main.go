package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/builds-toqyo/open-mobility/internal/services/ride-lifecycle"
	"github.com/builds-toqyo/open-mobility/pkg/config"
	"go.uber.org/zap"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger, _ := zap.NewProduction()
	defer logger.Sync()

	cfg, err := config.Load()
	if err != nil {
		log.Fatal("Failed to load config:", err)
	}

	service := ride_lifecycle.NewService(cfg, logger)

	go func() {
		if err := service.Run(ctx); err != nil {
			logger.Fatal("Service failed", zap.Error(err))
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	logger.Info("Shutting down ride lifecycle service")
	cancel()
}
