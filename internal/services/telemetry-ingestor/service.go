package telemetry_ingestor

import (
	"context"
	"fmt"
	"time"

	"github.com/builds-toqyo/open-mobility/pkg/config"
	"github.com/builds-toqyo/open-mobility/pkg/tile38"
	"github.com/builds-toqyo/open-mobility/proto/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
)

type Service struct {
	config *config.Config
	logger *zap.Logger
	tile38 *tile38.Client
	kafka  *kgo.Client
}

type Location struct {
	Latitude  float64
	Longitude float64
	Timestamp int64
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting telemetry ingestor service")

	// Initialize Tile38 client
	tile38Client, err := tile38.New(s.config.Tile38.Host, s.config.Tile38.Port)
	if err != nil {
		return fmt.Errorf("failed to connect to Tile38: %w", err)
	}
	s.tile38 = tile38Client
	defer tile38Client.Close()

	// Initialize Kafka producer
	kafkaClient, err := kgo.NewClient(
		kgo.SeedBrokers(s.config.Kafka.Brokers...),
		kgo.ProducerBatchMaxBytes(1000000), // 1MB batches
	)
	if err != nil {
		return fmt.Errorf("failed to create Kafka client: %w", err)
	}
	s.kafka = kafkaClient
	defer kafkaClient.Close()

	s.logger.Info("Telemetry ingestor service initialized successfully")

	// Start gRPC server
	grpcServer := NewGRPCServer(s, s.logger)
	go func() {
		if err := grpcServer.Start(ctx, 50051); err != nil {
			s.logger.Error("gRPC server failed", zap.Error(err))
		}
	}()

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down telemetry ingestor")

	// Graceful shutdown
	if err := grpcServer.Stop(ctx); err != nil {
		s.logger.Error("Error stopping gRPC server", zap.Error(err))
	}

	return ctx.Err()
}

func (s *Service) ProcessLocationUpdate(ctx context.Context, req *telemetry.LocationUpdate) error {
	// Store in Tile38
	fleet := s.tile38.Set("fleet", fmt.Sprintf("drv:%s", req.DriverId), req.Latitude, req.Longitude)
	if fleet.Err != nil {
		return fmt.Errorf("failed to store location in Tile38: %w", fleet.Err)
	}

	// Set additional fields
	fields := map[string]interface{}{
		"accuracy":  req.Accuracy,
		"heading":   req.Heading,
		"speed":     req.Speed,
		"timestamp": req.Timestamp,
	}

	for key, value := range fields {
		if err := s.tile38.SetField("fleet", fmt.Sprintf("drv:%s", req.DriverId), key, value); err != nil {
			s.logger.Warn("Failed to set field in Tile38",
				zap.String("field", key),
				zap.Error(err))
		}
	}

	// Publish to Kafka
	locationData := map[string]interface{}{
		"driver_id":  req.DriverId,
		"latitude":   req.Latitude,
		"longitude":  req.Longitude,
		"accuracy":   req.Accuracy,
		"heading":    req.Heading,
		"speed":      req.Speed,
		"timestamp":  req.Timestamp,
		"event_time": time.Now().Unix(),
	}

	// Convert to JSON and publish
	// Note: In a real implementation, you'd want proper JSON marshaling
	record := &kgo.Record{
		Topic: "location.raw",
		Value: []byte(fmt.Sprintf("%v", locationData)), // Simplified for demo
	}

	s.kafka.Produce(ctx, record, nil)

	s.logger.Debug("Location update processed",
		zap.String("driver_id", req.DriverId),
		zap.Float64("latitude", req.Latitude),
		zap.Float64("longitude", req.Longitude))

	return nil
}

func (s *Service) GetDriverLocation(ctx context.Context, driverID string) (*Location, error) {
	// Get from Tile38
	obj, err := s.tile38.Get("fleet", fmt.Sprintf("drv:%s", driverID))
	if err != nil {
		return nil, fmt.Errorf("failed to get location from Tile38: %w", err)
	}

	if obj.Err != nil {
		return nil, fmt.Errorf("driver location not found: %w", obj.Err)
	}

	if len(obj.Objects) == 0 {
		return nil, fmt.Errorf("driver %s not found", driverID)
	}

	point := obj.Objects[0]
	lat, lon := point.Point.Z, point.Point.X

	// Get timestamp field
	timestampField, err := s.tile38.GetField("fleet", fmt.Sprintf("drv:%s", driverID), "timestamp")
	if err != nil {
		s.logger.Warn("Failed to get timestamp field", zap.Error(err))
		timestampField = &tile38.Field{Value: time.Now().Unix()}
	}

	return &Location{
		Latitude:  lat,
		Longitude: lon,
		Timestamp: timestampField.Value.(int64),
	}, nil
}

func (s *Service) HealthCheck() error {
	// Check Tile38 connection
	if _, err := s.tile38.Do("PING"); err != nil {
		return fmt.Errorf("Tile38 health check failed: %w", err)
	}

	// Check Kafka connection
	if err := s.kafka.Ping(context.Background()); err != nil {
		return fmt.Errorf("Kafka health check failed: %w", err)
	}

	return nil
}
