package telemetry_ingestor

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/builds-toqyo/open-mobility/proto/telemetry"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

type GRPCServer struct {
	telemetry.UnimplementedTelemetryServiceServer
	service *Service
	logger  *zap.Logger
	server  *grpc.Server
}

func NewGRPCServer(service *Service, logger *zap.Logger) *GRPCServer {
	return &GRPCServer{
		service: service,
		logger:  logger,
	}
}

func (s *GRPCServer) Start(ctx context.Context, port int) error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return fmt.Errorf("failed to listen on port %d: %w", port, err)
	}

	// Create gRPC server with interceptors
	s.server = grpc.NewServer(
		grpc.UnaryInterceptor(s.loggingInterceptor),
		grpc.StreamInterceptor(s.streamLoggingInterceptor),
	)

	// Register telemetry service
	telemetry.RegisterTelemetryServiceServer(s.server, s)

	// Register health service
	healthServer := health.NewServer()
	healthServer.SetServingStatus("telemetry-ingestor", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(s.server, healthServer)

	// Enable reflection for development
	// Enable reflection for development (commented out for now)
	// grpc_reflection.Register(s.server)

	s.logger.Info("Starting gRPC server", zap.Int("port", port))

	return s.server.Serve(lis)
}

func (s *GRPCServer) Stop(ctx context.Context) error {
	if s.server == nil {
		return nil
	}

	s.logger.Info("Stopping gRPC server")

	// Graceful shutdown with timeout
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Info("gRPC server stopped gracefully")
		return nil
	case <-ctx.Done():
		s.logger.Warn("gRPC server shutdown timeout, forcing stop")
		s.server.Stop()
		return ctx.Err()
	}
}

func (s *GRPCServer) StreamLocation(stream telemetry.TelemetryService_StreamLocationServer) error {
	s.logger.Info("Starting location stream for driver")

	for {
		req, err := stream.Recv()
		if err != nil {
			if err.Error() == "EOF" {
				s.logger.Info("Location stream ended by client")
				return nil
			}
			s.logger.Error("Error receiving location update", zap.Error(err))
			return err
		}

		// Process location update
		if err := s.service.ProcessLocationUpdate(stream.Context(), req); err != nil {
			s.logger.Error("Error processing location update",
				zap.String("driver_id", req.DriverId),
				zap.Error(err))

			// Send error response but continue stream
			resp := &telemetry.LocationResponse{
				Received: false,
				Message:  fmt.Sprintf("Failed to process location: %v", err),
			}
			if err := stream.SendMsg(resp); err != nil {
				s.logger.Error("Error sending error response", zap.Error(err))
				return err
			}
			continue
		}

		// Send success response
		resp := &telemetry.LocationResponse{
			Received: true,
			Message:  "Location update processed successfully",
		}
		if err := stream.SendMsg(resp); err != nil {
			s.logger.Error("Error sending response", zap.Error(err))
			return err
		}

		s.logger.Debug("Location update processed",
			zap.String("driver_id", req.DriverId),
			zap.Float64("latitude", req.Latitude),
			zap.Float64("longitude", req.Longitude))
	}
}

func (s *GRPCServer) GetDriverLocation(ctx context.Context, req *telemetry.DriverLocationRequest) (*telemetry.DriverLocationResponse, error) {
	location, err := s.service.GetDriverLocation(ctx, req.DriverId)
	if err != nil {
		s.logger.Error("Error getting driver location",
			zap.String("driver_id", req.DriverId),
			zap.Error(err))
		return nil, err
	}

	return &telemetry.DriverLocationResponse{
		Latitude:  location.Latitude,
		Longitude: location.Longitude,
		Timestamp: location.Timestamp,
	}, nil
}

func (s *GRPCServer) loggingInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	start := time.Now()
	resp, err := handler(ctx, req)
	duration := time.Since(start)

	if err != nil {
		s.logger.Error("Unary call failed",
			zap.String("method", info.FullMethod),
			zap.Duration("duration", duration),
			zap.Error(err))
	} else {
		s.logger.Debug("Unary call completed",
			zap.String("method", info.FullMethod),
			zap.Duration("duration", duration))
	}

	return resp, err
}

func (s *GRPCServer) streamLoggingInterceptor(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	start := time.Now()
	err := handler(srv, ss)
	duration := time.Since(start)

	if err != nil {
		s.logger.Error("Stream call failed",
			zap.String("method", info.FullMethod),
			zap.Duration("duration", duration),
			zap.Error(err))
	} else {
		s.logger.Debug("Stream call completed",
			zap.String("method", info.FullMethod),
			zap.Duration("duration", duration))
	}

	return err
}
