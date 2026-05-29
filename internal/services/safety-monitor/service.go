package safety_monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/builds-toqyo/open-mobility/pkg/config"
	"github.com/builds-toqyo/open-mobility/pkg/tile38"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
)

type Service struct {
	config  *config.Config
	logger  *zap.Logger
	tile38  *tile38.Client
	kafka   *kgo.Client
	httpSrv *http.Server
}

type SOSAlert struct {
	ID           string                 `json:"id"`
	RideID       string                 `json:"ride_id"`
	DriverID     string                 `json:"driver_id"`
	RiderID      string                 `json:"rider_id"`
	TriggeredBy  string                 `json:"triggered_by"` // driver, rider, automatic
	Latitude     float64                `json:"latitude"`
	Longitude    float64                `json:"longitude"`
	Timestamp    int64                  `json:"timestamp"`
	Status       string                 `json:"status"` // active, resolved, false_alarm
	ResolvedBy   *string                `json:"resolved_by,omitempty"`
	ResolvedAt   *int64                 `json:"resolved_at,omitempty"`
	Metadata     map[string]interface{} `json:"metadata"`
}

type RouteDeviation struct {
	RideID     string  `json:"ride_id"`
	DriverID   string  `json:"driver_id"`
	Deviation  float64 `json:"deviation_meters"`
	Threshold  float64 `json:"threshold_meters"`
	Timestamp  int64   `json:"timestamp"`
	AlertLevel string  `json:"alert_level"` // warning, critical
}

type SafetyEvent struct {
	ID        string                 `json:"id"`
	Type      string                 `json:"type"` // route_deviation, sos, speed_violation
	RideID    string                 `json:"ride_id"`
	DriverID  string                 `json:"driver_id"`
	Timestamp int64                  `json:"timestamp"`
	Data      map[string]interface{} `json:"data"`
	Status    string                 `json:"status"` // active, resolved
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting safety monitor service")

	// Initialize Tile38 client
	tile38Client, err := tile38.New(s.config.Tile38.Host, s.config.Tile38.Port)
	if err != nil {
		return fmt.Errorf("failed to connect to Tile38: %w", err)
	}
	s.tile38 = tile38Client
	defer tile38Client.Close()

	// Initialize Kafka consumer
	kafkaClient, err := kgo.NewClient(
		kgo.SeedBrokers(s.config.Kafka.Brokers...),
		kgo.ConsumerGroup("safety-monitor"),
		kgo.ConsumeTopics("location.raw", "ride.events"),
		kgo.AutoCommitMarks(),
	)
	if err != nil {
		return fmt.Errorf("failed to create Kafka client: %w", err)
	}
	s.kafka = kafkaClient
	defer kafkaClient.Close()

	// Setup HTTP server
	router := s.setupRouter()
	s.httpSrv = &http.Server{
		Addr:    fmt.Sprintf(":%d", s.config.Server.Port),
		Handler: router,
	}

	// Start HTTP server
	go func() {
		s.logger.Info("Starting HTTP server", zap.Int("port", s.config.Server.Port))
		if err := s.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Error("HTTP server failed", zap.Error(err))
		}
	}()

	// Start monitoring workers
	go func() {
		if err := s.monitorRouteDeviations(ctx); err != nil {
			s.logger.Error("Route deviation monitor failed", zap.Error(err))
		}
	}()

	// Start Kafka consumer
	go func() {
		if err := s.consumeEvents(ctx); err != nil {
			s.logger.Error("Kafka consumer failed", zap.Error(err))
		}
	}()

	s.logger.Info("Safety monitor service initialized successfully")

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down safety monitor")

	// Graceful shutdown
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := s.httpSrv.Shutdown(shutdownCtx); err != nil {
		s.logger.Error("Error shutting down HTTP server", zap.Error(err))
	}

	return ctx.Err()
}

func (s *Service) setupRouter() *chi.Mux {
	r := chi.NewRouter()

	// Middleware
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(60 * time.Second))

	// Routes
	r.Route("/api/v1", func(r chi.Router) {
		r.Post("/sos", s.triggerSOS)
		r.Get("/sos", s.listActiveSOS)
		r.Post("/sos/{id}/resolve", s.resolveSOS)
		r.Get("/deviations", s.listRouteDeviations)
		r.Post("/check-route", s.checkRouteDeviation)
		r.Get("/health", s.healthCheckHandler)
	})

	return r
}

func (s *Service) triggerSOS(w http.ResponseWriter, r *http.Request) {
	var sos SOSAlert
	if err := json.NewDecoder(r.Body).Decode(&sos); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	sos.ID = fmt.Sprintf("sos_%d", time.Now().Unix())
	sos.Timestamp = time.Now().Unix()
	sos.Status = "active"

	if err := s.processSOSAlert(sos); err != nil {
		s.logger.Error("Failed to process SOS alert", zap.Error(err))
		http.Error(w, "Failed to process SOS", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(sos)
}

func (s *Service) processSOSAlert(sos SOSAlert) error {
	s.logger.Error("SOS ALERT TRIGGERED",
		zap.String("sos_id", sos.ID),
		zap.String("ride_id", sos.RideID),
		zap.String("triggered_by", sos.TriggeredBy),
		zap.Float64("latitude", sos.Latitude),
		zap.Float64("longitude", sos.Longitude))

	// Get current driver location from Tile38
	location, err := s.getDriverLocation(sos.DriverID)
	if err != nil {
		s.logger.Warn("Failed to get driver location for SOS",
			zap.String("driver_id", sos.DriverID),
			zap.Error(err))
	} else {
		sos.Latitude = location.Latitude
		sos.Longitude = location.Longitude
	}

	// Publish SOS event to ops queue
	sosEvent := map[string]interface{}{
		"sos_id":      sos.ID,
		"ride_id":     sos.RideID,
		"driver_id":   sos.DriverID,
		"rider_id":    sos.RiderID,
		"triggered_by": sos.TriggeredBy,
		"latitude":    sos.Latitude,
		"longitude":   sos.Longitude,
		"timestamp":   sos.Timestamp,
		"status":      sos.Status,
	}

	record := &kgo.Record{
		Topic: "sos.alerts",
		Value: []byte(fmt.Sprintf("%v", sosEvent)),
	}
	s.kafka.Produce(context.Background(), record, nil)

	// Send emergency notifications
	if err := s.sendEmergencyNotifications(sos); err != nil {
		s.logger.Error("Failed to send emergency notifications", zap.Error(err))
	}

	return nil
}

func (s *Service) getDriverLocation(driverID string) (*Location, error) {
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

	return &Location{
		Latitude:  lat,
		Longitude: lon,
		Timestamp: time.Now().Unix(),
	}, nil
}

type Location struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	Timestamp int64   `json:"timestamp"`
}

func (s *Service) sendEmergencyNotifications(sos SOSAlert) error {
	// In a real implementation, this would send to emergency services, ops dashboard, etc.
	s.logger.Info("Sending emergency notifications",
		zap.String("sos_id", sos.ID),
		zap.String("ride_id", sos.RideID))

	// Mock emergency notification
	time.Sleep(100 * time.Millisecond)

	return nil
}

func (s *Service) listActiveSOS(w http.ResponseWriter, r *http.Request) {
	// In a real implementation, this would query from database
	activeSOS := []SOSAlert{
		{
			ID:          "sos_123456",
			RideID:      "ride_789",
			DriverID:    "driver_001",
			RiderID:     "rider_002",
			TriggeredBy: "rider",
			Latitude:    19.0760,
			Longitude:   72.8777,
			Timestamp:   time.Now().Unix() - 300, // 5 minutes ago
			Status:      "active",
		},
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"sos_alerts": activeSOS,
		"count":      len(activeSOS),
	})
}

func (s *Service) resolveSOS(w http.ResponseWriter, r *http.Request) {
	sosID := chi.URLParam(r, "id")
	
	var req struct {
		ResolvedBy string `json:"resolved_by"`
		Notes      string `json:"notes"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	now := time.Now().Unix()
	
	// In a real implementation, this would update the database
	s.logger.Info("SOS alert resolved",
		zap.String("sos_id", sosID),
		zap.String("resolved_by", req.ResolvedBy))

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"sos_id":      sosID,
		"status":      "resolved",
		"resolved_by": req.ResolvedBy,
		"resolved_at": now,
	})
}

func (s *Service) listRouteDeviations(w http.ResponseWriter, r *http.Request) {
	// In a real implementation, this would query from database
	deviations := []RouteDeviation{
		{
			RideID:     "ride_789",
			DriverID:   "driver_001",
			Deviation:  250.0,
			Threshold:  200.0,
			Timestamp:  time.Now().Unix() - 600, // 10 minutes ago
			AlertLevel: "critical",
		},
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"deviations": deviations,
		"count":      len(deviations),
	})
}

func (s *Service) checkRouteDeviation(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RideID      string  `json:"ride_id"`
		DriverID    string  `json:"driver_id"`
		CurrentLat  float64 `json:"current_latitude"`
		CurrentLon  float64 `json:"current_longitude"`
		Threshold   float64 `json:"threshold_meters"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// Mock route deviation check
	deviation := RouteDeviation{
		RideID:     req.RideID,
		DriverID:   req.DriverID,
		Deviation:  150.0, // Mock deviation
		Threshold:  req.Threshold,
		Timestamp:  time.Now().Unix(),
		AlertLevel: "warning",
	}

	if deviation.Deviation > deviation.Threshold {
		deviation.AlertLevel = "critical"
		// Trigger alert
		s.logger.Warn("Critical route deviation detected",
			zap.String("ride_id", req.RideID),
			zap.String("driver_id", req.DriverID),
			zap.Float64("deviation", deviation.Deviation))
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(deviation)
}

func (s *Service) monitorRouteDeviations(ctx context.Context) error {
	ticker := time.NewTicker(30 * time.Second) // Check every 30 seconds
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			// Check active rides for route deviations
			if err := s.checkActiveRidesForDeviations(ctx); err != nil {
				s.logger.Error("Failed to check active rides for deviations", zap.Error(err))
			}
		}
	}
}

func (s *Service) checkActiveRidesForDeviations(ctx context.Context) error {
	// In a real implementation, this would query active rides and check each one
	s.logger.Debug("Checking active rides for route deviations")
	return nil
}

func (s *Service) consumeEvents(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			fetches := s.kafka.PollFetches(ctx)
			if fetches.IsClientClosed() {
				return fmt.Errorf("kafka client closed")
			}

			iter := fetches.RecordIter()
			for !iter.Done() {
				record := iter.Next()
				
				if record.Topic == "location.raw" {
					if err := s.processLocationUpdate(record.Value); err != nil {
						s.logger.Error("Failed to process location update", zap.Error(err))
					}
				}
			}
		}
	}
}

func (s *Service) processLocationUpdate(value []byte) error {
	// Process location updates for route deviation detection
	s.logger.Debug("Processing location update for safety monitoring",
		zap.String("value", string(value)))
	return nil
}

func (s *Service) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.HealthCheck(); err != nil {
		http.Error(w, fmt.Sprintf("Health check failed: %v", err), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "healthy",
		"service": "safety-monitor",
		"timestamp": time.Now().Unix(),
	})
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
