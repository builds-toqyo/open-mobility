package driver_offer_allocator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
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

type RideRequest struct {
	RideID        string  `json:"ride_id"`
	RiderID       string  `json:"rider_id"`
	PickupLat     float64 `json:"pickup_latitude"`
	PickupLon     float64 `json:"pickup_longitude"`
	DropoffLat    float64 `json:"dropoff_latitude"`
	DropoffLon    float64 `json:"dropoff_longitude"`
	VehicleClass  string  `json:"vehicle_class"`
	EstimatedFare float64 `json:"estimated_fare"`
}

type DriverInfo struct {
	DriverID     string  `json:"driver_id"`
	Latitude     float64 `json:"latitude"`
	Longitude    float64 `json:"longitude"`
	Heading      float64 `json:"heading"`
	Speed        float64 `json:"speed"`
	VehicleClass string  `json:"vehicle_class"`
	Rating       float64 `json:"rating"`
	Distance     float64 `json:"distance"` // Distance to pickup
}

type AllocationResult struct {
	RideID    string       `json:"ride_id"`
	Drivers   []DriverInfo `json:"drivers"`
	Status    string       `json:"status"`
	CreatedAt time.Time    `json:"created_at"`
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting driver offer allocator service")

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
		kgo.ConsumerGroup("driver-offer-allocator"),
		kgo.ConsumeTopics("ride.requests"),
		kgo.AutoCommitMarks(),
		// kgo.WithLogger(kgo.BasicLogger(s.logger.Named("kafka"))),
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

	// Start Kafka consumer
	go func() {
		if err := s.consumeRideRequests(ctx); err != nil {
			s.logger.Error("Kafka consumer failed", zap.Error(err))
		}
	}()

	s.logger.Info("Driver offer allocator service initialized successfully")

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down driver offer allocator")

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
		r.Post("/allocate", s.allocateRide)
		r.Get("/drivers/nearby", s.getNearbyDrivers)
		r.Post("/broadcast", s.broadcastToDrivers)
		r.Get("/health", s.healthCheckHandler)
	})

	return r
}

func (s *Service) allocateRide(w http.ResponseWriter, r *http.Request) {
	var req RideRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// Find nearby drivers using Tile38
	drivers, err := s.findNearbyDrivers(req.PickupLat, req.PickupLon, req.VehicleClass)
	if err != nil {
		s.logger.Error("Failed to find nearby drivers", zap.Error(err))
		http.Error(w, "Failed to find drivers", http.StatusInternalServerError)
		return
	}

	result := AllocationResult{
		RideID:    req.RideID,
		Drivers:   drivers,
		Status:    "allocated",
		CreatedAt: time.Now(),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func (s *Service) findNearbyDrivers(lat, lon float64, vehicleClass string) ([]DriverInfo, error) {
	// Use Tile38 NEARBY to find drivers within 3km
	// In a real implementation, you'd use the actual Tile38 NEARBY command
	// For now, we'll mock this

	// Mock drivers for demonstration
	drivers := []DriverInfo{
		{
			DriverID:     "driver_001",
			Latitude:     lat + 0.001,
			Longitude:    lon + 0.001,
			Heading:      45.0,
			Speed:        25.0,
			VehicleClass: vehicleClass,
			Rating:       4.8,
			Distance:     150.0, // meters
		},
		{
			DriverID:     "driver_002",
			Latitude:     lat - 0.002,
			Longitude:    lon + 0.001,
			Heading:      180.0,
			Speed:        0.0,
			VehicleClass: vehicleClass,
			Rating:       4.6,
			Distance:     300.0, // meters
		},
	}

	s.logger.Info("Found nearby drivers",
		zap.Float64("latitude", lat),
		zap.Float64("longitude", lon),
		zap.String("vehicle_class", vehicleClass),
		zap.Int("driver_count", len(drivers)))

	return drivers, nil
}

func (s *Service) getNearbyDrivers(w http.ResponseWriter, r *http.Request) {
	lat := r.URL.Query().Get("lat")
	lon := r.URL.Query().Get("lon")
	vehicleClass := r.URL.Query().Get("vehicle_class")

	if lat == "" || lon == "" {
		http.Error(w, "Missing lat/lon parameters", http.StatusBadRequest)
		return
	}

	latFloat, err := strconv.ParseFloat(lat, 64)
	if err != nil {
		http.Error(w, "Invalid latitude", http.StatusBadRequest)
		return
	}

	lonFloat, err := strconv.ParseFloat(lon, 64)
	if err != nil {
		http.Error(w, "Invalid longitude", http.StatusBadRequest)
		return
	}

	drivers, err := s.findNearbyDrivers(latFloat, lonFloat, vehicleClass)
	if err != nil {
		http.Error(w, "Failed to find drivers", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"drivers": drivers,
		"count":   len(drivers),
	})
}

func (s *Service) broadcastToDrivers(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RideID  string      `json:"ride_id"`
		Drivers []string    `json:"drivers"`
		Request RideRequest `json:"request"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// Broadcast ride request to selected drivers
	// In a real implementation, you'd send notifications via Kafka or WebSocket
	for _, driverID := range req.Drivers {
		s.logger.Info("Broadcasting ride request to driver",
			zap.String("ride_id", req.RideID),
			zap.String("driver_id", driverID))

		// Send to Kafka topic for driver notifications
		message := map[string]interface{}{
			"ride_id":        req.RideID,
			"driver_id":      driverID,
			"rider_id":       req.Request.RiderID,
			"pickup_lat":     req.Request.PickupLat,
			"pickup_lon":     req.Request.PickupLon,
			"dropoff_lat":    req.Request.DropoffLat,
			"dropoff_lon":    req.Request.DropoffLon,
			"vehicle_class":  req.Request.VehicleClass,
			"estimated_fare": req.Request.EstimatedFare,
			"timestamp":      time.Now().Unix(),
		}

		// Produce to Kafka
		record := &kgo.Record{
			Topic: "driver.notifications",
			Value: []byte(fmt.Sprintf("%v", message)), // Simplified for demo
		}
		s.kafka.Produce(context.Background(), record, nil)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"ride_id":   req.RideID,
		"broadcast": true,
		"drivers":   len(req.Drivers),
	})
}

func (s *Service) consumeRideRequests(ctx context.Context) error {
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
				s.logger.Info("Received ride request",
					zap.String("topic", record.Topic),
					zap.String("value", string(record.Value)))

				// Process ride request
				// In a real implementation, you'd parse the message and trigger allocation
			}
		}
	}
}

func (s *Service) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.HealthCheck(); err != nil {
		http.Error(w, fmt.Sprintf("Health check failed: %v", err), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":    "healthy",
		"service":   "driver-offer-allocator",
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
