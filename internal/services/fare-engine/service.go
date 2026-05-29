package fare_engine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/builds-toqyo/open-mobility/pkg/config"
	"github.com/builds-toqyo/open-mobility/pkg/osrm"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type Service struct {
	config  *config.Config
	logger  *zap.Logger
	osrm    *osrm.Client
	redis   *redis.Client
	httpSrv *http.Server
}

type FareRequest struct {
	PickupLat    float64 `json:"pickup_latitude"`
	PickupLon    float64 `json:"pickup_longitude"`
	DropoffLat   float64 `json:"dropoff_latitude"`
	DropoffLon   float64 `json:"dropoff_longitude"`
	VehicleClass string  `json:"vehicle_class"`
}

type FareResponse struct {
	BaseFare      float64 `json:"base_fare"`
	DistanceFare  float64 `json:"distance_fare"`
	TimeFare      float64 `json:"time_fare"`
	Surcharge     float64 `json:"surcharge"`
	TotalFare     float64 `json:"total_fare"`
	Currency      string  `json:"currency"`
	EstimatedTime int     `json:"estimated_time_minutes"`
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
		osrm:   osrm.NewClient("http://localhost:5000"),
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting fare engine service")

	// Initialize Redis
	s.redis = redis.NewClient(&redis.Options{
		Addr: fmt.Sprintf("%s:%d", s.config.Redis.Host, s.config.Redis.Port),
	})

	// Setup HTTP server
	router := s.setupRouter()
	s.httpSrv = &http.Server{
		Addr:    fmt.Sprintf(":%d", s.config.Server.Port),
		Handler: router,
	}

	go func() {
		if err := s.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Error("HTTP server failed", zap.Error(err))
		}
	}()

	<-ctx.Done()
	s.httpSrv.Shutdown(context.Background())
	return ctx.Err()
}

func (s *Service) setupRouter() *chi.Mux {
	r := chi.NewRouter()
	r.Use(middleware.Logger, middleware.Recoverer)

	r.Post("/calculate", s.calculateFare)
	r.Get("/tariff/{city}/{vehicle_class}", s.getTariff)
	r.Get("/health", s.healthCheckHandler)

	return r
}

func (s *Service) calculateFare(w http.ResponseWriter, r *http.Request) {
	var req FareRequest
	json.NewDecoder(r.Body).Decode(&req)

	fare, err := s.calculateFareInternal(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	json.NewEncoder(w).Encode(fare)
}

func (s *Service) calculateFareInternal(req FareRequest) (*FareResponse, error) {
	// Get OSRM route
	route, err := s.osrm.Route(context.Background(),
		[][]float64{{req.PickupLat, req.PickupLon}, {req.DropoffLat, req.DropoffLon}},
		nil)
	if err != nil {
		return nil, fmt.Errorf("failed to get route: %w", err)
	}

	// Calculate fare
	distance := route.Routes[0].Distance / 1000 // Convert to km
	duration := route.Routes[0].Duration / 60   // Convert to minutes

	baseFare := s.getBaseFare(req.VehicleClass)
	distanceFare := distance * s.getPerKMFare(req.VehicleClass)
	timeFare := duration * s.getPerMinuteFare(req.VehicleClass)
	surcharge := s.calculateSurcharge(req.PickupLat, req.PickupLon)

	total := baseFare + distanceFare + timeFare + surcharge

	return &FareResponse{
		BaseFare:      baseFare,
		DistanceFare:  distanceFare,
		TimeFare:      timeFare,
		Surcharge:     surcharge,
		TotalFare:     total,
		Currency:      "INR",
		EstimatedTime: int(duration),
	}, nil
}

func (s *Service) getBaseFare(vehicleClass string) float64 {
	tariffs := map[string]float64{
		"AUTO": 55.00,
		"CAR":  100.00,
		"BIKE": 35.00,
	}
	return tariffs[vehicleClass]
}

func (s *Service) getPerKMFare(vehicleClass string) float64 {
	tariffs := map[string]float64{
		"AUTO": 8.50,
		"CAR":  15.00,
		"BIKE": 5.00,
	}
	return tariffs[vehicleClass]
}

func (s *Service) getPerMinuteFare(vehicleClass string) float64 {
	tariffs := map[string]float64{
		"AUTO": 1.50,
		"CAR":  2.00,
		"BIKE": 1.00,
	}
	return tariffs[vehicleClass]
}

func (s *Service) calculateSurcharge(lat, lon float64) float64 {
	// Mock surcharge calculation
	// In production, check against special zones
	return 0.0
}

func (s *Service) getTariff(w http.ResponseWriter, r *http.Request) {
	city := chi.URLParam(r, "city")
	vehicleClass := chi.URLParam(r, "vehicle_class")

	tariff := map[string]interface{}{
		"city":            city,
		"vehicle_class":   vehicleClass,
		"base_fare":       s.getBaseFare(vehicleClass),
		"per_km_fare":     s.getPerKMFare(vehicleClass),
		"per_minute_fare": s.getPerMinuteFare(vehicleClass),
	}

	json.NewEncoder(w).Encode(tariff)
}

func (s *Service) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.HealthCheck(); err != nil {
		http.Error(w, "Unhealthy", http.StatusServiceUnavailable)
		return
	}
	json.NewEncoder(w).Encode(map[string]string{"status": "healthy"})
}

func (s *Service) HealthCheck() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.redis.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis health check failed: %w", err)
	}

	return nil
}
