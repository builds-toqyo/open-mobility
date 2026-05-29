package analytics_aggregator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/builds-toqyo/open-mobility/pkg/config"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type Service struct {
	config  *config.Config
	logger  *zap.Logger
	db      *pgxpool.Pool
	httpSrv *http.Server
}

type WaitTimeMetrics struct {
	Area        string  `json:"area"`
	AverageWait float64 `json:"average_wait_minutes"`
	MedianWait  float64 `json:"median_wait_minutes"`
	P95Wait     float64 `json:"p95_wait_minutes"`
	RideCount   int     `json:"ride_count"`
	LastUpdated int64   `json:"last_updated"`
}

type DriverMetrics struct {
	Area          string  `json:"area"`
	ActiveDrivers int     `json:"active_drivers"`
	TotalDrivers  int     `json:"total_drivers"`
	AverageIncome float64 `json:"average_daily_income"`
	Utilization   float64 `json:"utilization_percentage"`
	LastUpdated   int64   `json:"last_updated"`
}

type VehicleUtilization struct {
	VehicleClass   string  `json:"vehicle_class"`
	TotalVehicles  int     `json:"total_vehicles"`
	ActiveVehicles int     `json:"active_vehicles"`
	Utilization    float64 `json:"utilization_percentage"`
	AverageFare    float64 `json:"average_fare"`
	LastUpdated    int64   `json:"last_updated"`
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting analytics aggregator service")

	// Initialize database connection
	dbURL := fmt.Sprintf("postgres://%s:%s@%s:%d/%s",
		s.config.Database.User,
		s.config.Database.Password,
		s.config.Database.Host,
		s.config.Database.Port,
		s.config.Database.DBName,
	)
	db, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return fmt.Errorf("failed to create database pool: %w", err)
	}
	s.db = db
	defer db.Close()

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

	// Start metrics calculation workers
	go func() {
		ticker := time.NewTicker(5 * time.Minute) // Update metrics every 5 minutes
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := s.updateMetrics(ctx); err != nil {
					s.logger.Error("Failed to update metrics", zap.Error(err))
				}
			}
		}
	}()

	s.logger.Info("Analytics aggregator service initialized successfully")

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down analytics aggregator")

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

	// Public API endpoints
	r.Route("/api/v1/analytics", func(r chi.Router) {
		r.Get("/wait-times", s.getWaitTimes)
		r.Get("/drivers", s.getDriverMetrics)
		r.Get("/vehicles", s.getVehicleUtilization)
		r.Get("/income", s.getIncomeMetrics)
		r.Get("/dashboard", s.getDashboardData)
	})

	// Health check
	r.Get("/health", s.healthCheckHandler)

	return r
}

func (s *Service) getWaitTimes(w http.ResponseWriter, r *http.Request) {
	area := r.URL.Query().Get("area")

	// Mock data - in production, this would query TimescaleDB
	waitTimes := []WaitTimeMetrics{
		{
			Area:        "mumbai_south",
			AverageWait: 8.5,
			MedianWait:  7.2,
			P95Wait:     15.8,
			RideCount:   1250,
			LastUpdated: time.Now().Unix() - 300, // 5 minutes ago
		},
		{
			Area:        "mumbai_north",
			AverageWait: 12.3,
			MedianWait:  10.1,
			P95Wait:     22.5,
			RideCount:   890,
			LastUpdated: time.Now().Unix() - 300,
		},
	}

	if area != "" {
		// Filter by area
		filtered := []WaitTimeMetrics{}
		for _, wt := range waitTimes {
			if wt.Area == area {
				filtered = append(filtered, wt)
			}
		}
		waitTimes = filtered
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=300") // 5 minutes cache
	json.NewEncoder(w).Encode(map[string]interface{}{
		"wait_times":   waitTimes,
		"count":        len(waitTimes),
		"generated_at": time.Now().Unix(),
	})
}

func (s *Service) getDriverMetrics(w http.ResponseWriter, r *http.Request) {
	area := r.URL.Query().Get("area")

	// Mock data
	driverMetrics := []DriverMetrics{
		{
			Area:          "mumbai_south",
			ActiveDrivers: 450,
			TotalDrivers:  1200,
			AverageIncome: 2500.00, // INR per day
			Utilization:   75.5,
			LastUpdated:   time.Now().Unix() - 300,
		},
		{
			Area:          "mumbai_north",
			ActiveDrivers: 320,
			TotalDrivers:  980,
			AverageIncome: 2200.00,
			Utilization:   68.2,
			LastUpdated:   time.Now().Unix() - 300,
		},
	}

	if area != "" {
		filtered := []DriverMetrics{}
		for _, dm := range driverMetrics {
			if dm.Area == area {
				filtered = append(filtered, dm)
			}
		}
		driverMetrics = filtered
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=300")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"driver_metrics": driverMetrics,
		"count":          len(driverMetrics),
		"generated_at":   time.Now().Unix(),
	})
}

func (s *Service) getVehicleUtilization(w http.ResponseWriter, r *http.Request) {
	// Mock data
	vehicleUtilization := []VehicleUtilization{
		{
			VehicleClass:   "CAR",
			TotalVehicles:  2500,
			ActiveVehicles: 1800,
			Utilization:    72.0,
			AverageFare:    280.50,
			LastUpdated:    time.Now().Unix() - 300,
		},
		{
			VehicleClass:   "AUTO",
			TotalVehicles:  3500,
			ActiveVehicles: 2800,
			Utilization:    80.0,
			AverageFare:    150.75,
			LastUpdated:    time.Now().Unix() - 300,
		},
		{
			VehicleClass:   "BIKE",
			TotalVehicles:  1200,
			ActiveVehicles: 900,
			Utilization:    75.0,
			AverageFare:    95.25,
			LastUpdated:    time.Now().Unix() - 300,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=300")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"vehicle_utilization": vehicleUtilization,
		"count":               len(vehicleUtilization),
		"generated_at":        time.Now().Unix(),
	})
}

func (s *Service) getIncomeMetrics(w http.ResponseWriter, r *http.Request) {
	// Mock income data
	incomeData := map[string]interface{}{
		"daily_average": map[string]interface{}{
			"driver_income":    2450.00,
			"platform_revenue": 0.00, // Zero commission
			"total_rides":      8500,
		},
		"monthly_trend": []map[string]interface{}{
			{"month": "2024-01", "average_income": 2300.00, "total_rides": 255000},
			{"month": "2024-02", "average_income": 2400.00, "total_rides": 268000},
			{"month": "2024-03", "average_income": 2450.00, "total_rides": 272000},
			{"month": "2024-04", "average_income": 2500.00, "total_rides": 285000},
		},
		"income_distribution": map[string]interface{}{
			"top_10_percent":    4500.00,
			"median":            2200.00,
			"bottom_10_percent": 1200.00,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=600") // 10 minutes cache
	json.NewEncoder(w).Encode(incomeData)
}

func (s *Service) getDashboardData(w http.ResponseWriter, r *http.Request) {
	// Aggregate dashboard data
	dashboardData := map[string]interface{}{
		"summary": map[string]interface{}{
			"active_rides":         1250,
			"active_drivers":       1850,
			"average_wait_time":    9.2,
			"platform_utilization": 78.5,
		},
		"real_time": map[string]interface{}{
			"rides_last_hour": 180,
			"drivers_online":  1850,
			"current_demand":  "high",
			"weather_impact":  "moderate",
		},
		"performance": map[string]interface{}{
			"ride_completion_rate": 96.5,
			"driver_rating":        4.7,
			"rider_rating":         4.6,
			"average_trip_time":    22.5,
		},
		"financial": map[string]interface{}{
			"daily_gmv":         625000.00, // Gross Merchandise Value
			"driver_payouts":    625000.00, // 100% payout (zero commission)
			"platform_fee":      0.00,
			"total_fares_today": 625000.00,
		},
		"generated_at": time.Now().Unix(),
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=60") // 1 minute cache for real-time data
	json.NewEncoder(w).Encode(dashboardData)
}

func (s *Service) updateMetrics(ctx context.Context) error {
	s.logger.Debug("Updating analytics metrics")

	// In a real implementation, this would:
	// 1. Query TimescaleDB for recent ride data
	// 2. Calculate wait times, utilization, income metrics
	// 3. Update cache with new metrics
	// 4. Trigger alerts for anomalies

	// Mock metrics update
	s.logger.Info("Updated analytics metrics",
		zap.Int("active_rides", 1250),
		zap.Int("active_drivers", 1850),
		zap.Float64("avg_wait_time", 9.2))

	return nil
}

func (s *Service) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.HealthCheck(); err != nil {
		http.Error(w, fmt.Sprintf("Health check failed: %v", err), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":               "healthy",
		"service":              "analytics-aggregator",
		"timestamp":            time.Now().Unix(),
		"metrics_last_updated": time.Now().Unix() - 300,
	})
}

func (s *Service) HealthCheck() error {
	// Check database connection
	if err := s.db.Ping(context.Background()); err != nil {
		return fmt.Errorf("database health check failed: %w", err)
	}

	return nil
}
