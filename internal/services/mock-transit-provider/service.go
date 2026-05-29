package mock_transit_provider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/builds-toqyo/open-mobility/pkg/config"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"
)

type Service struct {
	config  *config.Config
	logger  *zap.Logger
	httpSrv *http.Server
}

type MockGTFSFeed struct {
	ProviderID    string    `json:"provider_id"`
	ProviderName  string    `json:"provider_name"`
	FeedURL       string    `json:"feed_url"`
	LastUpdated   time.Time `json:"last_updated"`
	TotalRoutes   int       `json:"total_routes"`
	TotalStops    int       `json:"total_stops"`
	TotalTrips    int       `json:"total_trips"`
	CoverageArea  string    `json:"coverage_area"`
}

type MockVehicle struct {
	VehicleID    string  `json:"vehicle_id"`
	RouteID      string  `json:"route_id"`
	TripID       string  `json:"trip_id"`
	Latitude     float64 `json:"latitude"`
	Longitude    float64 `json:"longitude"`
	Heading      float64 `json:"heading"`
	Speed        float64 `json:"speed"`
	Occupancy    int     `json:"occupancy"`
	Capacity     int     `json:"capacity"`
	LastUpdate   int64   `json:"last_update"`
}

type MockSchedule struct {
	RouteID      string    `json:"route_id"`
	TripID       string    `json:"trip_id"`
	DepartureTime string   `json:"departure_time"`
	ArrivalTime   string   `json:"arrival_time"`
	StopSequence  int       `json:"stop_sequence"`
	StopID        string    `json:"stop_id"`
	StopName      string    `json:"stop_name"`
	DelayMinutes  int       `json:"delay_minutes"`
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting mock transit provider service")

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

	// Start vehicle simulation
	go func() {
		ticker := time.NewTicker(30 * time.Second) // Update every 30 seconds
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.updateVehiclePositions()
			}
		}
	}()

	s.logger.Info("Mock transit provider service initialized successfully")

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down mock transit provider")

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
		r.Get("/feeds", s.listFeeds)
		r.Get("/feed/{provider_id}", s.getFeed)
		r.Get("/vehicles", s.listVehicles)
		r.Get("/vehicles/{vehicle_id}", s.getVehicle)
		r.Get("/schedule", s.getSchedule)
		r.Get("/routes", s.listRoutes)
		r.Get("/stops", s.listStops)
		r.Post("/generate-gtfs", s.generateGTFSFeed)
		r.Get("/health", s.healthCheckHandler)
	})

	return r
}

func (s *Service) listFeeds(w http.ResponseWriter, r *http.Request) {
	feeds := []MockGTFSFeed{
		{
			ProviderID:   "mumbai_metro",
			ProviderName: "Mumbai Metro",
			FeedURL:      "http://localhost:8088/api/v1/gtfs/mumbai_metro.zip",
			LastUpdated:  time.Now().Add(-1 * time.Hour),
			TotalRoutes:  8,
			TotalStops:   156,
			TotalTrips:   2850,
			CoverageArea: "Mumbai Metropolitan Region",
		},
		{
			ProviderID:   "local_buses",
			ProviderName: "Mumbai BEST Buses",
			FeedURL:      "http://localhost:8088/api/v1/gtfs/local_buses.zip",
			LastUpdated:  time.Now().Add(-2 * time.Hour),
			TotalRoutes:  125,
			TotalStops:   1250,
			TotalTrips:   8500,
			CoverageArea: "Mumbai City and Suburbs",
		},
		{
			ProviderID:   "western_railway",
			ProviderName: "Western Railway Local",
			FeedURL:      "http://localhost:8088/api/v1/gtfs/western_railway.zip",
			LastUpdated:  time.Now().Add(-30 * time.Minute),
			TotalRoutes:  4,
			TotalStops:   38,
			TotalTrips:   1200,
			CoverageArea: "Western Line Mumbai",
		},
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"feeds": feeds,
		"count": len(feeds),
	})
}

func (s *Service) getFeed(w http.ResponseWriter, r *http.Request) {
	providerID := chi.URLParam(r, "id")
	
	// Mock feed data
	feed := MockGTFSFeed{
		ProviderID:   providerID,
		ProviderName: fmt.Sprintf("%s Transit", providerID),
		FeedURL:      fmt.Sprintf("http://localhost:8088/api/v1/gtfs/%s.zip", providerID),
		LastUpdated:  time.Now().Add(-1 * time.Hour),
		TotalRoutes:  12,
		TotalStops:   89,
		TotalTrips:   1450,
		CoverageArea: "Mock Coverage Area",
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(feed)
}

func (s *Service) listVehicles(w http.ResponseWriter, r *http.Request) {
	routeID := r.URL.Query().Get("route_id")
	
	// Mock vehicle positions
	vehicles := []MockVehicle{
		{
			VehicleID:  "metro_001",
			RouteID:    "line_1",
			TripID:     "trip_123",
			Latitude:   19.1197,
			Longitude:  72.8465,
			Heading:    45.0,
			Speed:      35.0,
			Occupancy:  850,
			Capacity:   1200,
			LastUpdate: time.Now().Unix(),
		},
		{
			VehicleID:  "metro_002",
			RouteID:    "line_1",
			TripID:     "trip_124",
			Latitude:   19.1050,
			Longitude:  72.8750,
			Heading:    225.0,
			Speed:      40.0,
			Occupancy:  650,
			Capacity:   1200,
			LastUpdate: time.Now().Unix(),
		},
		{
			VehicleID:  "bus_001",
			RouteID:    "route_45",
			TripID:     "trip_789",
			Latitude:   19.0760,
			Longitude:  72.8777,
			Heading:    180.0,
			Speed:      25.0,
			Occupancy:  45,
			Capacity:   60,
			LastUpdate: time.Now().Unix(),
		},
	}

	// Filter by route if specified
	if routeID != "" {
		filtered := []MockVehicle{}
		for _, v := range vehicles {
			if v.RouteID == routeID {
				filtered = append(filtered, v)
			}
		}
		vehicles = filtered
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"vehicles": vehicles,
		"count":    len(vehicles),
		"timestamp": time.Now().Unix(),
	})
}

func (s *Service) getVehicle(w http.ResponseWriter, r *http.Request) {
	vehicleID := chi.URLParam(r, "id")
	
	// Mock vehicle data
	vehicle := MockVehicle{
		VehicleID:  vehicleID,
		RouteID:    "line_1",
		TripID:     "trip_123",
		Latitude:   19.1197,
		Longitude:  72.8465,
		Heading:    45.0,
		Speed:      35.0,
		Occupancy:  850,
		Capacity:   1200,
		LastUpdate: time.Now().Unix(),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(vehicle)
}

func (s *Service) getSchedule(w http.ResponseWriter, r *http.Request) {
	routeID := r.URL.Query().Get("route_id")
	stopID := r.URL.Query().Get("stop_id")
	
	// Mock schedule data
	schedule := []MockSchedule{
		{
			RouteID:       "line_1",
			TripID:        "trip_001",
			DepartureTime: "06:00:00",
			ArrivalTime:   "06:05:00",
			StopSequence:  1,
			StopID:        "versova",
			StopName:      "Versova",
			DelayMinutes:  0,
		},
		{
			RouteID:       "line_1",
			TripID:        "trip_001",
			DepartureTime: "06:05:00",
			ArrivalTime:   "06:10:00",
			StopSequence:  2,
			StopID:        "andheri",
			StopName:      "Andheri",
			DelayMinutes:  2,
		},
		{
			RouteID:       "line_1",
			TripID:        "trip_001",
			DepartureTime: "06:10:00",
			ArrivalTime:   "06:15:00",
			StopSequence:  3,
			StopID:        "ghatkopar",
			StopName:      "Ghatkopar",
			DelayMinutes:  1,
		},
	}

	// Filter by route and stop if specified
	if routeID != "" || stopID != "" {
		filtered := []MockSchedule{}
		for _, s := range schedule {
			if (routeID == "" || s.RouteID == routeID) &&
			   (stopID == "" || s.StopID == stopID) {
				filtered = append(filtered, s)
			}
		}
		schedule = filtered
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"schedule": schedule,
		"count":    len(schedule),
	})
}

func (s *Service) listRoutes(w http.ResponseWriter, r *http.Request) {
	// Mock routes
	routes := []map[string]interface{}{
		{
			"route_id":      "line_1",
			"route_name":    "Versova-Andheri-Ghatkopar",
			"route_type":    "metro",
			"color":         "#FF6B35",
			"total_stops":   6,
			"first_trip":    "06:00:00",
			"last_trip":     "23:30:00",
			"frequency":     5,
			"accessible":    true,
		},
		{
			"route_id":      "line_2",
			"route_name":    "Dahisar-Charkop-Bandra-Mankhurd",
			"route_type":    "metro",
			"color":         "#004E89",
			"total_stops":   12,
			"first_trip":    "06:00:00",
			"last_trip":     "23:30:00",
			"frequency":     8,
			"accessible":    true,
		},
		{
			"route_id":      "route_45",
			"route_name":    "Andheri East - Bandra West",
			"route_type":    "bus",
			"color":         "#2ECC71",
			"total_stops":   15,
			"first_trip":    "05:30:00",
			"last_trip":     "23:00:00",
			"frequency":     10,
			"accessible":    false,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"routes": routes,
		"count":  len(routes),
	})
}

func (s *Service) listStops(w http.ResponseWriter, r *http.Request) {
	// Mock stops
	stops := []map[string]interface{}{
		{
			"stop_id":   "versova",
			"stop_name": "Versova",
			"stop_lat":  19.1244,
			"stop_lon":  72.8460,
			"routes":    []string{"line_1"},
			"facilities": []string{"parking", "elevator"},
		},
		{
			"stop_id":   "andheri",
			"stop_name": "Andheri",
			"stop_lat":  19.1197,
			"stop_lon":  72.8465,
			"routes":    []string{"line_1", "line_2", "route_45"},
			"facilities": []string{"parking", "elevator", "restroom"},
		},
		{
			"stop_id":   "ghatkopar",
			"stop_name": "Ghatkopar",
			"stop_lat":  19.0886,
			"stop_lon":  72.9081,
			"routes":    []string{"line_1", "line_2"},
			"facilities": []string{"parking", "elevator", "restroom"},
		},
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"stops": stops,
		"count": len(stops),
	})
}

func (s *Service) generateGTFSFeed(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ProviderID string `json:"provider_id"`
		ProviderName string `json:"provider_name"`
		StartDate string `json:"start_date"`
		EndDate string `json:"end_date"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// Mock GTFS feed generation
	s.logger.Info("Generating GTFS feed",
		zap.String("provider_id", req.ProviderID),
		zap.String("provider_name", req.ProviderName))

	result := map[string]interface{}{
		"feed_id": fmt.Sprintf("gtfs_%s_%d", req.ProviderID, time.Now().Unix()),
		"download_url": fmt.Sprintf("http://localhost:8088/api/v1/gtfs/%s.zip", req.ProviderID),
		"generated_at": time.Now().Unix(),
		"file_size": "2.5MB",
		"valid_until": time.Now().AddDate(0, 1, 0).Unix(), // 1 month validity
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func (s *Service) updateVehiclePositions() {
	s.logger.Debug("Updating mock vehicle positions")
	// In a real implementation, this would simulate realistic vehicle movement
	// along routes with proper timing and delays
}

func (s *Service) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.HealthCheck(); err != nil {
		http.Error(w, fmt.Sprintf("Health check failed: %v", err), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "healthy",
		"service": "mock-transit-provider",
		"timestamp": time.Now().Unix(),
		"mock_feeds": 3,
		"mock_vehicles": 25,
	})
}

func (s *Service) HealthCheck() error {
	// Basic health check - mock provider doesn't have external dependencies
	return nil
}
