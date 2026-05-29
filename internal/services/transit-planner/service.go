package transit_planner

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

type TransitPlan struct {
	ID           string       `json:"id"`
	From         Location     `json:"from"`
	To           Location     `json:"to"`
	Departure    time.Time    `json:"departure_time"`
	Arrival      time.Time    `json:"arrival_time"`
	Duration     int          `json:"duration_minutes"`
	Distance     float64      `json:"distance_km"`
	Cost         float64      `json:"cost"`
	Modes        []TransitMode `json:"modes"`
	Transfers     int          `json:"transfers"`
	WalkDistance float64      `json:"walk_distance_m"`
	Confidence   float64      `json:"confidence"`
}

type Location struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	Name      string  `json:"name"`
	Type      string  `json:"type"` // stop, address, poi
}

type TransitMode struct {
	Type        string    `json:"type"` // walk, metro, bus, auto, cab
	RouteID     string    `json:"route_id,omitempty"`
	RouteName   string    `json:"route_name,omitempty"`
	From        Location  `json:"from"`
	To          Location  `json:"to"`
	Departure   time.Time `json:"departure_time"`
	Arrival     time.Time `json:"arrival_time"`
	Duration    int       `json:"duration_minutes"`
	Distance    float64   `json:"distance_km"`
	Cost        float64   `json:"cost"`
	Frequency   int       `json:"frequency_minutes,omitempty"`
}

type MultiModalRequest struct {
	From         Location `json:"from"`
	To           Location `json:"to"`
	Departure     string   `json:"departure_time"` // ISO format
	MaxWalkTime  int      `json:"max_walk_minutes"`
	MaxTransfers  int      `json:"max_transfers"`
	Preferences  []string `json:"preferences"` // fastest, cheapest, fewest_transfers
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting transit planner service")

	// Initialize database connection
	db, err := pgxpool.New(ctx, s.getDatabaseURL())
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

	s.logger.Info("Transit planner service initialized successfully")

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down transit planner")

	// Graceful shutdown
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := s.httpSrv.Shutdown(shutdownCtx); err != nil {
		s.logger.Error("Error shutting down HTTP server", zap.Error(err))
	}

	return ctx.Err()
}

func (s *Service) getDatabaseURL() string {
	return fmt.Sprintf("postgres://%s:%s@%s:%d/%s",
		s.config.Database.User,
		s.config.Database.Password,
		s.config.Database.Host,
		s.config.Database.Port,
		"open_mobility",
	)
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
		r.Post("/plan", s.planMultiModalTrip)
		r.Get("/routes", listAvailableRoutes)
		r.Get("/stops", listNearbyStops)
		r.Get("/health", s.healthCheckHandler)
	})

	return r
}

func (s *Service) planMultiModalTrip(w http.ResponseWriter, r *http.Request) {
	var req MultiModalRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// Parse departure time
	departureTime, err := time.Parse(time.RFC3339, req.Departure)
	if err != nil {
		http.Error(w, "Invalid departure time format", http.StatusBadRequest)
		return
	}

	// Generate multi-modal plan
	plan, err := s.generateMultiModalPlan(req, departureTime)
	if err != nil {
		s.logger.Error("Failed to generate multi-modal plan", zap.Error(err))
		http.Error(w, "Failed to generate plan", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(plan)
}

func (s *Service) generateMultiModalPlan(req MultiModalRequest, departureTime time.Time) (*TransitPlan, error) {
	s.logger.Info("Generating multi-modal plan",
		zap.Float64("from_lat", req.From.Latitude),
		zap.Float64("from_lon", req.From.Longitude),
		zap.Float64("to_lat", req.To.Latitude),
		zap.Float64("to_lon", req.To.Longitude))

	// Mock multi-modal plan generation
	// In production, this would:
	// 1. Find nearby transit stops
	// 2. Query GTFS schedules
	// 3. Calculate walking routes
	// 4. Optimize multi-modal connections
	// 5. Consider user preferences

	plan := &TransitPlan{
		ID:          fmt.Sprintf("plan_%d", time.Now().Unix()),
		From:        req.From,
		To:          req.To,
		Departure:   departureTime,
		Arrival:     departureTime.Add(45 * time.Minute), // 45 minutes journey
		Duration:    45,
		Distance:    12.5,
		Cost:        35.50,
		Transfers:   1,
		WalkDistance: 800,
		Confidence:  0.85,
	}

	// Create multi-modal journey: Walk -> Metro -> Walk
	plan.Modes = []TransitMode{
		{
			Type:     "walk",
			From:     req.From,
			To:       Location{Latitude: 19.1197, Longitude: 72.8465, Name: "Andheri Station", Type: "stop"},
			Departure: departureTime,
			Arrival:   departureTime.Add(8 * time.Minute),
			Duration:  8,
			Distance:  600,
			Cost:      0,
		},
		{
			Type:     "metro",
			RouteID:  "line_1",
			RouteName: "Versova-Andheri-Ghatkopar",
			From:     Location{Latitude: 19.1197, Longitude: 72.8465, Name: "Andheri Station", Type: "stop"},
			To:       Location{Latitude: 19.0886, Longitude: 72.9081, Name: "Ghatkopar Station", Type: "stop"},
			Departure: departureTime.Add(10 * time.Minute),
			Arrival:   departureTime.Add(30 * time.Minute),
			Duration:  20,
			Distance:  10.5,
			Cost:      25.00,
			Frequency: 5,
		},
		{
			Type:     "walk",
			From:     Location{Latitude: 19.0886, Longitude: 72.9081, Name: "Ghatkopar Station", Type: "stop"},
			To:       req.To,
			Departure: departureTime.Add(30 * time.Minute),
			Arrival:   departureTime.Add(37 * time.Minute),
			Duration:  7,
			Distance:  200,
			Cost:      0,
		},
	}

	return plan, nil
}

func listAvailableRoutes(w http.ResponseWriter, r *http.Request) {
	// Mock available routes
	routes := []map[string]interface{}{
		{
			"route_id":     "line_1",
			"route_name":   "Versova-Andheri-Ghatkopar",
			"route_type":   "metro",
			"agency_id":    "mumbai_metro",
			"color":        "#FF6B35",
			"total_stops":  6,
			"first_departure": "06:00:00",
			"last_departure":  "23:30:00",
			"frequency":    5,
		},
		{
			"route_id":     "line_2",
			"route_name":   "Dahisar-Charkop-Bandra-Mankhurd",
			"route_type":   "metro",
			"agency_id":    "mumbai_metro",
			"color":        "#004E89",
			"total_stops":  12,
			"first_departure": "06:00:00",
			"last_departure":  "23:30:00",
			"frequency":    8,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"routes": routes,
		"count":  len(routes),
	})
}

func listNearbyStops(w http.ResponseWriter, r *http.Request) {
	lat := r.URL.Query().Get("lat")
	lon := r.URL.Query().Get("lon")
	radius := r.URL.Query().Get("radius")

	if lat == "" || lon == "" {
		http.Error(w, "Missing lat/lon parameters", http.StatusBadRequest)
		return
	}

	// Mock nearby stops
	stops := []map[string]interface{}{
		{
			"stop_id":   "versova",
			"stop_name": "Versova",
			"stop_lat":  19.1244,
			"stop_lon":  72.8460,
			"distance":  450,
			"routes":    []string{"line_1"},
		},
		{
			"stop_id":   "andheri",
			"stop_name": "Andheri",
			"stop_lat":  19.1197,
			"stop_lon":  72.8465,
			"distance":  280,
			"routes":    []string{"line_1", "line_2"},
		},
		{
			"stop_id":   "ghatkopar",
			"stop_name": "Ghatkopar",
			"stop_lat":  19.0886,
			"stop_lon":  72.9081,
			"distance":  1200,
			"routes":    []string{"line_1", "line_2"},
		},
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"stops":   stops,
		"count":   len(stops),
		"center": map[string]interface{}{
			"lat":    lat,
			"lon":    lon,
			"radius": radius,
		},
	})
}

func (s *Service) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.HealthCheck(); err != nil {
		http.Error(w, fmt.Sprintf("Health check failed: %v", err), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "healthy",
		"service": "transit-planner",
		"timestamp": time.Now().Unix(),
	})
}

func (s *Service) HealthCheck() error {
	// Check database connection
	if err := s.db.Ping(context.Background()); err != nil {
		return fmt.Errorf("database health check failed: %w", err)
	}

	return nil
}
