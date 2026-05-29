package search_result_aggregator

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

type SearchRequest struct {
	Query      string    `json:"query"`
	From       Location  `json:"from"`
	To         Location  `json:"to"`
	Departure  string    `json:"departure_time"`
	Passengers int       `json:"passengers"`
	Preferences []string  `json:"preferences"`
}

type Location struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	Address   string  `json:"address"`
}

type UnifiedCatalog struct {
	Providers []Provider `json:"providers"`
	Items     []Item     `json:"items"`
	Fulfillments []Fulfillment `json:"fulfillments"`
	GeneratedAt int64    `json:"generated_at"`
}

type Provider struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Type     string `json:"type"` // beckn_bpp, transit_provider, direct
	URL      string `json:"url"`
	Rating   float64 `json:"rating"`
}

type Item struct {
	ID           string       `json:"id"`
	ProviderID   string       `json:"provider_id"`
	Name         string       `json:"name"`
	Description  string       `json:"description"`
	Category     string       `json:"category"`
	Price        Price        `json:"price"`
	Tags         []string     `json:"tags"`
	Images       []string     `json:"images"`
	Availability  string       `json:"availability"`
}

type Fulfillment struct {
	ID           string   `json:"id"`
	Type         string   `json:"type"` // ride, transit, multi_modal
	Vehicle      Vehicle  `json:"vehicle"`
	Stops        []Stop   `json:"stops"`
	Duration     int      `json:"duration_minutes"`
	Distance     float64  `json:"distance_km"`
	EstimatedArrival int64  `json:"estimated_arrival"`
}

type Vehicle struct {
	Category string `json:"category"` // auto, car, bike, metro, bus, train
	Capacity int    `json:"capacity"`
	Features []string `json:"features"` // ac, wheelchair, luggage
}

type Stop struct {
	Location Location `json:"location"`
	Name     string   `json:"name"`
	Type     string   `json:"type"` // pickup, dropoff, transit_stop
	Time     string   `json:"time,omitempty"`
}

type Price struct {
	Value     float64 `json:"value"`
	Currency  string  `json:"currency"`
	Breakdown []PriceBreakdown `json:"breakdown"`
}

type PriceBreakdown struct {
	Title string  `json:"title"`
	Value float64 `json:"value"`
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting search result aggregator service")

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

	s.logger.Info("Search result aggregator service initialized successfully")

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down search result aggregator")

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
		r.Post("/search", s.searchProviders)
		r.Post("/aggregate", s.aggregateResults)
		r.Get("/catalog", s.getUnifiedCatalog)
		r.Get("/providers", s.listProviders)
		r.Post("/provider/{id}/search", s.searchProvider)
		r.Get("/health", s.healthCheckHandler)
	})

	return r
}

func (s *Service) searchProviders(w http.ResponseWriter, r *http.Request) {
	var req SearchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	s.logger.Info("Searching providers",
		zap.String("query", req.Query),
		zap.Float64("from_lat", req.From.Latitude),
		zap.Float64("from_lon", req.From.Longitude),
		zap.Float64("to_lat", req.To.Latitude),
		zap.Float64("to_lon", req.To.Longitude))

	// Search across multiple providers
	results := s.performProviderSearch(req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(results)
}

func (s *Service) performProviderSearch(req SearchRequest) map[string]interface{} {
	// Mock provider search results
	// In production, this would:
	// 1. Query Beckn network providers
	// 2. Query transit providers
	// 3. Query direct ride-hailing providers
	// 4. Aggregate and rank results

	becknResults := []map[string]interface{}{
		{
			"provider_id": "beckn_ride_provider_1",
			"provider_name": "CityRide Beckn",
			"item_id": "ride_auto_001",
			"name": "Auto Rickshaw",
			"price": map[string]interface{}{
				"value": 85.50,
				"currency": "INR",
			},
			"eta": 8,
			"rating": 4.2,
		},
		{
			"provider_id": "beckn_ride_provider_2",
			"provider_name": "QuickCab Beckn",
			"item_id": "ride_car_001",
			"name": "Standard Cab",
			"price": map[string]interface{}{
				"value": 250.00,
				"currency": "INR",
			},
			"eta": 12,
			"rating": 4.5,
		},
	}

	transitResults := []map[string]interface{}{
		{
			"provider_id": "mumbai_metro",
			"provider_name": "Mumbai Metro",
			"item_id": "metro_trip_001",
			"name": "Metro Line 1",
			"price": map[string]interface{}{
				"value": 25.00,
				"currency": "INR",
			},
			"duration": 25,
			"transfers": 0,
			"rating": 4.7,
		},
		{
			"provider_id": "local_buses",
			"provider_name": "BEST Buses",
			"item_id": "bus_trip_001",
			"name": "AC Bus Route",
			"price": map[string]interface{}{
				"value": 15.00,
				"currency": "INR",
			},
			"duration": 35,
			"transfers": 1,
			"rating": 3.8,
		},
	}

	return map[string]interface{}{
		"beckn_providers": becknResults,
		"transit_providers": transitResults,
		"total_results": len(becknResults) + len(transitResults),
		"search_timestamp": time.Now().Unix(),
	}
}

func (s *Service) aggregateResults(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Results []map[string]interface{} `json:"results"`
		Weights map[string]float64        `json:"weights"` // price, time, rating, availability
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// Aggregate and rank results
	aggregated := s.rankAndAggregateResults(req.Results, req.Weights)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(aggregated)
}

func (s *Service) rankAndAggregateResults(results []map[string]interface{}, weights map[string]float64) map[string]interface{} {
	// Mock aggregation logic
	// In production, this would use sophisticated ranking algorithms
	// considering price, time, rating, availability, user preferences

	return map[string]interface{}{
		"ranked_results": results,
		"total_count": len(results),
		"aggregation_method": "weighted_score",
		"weights_used": weights,
		"generated_at": time.Now().Unix(),
	}
}

func (s *Service) getUnifiedCatalog(w http.ResponseWriter, r *http.Request) {
	// Generate unified catalog from all providers
	catalog := s.generateUnifiedCatalog()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=300") // 5 minutes cache
	json.NewEncoder(w).Encode(catalog)
}

func (s *Service) generateUnifiedCatalog() UnifiedCatalog {
	// Mock unified catalog
	catalog := UnifiedCatalog{
		Providers: []Provider{
			{
				ID:     "beckn_ride_provider_1",
				Name:   "CityRide Beckn",
				Type:   "beckn_bpp",
				URL:    "https://cityride-beckn.example.com",
				Rating: 4.2,
			},
			{
				ID:     "mumbai_metro",
				Name:   "Mumbai Metro",
				Type:   "transit_provider",
				URL:    "https://mumaimmetro.org",
				Rating: 4.7,
			},
			{
				ID:     "local_buses",
				Name:   "BEST Buses",
				Type:   "transit_provider",
				URL:    "https://bestundertaking.com",
				Rating: 3.8,
			},
		},
		Items: []Item{
			{
				ID:          "ride_auto_001",
				ProviderID:  "beckn_ride_provider_1",
				Name:        "Auto Rickshaw",
				Description: "Three-wheeler auto rickshaw for quick city travel",
				Category:    "AUTO",
				Price: Price{
					Value:    85.50,
					Currency: "INR",
					Breakdown: []PriceBreakdown{
						{Title: "Base Fare", Value: 55.00},
						{Title: "Distance Charge", Value: 30.50},
					},
				},
				Tags:        []string{"quick", "economical", "short_distance"},
				Availability: "high",
			},
			{
				ID:          "ride_car_001",
				ProviderID:  "beckn_ride_provider_1",
				Name:        "Standard Cab",
				Description: "Four-wheeler cab for comfortable travel",
				Category:    "CAR",
				Price: Price{
					Value:    250.00,
					Currency: "INR",
					Breakdown: []PriceBreakdown{
						{Title: "Base Fare", Value: 100.00},
						{Title: "Distance Charge", Value: 150.00},
					},
				},
				Tags:        []string{"comfortable", "air_conditioned", "luggage"},
				Availability: "medium",
			},
			{
				ID:          "metro_trip_001",
				ProviderID:  "mumbai_metro",
				Name:        "Metro Line 1",
				Description: "Fast metro service with air conditioning",
				Category:    "METRO",
				Price: Price{
					Value:    25.00,
					Currency: "INR",
					Breakdown: []PriceBreakdown{
						{Title: "Single Journey", Value: 25.00},
					},
				},
				Tags:        []string{"fast", "air_conditioned", "reliable"},
				Availability: "high",
			},
		},
		Fulfillments: []Fulfillment{
			{
				ID:      "fulfillment_auto_001",
				Type:    "ride",
				Vehicle: Vehicle{
					Category: "AUTO",
					Capacity: 3,
					Features: []string{"metered"},
				},
				Stops: []Stop{
					{Location: Location{Latitude: 19.0760, Longitude: 72.8777, Address: "Current Location"}, Type: "pickup"},
					{Location: Location{Latitude: 19.0886, Longitude: 72.9081, Address: "Ghatkopar"}, Type: "dropoff"},
				},
				Duration:         15,
				Distance:         4.2,
				EstimatedArrival: time.Now().Add(15 * time.Minute).Unix(),
			},
			{
				ID:      "fulfillment_metro_001",
				Type:    "transit",
				Vehicle: Vehicle{
					Category: "METRO",
					Capacity: 1200,
					Features: []string{"air_conditioned", "wheelchair_accessible"},
				},
				Stops: []Stop{
					{Location: Location{Latitude: 19.1197, Longitude: 72.8465, Address: "Andheri Station"}, Type: "transit_stop", Time: "14:30"},
					{Location: Location{Latitude: 19.0886, Longitude: 72.9081, Address: "Ghatkopar Station"}, Type: "transit_stop", Time: "14:45"},
				},
				Duration:         15,
				Distance:         10.5,
				EstimatedArrival: time.Now().Add(25 * time.Minute).Unix(),
			},
		},
		GeneratedAt: time.Now().Unix(),
	}

	return catalog
}

func (s *Service) listProviders(w http.ResponseWriter, r *http.Request) {
	providers := []Provider{
		{
			ID:     "beckn_ride_provider_1",
			Name:   "CityRide Beckn",
			Type:   "beckn_bpp",
			URL:    "https://cityride-beckn.example.com",
			Rating: 4.2,
		},
		{
			ID:     "beckn_ride_provider_2",
			Name:   "QuickCab Beckn",
			Type:   "beckn_bpp",
			URL:    "https://quickcab-beckn.example.com",
			Rating: 4.5,
		},
		{
			ID:     "mumbai_metro",
			Name:   "Mumbai Metro",
			Type:   "transit_provider",
			URL:    "https://mumaimmetro.org",
			Rating: 4.7,
		},
		{
			ID:     "local_buses",
			Name:   "BEST Buses",
			Type:   "transit_provider",
			URL:    "https://bestundertaking.com",
			Rating: 3.8,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"providers": providers,
		"count":     len(providers),
	})
}

func (s *Service) searchProvider(w http.ResponseWriter, r *http.Request) {
	providerID := chi.URLParam(r, "id")
	
	var req SearchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	s.logger.Info("Searching specific provider",
		zap.String("provider_id", providerID),
		zap.String("query", req.Query))

	// Mock provider-specific search
	results := map[string]interface{}{
		"provider_id": providerID,
		"provider_name": fmt.Sprintf("%s Provider", providerID),
		"results": []map[string]interface{}{
			{
				"item_id": fmt.Sprintf("item_%s_001", providerID),
				"name": fmt.Sprintf("Service from %s", providerID),
				"price": map[string]interface{}{
					"value": 150.00,
					"currency": "INR",
				},
				"availability": "available",
			},
		},
		"search_timestamp": time.Now().Unix(),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(results)
}

func (s *Service) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.HealthCheck(); err != nil {
		http.Error(w, fmt.Sprintf("Health check failed: %v", err), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "healthy",
		"service": "search-result-aggregator",
		"timestamp": time.Now().Unix(),
		"connected_providers": 4,
	})
}

func (s *Service) HealthCheck() error {
	// Basic health check - aggregator doesn't have external dependencies
	return nil
}
