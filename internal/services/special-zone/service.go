package special_zone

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
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type Service struct {
	config  *config.Config
	logger  *zap.Logger
	tile38  *tile38.Client
	redis   *redis.Client
	httpSrv *http.Server
}

type Zone struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Type      string    `json:"type"` // airport, surge, restricted, etc.
	Polygon   []Point   `json:"polygon"`
	Surcharge float64   `json:"surcharge"`
	Active    bool      `json:"active"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Point struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

type ZoneCheckResult struct {
	InZone    bool    `json:"in_zone"`
	Zones     []Zone  `json:"zones"`
	Surcharge float64 `json:"total_surcharge"`
	Message   string  `json:"message"`
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting special zone service")

	// Initialize Tile38 client
	tile38Client, err := tile38.New(s.config.Tile38.Host, s.config.Tile38.Port)
	if err != nil {
		return fmt.Errorf("failed to connect to Tile38: %w", err)
	}
	s.tile38 = tile38Client
	defer tile38Client.Close()

	// Initialize Redis client
	rdb := redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("%s:%d", s.config.Redis.Host, s.config.Redis.Port),
		Password: "", // No password for now
		DB:       0,
	})

	if err := rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("failed to connect to Redis: %w", err)
	}
	s.redis = rdb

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

	// Initialize zones from database/cache
	if err := s.initializeZones(ctx); err != nil {
		s.logger.Error("Failed to initialize zones", zap.Error(err))
	}

	s.logger.Info("Special zone service initialized successfully")

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down special zone service")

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
		r.Post("/zones", s.createZone)
		r.Get("/zones", s.listZones)
		r.Get("/zones/{id}", s.getZone)
		r.Put("/zones/{id}", s.updateZone)
		r.Delete("/zones/{id}", s.deleteZone)
		r.Post("/check", s.checkPointInZones)
		r.Get("/health", s.healthCheckHandler)
	})

	return r
}

func (s *Service) initializeZones(ctx context.Context) error {
	// In a real implementation, this would load zones from database
	// For now, we'll create some default zones

	// Create airport zone
	airportZone := Zone{
		ID:        "airport_bom",
		Name:      "Mumbai Airport",
		Type:      "airport",
		Surcharge: 50.0, // Rs 50 airport surcharge
		Active:    true,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
		Polygon: []Point{
			{Latitude: 19.0896, Longitude: 72.8656},
			{Latitude: 19.0896, Longitude: 72.8756},
			{Latitude: 19.0996, Longitude: 72.8756},
			{Latitude: 19.0996, Longitude: 72.8656},
		},
	}

	if err := s.createZoneInTile38(airportZone); err != nil {
		return fmt.Errorf("failed to create airport zone: %w", err)
	}

	// Create surge zone
	surgeZone := Zone{
		ID:        "surge_bandra",
		Name:      "Bandra Surge Zone",
		Type:      "surge",
		Surcharge: 20.0, // Rs 20 surge charge
		Active:    true,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
		Polygon: []Point{
			{Latitude: 19.0596, Longitude: 72.8356},
			{Latitude: 19.0596, Longitude: 72.8456},
			{Latitude: 19.0696, Longitude: 72.8456},
			{Latitude: 19.0696, Longitude: 72.8356},
		},
	}

	if err := s.createZoneInTile38(surgeZone); err != nil {
		return fmt.Errorf("failed to create surge zone: %w", err)
	}

	s.logger.Info("Initialized default zones",
		zap.Int("zone_count", 2))

	return nil
}

func (s *Service) createZoneInTile38(zone Zone) error {
	// For now, store zone center point in Tile38
	// In production, you'd use proper Tile38 polygon commands
	centerLat, centerLon := s.getPolygonCenter(zone.Polygon)

	resp := s.tile38.Set("zones", zone.ID, centerLat, centerLon)
	if resp.Err != nil {
		return fmt.Errorf("failed to create zone in Tile38: %w", resp.Err)
	}

	// Set zone metadata
	fields := map[string]interface{}{
		"name":      zone.Name,
		"type":      zone.Type,
		"surcharge": zone.Surcharge,
		"active":    zone.Active,
	}

	for key, value := range fields {
		if err := s.tile38.SetField("zones", zone.ID, key, value); err != nil {
			s.logger.Warn("Failed to set zone field",
				zap.String("zone_id", zone.ID),
				zap.String("field", key),
				zap.Error(err))
		}
	}

	s.logger.Info("Created zone in Tile38",
		zap.String("zone_id", zone.ID),
		zap.String("name", zone.Name),
		zap.String("type", zone.Type))

	return nil
}

func (s *Service) polygonToTile38Format(polygon []Point) string {
	coords := make([]string, len(polygon))
	for i, point := range polygon {
		coords[i] = fmt.Sprintf("%f,%f", point.Longitude, point.Latitude)
	}
	return fmt.Sprintf("POLYGON(%s)", fmt.Sprintf("%s", coords))
}

func (s *Service) createZone(w http.ResponseWriter, r *http.Request) {
	var zone Zone
	if err := json.NewDecoder(r.Body).Decode(&zone); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	zone.CreatedAt = time.Now()
	zone.UpdatedAt = time.Now()

	if err := s.createZoneInTile38(zone); err != nil {
		s.logger.Error("Failed to create zone", zap.Error(err))
		http.Error(w, "Failed to create zone", http.StatusInternalServerError)
		return
	}

	// Cache zone in Redis
	zoneJSON, _ := json.Marshal(zone)
	s.redis.Set(context.Background(), fmt.Sprintf("zone:%s", zone.ID), zoneJSON, 0)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(zone)
}

func (s *Service) listZones(w http.ResponseWriter, r *http.Request) {
	// In a real implementation, this would query the database
	// For now, return mock data
	zones := []Zone{
		{
			ID:        "airport_bom",
			Name:      "Mumbai Airport",
			Type:      "airport",
			Surcharge: 50.0,
			Active:    true,
		},
		{
			ID:        "surge_bandra",
			Name:      "Bandra Surge Zone",
			Type:      "surge",
			Surcharge: 20.0,
			Active:    true,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"zones": zones,
		"count": len(zones),
	})
}

func (s *Service) getZone(w http.ResponseWriter, r *http.Request) {
	zoneID := chi.URLParam(r, "id")

	// Try to get from Redis first
	zoneJSON, err := s.redis.Get(context.Background(), fmt.Sprintf("zone:%s", zoneID)).Result()
	if err == nil {
		var zone Zone
		if err := json.Unmarshal([]byte(zoneJSON), &zone); err == nil {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(zone)
			return
		}
	}

	// If not in Redis, return 404
	http.Error(w, "Zone not found", http.StatusNotFound)
}

func (s *Service) updateZone(w http.ResponseWriter, r *http.Request) {
	zoneID := chi.URLParam(r, "id")

	var zone Zone
	if err := json.NewDecoder(r.Body).Decode(&zone); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	zone.ID = zoneID
	zone.UpdatedAt = time.Now()

	// Update in Tile38
	if err := s.createZoneInTile38(zone); err != nil {
		s.logger.Error("Failed to update zone", zap.Error(err))
		http.Error(w, "Failed to update zone", http.StatusInternalServerError)
		return
	}

	// Update in Redis
	zoneJSON, _ := json.Marshal(zone)
	s.redis.Set(context.Background(), fmt.Sprintf("zone:%s", zoneID), zoneJSON, 0)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(zone)
}

func (s *Service) deleteZone(w http.ResponseWriter, r *http.Request) {
	zoneID := chi.URLParam(r, "id")

	// Delete from Tile38
	resp := s.tile38.Del("zones", zoneID)
	if resp.Err != nil {
		s.logger.Error("Failed to delete zone from Tile38", zap.Error(resp.Err))
		http.Error(w, "Failed to delete zone", http.StatusInternalServerError)
		return
	}

	// Delete from Redis
	s.redis.Del(context.Background(), fmt.Sprintf("zone:%s", zoneID))

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"message": "Zone deleted successfully",
		"zone_id": zoneID,
	})
}

func (s *Service) checkPointInZones(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Latitude  float64 `json:"latitude"`
		Longitude float64 `json:"longitude"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	result, err := s.checkPointInZonesInternal(req.Latitude, req.Longitude)
	if err != nil {
		s.logger.Error("Failed to check point in zones", zap.Error(err))
		http.Error(w, "Failed to check zones", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func (s *Service) checkPointInZonesInternal(lat, lon float64) (*ZoneCheckResult, error) {
	// Check point against all zones in Tile38
	// In a real implementation, you'd use Tile38 INTERSECTS command

	// Mock implementation for now
	result := &ZoneCheckResult{
		InZone:    false,
		Zones:     []Zone{},
		Surcharge: 0.0,
		Message:   "Point is not in any special zone",
	}

	// Check if point is in airport zone (simplified check)
	if lat >= 19.0896 && lat <= 19.0996 && lon >= 72.8656 && lon <= 72.8756 {
		result.InZone = true
		result.Zones = append(result.Zones, Zone{
			ID:        "airport_bom",
			Name:      "Mumbai Airport",
			Type:      "airport",
			Surcharge: 50.0,
		})
		result.Surcharge += 50.0
		result.Message = "Point is in airport zone"
	}

	// Check if point is in surge zone (simplified check)
	if lat >= 19.0596 && lat <= 19.0696 && lon >= 72.8356 && lon <= 72.8456 {
		result.InZone = true
		result.Zones = append(result.Zones, Zone{
			ID:        "surge_bandra",
			Name:      "Bandra Surge Zone",
			Type:      "surge",
			Surcharge: 20.0,
		})
		result.Surcharge += 20.0
		if result.Message == "Point is not in any special zone" {
			result.Message = "Point is in surge zone"
		} else {
			result.Message = "Point is in multiple zones"
		}
	}

	return result, nil
}

func (s *Service) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.HealthCheck(); err != nil {
		http.Error(w, fmt.Sprintf("Health check failed: %v", err), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":    "healthy",
		"service":   "special-zone",
		"timestamp": time.Now().Unix(),
	})
}

func (s *Service) getPolygonCenter(polygon []Point) (float64, float64) {
	if len(polygon) == 0 {
		return 0, 0
	}

	var sumLat, sumLon float64
	for _, coord := range polygon {
		sumLat += coord.Latitude
		sumLon += coord.Longitude
	}

	centerLat := sumLat / float64(len(polygon))
	centerLon := sumLon / float64(len(polygon))

	return centerLat, centerLon
}

func (s *Service) HealthCheck() error {
	// Check Tile38 connection
	if _, err := s.tile38.Do("PING"); err != nil {
		return fmt.Errorf("Tile38 health check failed: %w", err)
	}

	// Check Redis connection
	if err := s.redis.Ping(context.Background()).Err(); err != nil {
		return fmt.Errorf("Redis health check failed: %w", err)
	}

	return nil
}
