package gtfs_ingestor

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/builds-toqyo/open-mobility/pkg/config"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type Service struct {
	config *config.Config
	logger *zap.Logger
	db     *pgxpool.Pool
}

type GTFSFeed struct {
	AgencyURL      string    `json:"agency_url"`
	LastUpdated    time.Time `json:"last_updated"`
	FeedInfo       FeedInfo  `json:"feed_info"`
	ProcessedFiles []string  `json:"processed_files"`
}

type FeedInfo struct {
	FeedPublisherName string `json:"feed_publisher_name"`
	FeedPublisherURL  string `json:"feed_publisher_url"`
	FeedLang          string `json:"feed_lang"`
	FeedStart         string `json:"feed_start_date"`
	FeedEnd           string `json:"feed_end_date"`
	FeedVersion       string `json:"feed_version"`
}

type Agency struct {
	ID       string `json:"agency_id"`
	Name     string `json:"agency_name"`
	URL      string `json:"agency_url"`
	Timezone string `json:"agency_timezone"`
	Language string `json:"agency_lang"`
	Phone    string `json:"agency_phone"`
	FareURL  string `json:"agency_fare_url"`
	Email    string `json:"agency_email"`
}

type Route struct {
	ID        string `json:"route_id"`
	AgencyID  string `json:"agency_id"`
	ShortName string `json:"route_short_name"`
	LongName  string `json:"route_long_name"`
	Desc      string `json:"route_desc"`
	Type      int    `json:"route_type"`
	Color     string `json:"route_color"`
	TextColor string `json:"route_text_color"`
	URL       string `json:"route_url"`
}

type Trip struct {
	ID          string `json:"trip_id"`
	RouteID     string `json:"route_id"`
	ServiceID   string `json:"service_id"`
	Headsign    string `json:"trip_headsign"`
	ShortName   string `json:"trip_short_name"`
	DirectionID int    `json:"direction_id"`
	BlockID     string `json:"block_id"`
	ShapeID     string `json:"shape_id"`
	Wheelchair  int    `json:"wheelchair_accessible"`
	Bikes       int    `json:"bikes_allowed"`
}

type Stop struct {
	ID            string  `json:"stop_id"`
	Code          string  `json:"stop_code"`
	Name          string  `json:"stop_name"`
	Desc          string  `json:"stop_desc"`
	Lat           float64 `json:"stop_lat"`
	Lon           float64 `json:"stop_lon"`
	ZoneID        string  `json:"zone_id"`
	URL           string  `json:"stop_url"`
	LocationType  int     `json:"location_type"`
	ParentStation string  `json:"parent_station"`
	Timezone      string  `json:"stop_timezone"`
	Wheelchair    int     `json:"wheelchair_boarding"`
}

type StopTime struct {
	TripID            string  `json:"trip_id"`
	ArrivalTime       string  `json:"arrival_time"`
	DepartureTime     string  `json:"departure_time"`
	StopID            string  `json:"stop_id"`
	StopSequence      int     `json:"stop_sequence"`
	StopHeadsign      string  `json:"stop_headsign"`
	PickupType        int     `json:"pickup_type"`
	DropOffType       int     `json:"drop_off_type"`
	ShapeDistTraveled float64 `json:"shape_dist_traveled"`
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting GTFS ingestor service")

	// Initialize database connection
	db, err := pgxpool.New(ctx, s.getDatabaseURL())
	if err != nil {
		return fmt.Errorf("failed to create database pool: %w", err)
	}
	s.db = db
	defer db.Close()

	// Create GTFS tables if they don't exist
	if err := s.createGTFSTables(ctx); err != nil {
		return fmt.Errorf("failed to create GTFS tables: %w", err)
	}

	// Start GTFS feed processing workers
	go func() {
		ticker := time.NewTicker(1 * time.Hour) // Check for updates every hour
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := s.processGTFSFeeds(ctx); err != nil {
					s.logger.Error("Failed to process GTFS feeds", zap.Error(err))
				}
			}
		}
	}()

	// Initial GTFS feed processing
	if err := s.processGTFSFeeds(ctx); err != nil {
		s.logger.Error("Failed initial GTFS feed processing", zap.Error(err))
	}

	s.logger.Info("GTFS ingestor service initialized successfully")

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down GTFS ingestor")

	return ctx.Err()
}

func (s *Service) getDatabaseURL() string {
	return fmt.Sprintf("postgres://%s:%s@%s:%d/%s",
		s.config.Database.User,
		s.config.Database.Password,
		s.config.Database.Host,
		s.config.Database.Port,
		s.config.Database.DBName,
	)
}

func (s *Service) createGTFSTables(ctx context.Context) error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS gtfs_agency (
			agency_id VARCHAR(255) PRIMARY KEY,
			agency_name VARCHAR(255) NOT NULL,
			agency_url VARCHAR(255) NOT NULL,
			agency_timezone VARCHAR(50) NOT NULL,
			agency_lang VARCHAR(10),
			agency_phone VARCHAR(50),
			agency_fare_url VARCHAR(255),
			agency_email VARCHAR(255),
			created_at TIMESTAMP DEFAULT NOW(),
			updated_at TIMESTAMP DEFAULT NOW()
		)`,

		`CREATE TABLE IF NOT EXISTS gtfs_routes (
			route_id VARCHAR(255) PRIMARY KEY,
			agency_id VARCHAR(255),
			route_short_name VARCHAR(100),
			route_long_name VARCHAR(255),
			route_desc TEXT,
			route_type INTEGER NOT NULL,
			route_color VARCHAR(6),
			route_text_color VARCHAR(6),
			route_url VARCHAR(255),
			created_at TIMESTAMP DEFAULT NOW(),
			updated_at TIMESTAMP DEFAULT NOW(),
			FOREIGN KEY (agency_id) REFERENCES gtfs_agency(agency_id)
		)`,

		`CREATE TABLE IF NOT EXISTS gtfs_stops (
			stop_id VARCHAR(255) PRIMARY KEY,
			stop_code VARCHAR(50),
			stop_name VARCHAR(255) NOT NULL,
			stop_desc TEXT,
			stop_lat DECIMAL(10,8) NOT NULL,
			stop_lon DECIMAL(11,8) NOT NULL,
			zone_id VARCHAR(50),
			stop_url VARCHAR(255),
			location_type INTEGER DEFAULT 0,
			parent_station VARCHAR(255),
			stop_timezone VARCHAR(50),
			wheelchair_boarding INTEGER DEFAULT 0,
			created_at TIMESTAMP DEFAULT NOW(),
			updated_at TIMESTAMP DEFAULT NOW()
		)`,

		`CREATE TABLE IF NOT EXISTS gtfs_trips (
			trip_id VARCHAR(255) PRIMARY KEY,
			route_id VARCHAR(255) NOT NULL,
			service_id VARCHAR(255) NOT NULL,
			trip_headsign VARCHAR(255),
			trip_short_name VARCHAR(100),
			direction_id INTEGER,
			block_id VARCHAR(255),
			shape_id VARCHAR(255),
			wheelchair_accessible INTEGER DEFAULT 0,
			bikes_allowed INTEGER DEFAULT 0,
			created_at TIMESTAMP DEFAULT NOW(),
			updated_at TIMESTAMP DEFAULT NOW(),
			FOREIGN KEY (route_id) REFERENCES gtfs_routes(route_id)
		)`,

		`CREATE TABLE IF NOT EXISTS gtfs_stop_times (
			trip_id VARCHAR(255) NOT NULL,
			arrival_time VARCHAR(20) NOT NULL,
			departure_time VARCHAR(20) NOT NULL,
			stop_id VARCHAR(255) NOT NULL,
			stop_sequence INTEGER NOT NULL,
			stop_headsign VARCHAR(255),
			pickup_type INTEGER DEFAULT 0,
			drop_off_type INTEGER DEFAULT 0,
			shape_dist_traveled DECIMAL(10,3),
			created_at TIMESTAMP DEFAULT NOW(),
			updated_at TIMESTAMP DEFAULT NOW(),
			PRIMARY KEY (trip_id, stop_sequence),
			FOREIGN KEY (trip_id) REFERENCES gtfs_trips(trip_id),
			FOREIGN KEY (stop_id) REFERENCES gtfs_stops(stop_id)
		)`,

		`CREATE INDEX IF NOT EXISTS idx_gtfs_stops_location ON gtfs_stops (stop_lat, stop_lon)`,
		`CREATE INDEX IF NOT EXISTS idx_gtfs_trips_route ON gtfs_trips (route_id)`,
		`CREATE INDEX IF NOT EXISTS idx_gtfs_stop_times_trip ON gtfs_stop_times (trip_id)`,
	}

	for _, query := range queries {
		if _, err := s.db.Exec(ctx, query); err != nil {
			return fmt.Errorf("failed to execute table creation query: %w", err)
		}
	}

	s.logger.Info("GTFS tables created/verified")
	return nil
}

func (s *Service) processGTFSFeeds(ctx context.Context) error {
	s.logger.Info("Processing GTFS feeds")

	// Mock GTFS feed URLs - in production, these would be configured
	feeds := []string{
		"https://example.com/mumbai-metro-gtfs.zip",
		"https://example.com/local-buses-gtfs.zip",
	}

	for _, feedURL := range feeds {
		if err := s.processFeed(ctx, feedURL); err != nil {
			s.logger.Error("Failed to process GTFS feed",
				zap.String("feed_url", feedURL),
				zap.Error(err))
			continue
		}
	}

	return nil
}

func (s *Service) processFeed(ctx context.Context, feedURL string) error {
	s.logger.Info("Processing GTFS feed", zap.String("url", feedURL))

	// Download GTFS feed
	tempDir, err := s.downloadGTFSFeed(feedURL)
	if err != nil {
		return fmt.Errorf("failed to download GTFS feed: %w", err)
	}
	defer os.RemoveAll(tempDir)

	// Process GTFS files
	if err := s.processGTFSFiles(ctx, tempDir); err != nil {
		return fmt.Errorf("failed to process GTFS files: %w", err)
	}

	s.logger.Info("Successfully processed GTFS feed", zap.String("url", feedURL))
	return nil
}

func (s *Service) downloadGTFSFeed(feedURL string) (string, error) {
	// Create temporary directory
	tempDir, err := os.MkdirTemp("", "gtfs-*")
	if err != nil {
		return "", fmt.Errorf("failed to create temp directory: %w", err)
	}

	// Download file (mock implementation)
	// In production, this would download and unzip the GTFS feed
	s.logger.Info("Downloading GTFS feed", zap.String("temp_dir", tempDir))

	// Create mock GTFS files for demonstration
	if err := s.createMockGTFSFiles(tempDir); err != nil {
		os.RemoveAll(tempDir)
		return "", fmt.Errorf("failed to create mock GTFS files: %w", err)
	}

	return tempDir, nil
}

func (s *Service) createMockGTFSFiles(dir string) error {
	// Create mock agency.txt
	agencyFile, err := os.Create(filepath.Join(dir, "agency.txt"))
	if err != nil {
		return err
	}
	defer agencyFile.Close()

	agencyWriter := csv.NewWriter(agencyFile)
	agencyWriter.Write([]string{"agency_id", "agency_name", "agency_url", "agency_timezone"})
	agencyWriter.Write([]string{"mumbai_metro", "Mumbai Metro", "https://mumaimmetro.org", "Asia/Kolkata"})
	agencyWriter.Flush()

	// Create mock routes.txt
	routesFile, err := os.Create(filepath.Join(dir, "routes.txt"))
	if err != nil {
		return err
	}
	defer routesFile.Close()

	routesWriter := csv.NewWriter(routesFile)
	routesWriter.Write([]string{"route_id", "agency_id", "route_short_name", "route_long_name", "route_type"})
	routesWriter.Write([]string{"line_1", "mumbai_metro", "Line 1", "Versova-Andheri-Ghatkopar", "1"})
	routesWriter.Write([]string{"line_2", "mumbai_metro", "Line 2", "Dahisar-Charkop-Bandra-Mankhurd", "1"})
	routesWriter.Flush()

	// Create mock stops.txt
	stopsFile, err := os.Create(filepath.Join(dir, "stops.txt"))
	if err != nil {
		return err
	}
	defer stopsFile.Close()

	stopsWriter := csv.NewWriter(stopsFile)
	stopsWriter.Write([]string{"stop_id", "stop_name", "stop_lat", "stop_lon"})
	stopsWriter.Write([]string{"versova", "Versova", "19.1244", "72.8460"})
	stopsWriter.Write([]string{"andheri", "Andheri", "19.1197", "72.8465"})
	stopsWriter.Write([]string{"ghatkopar", "Ghatkopar", "19.0886", "72.9081"})
	stopsWriter.Flush()

	// Create mock trips.txt
	tripsFile, err := os.Create(filepath.Join(dir, "trips.txt"))
	if err != nil {
		return err
	}
	defer tripsFile.Close()

	tripsWriter := csv.NewWriter(tripsFile)
	tripsWriter.Write([]string{"trip_id", "route_id", "service_id", "trip_headsign"})
	tripsWriter.Write([]string{"trip_001", "line_1", "weekday", "Versova to Ghatkopar"})
	tripsWriter.Write([]string{"trip_002", "line_1", "weekday", "Ghatkopar to Versova"})
	tripsWriter.Flush()

	// Create mock stop_times.txt
	stopTimesFile, err := os.Create(filepath.Join(dir, "stop_times.txt"))
	if err != nil {
		return err
	}
	defer stopTimesFile.Close()

	stopTimesWriter := csv.NewWriter(stopTimesFile)
	stopTimesWriter.Write([]string{"trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence"})
	stopTimesWriter.Write([]string{"trip_001", "06:00:00", "06:00:30", "versova", "1"})
	stopTimesWriter.Write([]string{"trip_001", "06:05:00", "06:05:30", "andheri", "2"})
	stopTimesWriter.Write([]string{"trip_001", "06:10:00", "06:10:30", "ghatkopar", "3"})
	stopTimesWriter.Flush()

	return nil
}

func (s *Service) processGTFSFiles(ctx context.Context, dir string) error {
	// Process agency.txt
	if err := s.processAgencyFile(ctx, filepath.Join(dir, "agency.txt")); err != nil {
		return fmt.Errorf("failed to process agency file: %w", err)
	}

	// Process routes.txt
	if err := s.processRoutesFile(ctx, filepath.Join(dir, "routes.txt")); err != nil {
		return fmt.Errorf("failed to process routes file: %w", err)
	}

	// Process stops.txt
	if err := s.processStopsFile(ctx, filepath.Join(dir, "stops.txt")); err != nil {
		return fmt.Errorf("failed to process stops file: %w", err)
	}

	// Process trips.txt
	if err := s.processTripsFile(ctx, filepath.Join(dir, "trips.txt")); err != nil {
		return fmt.Errorf("failed to process trips file: %w", err)
	}

	// Process stop_times.txt
	if err := s.processStopTimesFile(ctx, filepath.Join(dir, "stop_times.txt")); err != nil {
		return fmt.Errorf("failed to process stop_times file: %w", err)
	}

	return nil
}

func (s *Service) processAgencyFile(ctx context.Context, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return err
	}

	// Skip header
	if len(records) <= 1 {
		return nil
	}

	for _, record := range records[1:] {
		if len(record) < 4 {
			continue
		}

		agency := Agency{
			ID:       record[0],
			Name:     record[1],
			URL:      record[2],
			Timezone: record[3],
		}

		if len(record) > 4 {
			agency.Language = record[4]
		}
		if len(record) > 5 {
			agency.Phone = record[5]
		}
		if len(record) > 6 {
			agency.FareURL = record[6]
		}
		if len(record) > 7 {
			agency.Email = record[7]
		}

		if err := s.insertAgency(ctx, agency); err != nil {
			s.logger.Error("Failed to insert agency", zap.Error(err))
		}
	}

	s.logger.Info("Processed agency file")
	return nil
}

func (s *Service) insertAgency(ctx context.Context, agency Agency) error {
	query := `
		INSERT INTO gtfs_agency (agency_id, agency_name, agency_url, agency_timezone, 
			agency_lang, agency_phone, agency_fare_url, agency_email)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (agency_id) DO UPDATE SET
			agency_name = EXCLUDED.agency_name,
			agency_url = EXCLUDED.agency_url,
			agency_timezone = EXCLUDED.agency_timezone,
			agency_lang = EXCLUDED.agency_lang,
			agency_phone = EXCLUDED.agency_phone,
			agency_fare_url = EXCLUDED.agency_fare_url,
			agency_email = EXCLUDED.agency_email,
			updated_at = NOW()
	`

	_, err := s.db.Exec(ctx, query,
		agency.ID, agency.Name, agency.URL, agency.Timezone,
		agency.Language, agency.Phone, agency.FareURL, agency.Email)

	return err
}

func (s *Service) processRoutesFile(ctx context.Context, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return err
	}

	if len(records) <= 1 {
		return nil
	}

	for _, record := range records[1:] {
		if len(record) < 5 {
			continue
		}

		routeType, _ := strconv.Atoi(record[4])
		route := Route{
			ID:        record[0],
			AgencyID:  record[1],
			ShortName: record[2],
			LongName:  record[3],
			Type:      routeType,
		}

		if len(record) > 5 {
			route.Desc = record[5]
		}
		if len(record) > 6 {
			route.Color = record[6]
		}
		if len(record) > 7 {
			route.TextColor = record[7]
		}
		if len(record) > 8 {
			route.URL = record[8]
		}

		if err := s.insertRoute(ctx, route); err != nil {
			s.logger.Error("Failed to insert route", zap.Error(err))
		}
	}

	s.logger.Info("Processed routes file")
	return nil
}

func (s *Service) insertRoute(ctx context.Context, route Route) error {
	query := `
		INSERT INTO gtfs_routes (route_id, agency_id, route_short_name, route_long_name, 
			route_desc, route_type, route_color, route_text_color, route_url)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (route_id) DO UPDATE SET
			agency_id = EXCLUDED.agency_id,
			route_short_name = EXCLUDED.route_short_name,
			route_long_name = EXCLUDED.route_long_name,
			route_desc = EXCLUDED.route_desc,
			route_type = EXCLUDED.route_type,
			route_color = EXCLUDED.route_color,
			route_text_color = EXCLUDED.route_text_color,
			route_url = EXCLUDED.route_url,
			updated_at = NOW()
	`

	_, err := s.db.Exec(ctx, query,
		route.ID, route.AgencyID, route.ShortName, route.LongName,
		route.Desc, route.Type, route.Color, route.TextColor, route.URL)

	return err
}

func (s *Service) processStopsFile(ctx context.Context, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return err
	}

	if len(records) <= 1 {
		return nil
	}

	for _, record := range records[1:] {
		if len(record) < 4 {
			continue
		}

		lat, _ := strconv.ParseFloat(record[2], 64)
		lon, _ := strconv.ParseFloat(record[3], 64)
		stop := Stop{
			ID:   record[0],
			Name: record[1],
			Lat:  lat,
			Lon:  lon,
		}

		if len(record) > 4 {
			stop.Code = record[4]
		}
		if len(record) > 5 {
			stop.Desc = record[5]
		}
		if len(record) > 6 {
			stop.ZoneID = record[6]
		}
		if len(record) > 7 {
			stop.URL = record[7]
		}
		if len(record) > 8 {
			locationType, _ := strconv.Atoi(record[8])
			stop.LocationType = locationType
		}
		if len(record) > 9 {
			stop.ParentStation = record[9]
		}
		if len(record) > 10 {
			stop.Timezone = record[10]
		}
		if len(record) > 11 {
			wheelchair, _ := strconv.Atoi(record[11])
			stop.Wheelchair = wheelchair
		}

		if err := s.insertStop(ctx, stop); err != nil {
			s.logger.Error("Failed to insert stop", zap.Error(err))
		}
	}

	s.logger.Info("Processed stops file")
	return nil
}

func (s *Service) insertStop(ctx context.Context, stop Stop) error {
	query := `
		INSERT INTO gtfs_stops (stop_id, stop_code, stop_name, stop_desc, stop_lat, stop_lon,
			zone_id, stop_url, location_type, parent_station, stop_timezone, wheelchair_boarding)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (stop_id) DO UPDATE SET
			stop_code = EXCLUDED.stop_code,
			stop_name = EXCLUDED.stop_name,
			stop_desc = EXCLUDED.stop_desc,
			stop_lat = EXCLUDED.stop_lat,
			stop_lon = EXCLUDED.stop_lon,
			zone_id = EXCLUDED.zone_id,
			stop_url = EXCLUDED.stop_url,
			location_type = EXCLUDED.location_type,
			parent_station = EXCLUDED.parent_station,
			stop_timezone = EXCLUDED.stop_timezone,
			wheelchair_boarding = EXCLUDED.wheelchair_boarding,
			updated_at = NOW()
	`

	_, err := s.db.Exec(ctx, query,
		stop.ID, stop.Code, stop.Name, stop.Desc, stop.Lat, stop.Lon,
		stop.ZoneID, stop.URL, stop.LocationType, stop.ParentStation,
		stop.Timezone, stop.Wheelchair)

	return err
}

func (s *Service) processTripsFile(ctx context.Context, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return err
	}

	if len(records) <= 1 {
		return nil
	}

	for _, record := range records[1:] {
		if len(record) < 4 {
			continue
		}

		trip := Trip{
			ID:        record[0],
			RouteID:   record[1],
			ServiceID: record[2],
			Headsign:  record[3],
		}

		if len(record) > 4 {
			trip.ShortName = record[4]
		}
		if len(record) > 5 {
			directionID, _ := strconv.Atoi(record[5])
			trip.DirectionID = directionID
		}
		if len(record) > 6 {
			trip.BlockID = record[6]
		}
		if len(record) > 7 {
			trip.ShapeID = record[7]
		}
		if len(record) > 8 {
			wheelchair, _ := strconv.Atoi(record[8])
			trip.Wheelchair = wheelchair
		}
		if len(record) > 9 {
			bikes, _ := strconv.Atoi(record[9])
			trip.Bikes = bikes
		}

		if err := s.insertTrip(ctx, trip); err != nil {
			s.logger.Error("Failed to insert trip", zap.Error(err))
		}
	}

	s.logger.Info("Processed trips file")
	return nil
}

func (s *Service) insertTrip(ctx context.Context, trip Trip) error {
	query := `
		INSERT INTO gtfs_trips (trip_id, route_id, service_id, trip_headsign, 
			trip_short_name, direction_id, block_id, shape_id, wheelchair_accessible, bikes_allowed)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (trip_id) DO UPDATE SET
			route_id = EXCLUDED.route_id,
			service_id = EXCLUDED.service_id,
			trip_headsign = EXCLUDED.trip_headsign,
			trip_short_name = EXCLUDED.trip_short_name,
			direction_id = EXCLUDED.direction_id,
			block_id = EXCLUDED.block_id,
			shape_id = EXCLUDED.shape_id,
			wheelchair_accessible = EXCLUDED.wheelchair_accessible,
			bikes_allowed = EXCLUDED.bikes_allowed,
			updated_at = NOW()
	`

	_, err := s.db.Exec(ctx, query,
		trip.ID, trip.RouteID, trip.ServiceID, trip.Headsign,
		trip.ShortName, trip.DirectionID, trip.BlockID, trip.ShapeID,
		trip.Wheelchair, trip.Bikes)

	return err
}

func (s *Service) processStopTimesFile(ctx context.Context, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return err
	}

	if len(records) <= 1 {
		return nil
	}

	for _, record := range records[1:] {
		if len(record) < 5 {
			continue
		}

		stopSequence, _ := strconv.Atoi(record[4])
		stopTime := StopTime{
			TripID:        record[0],
			ArrivalTime:   record[1],
			DepartureTime: record[2],
			StopID:        record[3],
			StopSequence:  stopSequence,
		}

		if len(record) > 5 {
			stopTime.StopHeadsign = record[5]
		}
		if len(record) > 6 {
			pickupType, _ := strconv.Atoi(record[6])
			stopTime.PickupType = pickupType
		}
		if len(record) > 7 {
			dropOffType, _ := strconv.Atoi(record[7])
			stopTime.DropOffType = dropOffType
		}
		if len(record) > 8 {
			shapeDist, _ := strconv.ParseFloat(record[8], 64)
			stopTime.ShapeDistTraveled = shapeDist
		}

		if err := s.insertStopTime(ctx, stopTime); err != nil {
			s.logger.Error("Failed to insert stop time", zap.Error(err))
		}
	}

	s.logger.Info("Processed stop_times file")
	return nil
}

func (s *Service) insertStopTime(ctx context.Context, stopTime StopTime) error {
	query := `
		INSERT INTO gtfs_stop_times (trip_id, arrival_time, departure_time, stop_id, 
			stop_sequence, stop_headsign, pickup_type, drop_off_type, shape_dist_traveled)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (trip_id, stop_sequence) DO UPDATE SET
			arrival_time = EXCLUDED.arrival_time,
			departure_time = EXCLUDED.departure_time,
			stop_id = EXCLUDED.stop_id,
			stop_headsign = EXCLUDED.stop_headsign,
			pickup_type = EXCLUDED.pickup_type,
			drop_off_type = EXCLUDED.drop_off_type,
			shape_dist_traveled = EXCLUDED.shape_dist_traveled,
			updated_at = NOW()
	`

	_, err := s.db.Exec(ctx, query,
		stopTime.TripID, stopTime.ArrivalTime, stopTime.DepartureTime,
		stopTime.StopID, stopTime.StopSequence, stopTime.StopHeadsign,
		stopTime.PickupType, stopTime.DropOffType, stopTime.ShapeDistTraveled)

	return err
}
