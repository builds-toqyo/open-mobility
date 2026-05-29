package ride_lifecycle

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/builds-toqyo/open-mobility/proto/ride"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type Database struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

type RideRecord struct {
	ID               string     `json:"id"`
	RiderID          string     `json:"rider_id"`
	DriverID         *string    `json:"driver_id"`
	Status           RideStatus `json:"status"`
	PickupLatitude   float64    `json:"pickup_latitude"`
	PickupLongitude  float64    `json:"pickup_longitude"`
	DropoffLatitude  float64    `json:"dropoff_latitude"`
	DropoffLongitude float64    `json:"dropoff_longitude"`
	EstimatedFare    float64    `json:"estimated_fare"`
	ActualFare       *float64   `json:"actual_fare"`
	VehicleClass     string     `json:"vehicle_class"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
	ConfirmedAt      *time.Time `json:"confirmed_at"`
	StartedAt        *time.Time `json:"started_at"`
	CompletedAt      *time.Time `json:"completed_at"`
}

func NewDatabase(databaseURL string, logger *zap.Logger) (*Database, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("failed to parse database config: %w", err)
	}

	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return nil, fmt.Errorf("failed to create connection pool: %w", err)
	}

	return &Database{
		pool:   pool,
		logger: logger,
	}, nil
}

func (db *Database) Close() {
	db.pool.Close()
}

func (db *Database) CreateRide(ctx context.Context, req *ride.CreateRideRequest) (*RideRecord, error) {
	query := `
		INSERT INTO rides (
			rider_id, pickup_latitude, pickup_longitude, 
			dropoff_latitude, dropoff_longitude, vehicle_class, 
			estimated_fare, status
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, created_at, updated_at
	`

	var id string
	var createdAt, updatedAt time.Time
	err := db.pool.QueryRow(ctx, query,
		req.RiderId,
		req.PickupLatitude,
		req.PickupLongitude,
		req.DropoffLatitude,
		req.DropoffLongitude,
		req.VehicleClass,
		req.EstimatedFare,
		RideStatusSearching,
	).Scan(&id, &createdAt, &updatedAt)

	if err != nil {
		return nil, fmt.Errorf("failed to create ride: %w", err)
	}

	rideRecord := &RideRecord{
		ID:               id,
		RiderID:          req.RiderId,
		Status:           RideStatusSearching,
		PickupLatitude:   req.PickupLatitude,
		PickupLongitude:  req.PickupLongitude,
		DropoffLatitude:  req.DropoffLatitude,
		DropoffLongitude: req.DropoffLongitude,
		EstimatedFare:    req.EstimatedFare,
		VehicleClass:     req.VehicleClass,
		CreatedAt:        createdAt,
		UpdatedAt:        updatedAt,
	}

	db.logger.Info("Created new ride",
		zap.String("ride_id", id),
		zap.String("rider_id", req.RiderId),
		zap.String("vehicle_class", req.VehicleClass))

	return rideRecord, nil
}

func (db *Database) GetRide(ctx context.Context, rideID string) (*RideRecord, error) {
	query := `
		SELECT id, rider_id, driver_id, status, 
			   pickup_latitude, pickup_longitude,
			   dropoff_latitude, dropoff_longitude,
			   estimated_fare, actual_fare, vehicle_class,
			   created_at, updated_at, confirmed_at,
			   started_at, completed_at
		FROM rides WHERE id = $1
	`

	var rideRecord RideRecord
	var driverID sql.NullString
	var actualFare sql.NullFloat64
	var confirmedAt, startedAt, completedAt sql.NullTime

	err := db.pool.QueryRow(ctx, query, rideID).Scan(
		&rideRecord.ID,
		&rideRecord.RiderID,
		&driverID,
		&rideRecord.Status,
		&rideRecord.PickupLatitude,
		&rideRecord.PickupLongitude,
		&rideRecord.DropoffLatitude,
		&rideRecord.DropoffLongitude,
		&rideRecord.EstimatedFare,
		&actualFare,
		&rideRecord.VehicleClass,
		&rideRecord.CreatedAt,
		&rideRecord.UpdatedAt,
		&confirmedAt,
		&startedAt,
		&completedAt,
	)

	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("ride not found: %s", rideID)
		}
		return nil, fmt.Errorf("failed to get ride: %w", err)
	}

	// Handle nullable fields
	if driverID.Valid {
		rideRecord.DriverID = &driverID.String
	}
	if actualFare.Valid {
		rideRecord.ActualFare = &actualFare.Float64
	}
	if confirmedAt.Valid {
		rideRecord.ConfirmedAt = &confirmedAt.Time
	}
	if startedAt.Valid {
		rideRecord.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		rideRecord.CompletedAt = &completedAt.Time
	}

	return &rideRecord, nil
}

func (db *Database) UpdateRideStatus(ctx context.Context, rideID string, status RideStatus, driverID *string) error {
	query := `
		UPDATE rides 
		SET status = $1, driver_id = $2, updated_at = NOW()
		WHERE id = $3
	`

	var driverIDParam interface{}
	if driverID != nil {
		driverIDParam = *driverID
	} else {
		driverIDParam = nil
	}

	result, err := db.pool.Exec(ctx, query, status, driverIDParam, rideID)
	if err != nil {
		return fmt.Errorf("failed to update ride status: %w", err)
	}

	if result.RowsAffected() == 0 {
		return fmt.Errorf("ride not found: %s", rideID)
	}

	// Update timestamp fields based on status
	timestampQuery := ""
	switch status {
	case RideStatusConfirmed:
		timestampQuery = "UPDATE rides SET confirmed_at = NOW() WHERE id = $1"
	case RideStatusEnRoute:
		timestampQuery = "UPDATE rides SET started_at = NOW() WHERE id = $1"
	case RideStatusCompleted:
		timestampQuery = "UPDATE rides SET completed_at = NOW() WHERE id = $1"
	}

	if timestampQuery != "" {
		if _, err := db.pool.Exec(ctx, timestampQuery, rideID); err != nil {
			db.logger.Warn("Failed to update timestamp field",
				zap.String("ride_id", rideID),
				zap.String("status", string(status)),
				zap.Error(err))
		}
	}

	db.logger.Info("Updated ride status",
		zap.String("ride_id", rideID),
		zap.String("status", string(status)),
		zap.Any("driver_id", driverID))

	return nil
}

func (db *Database) UpdateRideFare(ctx context.Context, rideID string, actualFare float64) error {
	query := `
		UPDATE rides 
		SET actual_fare = $1, updated_at = NOW()
		WHERE id = $2
	`

	result, err := db.pool.Exec(ctx, query, actualFare, rideID)
	if err != nil {
		return fmt.Errorf("failed to update ride fare: %w", err)
	}

	if result.RowsAffected() == 0 {
		return fmt.Errorf("ride not found: %s", rideID)
	}

	db.logger.Info("Updated ride fare",
		zap.String("ride_id", rideID),
		zap.Float64("actual_fare", actualFare))

	return nil
}

func (db *Database) ListActiveRides(ctx context.Context, driverID *string) ([]*RideRecord, error) {
	query := `
		SELECT id, rider_id, driver_id, status, 
			   pickup_latitude, pickup_longitude,
			   dropoff_latitude, dropoff_longitude,
			   estimated_fare, actual_fare, vehicle_class,
			   created_at, updated_at, confirmed_at,
			   started_at, completed_at
		FROM rides 
		WHERE status NOT IN ('CANCELLED', 'SETTLED')
	`

	args := []interface{}{}
	argIndex := 1

	if driverID != nil {
		query += fmt.Sprintf(" AND driver_id = $%d", argIndex)
		args = append(args, *driverID)
		argIndex++
	}

	query += " ORDER BY created_at DESC"

	rows, err := db.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to list active rides: %w", err)
	}
	defer rows.Close()

	var rides []*RideRecord
	for rows.Next() {
		var rideRecord RideRecord
		var driverID sql.NullString
		var actualFare sql.NullFloat64
		var confirmedAt, startedAt, completedAt sql.NullTime

		err := rows.Scan(
			&rideRecord.ID,
			&rideRecord.RiderID,
			&driverID,
			&rideRecord.Status,
			&rideRecord.PickupLatitude,
			&rideRecord.PickupLongitude,
			&rideRecord.DropoffLatitude,
			&rideRecord.DropoffLongitude,
			&rideRecord.EstimatedFare,
			&actualFare,
			&rideRecord.VehicleClass,
			&rideRecord.CreatedAt,
			&rideRecord.UpdatedAt,
			&confirmedAt,
			&startedAt,
			&completedAt,
		)

		if err != nil {
			return nil, fmt.Errorf("failed to scan ride: %w", err)
		}

		// Handle nullable fields
		if driverID.Valid {
			rideRecord.DriverID = &driverID.String
		}
		if actualFare.Valid {
			rideRecord.ActualFare = &actualFare.Float64
		}
		if confirmedAt.Valid {
			rideRecord.ConfirmedAt = &confirmedAt.Time
		}
		if startedAt.Valid {
			rideRecord.StartedAt = &startedAt.Time
		}
		if completedAt.Valid {
			rideRecord.CompletedAt = &completedAt.Time
		}

		rides = append(rides, &rideRecord)
	}

	return rides, nil
}

func (db *Database) HealthCheck(ctx context.Context) error {
	var result int
	err := db.pool.QueryRow(ctx, "SELECT 1").Scan(&result)
	if err != nil {
		return fmt.Errorf("database health check failed: %w", err)
	}
	return nil
}

func (r *RideRecord) ToProto() *ride.GetRideResponse {
	resp := &ride.GetRideResponse{
		RideId:           r.ID,
		RiderId:          r.RiderID,
		Status:           RideStatusToProto(r.Status),
		PickupLatitude:   r.PickupLatitude,
		PickupLongitude:  r.PickupLongitude,
		DropoffLatitude:  r.DropoffLatitude,
		DropoffLongitude: r.DropoffLongitude,
		Fare:             r.EstimatedFare,
		CreatedAt:        r.CreatedAt.Unix(),
		UpdatedAt:        r.UpdatedAt.Unix(),
	}

	if r.DriverID != nil {
		resp.DriverId = *r.DriverID
	}
	if r.ActualFare != nil {
		resp.Fare = *r.ActualFare
	}

	return resp
}
