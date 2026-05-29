-- Create GPS trails hypertable for TimescaleDB
CREATE TABLE IF NOT EXISTS gps_trails (
    time TIMESTAMP WITH TIME ZONE NOT NULL,
    driver_id UUID NOT NULL,
    ride_id UUID,
    latitude DECIMAL(10, 8) NOT NULL,
    longitude DECIMAL(11, 8) NOT NULL,
    accuracy DECIMAL(8, 2),
    heading DECIMAL(5, 2),
    speed DECIMAL(6, 2),
    altitude DECIMAL(8, 2),
    
    -- Metadata
    device_id VARCHAR(50),
    source VARCHAR(20) DEFAULT 'DRIVER_APP', -- DRIVER_APP, PASSENGER_APP, WEBHOOK
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Convert to hypertable (partitioned by time)
SELECT create_hypertable('gps_trails', 'time', chunk_time_interval => INTERVAL '1 hour');

-- Create indexes
CREATE INDEX idx_gps_trails_driver_id_time ON gps_trails(driver_id, time DESC);
CREATE INDEX idx_gps_trails_ride_id_time ON gps_trails(ride_id, time DESC);
CREATE INDEX idx_gps_trails_location ON gps_trails USING GIST (
    ST_Point(longitude, latitude)
);
CREATE INDEX idx_gps_trails_time ON gps_trails(time DESC);

-- Create retention policy: keep data for 90 days
SELECT add_retention_policy('gps_trails', INTERVAL '90 days');

-- Create compression policy: compress data older than 1 hour
SELECT add_compression_policy('gps_trails', INTERVAL '1 hour');

-- Create continuous aggregate for recent driver locations
CREATE MATERIALIZED VIEW recent_driver_locations WITH (timescaledb.continuous) AS
SELECT 
    driver_id,
    ride_id,
    last(time, time) as last_seen,
    last(latitude, time) as last_latitude,
    last(longitude, time) as last_longitude,
    last(heading, time) as last_heading,
    last(speed, time) as last_speed
FROM gps_trails
WHERE time >= NOW() - INTERVAL '5 minutes'
GROUP BY driver_id, ride_id;

-- Create refresh policy for continuous aggregate
SELECT add_continuous_aggregate_policy('recent_driver_locations',
    start_offset => INTERVAL '5 minutes',
    end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute');
