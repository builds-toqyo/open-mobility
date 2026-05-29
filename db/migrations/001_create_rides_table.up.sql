-- Create rides table
CREATE TABLE IF NOT EXISTS rides (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rider_id UUID NOT NULL,
    driver_id UUID,
    status VARCHAR(20) NOT NULL DEFAULT 'SEARCHING',
    
    -- Location data
    pickup_latitude DECIMAL(10, 8) NOT NULL,
    pickup_longitude DECIMAL(11, 8) NOT NULL,
    dropoff_latitude DECIMAL(10, 8) NOT NULL,
    dropoff_longitude DECIMAL(11, 8) NOT NULL,
    
    -- Fare information
    estimated_fare DECIMAL(10, 2),
    actual_fare DECIMAL(10, 2),
    base_fare DECIMAL(10, 2),
    distance_fare DECIMAL(10, 2),
    time_fare DECIMAL(10, 2),
    surge_multiplier DECIMAL(3, 2) DEFAULT 1.0,
    tip_amount DECIMAL(10, 2) DEFAULT 0.0,
    
    -- Trip details
    vehicle_class VARCHAR(20) NOT NULL,
    distance_km DECIMAL(8, 3),
    duration_seconds INTEGER,
    
    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    confirmed_at TIMESTAMP WITH TIME ZONE,
    started_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    
    -- Metadata
    pickup_address TEXT,
    dropoff_address TEXT,
    payment_method VARCHAR(20),
    payment_status VARCHAR(20) DEFAULT 'PENDING',
    
    -- Constraints
    CONSTRAINT rides_status_check CHECK (status IN (
        'SEARCHING', 'OFFERED', 'CONFIRMED', 'EN_ROUTE', 
        'IN_TRIP', 'COMPLETED', 'CANCELLED', 'SETTLED'
    ))
);

-- Create indexes
CREATE INDEX idx_rides_rider_id ON rides(rider_id);
CREATE INDEX idx_rides_driver_id ON rides(driver_id);
CREATE INDEX idx_rides_status ON rides(status);
CREATE INDEX idx_rides_created_at ON rides(created_at);
CREATE INDEX idx_rides_pickup_location ON rides USING GIST (
    ST_Point(pickup_longitude, pickup_latitude)
);
CREATE INDEX idx_rides_dropoff_location ON rides USING GIST (
    ST_Point(dropoff_longitude, dropoff_latitude)
);

-- Create trigger for updated_at
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_rides_updated_at 
    BEFORE UPDATE ON rides 
    FOR EACH ROW 
    EXECUTE FUNCTION update_updated_at_column();
