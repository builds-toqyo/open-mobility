-- Create drivers table
CREATE TABLE IF NOT EXISTS drivers (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL UNIQUE,
    
    -- Profile information
    first_name VARCHAR(50) NOT NULL,
    last_name VARCHAR(50) NOT NULL,
    phone VARCHAR(20) NOT NULL UNIQUE,
    email VARCHAR(100) NOT NULL UNIQUE,
    
    -- Vehicle information
    vehicle_class VARCHAR(20) NOT NULL,
    vehicle_make VARCHAR(50),
    vehicle_model VARCHAR(50),
    vehicle_year INTEGER,
    vehicle_color VARCHAR(30),
    license_plate VARCHAR(20) NOT NULL UNIQUE,
    
    -- Driver status
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING_VERIFICATION',
    is_online BOOLEAN DEFAULT false,
    is_available BOOLEAN DEFAULT false,
    current_latitude DECIMAL(10, 8),
    current_longitude DECIMAL(11, 8),
    last_location_update TIMESTAMP WITH TIME ZONE,
    
    -- Ratings and stats
    rating DECIMAL(3, 2) DEFAULT 5.0,
    total_trips INTEGER DEFAULT 0,
    total_earnings DECIMAL(12, 2) DEFAULT 0.0,
    
    -- Verification
    kyc_status VARCHAR(20) DEFAULT 'PENDING',
    license_verified BOOLEAN DEFAULT false,
    vehicle_verified BOOLEAN DEFAULT false,
    background_check_status VARCHAR(20) DEFAULT 'PENDING',
    
    -- Preferences
    preferred_areas TEXT[], -- Array of area codes
    max_trip_distance_km DECIMAL(6, 2),
    min_fare_acceptance DECIMAL(8, 2),
    
    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    last_trip_at TIMESTAMP WITH TIME ZONE,
    verification_completed_at TIMESTAMP WITH TIME ZONE,
    
    -- Constraints
    CONSTRAINT drivers_status_check CHECK (status IN (
        'PENDING_VERIFICATION', 'VERIFIED', 'SUSPENDED', 'DEACTIVATED', 'REJECTED'
    )),
    CONSTRAINT drivers_kyc_check CHECK (kyc_status IN (
        'PENDING', 'VERIFIED', 'REJECTED', 'EXPIRED'
    )),
    CONSTRAINT drivers_background_check_check CHECK (background_check_status IN (
        'PENDING', 'PASSED', 'FAILED', 'EXPIRED'
    )),
    CONSTRAINT drivers_rating_check CHECK (rating >= 0.0 AND rating <= 5.0)
);

-- Create indexes
CREATE INDEX idx_drivers_user_id ON drivers(user_id);
CREATE INDEX idx_drivers_phone ON drivers(phone);
CREATE INDEX idx_drivers_email ON drivers(email);
CREATE INDEX idx_drivers_status ON drivers(status);
CREATE INDEX idx_drivers_is_online ON drivers(is_online);
CREATE INDEX idx_drivers_is_available ON drivers(is_available);
CREATE INDEX idx_drivers_vehicle_class ON drivers(vehicle_class);
CREATE INDEX idx_drivers_rating ON drivers(rating DESC);
CREATE INDEX idx_drivers_location ON drivers USING GIST (
    ST_Point(current_longitude, current_latitude)
) WHERE current_latitude IS NOT NULL AND current_longitude IS NOT NULL;

-- Create trigger for updated_at
CREATE TRIGGER update_drivers_updated_at 
    BEFORE UPDATE ON drivers 
    FOR EACH ROW 
    EXECUTE FUNCTION update_updated_at_column();
