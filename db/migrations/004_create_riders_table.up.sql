-- Create riders table
CREATE TABLE IF NOT EXISTS riders (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL UNIQUE,
    
    -- Profile information
    first_name VARCHAR(50) NOT NULL,
    last_name VARCHAR(50) NOT NULL,
    phone VARCHAR(20) NOT NULL UNIQUE,
    email VARCHAR(100) NOT NULL UNIQUE,
    
    -- Rider status
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    is_verified BOOLEAN DEFAULT false,
    
    -- Preferences
    preferred_vehicle_class VARCHAR(20),
    preferred_payment_method VARCHAR(20) DEFAULT 'CASH',
    
    -- Ratings and stats
    rating DECIMAL(3, 2) DEFAULT 5.0,
    total_trips INTEGER DEFAULT 0,
    total_spent DECIMAL(12, 2) DEFAULT 0.0,
    
    -- Location
    home_latitude DECIMAL(10, 8),
    home_longitude DECIMAL(11, 8),
    work_latitude DECIMAL(10, 8),
    work_longitude DECIMAL(11, 8),
    
    -- Verification
    kyc_status VARCHAR(20) DEFAULT 'PENDING',
    email_verified BOOLEAN DEFAULT false,
    phone_verified BOOLEAN DEFAULT false,
    
    -- Subscription/Membership
    subscription_plan VARCHAR(20) DEFAULT 'FREE',
    subscription_expires_at TIMESTAMP WITH TIME ZONE,
    
    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    last_trip_at TIMESTAMP WITH TIME ZONE,
    
    -- Constraints
    CONSTRAINT riders_status_check CHECK (status IN (
        'ACTIVE', 'SUSPENDED', 'DEACTIVATED', 'BANNED'
    )),
    CONSTRAINT riders_kyc_check CHECK (kyc_status IN (
        'PENDING', 'VERIFIED', 'REJECTED', 'EXPIRED'
    )),
    CONSTRAINT riders_rating_check CHECK (rating >= 0.0 AND rating <= 5.0)
);

-- Create indexes
CREATE INDEX idx_riders_user_id ON riders(user_id);
CREATE INDEX idx_riders_phone ON riders(phone);
CREATE INDEX idx_riders_email ON riders(email);
CREATE INDEX idx_riders_status ON riders(status);
CREATE INDEX idx_riders_rating ON riders(rating DESC);
CREATE INDEX idx_riders_subscription_plan ON riders(subscription_plan);

-- Create trigger for updated_at
CREATE TRIGGER update_riders_updated_at 
    BEFORE UPDATE ON riders 
    FOR EACH ROW 
    EXECUTE FUNCTION update_updated_at_column();
