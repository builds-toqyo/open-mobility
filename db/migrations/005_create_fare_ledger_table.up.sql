-- Create fare ledger table for zero-commission payment tracking
CREATE TABLE IF NOT EXISTS fare_ledger (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ride_id UUID NOT NULL REFERENCES rides(id) ON DELETE CASCADE,
    driver_id UUID NOT NULL REFERENCES drivers(id),
    rider_id UUID NOT NULL REFERENCES riders(id),
    
    -- Fare breakdown
    base_fare DECIMAL(10, 2) NOT NULL,
    distance_fare DECIMAL(10, 2) NOT NULL,
    time_fare DECIMAL(10, 2) NOT NULL,
    surge_multiplier DECIMAL(3, 2) NOT NULL DEFAULT 1.0,
    zone_surcharge DECIMAL(10, 2) DEFAULT 0.0,
    tip_amount DECIMAL(10, 2) DEFAULT 0.0,
    platform_fee DECIMAL(10, 2) DEFAULT 0.0, -- Zero commission = 0.0
    total_fare DECIMAL(10, 2) NOT NULL,
    driver_earnings DECIMAL(10, 2) NOT NULL, -- Should equal total_fare for zero commission
    
    -- Payment details
    payment_method VARCHAR(20) NOT NULL,
    payment_status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    transaction_id VARCHAR(100),
    payment_gateway VARCHAR(50),
    gateway_transaction_id VARCHAR(100),
    
    -- Settlement details
    settlement_status VARCHAR(20) DEFAULT 'PENDING',
    settlement_date DATE,
    settlement_reference VARCHAR(100),
    bank_account_number VARCHAR(50),
    upi_id VARCHAR(50),
    
    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    payment_completed_at TIMESTAMP WITH TIME ZONE,
    settlement_completed_at TIMESTAMP WITH TIME ZONE,
    
    -- Audit fields
    currency VARCHAR(3) DEFAULT 'INR',
    city_id VARCHAR(20) NOT NULL,
    
    -- Constraints
    CONSTRAINT fare_ledger_payment_status_check CHECK (payment_status IN (
        'PENDING', 'PROCESSING', 'COMPLETED', 'FAILED', 'REFUNDED'
    )),
    CONSTRAINT fare_ledger_settlement_status_check CHECK (settlement_status IN (
        'PENDING', 'PROCESSING', 'COMPLETED', 'FAILED'
    )),
    CONSTRAINT fare_ledger_payment_method_check CHECK (payment_method IN (
        'CASH', 'UPI', 'CARD', 'WALLET'
    )),
    CONSTRAINT fare_ledger_positive_amounts CHECK (
        base_fare >= 0 AND distance_fare >= 0 AND time_fare >= 0 AND 
        zone_surcharge >= 0 AND tip_amount >= 0 AND platform_fee >= 0 AND
        total_fare >= 0 AND driver_earnings >= 0
    )
);

-- Create indexes
CREATE INDEX idx_fare_ledger_ride_id ON fare_ledger(ride_id);
CREATE INDEX idx_fare_ledger_driver_id ON fare_ledger(driver_id);
CREATE INDEX idx_fare_ledger_rider_id ON fare_ledger(rider_id);
CREATE INDEX idx_fare_ledger_payment_status ON fare_ledger(payment_status);
CREATE INDEX idx_fare_ledger_settlement_status ON fare_ledger(settlement_status);
CREATE INDEX idx_fare_ledger_created_at ON fare_ledger(created_at);
CREATE INDEX idx_fare_ledger_settlement_date ON fare_ledger(settlement_date);
CREATE INDEX idx_fare_ledger_transaction_id ON fare_ledger(transaction_id);

-- Create trigger for updated_at
CREATE TRIGGER update_fare_ledger_updated_at 
    BEFORE UPDATE ON fare_ledger 
    FOR EACH ROW 
    EXECUTE FUNCTION update_updated_at_column();

-- Add comment explaining zero-commission model
COMMENT ON TABLE fare_ledger IS 'Zero-commission fare ledger: platform_fee is always 0.0, driver_earnings equals total_fare';
COMMENT ON COLUMN fare_ledger.platform_fee IS 'Platform fee - always 0.0 for zero-commission model';
COMMENT ON COLUMN fare_ledger.driver_earnings IS 'Driver earnings - equals total_fare for zero-commission model';
