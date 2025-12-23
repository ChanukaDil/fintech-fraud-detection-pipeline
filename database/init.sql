-- Create schema for fraud detection system
CREATE SCHEMA IF NOT EXISTS fraud_system;

-- Raw transactions table (all incoming transactions)
CREATE TABLE IF NOT EXISTS fraud_system.transactions (
    transaction_id VARCHAR(50) PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    merchant_category VARCHAR(100) NOT NULL,
    amount DECIMAL(12, 2) NOT NULL,
    location VARCHAR(100) NOT NULL,
    country_code VARCHAR(5) NOT NULL,
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    is_processed BOOLEAN DEFAULT FALSE
);

CREATE INDEX idx_transactions_user_timestamp ON fraud_system.transactions(user_id, timestamp);
CREATE INDEX idx_transactions_timestamp ON fraud_system.transactions(timestamp);
CREATE INDEX idx_transactions_processed ON fraud_system.transactions(is_processed);

-- Fraud alerts table (real-time fraud detection)
CREATE TABLE IF NOT EXISTS fraud_system.fraud_alerts (
    alert_id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(50) NOT NULL,
    user_id VARCHAR(50) NOT NULL,
    fraud_type VARCHAR(50) NOT NULL,
    amount DECIMAL(12, 2) NOT NULL,
    merchant_category VARCHAR(100) NOT NULL,
    location VARCHAR(100) NOT NULL,
    detected_at TIMESTAMP NOT NULL,
    severity VARCHAR(20) NOT NULL,
    details JSONB,
    FOREIGN KEY (transaction_id) REFERENCES fraud_system.transactions(transaction_id)
);

CREATE INDEX idx_fraud_alerts_user ON fraud_system.fraud_alerts(user_id);
CREATE INDEX idx_fraud_alerts_detected ON fraud_system.fraud_alerts(detected_at);
CREATE INDEX idx_fraud_alerts_type ON fraud_system.fraud_alerts(fraud_type);

-- Validated transactions (non-fraud, ready for data warehouse)
CREATE TABLE IF NOT EXISTS fraud_system.validated_transactions (
    transaction_id VARCHAR(50) PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    merchant_category VARCHAR(100) NOT NULL,
    amount DECIMAL(12, 2) NOT NULL,
    location VARCHAR(100) NOT NULL,
    country_code VARCHAR(5) NOT NULL,
    validated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    batch_id VARCHAR(50)
);

CREATE INDEX idx_validated_batch ON fraud_system.validated_transactions(batch_id);
CREATE INDEX idx_validated_timestamp ON fraud_system.validated_transactions(timestamp);

-- Reconciliation reports table
CREATE TABLE IF NOT EXISTS fraud_system.reconciliation_reports (
    report_id SERIAL PRIMARY KEY,
    report_date DATE NOT NULL,
    total_transactions INTEGER NOT NULL,
    total_ingress_amount DECIMAL(15, 2) NOT NULL,
    validated_transactions INTEGER NOT NULL,
    validated_amount DECIMAL(15, 2) NOT NULL,
    fraud_transactions INTEGER NOT NULL,
    fraud_amount DECIMAL(15, 2) NOT NULL,
    reconciliation_status VARCHAR(20) NOT NULL,
    generated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_reconciliation_date ON fraud_system.reconciliation_reports(report_date);

-- Analytics: Fraud by merchant category
CREATE TABLE IF NOT EXISTS fraud_system.fraud_analytics_merchant (
    analytics_id SERIAL PRIMARY KEY,
    merchant_category VARCHAR(100) NOT NULL,
    fraud_count INTEGER NOT NULL,
    total_fraud_amount DECIMAL(15, 2) NOT NULL,
    analysis_period_start TIMESTAMP NOT NULL,
    analysis_period_end TIMESTAMP NOT NULL,
    generated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- User transaction patterns (for impossible travel detection)
CREATE TABLE IF NOT EXISTS fraud_system.user_location_history (
    history_id SERIAL PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    transaction_id VARCHAR(50) NOT NULL,
    country_code VARCHAR(5) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_user_location_user_time ON fraud_system.user_location_history(user_id, timestamp DESC); 

-- Grant permissions
GRANT ALL PRIVILEGES ON SCHEMA fraud_system TO fraud_admin;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA fraud_system TO fraud_admin;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA fraud_system TO fraud_admin;