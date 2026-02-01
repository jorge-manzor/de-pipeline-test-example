-- Air Pollution Data Warehouse DDL for Snowflake (OpenAQ API Only)
-- Extension to Weather Data Pipeline
-- Database: DE_TEST_DB, Schema: DE_TEST_SCHEMA

-- =============================================
-- Air Quality Reference Tables
-- =============================================

-- Air Quality Index (AQI) levels reference table
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.DIM_AQI_LEVELS (
    aqi_level VARCHAR(50) PRIMARY KEY,
    min_aqi INT NOT NULL,
    max_aqi INT NOT NULL,
    health_concern VARCHAR(100) NOT NULL,
    color_code VARCHAR(20),
    description TEXT,
    sensitive_groups TEXT,
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ
);

-- Pollution parameters reference table
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.DIM_POLLUTION_PARAMETERS (
    parameter_code VARCHAR(10) PRIMARY KEY,
    parameter_name VARCHAR(100) NOT NULL,
    unit VARCHAR(20) NOT NULL,
    description TEXT,
    source_type VARCHAR(50), -- e.g., 'primary', 'secondary'
    health_effects TEXT,
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ
);

-- =============================================
-- OpenAQ Air Quality Dimension Tables
-- =============================================

-- Air quality monitoring stations (optimized for OpenAQ)
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.DIM_AIR_QUALITY_STATIONS (
    station_id INT IDENTITY(1,1) PRIMARY KEY,
    station_code VARCHAR(100) NOT NULL UNIQUE,
    station_name VARCHAR(200) NOT NULL,
    location_id INT NOT NULL,
    latitude DECIMAL(10,8),
    longitude DECIMAL(11,8),
    station_type VARCHAR(50), -- e.g., 'background', 'traffic', 'industrial', 'monitoring'
    data_source VARCHAR(50) DEFAULT 'OpenAQ',
    external_location_id INT NOT NULL, -- OpenAQ location_id for linking
    locality VARCHAR(100), -- City/area locality from OpenAQ
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ,
    
    FOREIGN KEY (location_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS(location_id)
);

-- OpenAQ sensors dimension (maps sensor IDs to pollutant types)
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.DIM_OPENAQ_SENSORS (
    sensor_id INT IDENTITY(1,1) PRIMARY KEY,
    openaq_sensor_id INT NOT NULL UNIQUE,
    openaq_location_id INT NOT NULL,
    station_id INT, -- Link to our station dimension
    
    -- Sensor details
    sensor_name VARCHAR(200),
    parameter_code VARCHAR(10), -- PM25, PM10, NO2, SO2, CO, O3
    parameter_name VARCHAR(100), -- PM2.5, PM10, NO2, etc.
    parameter_units VARCHAR(20), -- μg/m³, ppm, mg/m³, etc.
    
    -- Metadata
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ,
    
    FOREIGN KEY (station_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_AIR_QUALITY_STATIONS(station_id)
);

-- =============================================
-- OpenAQ Air Quality Fact Tables
-- =============================================

-- Raw sensor measurements from OpenAQ API
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.FACT_OPENAQ_MEASUREMENTS (
    measurement_id INT IDENTITY(1,1) PRIMARY KEY,
    location_id INT NOT NULL, -- Our internal location_id (London)
    station_id INT, -- Link to our station dimension
    
    -- OpenAQ identifiers
    openaq_location_id INT NOT NULL, -- OpenAQ's location ID
    openaq_sensor_id INT NOT NULL, -- OpenAQ's sensor ID
    
    -- Measurement data
    recorded_at_utc TIMESTAMP_NTZ NOT NULL,
    recorded_at_local TIMESTAMP_NTZ,
    measurement_value DECIMAL(10,4), -- Raw sensor reading
    
    -- Parameter information (stored directly for easy querying)
    parameter_code VARCHAR(10), -- PM25, PM10, NO2, SO2, CO, O3
    parameter_name VARCHAR(100), -- Full parameter name
    parameter_units VARCHAR(20), -- μg/m³, ppm, mg/m³
    
    -- Geographic data
    latitude DECIMAL(10,8),
    longitude DECIMAL(11,8),
    
    -- Metadata
    data_source VARCHAR(50) DEFAULT 'OpenAQ',
    ingestion_run_id VARCHAR(100),
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ,
    
    FOREIGN KEY (location_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS(location_id)
);

-- Daily aggregated air quality data (calculated from raw OpenAQ measurements)
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.FACT_AIR_QUALITY_DAILY_OPENAQ (
    daily_air_quality_id INT IDENTITY(1,1) PRIMARY KEY,
    location_id INT NOT NULL,
    station_id INT,
    measurement_date DATE NOT NULL,
    
    -- Aggregated pollutant concentrations (daily statistics from raw measurements)
    pm25_avg DECIMAL(8,3),
    pm25_max DECIMAL(8,3),
    pm25_min DECIMAL(8,3),
    pm25_count INT,
    
    pm10_avg DECIMAL(8,3),
    pm10_max DECIMAL(8,3),
    pm10_min DECIMAL(8,3),
    pm10_count INT,
    
    no2_avg DECIMAL(8,3),
    no2_max DECIMAL(8,3),
    no2_min DECIMAL(8,3),
    no2_count INT,
    
    so2_avg DECIMAL(8,3),
    so2_max DECIMAL(8,3),
    so2_min DECIMAL(8,3),
    so2_count INT,
    
    co_avg DECIMAL(8,3),
    co_max DECIMAL(8,3),
    co_min DECIMAL(8,3),
    co_count INT,
    
    o3_avg DECIMAL(8,3),
    o3_max DECIMAL(8,3),
    o3_min DECIMAL(8,3),
    o3_count INT,
    
    -- Calculated AQI (if implementing EPA/WHO AQI calculations)
    calculated_aqi INT,
    dominant_pollutant VARCHAR(10),
    
    -- Data quality metrics
    total_measurements INT,
    data_completeness_pct DECIMAL(5,2), -- Percentage of expected measurements
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ,
    
    -- Constraints
    UNIQUE (location_id, station_id, measurement_date),
    FOREIGN KEY (location_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS(location_id),
    FOREIGN KEY (station_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_AIR_QUALITY_STATIONS(station_id)
);

-- =============================================
-- Performance Optimization with Clustering
-- =============================================

-- Set clustering keys for optimal query performance on OpenAQ tables
ALTER TABLE DE_TEST_DB.DE_TEST_SCHEMA.FACT_OPENAQ_MEASUREMENTS 
CLUSTER BY (location_id, recorded_at_utc, parameter_code);

ALTER TABLE DE_TEST_DB.DE_TEST_SCHEMA.FACT_AIR_QUALITY_DAILY_OPENAQ 
CLUSTER BY (location_id, measurement_date);

-- Cluster dimension tables for join optimization
ALTER TABLE DE_TEST_DB.DE_TEST_SCHEMA.DIM_AIR_QUALITY_STATIONS 
CLUSTER BY (location_id, external_location_id);

ALTER TABLE DE_TEST_DB.DE_TEST_SCHEMA.DIM_OPENAQ_SENSORS 
CLUSTER BY (openaq_location_id, parameter_code);