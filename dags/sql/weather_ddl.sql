-- Weather Data Warehouse DDL for Snowflake
-- Database: DE_TEST_DB, Schema: DE_TEST_SCHEMA

-- =============================================
-- Dimension Tables
-- =============================================

-- Location dimension table
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS (
    location_id INT IDENTITY(1,1) PRIMARY KEY,
    location_name VARCHAR(50) NOT NULL UNIQUE,
    city VARCHAR(100) NOT NULL,
    country VARCHAR(100) NOT NULL,
    latitude DECIMAL(10,8) NOT NULL,
    longitude DECIMAL(11,8) NOT NULL,
    elevation_m DECIMAL(8,2),
    timezone VARCHAR(100),
    timezone_abbreviation VARCHAR(10),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ
);

-- Weather codes reference table (WMO standard)
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.DIM_WEATHER_CODES (
    weather_code INT PRIMARY KEY,
    description VARCHAR(200) NOT NULL,
    category VARCHAR(100) NOT NULL,
    severity VARCHAR(50),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ
);

-- =============================================
-- Fact Tables
-- =============================================

-- Current weather conditions (UPSERT strategy - latest wins)
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.FACT_WEATHER_CURRENT (
    current_weather_id INT IDENTITY(1,1) PRIMARY KEY,
    location_id INT NOT NULL,
    recorded_at TIMESTAMP_NTZ NOT NULL,
    temperature_c DECIMAL(5,2),
    apparent_temperature_c DECIMAL(5,2),
    relative_humidity_pct DECIMAL(5,2),
    dew_point_c DECIMAL(5,2),
    precipitation_mm DECIMAL(8,3),
    rain_mm DECIMAL(8,3),
    snowfall_cm DECIMAL(8,3),
    weather_code INT,
    cloud_cover_pct DECIMAL(5,2),
    cloud_cover_low_pct DECIMAL(5,2),
    cloud_cover_mid_pct DECIMAL(5,2),
    cloud_cover_high_pct DECIMAL(5,2),
    visibility_m DECIMAL(8,2),
    pressure_msl_hpa DECIMAL(7,2),
    surface_pressure_hpa DECIMAL(7,2),
    wind_speed_kmh DECIMAL(6,2),
    wind_direction_deg DECIMAL(5,1),
    wind_gusts_kmh DECIMAL(6,2),
    uv_index DECIMAL(4,2),
    is_day BOOLEAN,
    soil_temperature_0cm_c DECIMAL(5,2),
    soil_temperature_6cm_c DECIMAL(5,2),
    cape_j_kg DECIMAL(8,2),
    evapotranspiration_mm DECIMAL(8,3),
    vapour_pressure_deficit_kpa DECIMAL(6,3),
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    ingestion_run_id VARCHAR(100),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ,
    UNIQUE (location_id, recorded_at),
    CONSTRAINT fk_current_location_id FOREIGN KEY (location_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS(location_id)
);

-- Weather forecasts (APPEND-ONLY for historical accuracy analysis)
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.FACT_WEATHER_FORECAST (
    forecast_id INT IDENTITY(1,1) PRIMARY KEY,
    forecast_hash VARCHAR(64) NOT NULL UNIQUE, -- MD5 hash of key components
    location_id INT NOT NULL,
    forecast_created_at TIMESTAMP_NTZ NOT NULL,
    forecast_valid_time TIMESTAMP_NTZ NOT NULL,
    forecast_lead_hours INT NOT NULL,
    forecast_type VARCHAR(20) NOT NULL, -- 'hourly', 'daily'
    temperature_c DECIMAL(5,2),
    apparent_temperature_c DECIMAL(5,2),
    relative_humidity_pct DECIMAL(5,2),
    dew_point_c DECIMAL(5,2),
    precipitation_mm DECIMAL(8,3),
    precipitation_probability_pct DECIMAL(5,2),
    rain_mm DECIMAL(8,3),
    snowfall_cm DECIMAL(8,3),
    weather_code INT,
    cloud_cover_pct DECIMAL(5,2),
    wind_speed_kmh DECIMAL(6,2),
    wind_direction_deg DECIMAL(5,1),
    wind_gusts_kmh DECIMAL(6,2),
    pressure_msl_hpa DECIMAL(7,2),
    uv_index DECIMAL(4,2),
    is_day BOOLEAN,
    visibility_m DECIMAL(8,2),
    soil_temperature_0cm_c DECIMAL(5,2),
    evapotranspiration_mm DECIMAL(8,3),
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    ingestion_run_id VARCHAR(100),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ,
    CONSTRAINT fk_forecast_location_id FOREIGN KEY (location_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS(location_id)
);

-- Daily weather aggregates (UPSERT strategy by date)
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.FACT_WEATHER_DAILY (
    daily_weather_id INT IDENTITY(1,1) PRIMARY KEY,
    location_id INT NOT NULL,
    date_local DATE NOT NULL,
    temp_max_c DECIMAL(5,2),
    temp_min_c DECIMAL(5,2),
    temp_mean_c DECIMAL(5,2),
    apparent_temp_max_c DECIMAL(5,2),
    apparent_temp_min_c DECIMAL(5,2),
    apparent_temp_mean_c DECIMAL(5,2),
    precipitation_sum_mm DECIMAL(8,3),
    rain_sum_mm DECIMAL(8,3),
    snowfall_sum_cm DECIMAL(8,3),
    precipitation_hours DECIMAL(4,1),
    precipitation_probability_max_pct DECIMAL(5,2),
    precipitation_probability_mean_pct DECIMAL(5,2),
    weather_code INT, -- most severe weather of the day
    sunshine_duration_sec INT,
    daylight_duration_sec INT,
    wind_speed_max_kmh DECIMAL(6,2),
    wind_gusts_max_kmh DECIMAL(6,2),
    wind_direction_dominant_deg DECIMAL(5,1),
    sunrise_time TIME,
    sunset_time TIME,
    uv_index_max DECIMAL(4,2),
    shortwave_radiation_sum_mj_m2 DECIMAL(8,3),
    et0_fao_evapotranspiration_mm DECIMAL(8,3),
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    ingestion_run_id VARCHAR(100),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ,
    UNIQUE (location_id, date_local),
    CONSTRAINT fk_daily_location_id FOREIGN KEY (location_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS(location_id)
);

-- =============================================
-- Performance Optimization with Clustering
-- =============================================

-- Set clustering keys for better query performance
-- Forecast table: cluster by location and time
ALTER TABLE DE_TEST_DB.DE_TEST_SCHEMA.FACT_WEATHER_FORECAST 
CLUSTER BY (location_id, forecast_valid_time);

-- Current weather table: cluster by location and time
ALTER TABLE DE_TEST_DB.DE_TEST_SCHEMA.FACT_WEATHER_CURRENT 
CLUSTER BY (location_id, recorded_at);

-- Daily weather table: cluster by location and date
ALTER TABLE DE_TEST_DB.DE_TEST_SCHEMA.FACT_WEATHER_DAILY 
CLUSTER BY (location_id, date_local);