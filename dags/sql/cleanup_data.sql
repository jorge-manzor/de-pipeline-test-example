-- Cleanup existing data to fix foreign key references after schema change
-- This script clears all fact tables and reinserts location data cleanly

-- Clear all fact tables first (to avoid foreign key constraint issues)
DELETE FROM DE_TEST_DB.DE_TEST_SCHEMA.FACT_WEATHER_CURRENT;
DELETE FROM DE_TEST_DB.DE_TEST_SCHEMA.FACT_WEATHER_FORECAST;  
DELETE FROM DE_TEST_DB.DE_TEST_SCHEMA.FACT_WEATHER_DAILY;

-- Clear and reset location data
DELETE FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS;

-- Insert London location data (will get next available location_id)
INSERT INTO DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS 
(location_name, city, country, latitude, longitude, elevation_m, timezone, timezone_abbreviation, src_created_at, src_updated_at)
VALUES 
('london_uk', 'London', 'United Kingdom', 51.5074, -0.1278, 11.0, 'Europe/London', 'GMT', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());

-- Verify the location was inserted 
SELECT location_id, location_name, city, country FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS;