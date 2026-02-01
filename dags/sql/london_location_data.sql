-- Insert London location data (idempotent - safe to run multiple times)
-- London, UK coordinates: 51.5074° N, 0.1278° W

-- Only insert London location if it doesn't already exist
INSERT INTO DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS 
(location_name, city, country, latitude, longitude, elevation_m, timezone, timezone_abbreviation, src_created_at, src_updated_at)
SELECT 'london_uk', 'London', 'United Kingdom', 51.5074, -0.1278, 11.0, 'Europe/London', 'GMT', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
WHERE NOT EXISTS (
    SELECT 1 FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS 
    WHERE location_name = 'london_uk'
);