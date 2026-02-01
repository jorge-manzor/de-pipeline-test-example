-- Weather codes reference data (WMO standard)
-- Insert weather code definitions

-- Clear existing weather codes first
DELETE FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_WEATHER_CODES;

-- Insert all weather codes
INSERT INTO DE_TEST_DB.DE_TEST_SCHEMA.DIM_WEATHER_CODES 
(weather_code, description, category, severity, src_created_at, src_updated_at)
VALUES 
(0, 'Clear sky', 'Clear', 'None', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(1, 'Mainly clear', 'Clear', 'Light', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(2, 'Partly cloudy', 'Cloudy', 'Light', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(3, 'Overcast', 'Cloudy', 'Moderate', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(45, 'Fog', 'Fog', 'Moderate', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(48, 'Depositing rime fog', 'Fog', 'Moderate', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(51, 'Drizzle: Light intensity', 'Drizzle', 'Light', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(53, 'Drizzle: Moderate intensity', 'Drizzle', 'Moderate', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(55, 'Drizzle: Dense intensity', 'Drizzle', 'Heavy', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(56, 'Freezing Drizzle: Light intensity', 'Freezing Drizzle', 'Light', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(57, 'Freezing Drizzle: Dense intensity', 'Freezing Drizzle', 'Heavy', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(61, 'Rain: Slight intensity', 'Rain', 'Light', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(63, 'Rain: Moderate intensity', 'Rain', 'Moderate', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(65, 'Rain: Heavy intensity', 'Rain', 'Heavy', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(66, 'Freezing Rain: Light intensity', 'Freezing Rain', 'Light', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(67, 'Freezing Rain: Heavy intensity', 'Freezing Rain', 'Heavy', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(71, 'Snow fall: Slight intensity', 'Snow', 'Light', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(73, 'Snow fall: Moderate intensity', 'Snow', 'Moderate', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(75, 'Snow fall: Heavy intensity', 'Snow', 'Heavy', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(77, 'Snow grains', 'Snow', 'Light', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(80, 'Rain showers: Slight', 'Showers', 'Light', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(81, 'Rain showers: Moderate', 'Showers', 'Moderate', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(82, 'Rain showers: Violent', 'Showers', 'Heavy', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(85, 'Snow showers: Slight', 'Snow Showers', 'Light', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(86, 'Snow showers: Heavy', 'Snow Showers', 'Heavy', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(95, 'Thunderstorm: Slight or moderate', 'Thunderstorm', 'Moderate', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(96, 'Thunderstorm with slight hail', 'Thunderstorm', 'Heavy', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
(99, 'Thunderstorm with heavy hail', 'Thunderstorm', 'Severe', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());