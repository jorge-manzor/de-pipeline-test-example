-- Air Quality Index (AQI) levels reference data
-- Based on US EPA Air Quality Index standards

-- Only insert AQI levels if they don't already exist (idempotent)
INSERT INTO DE_TEST_DB.DE_TEST_SCHEMA.DIM_AQI_LEVELS 
(aqi_level, min_aqi, max_aqi, health_concern, color_code, description, sensitive_groups, src_created_at, src_updated_at)
SELECT 'Good', 0, 50, 'Good', '#00E400', 'Air quality is satisfactory, and air pollution poses little or no risk.', NULL, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
WHERE NOT EXISTS (SELECT 1 FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_AQI_LEVELS WHERE aqi_level = 'Good')

UNION ALL

SELECT 'Moderate', 51, 100, 'Moderate', '#FFFF00', 'Air quality is acceptable. However, there may be a risk for some people.', 'Unusually sensitive people should consider limiting prolonged outdoor exertion.', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
WHERE NOT EXISTS (SELECT 1 FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_AQI_LEVELS WHERE aqi_level = 'Moderate')

UNION ALL

SELECT 'Unhealthy for Sensitive Groups', 101, 150, 'Unhealthy for Sensitive Groups', '#FF7E00', 'Members of sensitive groups may experience health effects.', 'Sensitive groups should limit prolonged outdoor exertion.', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
WHERE NOT EXISTS (SELECT 1 FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_AQI_LEVELS WHERE aqi_level = 'Unhealthy for Sensitive Groups')

UNION ALL

SELECT 'Unhealthy', 151, 200, 'Unhealthy', '#FF0000', 'Some members of the general public may experience health effects.', 'Everyone should limit prolonged outdoor exertion.', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
WHERE NOT EXISTS (SELECT 1 FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_AQI_LEVELS WHERE aqi_level = 'Unhealthy')

UNION ALL

SELECT 'Very Unhealthy', 201, 300, 'Very Unhealthy', '#8F3F97', 'Health alert: The risk of health effects is increased for everyone.', 'Everyone should limit outdoor exertion.', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
WHERE NOT EXISTS (SELECT 1 FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_AQI_LEVELS WHERE aqi_level = 'Very Unhealthy')

UNION ALL

SELECT 'Hazardous', 301, 500, 'Hazardous', '#7E0023', 'Health warning of emergency conditions: everyone is more likely to be affected.', 'Everyone should avoid outdoor exertion.', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
WHERE NOT EXISTS (SELECT 1 FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_AQI_LEVELS WHERE aqi_level = 'Hazardous');