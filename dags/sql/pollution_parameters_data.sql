-- Pollution parameters reference data
-- Defines the key air pollutants and their characteristics

-- Clear existing data first
DELETE FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_POLLUTION_PARAMETERS;

-- Insert pollution parameter definitions
INSERT INTO DE_TEST_DB.DE_TEST_SCHEMA.DIM_POLLUTION_PARAMETERS 
(parameter_code, parameter_name, unit, description, source_type, health_effects, src_created_at, src_updated_at)
VALUES 
('PM25', 'Fine Particulate Matter (PM2.5)', 'μg/m³', 
 'Particles with diameter of 2.5 micrometers or smaller. Can penetrate deep into lungs and bloodstream.',
 'primary', 
 'Respiratory and cardiovascular problems, premature death, reduced lung function', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
 
('PM10', 'Particulate Matter (PM10)', 'μg/m³',
 'Particles with diameter of 10 micrometers or smaller. Includes dust, pollen, and mold.',
 'primary',
 'Respiratory irritation, aggravated asthma, reduced lung function', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
 
('NO2', 'Nitrogen Dioxide', 'μg/m³',
 'Reddish-brown gas formed from vehicle emissions and power plants.',
 'secondary',
 'Respiratory problems, increased susceptibility to infections, aggravated asthma', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
 
('SO2', 'Sulfur Dioxide', 'μg/m³',
 'Colorless gas with pungent odor from burning fossil fuels.',
 'primary',
 'Respiratory problems, aggravated asthma, cardiovascular effects', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
 
('CO', 'Carbon Monoxide', 'mg/m³',
 'Colorless, odorless gas from incomplete combustion of carbon-based fuels.',
 'primary',
 'Reduced oxygen delivery to organs, cardiovascular stress, impaired cognitive function', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),
 
('O3', 'Ground-level Ozone', 'μg/m³',
 'Secondary pollutant formed when NOx and VOCs react in sunlight.',
 'secondary',
 'Respiratory irritation, aggravated asthma, reduced lung function, chest pain', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());