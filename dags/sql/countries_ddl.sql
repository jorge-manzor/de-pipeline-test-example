-- London-Focused Countries Dimension Table DDL
-- Static reference data from REST Countries API
-- Focuses on UK and key European countries relevant to London analysis

CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.DIM_COUNTRIES (
    country_id INTEGER IDENTITY(1,1) PRIMARY KEY,
    
    -- Location linkage (for countries that have cities in our system)
    location_id INT NULL, -- Links to DIM_LOCATIONS when we have city data (e.g., London -> UK)
    
    -- Country Codes
    cca2 VARCHAR(2) NOT NULL,  -- ISO 3166-1 alpha-2 code
    cca3 VARCHAR(3) NOT NULL,  -- ISO 3166-1 alpha-3 code
    ccn3 VARCHAR(3),           -- ISO 3166-1 numeric code
    
    -- Names
    common_name VARCHAR(200) NOT NULL,
    official_name VARCHAR(500),
    native_names TEXT,  -- JSON of native names in different languages
    
    -- Geographic Information
    region VARCHAR(100),
    subregion VARCHAR(100),
    capital VARCHAR(200),  -- Main capital (first one if multiple)
    all_capitals TEXT,     -- JSON array of all capitals
    
    -- Demographics & Geography  
    population BIGINT,
    area DECIMAL(15,2),  -- in square kilometers
    
    -- Political Status
    is_independent BOOLEAN DEFAULT FALSE,
    is_un_member BOOLEAN DEFAULT FALSE,
    
    -- Economic
    currencies TEXT,  -- JSON of currencies {code: {name, symbol}}
    
    -- Cultural
    languages TEXT,   -- JSON of languages {code: name}
    
    -- Visual
    flag_png_url VARCHAR(500),
    flag_svg_url VARCHAR(500),
    flag_alt_description TEXT,
    
    -- Metadata
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    src_created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    src_updated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    
    -- Constraints
    UNIQUE(cca2),
    UNIQUE(cca3),
    FOREIGN KEY (location_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS(location_id)
);

-- Create view for easy access to London-relevant country data
CREATE OR REPLACE VIEW DE_TEST_DB.DE_TEST_SCHEMA.V_LONDON_COUNTRIES AS
SELECT 
    country_id,
    location_id,
    cca2,
    cca3,
    common_name,
    official_name,
    region,
    subregion,
    capital,
    population,
    area,
    is_independent,
    is_un_member,
    flag_png_url
FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_COUNTRIES;