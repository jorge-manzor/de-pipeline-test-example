-- News Data Tables for London News Integration
-- These tables store news articles related to London to complement air quality data

-- News Sources dimension table
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.DIM_NEWS_SOURCES (
    source_id INT IDENTITY(1,1) PRIMARY KEY,
    source_external_id VARCHAR(100) UNIQUE NOT NULL,
    source_name VARCHAR(200) NOT NULL,
    source_description TEXT,
    source_url VARCHAR(500),
    source_category VARCHAR(50),
    source_language VARCHAR(10) DEFAULT 'en',
    source_country VARCHAR(10) DEFAULT 'gb',
    
    -- Metadata
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ
);

-- News Articles fact table
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.FACT_NEWS_ARTICLES (
    article_id INT IDENTITY(1,1) PRIMARY KEY,
    location_id INT NOT NULL, -- Link to London location
    source_id INT, -- Link to news source dimension
    
    -- Article identifiers
    article_url VARCHAR(1000) UNIQUE NOT NULL,
    article_url_hash VARCHAR(64), -- Hash of URL for uniqueness
    
    -- Article content
    headline VARCHAR(1000) NOT NULL,
    description TEXT,
    article_content TEXT,
    author VARCHAR(500),
    
    -- Timestamps
    published_at TIMESTAMP_NTZ NOT NULL,
    published_at_local TIMESTAMP_NTZ,
    
    -- Article metadata
    url_to_image VARCHAR(1000),
    sentiment_score DECIMAL(3,2), -- -1.0 to 1.0 (future enhancement)
    relevance_score DECIMAL(3,2), -- 0.0 to 1.0 (future enhancement)
    word_count INT,
    
    -- Categories/Tags (future enhancement)
    category VARCHAR(100),
    tags VARCHAR(1000), -- Comma-separated tags
    
    -- Pipeline metadata
    ingestion_run_id VARCHAR(100),
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    query_used VARCHAR(200), -- What query was used to find this article
    data_source VARCHAR(50) DEFAULT 'NewsAPI',
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ,
    
    FOREIGN KEY (location_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS(location_id),
    FOREIGN KEY (source_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_NEWS_SOURCES(source_id)
);

-- Daily News Summary aggregation table
CREATE TABLE IF NOT EXISTS DE_TEST_DB.DE_TEST_SCHEMA.FACT_NEWS_DAILY_SUMMARY (
    daily_news_id INT IDENTITY(1,1) PRIMARY KEY,
    location_id INT NOT NULL,
    summary_date DATE NOT NULL,
    
    -- Article counts by source
    total_articles INT DEFAULT 0,
    bbc_articles INT DEFAULT 0,
    guardian_articles INT DEFAULT 0,
    independent_articles INT DEFAULT 0,
    standard_articles INT DEFAULT 0,
    other_articles INT DEFAULT 0,
    
    -- Content analysis
    avg_word_count DECIMAL(8,2),
    total_word_count INT,
    unique_sources INT DEFAULT 0,
    unique_authors INT DEFAULT 0,
    
    -- Sentiment analysis (future enhancement)
    avg_sentiment_score DECIMAL(3,2),
    positive_articles INT DEFAULT 0,
    negative_articles INT DEFAULT 0,
    neutral_articles INT DEFAULT 0,
    
    -- Top categories/topics (future enhancement)
    top_category VARCHAR(100),
    environmental_articles INT DEFAULT 0, -- Air quality, pollution related
    transport_articles INT DEFAULT 0,
    health_articles INT DEFAULT 0,
    
    -- Metadata
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ,
    
    FOREIGN KEY (location_id) REFERENCES DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS(location_id),
    
    -- Ensure unique daily summary per location
    UNIQUE (location_id, summary_date)
);

-- Comments for documentation
COMMENT ON TABLE DE_TEST_DB.DE_TEST_SCHEMA.DIM_NEWS_SOURCES IS 'Dimension table storing news source information (BBC, Guardian, etc.)';
COMMENT ON TABLE DE_TEST_DB.DE_TEST_SCHEMA.FACT_NEWS_ARTICLES IS 'Fact table storing individual news articles related to London';
COMMENT ON TABLE DE_TEST_DB.DE_TEST_SCHEMA.FACT_NEWS_DAILY_SUMMARY IS 'Daily aggregation of news article statistics and analysis';