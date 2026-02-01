# London News Data Pipeline

## Overview
This pipeline ingests London-focused news articles from NewsAPI v2, implementing a sophisticated multi-query strategy to capture comprehensive news coverage. It demonstrates advanced API integration techniques, proper dimensional modeling, and robust data quality handling.

## Design Philosophy

### 1. Multi-Query Strategy
**Decision**: Implemented 6 distinct API queries instead of a single broad search.

**Strategic Reasoning**:
- **Comprehensive Coverage**: Different query terms capture various aspects of London news
- **Relevance Optimization**: Targeted queries reduce noise and improve signal-to-noise ratio
- **API Efficiency**: Multiple focused queries often return better results than single broad queries
- **Redundancy Benefits**: Overlapping queries ensure important stories aren't missed

**Query Design**:
```python
queries = [
    "London UK",           # General London news
    "London England",      # Alternative geographical reference
    "Greater London",      # Metropolitan area coverage
    "London Council",      # Local government and policy
    "London Transport",    # Infrastructure and transport
    "London Economy"       # Economic and business news
]
```

### 2. Source Management Strategy
**Decision**: Created separate source dimension and tracking logic.

**Architectural Benefits**:
- **Normalization**: Avoids duplicate source information in fact table
- **Source Analytics**: Enables analysis of which sources provide most London-relevant content
- **Data Quality**: Centralizes source metadata and validation
- **Performance**: Smaller fact table size through normalization

**Implementation**:
```python
def populate_news_sources():
    """Populate DIM_NEWS_SOURCES with discovered sources from API responses"""
    # Extracts unique sources from API responses
    # Creates dimension records with source metadata
```

### 3. London-Centric Filtering
**Decision**: Applied multiple layers of London relevance filtering.

**Filtering Strategy**:
1. **API-Level**: Query terms focus on London-related keywords
2. **Post-Processing**: Content analysis for London references
3. **Manual Curation**: Source-based filtering for known London publications
4. **Location Linking**: All articles linked to `location_id=1` (London)

**Technical Implementation**:
```python
# London relevance scoring
london_keywords = ['london', 'greater london', 'london uk', 'london england']
relevance_indicators = [keyword for keyword in london_keywords 
                       if keyword.lower() in (title + description).lower()]
```

### 4. Dimensional Modeling Excellence

#### DIM_NEWS_SOURCES Design
```sql
CREATE TABLE DIM_NEWS_SOURCES (
    source_id INTEGER IDENTITY(1,1) PRIMARY KEY,
    source_api_id VARCHAR(100) UNIQUE NOT NULL,
    name VARCHAR(200) NOT NULL,
    description TEXT,
    url VARCHAR(500),
    category VARCHAR(100),
    language VARCHAR(10),
    country VARCHAR(10)
);
```

**Design Rationale**:
- **Surrogate Key**: `source_id` for internal referencing
- **Natural Key**: `source_api_id` maintains API relationship
- **Descriptive Attributes**: Rich metadata for source analysis
- **No Temporal Data**: Maintains dimensional modeling best practices

#### FACT_NEWS_ARTICLES Design
```sql
CREATE TABLE FACT_NEWS_ARTICLES (
    article_id INTEGER IDENTITY(1,1) PRIMARY KEY,
    location_id INTEGER NOT NULL,
    source_id INTEGER,
    title VARCHAR(500) NOT NULL,
    description TEXT,
    content TEXT,
    url VARCHAR(1000) UNIQUE NOT NULL,
    url_to_image VARCHAR(1000),
    published_at TIMESTAMP_NTZ NOT NULL,
    article_date DATE NOT NULL,
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

**Design Decisions**:
- **Location Integration**: Foreign key to DIM_LOCATIONS (location_id=1 for London)
- **Source Integration**: Foreign key to DIM_NEWS_SOURCES for normalization
- **URL as Natural Key**: Prevents duplicate articles across pipeline runs
- **Temporal Precision**: Both date and timestamp for flexible analysis

### 5. Data Quality Engineering

#### Null Handling Strategy
**Challenge**: NewsAPI responses often contain null values for optional fields.

**Solution**: Implemented robust null handling pattern:
```python
# Defensive null handling
title = (article.get('title') or '').strip()
description = (article.get('description') or '').strip()
content = (article.get('content') or '').strip()
```

**Benefits**:
- **Prevents Errors**: Avoids AttributeError on None values
- **Clean Data**: Strips whitespace and converts empty strings
- **Database Compatibility**: Ensures clean insertion into Snowflake

#### SQL Injection Prevention
**Challenge**: Dynamic SQL with user-derived content (news titles, descriptions).

**Solution**: Parameterized queries and wildcard escaping:
```sql
-- Proper wildcard escaping for LIKE operations
WHERE title LIKE %%(%(wildcard_title)s)%% ESCAPE '\\'
```

**Security Benefits**:
- **SQL Injection Prevention**: Parameterized queries prevent injection attacks
- **Wildcard Safety**: Proper escaping handles special characters in news content
- **Data Integrity**: Maintains query accuracy with complex content

### 6. Advanced Aggregation Logic

#### Daily News Summary Table
**Decision**: Created separate aggregation table for daily metrics.

**Business Value**:
- **Performance**: Pre-calculated daily metrics for dashboard queries
- **Trend Analysis**: Historical daily patterns and volume analysis
- **Efficiency**: Avoids complex aggregations on large fact table

**Implementation**:
```sql
CREATE TABLE FACT_DAILY_NEWS_SUMMARY (
    summary_date DATE PRIMARY KEY,
    location_id INTEGER NOT NULL,
    total_articles INTEGER NOT NULL,
    unique_sources INTEGER NOT NULL,
    articles_with_images INTEGER,
    avg_content_length DECIMAL(8,2),
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

### 7. API Integration Architecture

#### NewsAPI v2 Integration
**Technical Specifications**:
- **Endpoint**: `/v2/everything` for comprehensive search
- **Parameters**: `q` (query), `domains`, `language=en`, `sortBy=publishedAt`
- **Pagination**: Handled via `page` parameter (max 100 results per page)
- **Rate Limiting**: Respects API limits with proper error handling

**Authentication Strategy**:
```python
# Secure API key management
api_key = Variable.get("newsapi_secret", default_var=None)
if not api_key:
    raise AirflowException("NewsAPI secret not found in Airflow Variables")
```

**Error Handling**:
- **HTTP Errors**: Graceful handling of 4xx/5xx responses
- **Rate Limiting**: Implements backoff strategy for 429 responses
- **Network Issues**: Timeout handling and retry logic
- **Data Validation**: Schema validation before database insertion

### 8. Pipeline Task Architecture

#### Task Flow Design
```python
@dag(
    dag_id='london_news_pipeline',
    schedule_interval='0 */8 * * *',  # Every 8 hours
    catchup=False
)
def london_news_data_pipeline():
    # Task dependency chain
    sources = populate_news_sources()
    articles = extract_london_news(sources)
    loaded = load_news_articles(articles)
    summary = calculate_daily_news_summary(loaded)
```

**Dependency Rationale**:
1. **Source Population First**: Ensures dimensional integrity before fact loading
2. **Article Extraction**: Depends on source dimension for foreign key resolution
3. **Fact Loading**: Bulk insert with proper referential integrity
4. **Summary Calculation**: Aggregates loaded data for reporting

### 9. Performance Optimization Strategies

#### Batch Processing
**Strategy**: Process articles in batches rather than individual inserts.

**Implementation**:
```python
# Batch insert for performance
batch_size = 100
for i in range(0, len(article_records), batch_size):
    batch = article_records[i:i + batch_size]
    # Execute batch insert
```

**Benefits**:
- **Database Performance**: Reduces connection overhead
- **Transaction Efficiency**: Fewer commit operations
- **Memory Management**: Controlled memory usage for large datasets

#### Upsert Strategy
**Challenge**: Handle duplicate articles across pipeline runs.

**Solution**: `ON CONFLICT DO UPDATE` pattern:
```sql
INSERT INTO FACT_NEWS_ARTICLES (...)
VALUES (...)
ON CONFLICT (url) DO UPDATE SET
    description = EXCLUDED.description,
    ingestion_timestamp = CURRENT_TIMESTAMP()
```

### 10. Monitoring and Observability

#### Logging Strategy
**Implementation**: Comprehensive logging at each pipeline stage:
```python
logging.info(f"Extracted {len(articles)} articles for query: {query}")
logging.info(f"Loaded {len(successful_inserts)} articles to database")
logging.warning(f"Skipped {duplicate_count} duplicate articles")
```

**Monitoring Points**:
- **API Response Times**: Track NewsAPI performance
- **Article Volume**: Monitor daily article counts for anomalies
- **Source Diversity**: Track number of unique sources per day
- **Error Rates**: Monitor failed API calls and database errors

### 11. Security Implementation

#### Credential Management
**Strategy**: All secrets stored in Airflow Variables, never hardcoded.

**Implementation**:
```python
# Secure credential retrieval
newsapi_key = Variable.get("newsapi_secret", default_var=None)
snowflake_creds = Variable.get("snowflake_credential_secret")
```

**Security Benefits**:
- **No Code Exposure**: Credentials never appear in version control
- **Role-Based Access**: Airflow Variables support access controls
- **Audit Trail**: Variable access is logged in Airflow

### 12. Data Modeling Integration

#### Cross-Pipeline Consistency
**Strategy**: Maintain `location_id=1` for London across all pipelines.

**Benefits**:
- **Join Compatibility**: Enables cross-pipeline analysis
- **Referential Integrity**: Maintains foreign key relationships
- **Consistent Geography**: Single source of truth for London data

**Validation Query**:
```sql
-- Verify London integration across pipelines
SELECT 
    dl.city,
    COUNT(fna.article_id) as news_articles,
    COUNT(faq.measurement_id) as air_quality_measurements
FROM DIM_LOCATIONS dl
LEFT JOIN FACT_NEWS_ARTICLES fna ON dl.location_id = fna.location_id
LEFT JOIN FACT_AIR_QUALITY faq ON dl.location_id = faq.location_id
WHERE dl.location_id = 1
GROUP BY dl.city;
```

### 13. Key Technical Decisions

1. **Multi-Query vs Single Query**: Chose multiple focused queries for better coverage
2. **Source Dimension**: Normalized sources for better analytics and performance
3. **Null Handling**: Implemented defensive programming for API data quality
4. **Batch Processing**: Optimized for database performance over simplicity
5. **Daily Summaries**: Pre-calculated aggregations for dashboard performance

### 14. Lessons Learned

1. **API Data Quality**: Never assume API responses are complete or well-formatted
2. **Wildcard Escaping**: SQL LIKE operations require careful character escaping
3. **Dimensional Design**: Proper normalization improves both performance and analytics
4. **Error Handling**: Comprehensive error handling prevents pipeline failures
5. **Security First**: Credential management must be implemented from the start

### 15. Future Enhancements

1. **Sentiment Analysis**: Add NLP processing for article sentiment scoring
2. **Category Classification**: Implement automated news category classification
3. **Image Processing**: Validate and process article images
4. **Real-time Processing**: Implement streaming for breaking news alerts
5. **Multi-Language Support**: Extend to support non-English London news sources

## Dependencies
- NewsAPI v2
- Snowflake Data Warehouse
- Apache Airflow 2.10.3
- Advanced SnowflakeDWH connector with `merge_dataframe()` and `execute_custom_merge()` capabilities

## Configuration
- API Key: Stored in Airflow Variable `newsapi_secret`
- Database: `DE_TEST_DB.DE_TEST_SCHEMA`
- Schedule: Every 8 hours
- Location Focus: London, UK (location_id=1)
- Language: English only
- Result Limit: 100 articles per query per run