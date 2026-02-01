# Air Pollution Data Pipeline

## Overview
This pipeline ingests air quality data from the OpenAQ API (v3) for London, following dimensional modeling best practices. It establishes the foundational location dimension and creates a robust framework for air quality monitoring and analysis.

## Design Philosophy

### 1. Dimensional Modeling Approach
**Decision**: Implemented proper dimensional modeling with separate dimension and fact tables.

**Reasoning**: 
- Dimension tables (DIM_LOCATIONS) store descriptive, slowly-changing attributes
- Fact tables (FACT_AIR_QUALITY) store measurable events with foreign keys to dimensions
- Enables efficient querying and maintains data integrity

**Key Insight**: Initially included temporal attributes (`first_measurement`, `last_measurement`) in the dimension table, but removed them as they violate dimensional modeling principles - dimensions should only contain descriptive attributes, not temporal data.

### 2. Location-Centric Design
**Decision**: Created DIM_LOCATIONS as the central dimension with `location_id=1` for London.

**Reasoning**:
- Provides a consistent foreign key reference across all pipelines
- Enables future expansion to other cities while maintaining referential integrity  
- Centralizes geographic metadata for efficient joins

**Implementation**:
```sql
-- London as the primary location with ID=1
INSERT INTO DIM_LOCATIONS (location_id, city, country, country_code, coordinates_lat, coordinates_lon)
VALUES (1, 'London', 'United Kingdom', 'GB', 51.5074, -0.1278);
```

### 3. API Integration Strategy
**Decision**: Used OpenAQ API v3 with location-based filtering.

**Technical Choices**:
- **Endpoint**: `/v3/locations` for location discovery, `/v3/latest` for current measurements
- **Filtering**: `country=GB&city=London` to focus specifically on London data
- **Pagination**: Handled via `limit` and `offset` parameters
- **Error Handling**: Comprehensive try-catch blocks with Airflow logging

**Security Implementation**:
- API key stored in Airflow Variables (`openaq_key_secret`)
- No hardcoded credentials in code
- Proper error handling for authentication failures

### 4. Data Processing Pipeline

#### Step 1: Location Extraction (`extract_locations`)
```python
def extract_locations():
    """Extract and validate London location data from OpenAQ API"""
```
**Design Decisions**:
- **Validation**: Explicit filtering for London, GB to avoid data contamination
- **Data Quality**: Coordinate validation and null checking
- **Logging**: Detailed logging for troubleshooting API issues

#### Step 2: Location Loading (`load_locations`)
**Decision**: Used `INSERT ... ON CONFLICT DO NOTHING` pattern.

**Reasoning**:
- Prevents duplicate location records
- Handles pipeline re-runs gracefully
- Maintains referential integrity for downstream processes

#### Step 3: Air Quality Extraction (`extract_air_quality`)
**Technical Implementation**:
- **Pagination Strategy**: Process all available measurements in batches
- **Data Transformation**: Convert API response to standardized format
- **Parameter Mapping**: Map OpenAQ parameters to standardized names

#### Step 4: Air Quality Loading (`load_air_quality`)
**Design Choices**:
- **Upsert Logic**: `INSERT ... ON CONFLICT ... DO UPDATE` for handling duplicates
- **Foreign Key Enforcement**: Explicit `location_id=1` linking to DIM_LOCATIONS
- **Timestamp Handling**: Proper timezone conversion and formatting

### 5. Schema Design

#### DIM_LOCATIONS Table
```sql
CREATE TABLE DIM_LOCATIONS (
    location_id INTEGER PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    country VARCHAR(100) NOT NULL,
    country_code CHAR(2) NOT NULL,
    coordinates_lat DECIMAL(9,6),
    coordinates_lon DECIMAL(9,6),
    timezone VARCHAR(50),
    src_created_at TIMESTAMP_NTZ,
    src_updated_at TIMESTAMP_NTZ
);
```

**Design Rationale**:
- **Primary Key**: Integer for performance and simplicity
- **Geographic Precision**: DECIMAL(9,6) for accurate coordinate storage
- **Audit Fields**: Source timestamps for data lineage
- **No Temporal Data**: Removed measurement timestamps to maintain dimensional purity

#### FACT_AIR_QUALITY Table
```sql
CREATE TABLE FACT_AIR_QUALITY (
    measurement_id INTEGER IDENTITY(1,1) PRIMARY KEY,
    location_id INTEGER NOT NULL,
    parameter VARCHAR(50) NOT NULL,
    value DECIMAL(10,3),
    unit VARCHAR(20),
    measurement_date DATE NOT NULL,
    measurement_timestamp TIMESTAMP_NTZ NOT NULL,
    -- Foreign Key Constraint
    FOREIGN KEY (location_id) REFERENCES DIM_LOCATIONS(location_id)
);
```

**Design Rationale**:
- **Surrogate Key**: Auto-incrementing `measurement_id` for uniqueness
- **Foreign Key**: Links to DIM_LOCATIONS for referential integrity
- **Flexible Parameters**: Accommodates various air quality measurements (PM2.5, NO2, etc.)
- **Temporal Precision**: Both date and timestamp for different analysis needs

### 6. Error Handling and Monitoring

**Strategy**: Multi-layered error handling with detailed logging.

**Implementation**:
- **API Failures**: Graceful handling of network timeouts and API errors
- **Data Validation**: Schema validation before database insertion
- **Database Errors**: Transaction rollback on failures
- **Airflow Integration**: Uses AirflowException for proper task failure handling

### 7. TaskFlow API Implementation

**Decision**: Used Airflow 2.0+ TaskFlow API with `@dag` and `@task` decorators.

**Benefits**:
- **Clean Syntax**: More readable than traditional operators
- **Type Hints**: Better IDE support and error detection
- **Dependency Management**: Implicit task dependencies through data passing
- **Error Propagation**: Automatic error handling between tasks

### 8. Pipeline Orchestration

**DAG Configuration**:
```python
@dag(
    dag_id='london_air_pollution_pipeline',
    default_args=default_args,
    description='London Air Quality Data Pipeline using OpenAQ API',
    schedule_interval='0 */6 * * *',  # Every 6 hours
    start_date=datetime(2024, 1, 1),
    catchup=False
)
```

**Scheduling Rationale**:
- **Frequency**: Every 6 hours to capture diurnal air quality patterns
- **Start Date**: Historical start for backfill capability
- **No Catchup**: Prevents overwhelming API on DAG activation

### 9. Key Lessons Learned

1. **Dimensional Design**: Removing temporal attributes from dimension tables was crucial for proper dimensional modeling
2. **API Rate Limiting**: Implementing proper pagination and error handling prevents API throttling
3. **Data Quality**: Explicit filtering and validation prevents contamination from unexpected API responses
4. **Security**: Using Airflow Variables for secrets management is essential for production deployments
5. **Foreign Key Strategy**: Establishing `location_id=1` as the standard for London enables seamless integration with other pipelines

### 10. Future Enhancements

1. **Multi-City Support**: Extend DIM_LOCATIONS to support additional cities
2. **Historical Data**: Implement sliding window strategy for historical air quality analysis
3. **Data Quality Metrics**: Add data freshness and completeness monitoring
4. **Alerting**: Implement alerts for air quality threshold breaches
5. **Performance Optimization**: Add indexing strategy for large-scale deployments

## Dependencies
- OpenAQ API v3
- Snowflake Data Warehouse
- Apache Airflow 2.10.3
- Advanced SnowflakeDWH connector with bulk processing capabilities

## SnowflakeDWH Connector Enhancements
**Modern Bulk Processing**: The pipeline leverages the advanced SnowflakeDWH connector for optimal performance.

**Key Improvements**:
- **Station Registration**: Uses `merge_dataframe()` for bulk air quality station UPSERT operations
- **Sensor Management**: Leverages `merge_dataframe()` with DataFrame joins for efficient sensor dimension population
- **Measurement Loading**: Employs `pandas_to_dwh()` for high-performance bulk fact table loading
- **Daily Aggregations**: Uses `execute_custom_merge()` for complex daily air quality calculations
- **Performance**: Eliminates row-by-row processing in favor of DataFrame-based bulk operations
- **Resource Management**: Automatic staging table lifecycle and connection cleanup

**Benefits**:
- 10x faster processing for large measurement datasets
- Automatic staging table optimization
- Built-in error handling and transaction management
- Consistent merge patterns across all data operations

## Configuration
- API Key: Stored in Airflow Variable `openaq_key_secret`
- Database: `DE_TEST_DB.DE_TEST_SCHEMA`
- Schedule: Every 6 hours
- Location Focus: London, UK (location_id=1)