# Weather Data Pipeline

## Overview
This pipeline provides comprehensive weather data ingestion for London using the Open-Meteo API, delivering current conditions, hourly forecasts, and daily weather summaries. It demonstrates sophisticated API integration, comprehensive weather parameter processing, and robust forecast data management while maintaining consistency with the London-focused data ecosystem.

## Design Philosophy

### 1. Comprehensive Weather Coverage Strategy
**Decision**: Implement three distinct weather data streams: current conditions, hourly forecasts, and daily aggregates.

**Strategic Rationale**:
- **Real-Time Monitoring**: Current conditions provide immediate weather status
- **Short-Term Planning**: Hourly forecasts enable detailed short-term analysis
- **Long-Term Trends**: Daily aggregates support historical trend analysis
- **Multiple Use Cases**: Different data granularities serve various analytical needs
- **Forecast Validation**: Historical comparison between forecasts and actual conditions

**Data Stream Architecture**:
```python
# Three complementary weather data streams
FACT_WEATHER_CURRENT   # Latest conditions (replaced on each run)
FACT_WEATHER_FORECAST  # Hourly predictions (120 hours ahead)
FACT_WEATHER_DAILY     # Daily summaries (16 days ahead)
```

### 2. Open-Meteo API Integration Excellence
**Decision**: Use Open-Meteo API as the primary weather data source.

**API Selection Rationale**:
- **No API Key Required**: Eliminates authentication complexity and cost barriers
- **Comprehensive Parameters**: 25+ weather parameters including specialized metrics
- **European Focus**: Excellent coverage for London with European weather models
- **High Reliability**: Professional-grade weather service with robust uptime
- **Forecast Depth**: Up to 16-day daily forecasts and 5-day hourly forecasts
- **Research-Grade Data**: Based on global weather models (GFS, ECMWF, etc.)

**Technical Integration**:
```python
# Sophisticated API parameter management
current_params = [
    'temperature_2m', 'relative_humidity_2m', 'apparent_temperature',
    'precipitation', 'weather_code', 'wind_speed_10m', 'surface_pressure'
]

hourly_params = [
    'temperature_2m', 'precipitation_probability', 'cloud_cover',
    'wind_speed_10m', 'pressure_msl', 'is_day'
]

daily_params = [
    'temperature_2m_max', 'temperature_2m_min', 'precipitation_sum',
    'sunrise', 'sunset', 'uv_index_max', 'wind_gusts_10m_max'
]
```

### 3. Advanced Weather Data Modeling

#### FACT_WEATHER_CURRENT Design
```sql
CREATE TABLE FACT_WEATHER_CURRENT (
    weather_current_id INTEGER IDENTITY(1,1) PRIMARY KEY,
    location_id INTEGER NOT NULL,
    recorded_at TIMESTAMP_NTZ NOT NULL,
    
    -- Temperature Metrics
    temperature_c DECIMAL(5,2),
    apparent_temperature_c DECIMAL(5,2),
    
    -- Atmospheric Conditions
    relative_humidity_pct DECIMAL(5,2),
    surface_pressure_hpa DECIMAL(7,2),
    cloud_cover_pct DECIMAL(5,2),
    
    -- Precipitation
    precipitation_mm DECIMAL(7,2),
    rain_mm DECIMAL(7,2),
    snowfall_cm DECIMAL(7,2),
    
    -- Wind Conditions
    wind_speed_kmh DECIMAL(6,2),
    wind_direction_deg DECIMAL(6,2),
    wind_gusts_kmh DECIMAL(6,2),
    
    -- Environmental Indicators
    weather_code INTEGER,
    is_day BOOLEAN,
    
    -- Audit Trail
    ingestion_run_id VARCHAR(255),
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

**Design Rationale**:
- **Current State Pattern**: Replaces previous record rather than accumulating historical data
- **Comprehensive Metrics**: 13 core weather parameters for complete situational awareness
- **Precision Balance**: DECIMAL types provide accuracy without excessive storage overhead
- **Location Integration**: Foreign key to DIM_LOCATIONS maintains consistency with other pipelines

#### FACT_WEATHER_FORECAST Design
```sql
CREATE TABLE FACT_WEATHER_FORECAST (
    weather_forecast_id INTEGER IDENTITY(1,1) PRIMARY KEY,
    location_id INTEGER NOT NULL,
    
    -- Forecast Metadata
    forecast_hash VARCHAR(64) UNIQUE NOT NULL,
    forecast_created_at TIMESTAMP_NTZ NOT NULL,
    forecast_valid_time TIMESTAMP_NTZ NOT NULL,
    forecast_lead_hours INTEGER NOT NULL,
    forecast_type VARCHAR(20) NOT NULL,
    
    -- Weather Parameters (similar to current)
    temperature_c DECIMAL(5,2),
    precipitation_probability_pct DECIMAL(5,2),
    -- ... additional parameters
    
    -- Audit and Lineage
    ingestion_run_id VARCHAR(255),
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

**Advanced Features**:
- **Forecast Hash**: Unique identifier prevents duplicate forecasts across runs
- **Lead Time Tracking**: Enables forecast accuracy analysis over time
- **Forecast Type**: Distinguishes between different forecast horizons
- **Temporal Precision**: Both creation and valid times for complete forecast lineage

#### FACT_WEATHER_DAILY Design
```sql
CREATE TABLE FACT_WEATHER_DAILY (
    weather_daily_id INTEGER IDENTITY(1,1) PRIMARY KEY,
    location_id INTEGER NOT NULL,
    date_local DATE NOT NULL,
    
    -- Temperature Ranges and Means
    temp_max_c DECIMAL(5,2),
    temp_min_c DECIMAL(5,2),
    temp_mean_c DECIMAL(5,2),
    
    -- Precipitation Totals
    precipitation_sum_mm DECIMAL(7,2),
    precipitation_hours DECIMAL(4,1),
    precipitation_probability_max_pct DECIMAL(5,2),
    
    -- Solar and Daylight Data
    sunrise_time TIME,
    sunset_time TIME,
    sunshine_duration_sec INTEGER,
    daylight_duration_sec INTEGER,
    uv_index_max DECIMAL(4,2),
    
    -- Advanced Agricultural/Environmental Metrics
    et0_fao_evapotranspiration_mm DECIMAL(6,2),
    shortwave_radiation_sum_mj_m2 DECIMAL(8,2)
);
```

**Sophisticated Metrics**:
- **Agricultural Data**: Evapotranspiration and radiation for environmental analysis
- **Solar Calculations**: Precise sunrise/sunset times and daylight duration
- **Statistical Aggregates**: Min/max/mean temperatures for trend analysis
- **Probability Metrics**: Precipitation probability for risk assessment

### 4. Data Processing Architecture

#### Current Weather Processing (`extract_current_weather`)
**Strategy**: Real-time snapshot replacement approach.

**Implementation Highlights**:
```python
def extract_current_weather(**context):
    """Extract current weather with comprehensive parameter coverage"""
    current_params = [
        'temperature_2m', 'relative_humidity_2m', 'apparent_temperature',
        'is_day', 'precipitation', 'rain', 'snowfall', 'weather_code',
        'cloud_cover', 'surface_pressure', 'wind_speed_10m', 
        'wind_direction_10m', 'wind_gusts_10m'
    ]
    
    # API call with London coordinates
    api_response = call_open_meteo_api({
        'current': ','.join(current_params),
        'temperature_unit': 'celsius',
        'wind_speed_unit': 'kmh'
    })
```

**Data Transformation**:
- **Unit Standardization**: Celsius for temperature, km/h for wind, mm for precipitation
- **Boolean Normalization**: Day/night indicator converted to proper boolean
- **Null Handling**: Defensive programming for optional API parameters

#### Forecast Processing (`extract_hourly_forecasts`)
**Strategy**: Comprehensive forecast capture with hash-based deduplication.

**Technical Implementation**:
```python
def generate_forecast_hash(forecast_data, valid_time):
    """Generate unique hash for forecast deduplication"""
    hash_input = f"{forecast_data['created_at']}_{valid_time}_{forecast_data.get('temperature_c')}_{forecast_data.get('precipitation_mm')}"
    return hashlib.md5(hash_input.encode()).hexdigest()
```

**Benefits**:
- **Duplicate Prevention**: Hash-based approach prevents forecast data duplication
- **Forecast Evolution Tracking**: Multiple forecasts for same time can be compared
- **Data Quality**: Consistent forecast validation across pipeline runs

#### Daily Aggregates Processing (`extract_daily_forecasts`)
**Strategy**: Comprehensive daily summaries with specialized environmental metrics.

**Advanced Processing**:
```python
# Sophisticated time parsing for solar data
sunrise_dt = datetime.fromisoformat(sunrise_iso.replace('Z', '+00:00'))
sunrise_time = sunrise_dt.strftime('%H:%M:%S')

# Environmental agriculture metrics
et0_fao_evapotranspiration_mm = daily_data.get('et0_fao_evapotranspiration')
shortwave_radiation_sum_mj_m2 = daily_data.get('shortwave_radiation_sum')
```

### 5. Robust API Integration Framework

#### Connection Management with Retry Logic
**Strategy**: Production-grade API client with comprehensive error handling.

**Implementation**:
```python
def call_open_meteo_api(params: Dict[str, Any]) -> Dict[str, Any]:
    """Professional-grade API client with retry strategy"""
    
    # Configure retry strategy
    retry_strategy = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"]
    )
    
    # Enhanced session configuration
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    
    response = session.get(
        OPEN_METEO_BASE_URL,
        params=params,
        timeout=60,
        headers={'User-Agent': 'Weather-Pipeline/1.0'},
        verify=True
    )
```

**Error Handling Categories**:
- **SSL/TLS Issues**: Docker network connectivity problems
- **Connection Errors**: Internet connectivity validation
- **Timeout Management**: API response time monitoring
- **Rate Limiting**: 429 status code handling with backoff
- **Data Validation**: API response completeness checks

#### API Response Validation
**Strategy**: Multi-layer validation ensuring data quality.

**Validation Logic**:
```python
# Validate API response structure
if 'error' in data and data['error']:
    raise AirflowException(f"API returned error: {data.get('reason')}")

# Check required fields presence
required_fields = ['latitude', 'longitude', 'timezone']
missing_fields = [field for field in required_fields if field not in data]
if missing_fields:
    raise AirflowException(f"Missing required fields: {missing_fields}")
```

### 6. Database Integration Patterns

#### MERGE-Based Upsert Strategy
**Decision**: Use Snowflake MERGE statements for sophisticated data handling.

**Current Weather Pattern**:
```sql
MERGE INTO FACT_WEATHER_CURRENT AS target
USING (
    SELECT loc.location_id, %(recorded_at)s AS recorded_at, ...
    FROM DIM_LOCATIONS loc
    WHERE loc.location_name = %(location_name)s
) AS source
ON target.location_id = source.location_id
WHEN MATCHED THEN UPDATE SET ...
WHEN NOT MATCHED THEN INSERT ...
```

**Benefits**:
- **Current State Management**: Latest conditions replace previous records
- **Foreign Key Resolution**: Dynamic location_id lookup during insert
- **Transaction Safety**: Atomic upsert operations prevent partial updates

#### Forecast Deduplication Strategy
**Challenge**: Prevent duplicate forecast entries across pipeline runs.

**Solution**: Hash-based uniqueness with forecast metadata:
```sql
ON target.forecast_hash = source.forecast_hash
WHEN NOT MATCHED THEN INSERT (...)
```

**Advantages**:
- **Duplicate Prevention**: Hash uniqueness prevents forecast data duplication
- **Forecast Tracking**: Enables analysis of forecast accuracy over time
- **Storage Efficiency**: Avoids accumulation of identical forecast records

### 7. Task Group Architecture

#### Modular Pipeline Design
**Strategy**: Organized task groups for logical separation and parallel execution.

**Task Organization**:
```python
# Sequential foundation setup
ddl_setup = create_tables()
ref_data = populate_reference_data()

# Parallel weather data processing
with TaskGroup("current_weather_pipeline") as current_weather_group:
    extract_current = extract_current_weather()
    load_current = load_current_weather(extract_current)

with TaskGroup("forecast_pipeline") as forecast_group:
    extract_hourly = extract_hourly_forecasts()
    load_hourly = load_hourly_forecast(extract_hourly)
    extract_daily = extract_daily_forecasts()
    load_daily = load_daily_forecast(extract_daily)
```

**Orchestration Benefits**:
- **Visual Organization**: Clear separation of weather data streams in Airflow UI
- **Parallel Processing**: Current and forecast data processed simultaneously
- **Dependency Management**: Foundation tasks complete before data processing
- **Error Isolation**: Failures in one group don't affect others

### 8. Reference Data Management

#### Weather Codes Integration
**Strategy**: Normalize WMO weather codes through reference data.

**Implementation**:
```sql
-- Weather codes populated from weather_codes_data.sql
INSERT INTO DIM_WEATHER_CODES (code, description, icon_day, icon_night)
VALUES 
    (0, 'Clear sky', 'clear-day', 'clear-night'),
    (1, 'Mainly clear', 'partly-cloudy-day', 'partly-cloudy-night'),
    (2, 'Partly cloudy', 'partly-cloudy-day', 'partly-cloudy-night'),
    -- ... complete WMO code set
```

**Benefits**:
- **Human-Readable Weather**: Numeric codes converted to descriptive text
- **UI Integration**: Icon codes support weather visualization applications
- **International Standards**: WMO weather codes ensure global compatibility

#### Location Integration Strategy
**Decision**: Leverage existing DIM_LOCATIONS table for geographic consistency.

**Integration Pattern**:
```python
LONDON_COORDS = {
    'latitude': 51.5074,
    'longitude': -0.1278,
    'location_id': 'london_uk'
}

# All weather data linked to location_id=1 (London)
WHERE loc.location_name = %(location_name)s
```

### 9. Performance Optimization Strategies

#### Batch Processing for Forecasts
**Strategy**: Process multiple forecast hours/days in optimized batches.

**Implementation**:
```python
# Hourly forecasts: 120 hours (5 days) in single API call
params = {
    'hourly': ','.join(hourly_params),
    'forecast_hours': 120
}

# Daily forecasts: 16 days in single API call
params = {
    'daily': ','.join(daily_params),
    'forecast_days': 16
}
```

**Performance Benefits**:
- **API Efficiency**: Fewer API calls reduce latency and improve reliability
- **Database Optimization**: Batch inserts improve database performance
- **Resource Utilization**: More efficient use of network and compute resources

#### Transaction Management
**Strategy**: Explicit transaction control for data consistency.

**Implementation**:
```python
with snow_conn.dwh_engine().connect() as connection:
    trans = connection.begin()
    try:
        # Execute multiple related operations
        for record in forecast_records:
            result = connection.execute(merge_sql, record)
        trans.commit()
    except Exception as e:
        trans.rollback()
        raise e
```

### 10. Scheduling and Operational Strategy

#### Schedule Optimization
**Decision**: Every 6 hours alignment with air quality pipeline.

**Scheduling Rationale**:
```python
schedule_interval='0 */6 * * *'  # 00:00, 06:00, 12:00, 18:00 UTC
```

**Strategic Benefits**:
- **Forecast Freshness**: Regular updates ensure current forecast accuracy
- **Resource Efficiency**: Balanced frequency avoids excessive API usage
- **Cross-Pipeline Synchronization**: Aligned with air quality data collection
- **Weather Pattern Capture**: 6-hour intervals capture diurnal weather changes

#### Task Dependencies and Reliability
**Strategy**: Sequential foundation setup with parallel data processing.

**Dependency Logic**:
```python
ddl_setup >> ref_data >> [current_weather_group, forecast_group]
```

**Operational Benefits**:
- **Data Integrity**: Tables and reference data established before ingestion
- **Parallel Efficiency**: Independent weather streams processed simultaneously
- **Error Recovery**: Clear dependency chain for troubleshooting failures

### 11. Advanced Weather Analytics Support

#### Forecast Accuracy Analysis Framework
**Design**: Built-in capability to validate forecast accuracy over time.

**Analytics Enablement**:
```sql
-- Forecast vs actual comparison capability
SELECT 
    f.forecast_valid_time,
    f.temperature_c AS forecast_temp,
    c.temperature_c AS actual_temp,
    ABS(f.temperature_c - c.temperature_c) AS temp_error,
    f.forecast_lead_hours
FROM FACT_WEATHER_FORECAST f
JOIN FACT_WEATHER_CURRENT c 
    ON f.location_id = c.location_id 
    AND DATE_TRUNC('hour', f.forecast_valid_time) = DATE_TRUNC('hour', c.recorded_at)
```

#### Environmental Impact Analysis
**Capability**: Specialized metrics for environmental and agricultural analysis.

**Available Metrics**:
- **Evapotranspiration**: Agricultural water management insights
- **Solar Radiation**: Renewable energy potential analysis
- **UV Index**: Health and safety monitoring
- **Daylight Duration**: Seasonal analysis and urban planning

### 12. Integration with London Data Ecosystem

#### Cross-Pipeline Analysis Potential
**Strategy**: Weather data as contextual layer for other data sources.

**Integration Examples**:
```sql
-- Weather-Air Quality Correlation
SELECT 
    w.date_local,
    w.temp_mean_c,
    w.wind_speed_max_kmh,
    w.precipitation_sum_mm,
    AVG(aq.value) as avg_pm25
FROM FACT_WEATHER_DAILY w
JOIN FACT_AIR_QUALITY aq ON w.location_id = aq.location_id 
    AND w.date_local = aq.measurement_date
WHERE aq.parameter = 'pm25'
GROUP BY w.date_local, w.temp_mean_c, w.wind_speed_max_kmh, w.precipitation_sum_mm;

-- Weather-News Event Correlation
SELECT 
    w.date_local,
    w.weather_code,
    wc.description as weather_condition,
    COUNT(n.article_id) as news_articles
FROM FACT_WEATHER_DAILY w
JOIN DIM_WEATHER_CODES wc ON w.weather_code = wc.code
LEFT JOIN FACT_NEWS_ARTICLES n ON w.location_id = n.location_id 
    AND w.date_local = n.article_date
GROUP BY w.date_local, w.weather_code, wc.description;
```

### 13. Data Quality and Monitoring Framework

#### Comprehensive Logging Strategy
**Implementation**: Detailed logging at each processing stage.

**Monitoring Points**:
```python
logging.info(f"Extracted {len(daily_records)} daily forecast records")
logging.info(f"API response time: {api_response.get('generationtime_ms')}ms")
logging.info(f"Loaded {rows_affected} weather records to database")
```

**Quality Metrics**:
- **API Performance**: Response time and success rate monitoring
- **Data Completeness**: Parameter availability across weather records
- **Forecast Coverage**: Temporal coverage validation (hours/days ahead)
- **Database Performance**: Insert/update operation timing

#### Operational Alerts Framework
**Strategy**: Built-in monitoring for operational issues.

**Alert Conditions**:
- **API Failures**: Network connectivity or service unavailability
- **Data Quality Issues**: Missing required parameters or unusual values
- **Database Errors**: Connection issues or constraint violations
- **Forecast Gaps**: Missing hourly or daily forecast data

### 14. Key Technical Decisions Summary

1. **Open-Meteo Selection**: No API key required, comprehensive parameters, European focus
2. **Three-Stream Architecture**: Current, hourly, and daily data for complete coverage
3. **Hash-Based Deduplication**: Prevent duplicate forecasts while enabling accuracy analysis
4. **MERGE Upsert Pattern**: Sophisticated database operations for data consistency
5. **Task Group Organization**: Logical separation with parallel processing capability
6. **6-Hour Scheduling**: Balance between freshness and resource efficiency

### 15. Lessons Learned and Best Practices

1. **API Reliability**: Open-Meteo provides excellent uptime compared to key-required APIs
2. **Data Granularity**: Multiple time horizons essential for different analytical use cases
3. **Error Handling**: Docker network issues require specific SSL/connection error handling
4. **Transaction Management**: Explicit transaction control prevents partial data states
5. **Reference Data Integration**: Weather codes and location consistency improve usability

### 16. Future Enhancements

1. **Weather Alerts**: Implement threshold-based alerting for severe weather conditions
2. **Forecast Accuracy Tracking**: Automated analysis of forecast vs actual performance
3. **Seasonal Analytics**: Specialized processing for seasonal weather pattern analysis
4. **Climate Data Integration**: Historical climate data for long-term trend analysis
5. **Weather Impact Modeling**: Correlation analysis with air quality and news data

### 17. Dependencies and Configuration

**External Dependencies**:
- Open-Meteo API (no authentication required)
- Snowflake Data Warehouse
- Apache Airflow 2.10.3
- Advanced SnowflakeDWH connector with bulk forecast processing via `merge_dataframe()`

**Configuration**:
- Database: `DE_TEST_DB.DE_TEST_SCHEMA`
- Schedule: Every 6 hours (00:00, 06:00, 12:00, 18:00 UTC)
- Location: London, UK (51.5074°N, 0.1278°W)
- Forecast Horizon: 5 days hourly, 16 days daily
- Location Integration: Uses `location_id=1` for London consistency

This weather pipeline provides a sophisticated foundation for weather data analysis within the London Data Integration Platform, offering comprehensive current conditions, detailed forecasts, and specialized environmental metrics that complement the air quality, news, and reference data streams.