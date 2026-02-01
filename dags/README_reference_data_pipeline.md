# Reference Data Pipeline (Countries)

## Overview
This pipeline ingests comprehensive country reference data from REST Countries API v3.1, with a strategic focus on London and surrounding European countries. It demonstrates advanced API integration, multi-step data processing, and sophisticated geographical data modeling while maintaining consistency with the broader London-focused data ecosystem.

## Design Philosophy

### 1. London-Centric Geographic Strategy
**Decision**: Focus on UK + 10 surrounding European countries instead of global dataset.

**Strategic Rationale**:
- **Relevance**: London's economic and cultural connections are primarily European
- **Data Quality**: Smaller, focused dataset enables better validation and maintenance
- **Performance**: Reduced data volume improves pipeline performance and storage efficiency
- **Consistency**: Aligns with London-focused approach established in other pipelines
- **Business Value**: European countries most relevant for London-based analysis

**Country Selection Logic**:
```python
# Strategic country selection for London-focused analysis
LONDON_RELEVANT_COUNTRIES = [
    'GB',  # United Kingdom (primary - contains London)
    'FR',  # France (closest major economy)
    'DE',  # Germany (largest EU economy)
    'NL',  # Netherlands (major trading partner)
    'BE',  # Belgium (EU headquarters)
    'IE',  # Ireland (cultural/economic ties)
    'ES',  # Spain (major EU economy)
    'IT',  # Italy (major EU economy)
    'CH',  # Switzerland (financial center)
    'NO',  # Norway (North Sea region)
    'DK'   # Denmark (North Sea region)
]
```

### 2. Dual API Strategy
**Decision**: Implement both single-country and batch API approaches.

**Technical Architecture**:
```python
# Approach 1: Individual country API calls
url = f"{COUNTRIES_API_BASE_URL}/alpha/{country_code}"

# Approach 2: Batch API call (all countries)
url = f"{COUNTRIES_API_BASE_URL}/all"
```

**Rationale**:
- **Flexibility**: Individual calls provide precise control and error isolation
- **Efficiency**: Batch calls reduce total API requests when feasible
- **Resilience**: Fallback options if one approach fails
- **Rate Limiting**: Distributes API load across different endpoints

### 3. Advanced Data Modeling Design

#### DIM_COUNTRIES Schema Evolution
```sql
CREATE TABLE DIM_COUNTRIES (
    country_id INTEGER IDENTITY(1,1) PRIMARY KEY,
    location_id INT NULL, -- Links to DIM_LOCATIONS for cities we track
    
    -- ISO Standard Codes
    cca2 VARCHAR(2) NOT NULL,
    cca3 VARCHAR(3) NOT NULL,
    ccn3 VARCHAR(3),
    
    -- Multilingual Names
    common_name VARCHAR(200) NOT NULL,
    official_name VARCHAR(500),
    native_names TEXT, -- JSON format for multiple languages
    
    -- Geographic Hierarchy
    region VARCHAR(100),
    subregion VARCHAR(100),
    capital VARCHAR(200),
    all_capitals TEXT, -- JSON array for multiple capitals
    
    -- Quantitative Attributes
    population BIGINT,
    area DECIMAL(15,2),
    
    -- Political/Economic Status
    is_independent BOOLEAN DEFAULT FALSE,
    is_un_member BOOLEAN DEFAULT FALSE,
    
    -- Complex JSON Attributes
    currencies TEXT, -- {code: {name, symbol}}
    languages TEXT,  -- {code: name}
    
    -- Visual Assets
    flag_png_url VARCHAR(500),
    flag_svg_url VARCHAR(500),
    flag_alt_description TEXT,
    
    -- Audit Trail
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    src_created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    src_updated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    
    -- Data Integrity
    UNIQUE(cca2),
    UNIQUE(cca3),
    FOREIGN KEY (location_id) REFERENCES DIM_LOCATIONS(location_id)
);
```

**Design Decisions Explained**:

1. **Surrogate vs Natural Keys**: 
   - `country_id`: Surrogate key for internal referencing and performance
   - `cca2`/`cca3`: Natural keys for external system integration
   - **Benefit**: Flexibility in key management while maintaining standards compliance

2. **JSON Storage Strategy**:
   - `native_names`, `currencies`, `languages`: Complex nested data stored as JSON TEXT
   - **Rationale**: Preserves API richness without over-normalizing into multiple tables
   - **Trade-off**: Storage efficiency vs. query complexity

3. **Location Integration**:
   - `location_id`: Optional foreign key to DIM_LOCATIONS
   - **Purpose**: Links UK (cca2='GB') to London (location_id=1)
   - **Design**: Nullable to accommodate countries without tracked cities

### 4. Complex API Data Transformation

#### Multi-Language Name Handling
**Challenge**: REST Countries API returns complex nested name structures.

**API Response Structure**:
```json
{
  "name": {
    "common": "United Kingdom",
    "official": "United Kingdom of Great Britain and Northern Ireland",
    "nativeName": {
      "eng": {
        "official": "United Kingdom of Great Britain and Northern Ireland",
        "common": "United Kingdom"
      }
    }
  }
}
```

**Transformation Logic**:
```python
def extract_names(country_data):
    """Extract and flatten name data from complex API response"""
    name_info = country_data.get('name', {})
    
    common_name = name_info.get('common', '')
    official_name = name_info.get('official', '')
    
    # Handle native names JSON
    native_names = name_info.get('nativeName', {})
    native_names_json = json.dumps(native_names) if native_names else None
    
    return common_name, official_name, native_names_json
```

#### Currency and Language Processing
**Challenge**: Variable currency and language structures across countries.

**Solution**: Standardized JSON processing with null safety:
```python
def process_currencies(currencies_data):
    """Process variable currency structures into standardized JSON"""
    if not currencies_data:
        return None
    
    processed = {}
    for code, details in currencies_data.items():
        processed[code] = {
            'name': details.get('name', ''),
            'symbol': details.get('symbol', '')
        }
    return json.dumps(processed)
```

### 5. Database Integration Architecture

#### Multi-Statement SQL Execution
**Challenge**: DDL file contains multiple SQL statements (CREATE TABLE + CREATE VIEW).

**Technical Problem**: 
```
snowflake.connector.errors.ProgrammingError: 
Actual statement count 2 did not match the desired statement count 1
```

**Solution**: Statement-splitting execution logic:
```python
def execute_sql_file(sql_file_path: str) -> Dict[str, Any]:
    """Execute SQL file with multi-statement support"""
    with open(sql_file_path, 'r') as file:
        sql_content = file.read()
    
    # Split statements by semicolon
    statements = [stmt.strip() for stmt in sql_content.split(';') if stmt.strip()]
    
    for i, statement in enumerate(statements, 1):
        logging.info(f"Executing statement {i}/{len(statements)}")
        connection.execute(statement)
```

**Benefits**:
- **Snowflake Compatibility**: Handles SQLAlchemy limitation with multiple statements
- **Error Isolation**: Individual statement failures don't break entire file
- **Logging Granularity**: Track execution progress statement by statement

### 6. File System Architecture Standardization

#### DDL File Organization
**Decision**: Moved DDL files to standardized `dags/sql/` directory structure.

**Migration Process**:
```bash
# Moved from project root to standard location
mv countries_ddl.sql dags/sql/countries_ddl.sql
```

**Standardized Path Resolution**:
```python
# Before: Dynamic path resolution
ddl_file_path = os.path.join(os.path.dirname(__file__), '..', 'countries_ddl.sql')

# After: Consistent hardcoded pattern (matching other pipelines)
ddl_file_path = '/usr/local/airflow/dags/sql/countries_ddl.sql'
```

**Architecture Benefits**:
- **Consistency**: All pipelines use identical file path patterns
- **Reliability**: Eliminates path resolution errors in containerized environments
- **Maintainability**: Standardized structure for easier debugging and deployment

### 7. Connection Management Evolution

#### Custom Snowflake Connector Integration
**Challenge**: Inconsistent connection patterns across pipelines.

**Solution**: Standardized custom connector usage:
```python
def get_snowflake_connection():
    """Get Snowflake connection using custom connector"""
    return SnowflakeDWH(secret_name='snowflake_credential_secret')

def execute_sql_file(sql_file_path: str):
    """Execute SQL using standardized connection pattern"""
    snow_conn = get_snowflake_connection()
    with snow_conn.dwh_engine().connect() as connection:
        # Execute SQL statements
```

**Benefits**:
- **Consistency**: All pipelines use identical connection patterns
- **Security**: Centralized credential management through custom connector
- **Reliability**: Tested connection logic reduces deployment issues

### 8. London Integration Strategy

#### UK-London Linkage Logic
**Strategic Decision**: Link United Kingdom (GB) to London (location_id=1).

**Implementation**:
```python
def determine_location_id(country_code):
    """Determine location_id for countries with tracked cities"""
    # Link UK to London (our primary tracked location)
    if country_code.upper() == 'GB':
        return 1  # London's location_id
    return None  # Other countries not linked to specific cities
```

**Business Logic**:
- **Primary Relationship**: UK → London (location_id=1)
- **Future Extensibility**: Framework supports additional city-country relationships
- **Cross-Pipeline Joins**: Enables joining country data with location-specific data

### 9. Data Quality and Validation

#### Comprehensive Field Validation
**Strategy**: Multi-layer validation for data completeness and accuracy.

**Validation Logic**:
```python
def validate_country_data(country):
    """Comprehensive country data validation"""
    required_fields = ['cca2', 'cca3', 'name']
    missing_fields = [field for field in required_fields if not country.get(field)]
    
    if missing_fields:
        logging.warning(f"Missing required fields: {missing_fields}")
        return False
    
    # ISO code validation
    if len(country.get('cca2', '')) != 2:
        logging.warning(f"Invalid CCA2 code: {country.get('cca2')}")
        return False
        
    return True
```

#### Data Completeness Monitoring
```python
def log_data_completeness(countries_data):
    """Log data completeness statistics for monitoring"""
    total_countries = len(countries_data)
    with_population = sum(1 for c in countries_data if c.get('population'))
    with_area = sum(1 for c in countries_data if c.get('area'))
    
    logging.info(f"Data completeness: {with_population}/{total_countries} have population data")
    logging.info(f"Data completeness: {with_area}/{total_countries} have area data")
```

### 10. View Layer Architecture

#### V_LONDON_COUNTRIES Analytical View
**Purpose**: Simplified access to London-relevant country data.

**Implementation**:
```sql
CREATE OR REPLACE VIEW V_LONDON_COUNTRIES AS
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
FROM DIM_COUNTRIES;
```

**Design Rationale**:
- **Simplified Schema**: Excludes complex JSON fields for basic analysis
- **Performance**: Faster queries for common analytical use cases
- **Future-Proof**: Easy to extend with additional calculated fields

### 11. Pipeline Task Architecture

#### TaskFlow Implementation
```python
@dag(
    dag_id='reference_data_pipeline',
    schedule_interval='0 0 */7 * *',  # Weekly execution
    catchup=False
)
def reference_data_pipeline():
    # Sequential task execution for data integrity
    table_created = create_countries_table()
    countries_data = extract_countries_data()
    load_result = load_countries_to_snowflake(countries_data)
```

**Scheduling Rationale**:
- **Weekly Updates**: Country reference data changes infrequently
- **Resource Efficiency**: Reduces unnecessary API calls and processing
- **Data Freshness**: Balances freshness needs with processing costs

### 12. Error Handling and Resilience

#### Multi-Level Error Handling
**Strategy**: Comprehensive error handling at API, transformation, and database levels.

**API Error Handling**:
```python
try:
    response = requests.get(url, timeout=30)
    response.raise_for_status()
except requests.exceptions.RequestException as e:
    logging.error(f"API request failed: {e}")
    raise AirflowException(f"Failed to fetch countries data: {e}")
```

**Database Error Handling**:
```python
try:
    with snow_conn.dwh_engine().connect() as connection:
        for statement in statements:
            connection.execute(statement)
except Exception as e:
    logging.error(f"Database operation failed: {e}")
    raise AirflowException(f"SQL execution failed: {e}")
```

### 13. Performance Optimization

#### Batch Processing Strategy
**Implementation**: Process all countries in single batch for optimal performance.

**Benefits**:
- **Database Efficiency**: Single transaction for all country insertions
- **Memory Management**: Controlled memory usage for data transformation
- **Connection Pooling**: Optimal use of database connections

#### Upsert Logic for Reference Data
```sql
INSERT INTO DIM_COUNTRIES (...)
VALUES (...)
ON CONFLICT (cca2) DO UPDATE SET
    common_name = EXCLUDED.common_name,
    population = EXCLUDED.population,
    -- Update other fields
    src_updated_at = CURRENT_TIMESTAMP()
```

### 14. Security and Compliance

#### Credential Management
**Strategy**: All sensitive data managed through Airflow Variables.

**Implementation**:
```python
# No hardcoded credentials
snowflake_creds = Variable.get("snowflake_credential_secret")
```

#### Data Privacy Considerations
- **Public Data**: REST Countries API provides only public governmental data
- **No PII**: No personally identifiable information processed
- **Compliance**: ISO standard codes ensure international compliance

### 15. Integration Testing and Validation

#### Cross-Pipeline Validation
**Strategy**: Verify integration with existing London data ecosystem.

**Validation Queries**:
```sql
-- Verify UK-London linkage
SELECT dc.common_name, dl.city, dl.country 
FROM DIM_COUNTRIES dc
JOIN DIM_LOCATIONS dl ON dc.location_id = dl.location_id
WHERE dc.cca2 = 'GB';

-- Verify European country coverage
SELECT region, COUNT(*) as country_count
FROM DIM_COUNTRIES 
WHERE region = 'Europe'
GROUP BY region;
```

### 16. Key Technical Decisions Summary

1. **Geographic Focus**: 11 European countries instead of global dataset (195 countries)
2. **Dual API Strategy**: Flexibility between individual and batch API calls  
3. **JSON Storage**: Preserve complex nested data without over-normalization
4. **Multi-Statement Execution**: Custom SQL splitting for Snowflake compatibility
5. **Standardized Paths**: Consistent file organization across all pipelines
6. **Location Integration**: Strategic UK-London linkage for cross-pipeline analysis

### 17. Lessons Learned

1. **API Complexity**: REST Countries API has rich but complex nested structures
2. **Database Limitations**: Snowflake SQLAlchemy requires single-statement execution
3. **File Organization**: Standardized directory structure prevents deployment issues
4. **Connection Patterns**: Consistent connection management reduces debugging time
5. **Data Modeling**: Balance between normalization and API structure preservation

### 18. Future Enhancements

1. **Dynamic Country Selection**: Algorithm-based country relevance scoring
2. **Historical Tracking**: Track country data changes over time
3. **Additional APIs**: Integrate World Bank or UN data for economic indicators
4. **Automated Validation**: Implement data quality rules and alerting
5. **Multi-City Support**: Extend location integration beyond London

### 19. Dependencies and Configuration

**External Dependencies**:
- REST Countries API v3.1 (no authentication required)
- Snowflake Data Warehouse
- Apache Airflow 2.10.3
- Advanced SnowflakeDWH connector with `merge_dataframe()` for efficient country data processing

**Configuration**:
- Database: `DE_TEST_DB.DE_TEST_SCHEMA`
- Schedule: Weekly (every Sunday at midnight)
- Country Focus: UK + 10 European countries
- Data Format: JSON for complex attributes, normalized for simple attributes
- Location Integration: UK linked to London (location_id=1)

This pipeline demonstrates sophisticated reference data management while maintaining integration with the broader London-focused data ecosystem. The design balances API richness with database performance, creating a robust foundation for geographical analysis and cross-pipeline joins.