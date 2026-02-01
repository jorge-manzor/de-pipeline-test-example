"""
Air Pollution Data Pipeline DAG

This DAG orchestrates the complete air pollution data ingestion pipeline:
1. Creates air quality tables and reference data
2. Ingests current air quality conditions from WAQI API
3. Processes historical air quality measurements
4. Calculates daily air quality aggregates
5. Integrates with existing weather data pipeline

Data Sources: World Air Quality Index API (https://waqi.info)
Location: London, UK
Warehouse: Snowflake (DE_TEST_DB.DE_TEST_SCHEMA)
"""

import json
import requests
import pandas as pd
from datetime import datetime, timedelta, date
from typing import Dict, List, Any, Optional
import logging

from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup
from sqlalchemy import text

from admin.connections.snowflake_connector import SnowflakeDWH

# Configuration for London Air Quality Stations
# Using actual London monitoring stations from OpenAQ API (verified IDs)
LONDON_STATIONS = [
    {'location_id': 148, 'station_id': 'london_bloomsbury', 'name': 'London Bloomsbury', 'locality': 'London'},
    {'location_id': 141, 'station_id': 'london_harlington', 'name': 'London Harlington', 'locality': 'London'},
    {'location_id': 146, 'station_id': 'southwark_old_kent_road', 'name': 'Southwark A2 Old Kent Road', 'locality': 'London'},
    {'location_id': 147, 'station_id': 'greenwich_eltham', 'name': 'Greenwich - Eltham', 'locality': 'Greenwich'},
    {'location_id': 149, 'station_id': 'ealing_horn_lane', 'name': 'Ealing Horn Lane', 'locality': 'London'},
    {'location_id': 154, 'station_id': 'london_marylebone_road', 'name': 'London Marylebone Road', 'locality': 'London'},
    {'location_id': 155, 'station_id': 'london_n_kensington', 'name': 'London N. Kensington', 'locality': 'London'}
]

OPENAQ_BASE_URL = 'https://api.openaq.org/v3'

def get_openaq_api_token():
    """Get OpenAQ API token from Airflow variable"""
    try:
        from airflow.models import Variable
        return Variable.get("openaq_key_secret")
    except Exception as e:
        raise AirflowException(f"Failed to retrieve OpenAQ API secret from Airflow variables: {str(e)}")

# Pollutant mapping from OpenAQ to our schema
POLLUTANT_MAPPING = {
    'pm25': {'code': 'PM25', 'unit': 'μg/m³'},
    'pm10': {'code': 'PM10', 'unit': 'μg/m³'},
    'no2': {'code': 'NO2', 'unit': 'μg/m³'},
    'so2': {'code': 'SO2', 'unit': 'μg/m³'},
    'co': {'code': 'CO', 'unit': 'mg/m³'},
    'o3': {'code': 'O3', 'unit': 'μg/m³'}
}

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

@dag(
    default_args=default_args,
    dag_id='air_pollution_data_pipeline',
    description='Complete air pollution data ingestion pipeline for London, UK',
    schedule_interval='0 */6 * * *',  # Every 6 hours, same as weather pipeline
    catchup=False,
    tags=['air-pollution', 'openaq', 'ingestion', 'london'],
    max_active_runs=1,
)
def air_pollution_data_pipeline():
    """
    ### Air Pollution Data Ingestion Pipeline
    
    Complete pipeline for air pollution data ingestion:
    - DDL: Creates air quality tables and reference data
    - Current Air Quality: Real-time AQI and pollutant levels
    - Historical Data: Time-series pollution measurements
    - Daily Aggregates: Calculated air quality summaries
    """

    def get_snowflake_connection():
        """Get Snowflake connection using SnowflakeDWH connector"""
        return SnowflakeDWH(
            source='airflow',
            secret_type='variables',
            secret_name='snowflake_credential_secret'
        )

    def execute_sql_file(file_path: str, description: str) -> Dict[str, Any]:
        """Execute SQL file with proper multi-statement handling"""
        try:
            with open(file_path, 'r') as file:
                sql_content = file.read()
            
            snow_conn = get_snowflake_connection()
            
            # Split by semicolons and execute each statement
            statements = [stmt.strip() for stmt in sql_content.split(';') if stmt.strip()]
            
            # Use SQLAlchemy engine with proper transaction handling
            engine = snow_conn.get_engine()
            
            with engine.connect() as connection:
                # Start a transaction
                trans = connection.begin()
                
                try:
                    results = []
                    for i, statement in enumerate(statements):
                        if statement:
                            logging.info(f"Executing statement {i+1}/{len(statements)}: {statement[:100]}...")
                            result = connection.execute(text(statement))
                            results.append(f"Statement {i+1}: executed successfully")
                    
                    # Commit the transaction
                    trans.commit()
                    logging.info(f"Successfully executed {len(statements)} statements for {description}")
                    
                except Exception as e:
                    # Rollback on error
                    trans.rollback()
                    raise e
            
            return {
                "status": "SUCCESS",
                "description": description,
                "statements_executed": len(statements),
                "results": results
            }
                
        except Exception as e:
            raise AirflowException(f"SQL execution failed for {file_path}: {str(e)}")

    def call_openaq_api(location_id: int) -> Dict[str, Any]:
        """Call OpenAQ API with error handling"""
        try:
            url = f"{OPENAQ_BASE_URL}/locations/{location_id}/latest"
            headers = {
                'X-API-Key': get_openaq_api_token(),
                'Content-Type': 'application/json',
                'User-Agent': 'Air-Pollution-Pipeline/1.0'
            }
            
            logging.info(f"Calling OpenAQ API for location {location_id}: {url}")
            
            response = requests.get(
                url,
                headers=headers,
                timeout=30
            )
            
            response.raise_for_status()
            
            data = response.json()
            
            # Debug: Log the structure of the first measurement to understand API response
            if 'results' in data and len(data['results']) > 0:
                first_measurement = data['results'][0]
                logging.info(f"Sample OpenAQ measurement structure for location {location_id}: {first_measurement}")
            
            # Validate response
            if 'results' not in data:
                raise AirflowException(f"No results field in OpenAQ API response for location {location_id}")
            
            return data
            
        except requests.exceptions.RequestException as e:
            raise AirflowException(f"OpenAQ API request failed for location {location_id}: {str(e)}")
        except json.JSONDecodeError as e:
            raise AirflowException(f"Failed to parse OpenAQ API response as JSON: {str(e)}")

    def get_sensor_metadata(location_id: int) -> Dict[int, Dict[str, Any]]:
        """Get sensor metadata for a location to map sensor IDs to parameters"""
        try:
            headers = {
                'X-API-Key': get_openaq_api_token(),
                'Accept': 'application/json'
            }
            
            url = f'{OPENAQ_BASE_URL}/locations/{location_id}/sensors'
            
            response = requests.get(url, headers=headers, timeout=30)
            response.raise_for_status()
            
            data = response.json()
            sensors = data.get('results', [])
            
            # Create sensor_id -> parameter mapping
            sensor_map = {}
            for sensor in sensors:
                sensor_id = sensor.get('id')
                parameter_info = sensor.get('parameter', {})
                
                sensor_map[sensor_id] = {
                    'parameter_name': parameter_info.get('name', 'unknown'),
                    'parameter_display': parameter_info.get('displayName', parameter_info.get('name', 'unknown')),
                    'parameter_units': parameter_info.get('units', ''),
                    'sensor_name': sensor.get('name', f'Sensor {sensor_id}')
                }
                
            logging.info(f"Retrieved sensor metadata for location {location_id}: {len(sensor_map)} sensors")
            return sensor_map
            
        except Exception as e:
            logging.warning(f"Failed to get sensor metadata for location {location_id}: {e}")
            return {}

    def get_aqi_level(aqi_value: int) -> str:
        """Determine AQI level based on AQI value"""
        if aqi_value is None:
            return None
        elif aqi_value <= 50:
            return 'Good'
        elif aqi_value <= 100:
            return 'Moderate'
        elif aqi_value <= 150:
            return 'Unhealthy for Sensitive Groups'
        elif aqi_value <= 200:
            return 'Unhealthy'
        elif aqi_value <= 300:
            return 'Very Unhealthy'
        else:
            return 'Hazardous'

    @task()
    def create_air_quality_tables():
        """Create air pollution data warehouse tables"""
        return execute_sql_file(
            '/usr/local/airflow/dags/sql/air_pollution_ddl.sql',
            'Create air pollution data warehouse tables'
        )

    @task()
    def cleanup_invalid_measurements():
        """Clean up measurements with UNKNOWN parameters using execute_query"""
        try:
            snow_conn = get_snowflake_connection()
            
            # Delete measurements with UNKNOWN parameters
            cleanup_sql = """
            DELETE FROM DE_TEST_DB.DE_TEST_SCHEMA.FACT_OPENAQ_MEASUREMENTS 
            WHERE parameter_code = 'UNKNOWN' OR parameter_code IS NULL
            """
            
            success1 = snow_conn.execute_query(query=cleanup_sql)
            
            # Also clean up daily aggregates that might be null due to bad data
            cleanup_daily_sql = """
            DELETE FROM DE_TEST_DB.DE_TEST_SCHEMA.FACT_AIR_QUALITY_DAILY_OPENAQ 
            WHERE total_measurements IS NULL OR total_measurements = 0
            """
            
            success2 = snow_conn.execute_query(query=cleanup_daily_sql)
            
            if not success1 or not success2:
                raise Exception("One or more cleanup queries failed")
                
            return {
                'status': 'SUCCESS',
                'message': 'Successfully cleaned up invalid measurements and empty daily records'
            }
                
        except Exception as e:
            raise AirflowException(f"Failed to cleanup invalid measurements: {str(e)}")

    @task()
    def populate_air_quality_reference_data():
        """Populate AQI levels and pollution parameters reference data"""
        aqi_levels_result = execute_sql_file(
            '/usr/local/airflow/dags/sql/aqi_levels_data.sql',
            'Populate AQI levels reference data'
        )
        
        pollution_params_result = execute_sql_file(
            '/usr/local/airflow/dags/sql/pollution_parameters_data.sql',
            'Populate pollution parameters reference data'
        )
        
        return {
            "aqi_levels": aqi_levels_result,
            "pollution_parameters": pollution_params_result
        }

    @task()
    def register_air_quality_stations():
        """Register demo air quality monitoring stations using merge_dataframe"""
        try:
            snow_conn = get_snowflake_connection()
            
            # Get location_id for London using query_to_pandas
            location_df = snow_conn.query_to_pandas(
                query="SELECT location_id FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS WHERE location_name = 'london_uk'"
            )
            
            if location_df.empty:
                raise ValueError("Location 'london_uk' not found in DIM_LOCATIONS table")
            
            location_id = location_df.iloc[0]['location_id']
            
            # Prepare station data with coordinates from OpenAQ API
            station_records = []
            for station in LONDON_STATIONS:
                # Get coordinates from OpenAQ API
                try:
                    api_response = call_openaq_api(station['location_id'])
                    measurements = api_response.get('results', [])
                    
                    # Extract coordinates from first measurement
                    latitude = None
                    longitude = None
                    if measurements:
                        coordinates = measurements[0].get('coordinates', {})
                        latitude = coordinates.get('latitude')
                        longitude = coordinates.get('longitude')
                        
                    station_records.append({
                        'station_code': station['station_id'],
                        'station_name': station['name'],
                        'location_id': location_id,
                        'external_location_id': station['location_id'],
                        'latitude': float(latitude) if latitude is not None else None,
                        'longitude': float(longitude) if longitude is not None else None,
                        'locality': station['locality'],
                        'station_type': 'monitoring',
                        'data_source': 'OpenAQ',
                        'is_active': True
                    })
                    
                    logging.info(f"Retrieved coordinates for {station['name']}: {latitude}, {longitude}")
                    
                except Exception as e:
                    logging.warning(f"Failed to get coordinates for station {station['station_id']}: {e}")
                    # Still add station record without coordinates
                    station_records.append({
                        'station_code': station['station_id'],
                        'station_name': station['name'],
                        'location_id': location_id,
                        'external_location_id': station['location_id'],
                        'latitude': None,
                        'longitude': None,
                        'locality': station['locality'],
                        'station_type': 'monitoring',
                        'data_source': 'OpenAQ',
                        'is_active': True
                    })
            
            # Convert to DataFrame and use merge_dataframe for UPSERT
            stations_df = pd.DataFrame(station_records)
            
            # Use merge_dataframe for efficient UPSERT operation
            result = snow_conn.merge_dataframe(
                dataframe=stations_df,
                target_table='DIM_AIR_QUALITY_STATIONS',
                key_columns=['station_code'],
                database_name='DE_TEST_DB',
                schema_name='DE_TEST_SCHEMA'
            )
            
            return {
                'status': 'SUCCESS',
                'stations_registered': len(station_records),
                'stations': [s['station_code'] for s in station_records],
                'merge_result': result
            }
                    
        except Exception as e:
            raise AirflowException(f"Failed to register air quality stations: {str(e)}")

    @task()
    def extract_openaq_measurements(**context):
        """Extract raw measurements from OpenAQ API for London stations"""
        
        # Get the run_id from Airflow context
        run_id = context['run_id']
        current_timestamp = datetime.now()
        
        measurement_records = []
        sensor_records = []
        
        for station_config in LONDON_STATIONS:
            try:
                # Get sensor metadata for this location first
                sensor_metadata = get_sensor_metadata(station_config['location_id'])
                
                # Call OpenAQ API for this station
                response_data = call_openaq_api(station_config['location_id'])
                
                measurements = response_data.get('results', [])
                
                if not measurements:
                    logging.warning(f"No measurements found for {station_config['station_id']} (location_id: {station_config['location_id']})")
                    continue
                
                logging.info(f"Processing {len(measurements)} measurements for {station_config['name']} (location_id: {station_config['location_id']})")
                
                # Process each individual sensor measurement
                for measurement in measurements:
                    try:
                        # Extract measurement data
                        sensor_id = measurement.get('sensorsId')
                        location_id_openaq = measurement.get('locationsId')
                        value = measurement.get('value')
                        
                        # Extract datetime
                        datetime_info = measurement.get('datetime', {})
                        recorded_at_utc_str = datetime_info.get('utc', '')
                        recorded_at_local_str = datetime_info.get('local', '')
                        
                        # Parse timestamps
                        recorded_at_utc = None
                        recorded_at_local = None
                        
                        if recorded_at_utc_str:
                            try:
                                recorded_at_utc = datetime.strptime(recorded_at_utc_str.replace('Z', ''), '%Y-%m-%dT%H:%M:%S')
                            except ValueError:
                                recorded_at_utc = current_timestamp
                        else:
                            recorded_at_utc = current_timestamp
                        
                        if recorded_at_local_str:
                            try:
                                # Handle timezone offset in local time
                                if '+' in recorded_at_local_str or recorded_at_local_str.endswith('Z'):
                                    recorded_at_local = datetime.strptime(recorded_at_local_str.split('+')[0].split('-')[0].replace('Z', ''), '%Y-%m-%dT%H:%M:%S')
                                else:
                                    recorded_at_local = datetime.strptime(recorded_at_local_str, '%Y-%m-%dT%H:%M:%S')
                            except ValueError:
                                recorded_at_local = recorded_at_utc
                        else:
                            recorded_at_local = recorded_at_utc
                        
                        # Extract coordinates
                        coordinates = measurement.get('coordinates', {})
                        latitude = coordinates.get('latitude')
                        longitude = coordinates.get('longitude')
                        
                        # Get parameter info from sensor metadata
                        sensor_meta = sensor_metadata.get(sensor_id, {})
                        parameter_name = sensor_meta.get('parameter_name', 'unknown')
                        parameter_display = sensor_meta.get('parameter_display', parameter_name)
                        parameter_units = sensor_meta.get('parameter_units', '')
                        
                        # Normalize parameter code based on parameter name
                        parameter_code = 'UNKNOWN'
                        if parameter_name and parameter_name != 'unknown':
                            param_lower = parameter_name.lower()
                            if param_lower in ['pm25', 'pm2.5']:
                                parameter_code = 'PM25'
                            elif param_lower in ['pm10']:
                                parameter_code = 'PM10'
                            elif param_lower in ['no2']:
                                parameter_code = 'NO2'
                            elif param_lower in ['so2']:
                                parameter_code = 'SO2'
                            elif param_lower in ['co']:
                                parameter_code = 'CO'
                            elif param_lower in ['o3', 'ozone']:
                                parameter_code = 'O3'
                            else:
                                # Use the parameter name as code if not matched
                                parameter_code = parameter_name.upper()
                        
                        # Use display name if available, otherwise use parameter name
                        final_parameter_name = parameter_display if parameter_display and parameter_display != 'unknown' else parameter_name
                        
                        # Log for debugging
                        if parameter_code == 'UNKNOWN':
                            logging.warning(f"Could not determine parameter for sensor {sensor_id}: sensor_meta = {sensor_meta}")
                        else:
                            logging.debug(f"Extracted parameter: {parameter_code} ({final_parameter_name}, {parameter_units}) from sensor {sensor_id}")
                        
                        # Create measurement record with parameter info
                        measurement_record = {
                            'openaq_location_id': location_id_openaq,
                            'openaq_sensor_id': sensor_id,
                            'recorded_at_utc': recorded_at_utc,
                            'recorded_at_local': recorded_at_local,
                            'measurement_value': float(value) if value is not None else None,
                            'latitude': float(latitude) if latitude is not None else None,
                            'longitude': float(longitude) if longitude is not None else None,
                            'parameter_code': parameter_code,
                            'parameter_name': final_parameter_name,
                            'parameter_units': parameter_units,
                            'ingestion_run_id': run_id,
                            'station_config': station_config  # Add station config for linking
                        }
                        
                        measurement_records.append(measurement_record)
                        
                        # Create or update sensor record (for sensor dimension)
                        sensor_record = {
                            'openaq_sensor_id': sensor_id,
                            'openaq_location_id': location_id_openaq,
                            'station_name': station_config['name'],
                            'sensor_name': f"{station_config['name']} {final_parameter_name} Sensor",
                            'parameter_code': parameter_code,
                            'parameter_name': final_parameter_name,
                            'parameter_units': parameter_units,
                            'is_active': True
                        }
                        
                        # Only add unique sensors
                        existing_sensor = next((s for s in sensor_records if s['openaq_sensor_id'] == sensor_id), None)
                        if not existing_sensor:
                            sensor_records.append(sensor_record)
                        
                    except Exception as e:
                        logging.error(f"Error processing measurement from sensor {measurement.get('sensorsId', 'unknown')}: {e}")
                        continue
                
                logging.info(f"✅ Processed {len(measurements)} measurements for {station_config['name']}")
                
            except Exception as e:
                logging.error(f"Failed to extract data for station {station_config['station_id']}: {str(e)}")
                continue
        
        return {
            'status': 'SUCCESS',
            'measurement_records': measurement_records,
            'sensor_records': sensor_records,
            'stations_processed': len(LONDON_STATIONS),
            'total_measurements': len(measurement_records),
            'unique_sensors': len(sensor_records)
        }

    @task()
    def populate_openaq_sensors(extract_result: Dict[str, Any]):
        """Populate DIM_OPENAQ_SENSORS dimension table using merge_dataframe"""
        try:
            sensor_records = extract_result['sensor_records']
            
            if not sensor_records:
                return {
                    'status': 'SUCCESS',
                    'operation': 'POPULATE sensors dimension',
                    'rows_affected': 0,
                    'message': 'No sensor records to process'
                }
            
            snow_conn = get_snowflake_connection()
            
            # First get station_id mapping for external_location_id
            stations_df = snow_conn.query_to_pandas(
                query="SELECT station_id, external_location_id FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_AIR_QUALITY_STATIONS"
            )
            
            # Convert sensor records to DataFrame
            sensors_df = pd.DataFrame(sensor_records)
            
            # Merge with stations to get station_id
            sensors_with_stations = sensors_df.merge(
                stations_df, 
                left_on='openaq_location_id', 
                right_on='external_location_id', 
                how='left'
            )
            
            # Select final columns for the dimension table
            final_sensors_df = sensors_with_stations[[
                'openaq_sensor_id', 'openaq_location_id', 'station_id', 
                'sensor_name', 'parameter_code', 'parameter_name', 
                'parameter_units', 'is_active'
            ]]
            
            # Use merge_dataframe for efficient UPSERT operation
            result = snow_conn.merge_dataframe(
                dataframe=final_sensors_df,
                target_table='DIM_OPENAQ_SENSORS',
                key_columns=['openaq_sensor_id'],
                database_name='DE_TEST_DB',
                schema_name='DE_TEST_SCHEMA'
            )
            
            return {
                'status': 'SUCCESS',
                'operation': 'POPULATE sensors dimension',
                'rows_affected': result.get('affected_rows', len(sensor_records)),
                'message': f'Successfully processed {len(sensor_records)} unique sensors',
                'merge_result': result
            }
                    
        except Exception as e:
            raise AirflowException(f"Failed to populate sensors dimension: {str(e)}")

    @task()
    def load_openaq_measurements(extract_result: Dict[str, Any]):
        """Load OpenAQ measurements using bulk DataFrame approach"""
        try:
            measurement_records = extract_result['measurement_records']
            
            if not measurement_records:
                return {
                    'status': 'SUCCESS',
                    'operation': 'LOAD OpenAQ measurements',
                    'rows_affected': 0,
                    'message': 'No measurement records to process'
                }
            
            snow_conn = get_snowflake_connection()
            
            # Get location_id for London
            location_df = snow_conn.query_to_pandas(
                query="SELECT location_id FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS WHERE location_name = 'london_uk'"
            )
            
            if location_df.empty:
                raise ValueError("Location 'london_uk' not found in DIM_LOCATIONS table")
            
            location_id = location_df.iloc[0]['location_id']
            
            # Get station mapping for external_location_id to station_id
            stations_df = snow_conn.query_to_pandas(
                query="SELECT station_id, external_location_id, location_id FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_AIR_QUALITY_STATIONS"
            )
            
            # Prepare measurement data
            measurement_data = []
            for record in measurement_records:
                measurement_data.append({
                    'location_id': location_id,
                    'openaq_location_id': record['openaq_location_id'],
                    'openaq_sensor_id': record['openaq_sensor_id'],
                    'recorded_at_utc': record['recorded_at_utc'],
                    'recorded_at_local': record['recorded_at_local'],
                    'measurement_value': record['measurement_value'],
                    'parameter_code': record['parameter_code'],
                    'parameter_name': record['parameter_name'],
                    'parameter_units': record['parameter_units'],
                    'latitude': record['latitude'],
                    'longitude': record['longitude'],
                    'ingestion_run_id': record['ingestion_run_id'],
                    'ingestion_timestamp': datetime.now(),
                    'src_created_at': datetime.now(),
                    'src_updated_at': datetime.now()
                })
            
            # Convert to DataFrame
            measurements_df = pd.DataFrame(measurement_data)
            
            # Merge with stations to get station_id
            measurements_with_stations = measurements_df.merge(
                stations_df, 
                left_on='openaq_location_id', 
                right_on='external_location_id', 
                how='left',
                suffixes=('', '_station')
            )
            
            # Select final columns and rename station_id
            final_measurements_df = measurements_with_stations[[
                'location_id', 'station_id', 'openaq_location_id', 'openaq_sensor_id',
                'recorded_at_utc', 'recorded_at_local', 'measurement_value', 'parameter_code',
                'parameter_name', 'parameter_units', 'latitude', 'longitude',
                'ingestion_run_id', 'ingestion_timestamp', 'src_created_at', 'src_updated_at'
            ]]
            
            # Use pandas_to_dwh for bulk loading (append mode for fact table)
            success = snow_conn.pandas_to_dwh(
                dataframe=final_measurements_df,
                table_name='FACT_OPENAQ_MEASUREMENTS',
                database_name='DE_TEST_DB',
                schema_name='DE_TEST_SCHEMA',
                if_exists='append'
            )
            
            if not success:
                raise Exception("Failed to load measurements using pandas_to_dwh")
            
            return {
                'status': 'SUCCESS',
                'operation': 'LOAD OpenAQ measurements',
                'rows_affected': len(measurement_records),
                'message': f'Successfully loaded {len(measurement_records)} measurements from OpenAQ API'
            }
                    
        except Exception as e:
            raise AirflowException(f"Failed to load OpenAQ measurements: {str(e)}")

    @task()
    def calculate_daily_air_quality_aggregates(**context):
        """Calculate daily air quality aggregates using execute_custom_merge"""
        try:
            # Get execution timestamp from context
            execution_date = context['execution_date']
            ingestion_timestamp = execution_date.strftime('%Y-%m-%d %H:%M:%S')
            current_date = context['ds']  # Current date in YYYY-MM-DD format
            
            snow_conn = get_snowflake_connection()
            
            # Define the complex MERGE SQL for daily aggregates
            merge_sql = """
            MERGE INTO {target_table} AS target
            USING (
                SELECT 
                    location_id,
                    station_id,
                    DATE(recorded_at_utc) AS measurement_date,
                    
                    -- PM2.5 aggregates
                    ROUND(AVG(CASE WHEN parameter_code = 'PM25' THEN measurement_value END), 3) AS pm25_avg,
                    MAX(CASE WHEN parameter_code = 'PM25' THEN measurement_value END) AS pm25_max,
                    MIN(CASE WHEN parameter_code = 'PM25' THEN measurement_value END) AS pm25_min,
                    COUNT(CASE WHEN parameter_code = 'PM25' AND measurement_value IS NOT NULL THEN 1 END) AS pm25_count,
                    
                    -- PM10 aggregates
                    ROUND(AVG(CASE WHEN parameter_code = 'PM10' THEN measurement_value END), 3) AS pm10_avg,
                    MAX(CASE WHEN parameter_code = 'PM10' THEN measurement_value END) AS pm10_max,
                    MIN(CASE WHEN parameter_code = 'PM10' THEN measurement_value END) AS pm10_min,
                    COUNT(CASE WHEN parameter_code = 'PM10' AND measurement_value IS NOT NULL THEN 1 END) AS pm10_count,
                    
                    -- NO2 aggregates
                    ROUND(AVG(CASE WHEN parameter_code = 'NO2' THEN measurement_value END), 3) AS no2_avg,
                    MAX(CASE WHEN parameter_code = 'NO2' THEN measurement_value END) AS no2_max,
                    MIN(CASE WHEN parameter_code = 'NO2' THEN measurement_value END) AS no2_min,
                    COUNT(CASE WHEN parameter_code = 'NO2' AND measurement_value IS NOT NULL THEN 1 END) AS no2_count,
                    
                    -- SO2 aggregates
                    ROUND(AVG(CASE WHEN parameter_code = 'SO2' THEN measurement_value END), 3) AS so2_avg,
                    MAX(CASE WHEN parameter_code = 'SO2' THEN measurement_value END) AS so2_max,
                    MIN(CASE WHEN parameter_code = 'SO2' THEN measurement_value END) AS so2_min,
                    COUNT(CASE WHEN parameter_code = 'SO2' AND measurement_value IS NOT NULL THEN 1 END) AS so2_count,
                    
                    -- CO aggregates
                    ROUND(AVG(CASE WHEN parameter_code = 'CO' THEN measurement_value END), 3) AS co_avg,
                    MAX(CASE WHEN parameter_code = 'CO' THEN measurement_value END) AS co_max,
                    MIN(CASE WHEN parameter_code = 'CO' THEN measurement_value END) AS co_min,
                    COUNT(CASE WHEN parameter_code = 'CO' AND measurement_value IS NOT NULL THEN 1 END) AS co_count,
                    
                    -- O3 aggregates
                    ROUND(AVG(CASE WHEN parameter_code = 'O3' THEN measurement_value END), 3) AS o3_avg,
                    MAX(CASE WHEN parameter_code = 'O3' THEN measurement_value END) AS o3_max,
                    MIN(CASE WHEN parameter_code = 'O3' THEN measurement_value END) AS o3_min,
                    COUNT(CASE WHEN parameter_code = 'O3' AND measurement_value IS NOT NULL THEN 1 END) AS o3_count,
                    
                    -- Overall metrics
                    COUNT(DISTINCT parameter_code) AS parameters_count,
                    COUNT(*) AS total_measurements,
                    ROUND((COUNT(*) * 100.0 / (6 * 24)), 2) AS data_completeness_pct,
                    
                    -- Metadata
                    '{ingestion_timestamp}' AS ingestion_timestamp,
                    CURRENT_TIMESTAMP() AS src_created_at,
                    CURRENT_TIMESTAMP() AS src_updated_at
                    
                FROM DE_TEST_DB.DE_TEST_SCHEMA.FACT_OPENAQ_MEASUREMENTS
                WHERE DATE(recorded_at_utc) = '{current_date}'
                  AND measurement_value IS NOT NULL
                GROUP BY location_id, station_id, DATE(recorded_at_utc)
                
            ) AS source
            ON target.location_id = source.location_id 
                AND COALESCE(target.station_id, -1) = COALESCE(source.station_id, -1)
                AND target.measurement_date = source.measurement_date
            WHEN MATCHED THEN
                UPDATE SET
                    pm25_avg = source.pm25_avg,
                    pm25_max = source.pm25_max,
                    pm25_min = source.pm25_min,
                    pm25_count = source.pm25_count,
                    pm10_avg = source.pm10_avg,
                    pm10_max = source.pm10_max,
                    pm10_min = source.pm10_min,
                    pm10_count = source.pm10_count,
                    no2_avg = source.no2_avg,
                    no2_max = source.no2_max,
                    no2_min = source.no2_min,
                    no2_count = source.no2_count,
                    so2_avg = source.so2_avg,
                    so2_max = source.so2_max,
                    so2_min = source.so2_min,
                    so2_count = source.so2_count,
                    co_avg = source.co_avg,
                    co_max = source.co_max,
                    co_min = source.co_min,
                    co_count = source.co_count,
                    o3_avg = source.o3_avg,
                    o3_max = source.o3_max,
                    o3_min = source.o3_min,
                    o3_count = source.o3_count,
                    total_measurements = source.total_measurements,
                    data_completeness_pct = source.data_completeness_pct,
                    ingestion_timestamp = source.ingestion_timestamp,
                    src_updated_at = source.src_updated_at
            WHEN NOT MATCHED THEN
                INSERT (location_id, station_id, measurement_date,
                       pm25_avg, pm25_max, pm25_min, pm25_count,
                       pm10_avg, pm10_max, pm10_min, pm10_count,
                       no2_avg, no2_max, no2_min, no2_count,
                       so2_avg, so2_max, so2_min, so2_count,
                       co_avg, co_max, co_min, co_count,
                       o3_avg, o3_max, o3_min, o3_count,
                       total_measurements, data_completeness_pct,
                       ingestion_timestamp, src_created_at, src_updated_at)
                VALUES (source.location_id, source.station_id, source.measurement_date,
                       source.pm25_avg, source.pm25_max, source.pm25_min, source.pm25_count,
                       source.pm10_avg, source.pm10_max, source.pm10_min, source.pm10_count,
                       source.no2_avg, source.no2_max, source.no2_min, source.no2_count,
                       source.so2_avg, source.so2_max, source.so2_min, source.so2_count,
                       source.co_avg, source.co_max, source.co_min, source.co_count,
                       source.o3_avg, source.o3_max, source.o3_min, source.o3_count,
                       source.total_measurements, source.data_completeness_pct,
                       source.ingestion_timestamp, source.src_created_at, source.src_updated_at)
            """
            
            # Use execute_custom_merge for complex aggregation MERGE operation
            result = snow_conn.execute_custom_merge(
                source_data='FACT_OPENAQ_MEASUREMENTS',  # Just table name, method will add qualification
                target_table='FACT_AIR_QUALITY_DAILY_OPENAQ',  # Just table name, method will add qualification
                merge_sql=merge_sql,
                database_name='DE_TEST_DB',
                schema_name='DE_TEST_SCHEMA',
                ingestion_timestamp=ingestion_timestamp,
                current_date=current_date
            )
                
            return {
                'status': 'SUCCESS',
                'operation': 'CALCULATE daily OpenAQ aggregates',
                'rows_affected': result.get('affected_rows', 0),
                'date_processed': current_date,
                'merge_result': result
            }
        
        except Exception as e:
            raise AirflowException(f"Failed to calculate daily air quality aggregates: {str(e)}")

    # Task definitions
    ddl_setup = create_air_quality_tables()
    ref_data = populate_air_quality_reference_data()
    stations = register_air_quality_stations()
    
    # OpenAQ measurement pipeline (Raw sensor data)
    with TaskGroup("openaq_measurements_pipeline") as openaq_measurements_group:
        extract_openaq = extract_openaq_measurements()
        populate_sensors = populate_openaq_sensors(extract_openaq)
        load_openaq = load_openaq_measurements(extract_openaq)
        
        extract_openaq >> populate_sensors >> load_openaq
    
    # Daily aggregation pipeline (Calculate daily stats from OpenAQ measurements)
    with TaskGroup("daily_aggregation_pipeline") as daily_aggregation_group:
        daily_aggregates = calculate_daily_air_quality_aggregates()
    
    # Dependencies  
    ddl_setup >> ref_data >> stations >> openaq_measurements_group >> daily_aggregation_group

# Instantiate the DAG
air_pollution_pipeline_dag = air_pollution_data_pipeline()
