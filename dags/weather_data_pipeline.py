"""
Weather Data Pipeline DAG

This DAG orchestrates the complete weather data ingestion pipeline:
1. Creates tables and reference data
2. Ingests current weather conditions 
3. Ingests weather forecasts
4. Calculates daily aggregates
5. Supports historical backfill

Data Sources: Open-Meteo API (https://api.open-meteo.com/v1/forecast)
Location: London, UK
Warehouse: Snowflake (DE_TEST_DB.DE_TEST_SCHEMA)
"""

import json
import requests
import pandas as pd
import hashlib
from datetime import datetime, timedelta, date
from typing import Dict, List, Any, Optional
import logging

from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup
from sqlalchemy import text

from admin.connections.snowflake_connector import SnowflakeDWH

# Configuration
LONDON_COORDS = {
    'latitude': 51.5074,
    'longitude': -0.1278,
    'location_id': 'london_uk'
}

OPEN_METEO_BASE_URL = 'https://api.open-meteo.com/v1/forecast'
HISTORICAL_DAYS_BACKFILL = 7  # How many days back to backfill on first run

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
    dag_id='weather_data_ingestion_pipeline',
    description='Complete weather data ingestion pipeline for London, UK',
    schedule_interval='0 */6 * * *',  # Every 6 hours at minute 0 (00:00, 06:00, 12:00, 18:00 UTC)
    catchup=False,
    tags=['weather', 'open-meteo', 'ingestion', 'london'],
    max_active_runs=1,
)
def weather_data_pipeline():
    """
    ### Weather Data Ingestion Pipeline
    
    Complete pipeline for weather data ingestion:
    - DDL: Creates tables and reference data
    - Current Weather: Real-time conditions
    - Forecasts: Hourly and daily predictions
    - Daily Aggregates: Calculated summaries
    - Historical Backfill: Initial data population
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

    def call_open_meteo_api(params: Dict[str, Any]) -> Dict[str, Any]:
        """Call Open-Meteo API with error handling, retry logic, and validation"""
        try:
            # Add London coordinates
            params.update({
                'latitude': LONDON_COORDS['latitude'],
                'longitude': LONDON_COORDS['longitude'],
                'timezone': 'Europe/London'
            })
            
            logging.info(f"Calling Open-Meteo API with params: {params}")
            
            # Configure session with retry strategy
            session = requests.Session()
            
            # Add retry strategy for transient network issues
            from requests.adapters import HTTPAdapter
            from urllib3.util.retry import Retry
            
            retry_strategy = Retry(
                total=3,
                backoff_factor=2,
                status_forcelist=[429, 500, 502, 503, 504],
                allowed_methods=["GET"]
            )
            
            adapter = HTTPAdapter(max_retries=retry_strategy)
            session.mount("https://", adapter)
            session.mount("http://", adapter)
            
            response = session.get(
                OPEN_METEO_BASE_URL,
                params=params,
                timeout=60,  # Increased timeout
                headers={'User-Agent': 'Weather-Pipeline/1.0'},
                verify=True  # Explicit SSL verification
            )
            
            response.raise_for_status()
            
            data = response.json()
            
            # Validate response
            if 'error' in data and data['error']:
                raise AirflowException(f"API returned error: {data.get('reason', 'Unknown error')}")
            
            # Check if we have expected data
            required_fields = ['latitude', 'longitude', 'timezone']
            missing_fields = [field for field in required_fields if field not in data]
            if missing_fields:
                raise AirflowException(f"Missing required fields in API response: {missing_fields}")
            
            return data
            
        except requests.exceptions.SSLError as e:
            logging.error(f"SSL/TLS connection failed: {str(e)}")
            raise AirflowException(f"SSL connection failed - this may be a Docker network issue. Try restarting the container or check network connectivity: {str(e)}")
        except requests.exceptions.ConnectionError as e:
            logging.error(f"Connection error: {str(e)}")
            raise AirflowException(f"Network connection failed - check internet connectivity from Docker container: {str(e)}")
        except requests.exceptions.Timeout as e:
            logging.error(f"Request timeout: {str(e)}")
            raise AirflowException(f"API request timed out - Open-Meteo API may be slow or unreachable: {str(e)}")
        except requests.exceptions.RequestException as e:
            logging.error(f"Request failed: {str(e)}")
            raise AirflowException(f"API request failed: {str(e)}")
        except json.JSONDecodeError as e:
            logging.error(f"JSON decode error: {str(e)}")
            raise AirflowException(f"Failed to parse API response as JSON: {str(e)}")

    @task()
    def create_tables():
        """Create weather data warehouse tables"""
        return execute_sql_file(
            '/usr/local/airflow/dags/sql/weather_ddl.sql',
            'Create weather data warehouse tables'
        )

    @task()
    def populate_reference_data():
        """Populate weather codes and London location reference data"""
        weather_codes_result = execute_sql_file(
            '/usr/local/airflow/dags/sql/weather_codes_data.sql',
            'Populate weather codes reference data'
        )
        
        location_result = execute_sql_file(
            '/usr/local/airflow/dags/sql/london_location_data.sql',
            'Populate London location data'
        )
        
        return {
            "weather_codes": weather_codes_result,
            "location": location_result
        }

    @task()
    def extract_current_weather(**context):
        """Extract current weather conditions from Open-Meteo API"""
        
        # Get the run_id from Airflow context
        run_id = context['run_id']
        
        # Define all current weather parameters we want
        current_params = [
            'temperature_2m', 'relative_humidity_2m', 'apparent_temperature',
            'is_day', 'precipitation', 'rain', 'snowfall', 'weather_code',
            'cloud_cover', 'surface_pressure', 'wind_speed_10m', 
            'wind_direction_10m', 'wind_gusts_10m'
        ]
        
        params = {
            'current': ','.join(current_params),
            'temperature_unit': 'celsius',
            'wind_speed_unit': 'kmh',
            'precipitation_unit': 'mm'
        }
        
        api_response = call_open_meteo_api(params)
        
        # Extract current data
        current_data = api_response.get('current', {})
        if not current_data:
            raise AirflowException("No current weather data in API response")
        
        # Transform to our data model
        weather_record = {
            'location_name': LONDON_COORDS['location_id'],
            'recorded_at': current_data.get('time'),
            'temperature_c': current_data.get('temperature_2m'),
            'apparent_temperature_c': current_data.get('apparent_temperature'),
            'relative_humidity_pct': current_data.get('relative_humidity_2m'),
            'precipitation_mm': current_data.get('precipitation'),
            'rain_mm': current_data.get('rain'),
            'snowfall_cm': current_data.get('snowfall'),
            'weather_code': current_data.get('weather_code'),
            'cloud_cover_pct': current_data.get('cloud_cover'),
            'surface_pressure_hpa': current_data.get('surface_pressure'),
            'wind_speed_kmh': current_data.get('wind_speed_10m'),
            'wind_direction_deg': current_data.get('wind_direction_10m'),
            'wind_gusts_kmh': current_data.get('wind_gusts_10m'),
            'is_day': current_data.get('is_day') == 1,
            'ingestion_run_id': run_id
        }
        
        return {
            'status': 'SUCCESS',
            'records_extracted': 1,
            'api_response_metadata': {
                'latitude': api_response.get('latitude'),
                'longitude': api_response.get('longitude'),
                'elevation': api_response.get('elevation'),
                'timezone': api_response.get('timezone'),
                'generation_time_ms': api_response.get('generationtime_ms')
            },
            'weather_data': weather_record
        }

    @task()
    def load_current_weather(extract_result: Dict[str, Any]):
        """Load current weather data using merge_dataframe"""
        try:
            weather_data = extract_result['weather_data']
            
            snow_conn = get_snowflake_connection()
            
            # Get location mapping first
            location_df = snow_conn.query_to_pandas(
                query="SELECT location_id, location_name FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS"
            )
            
            # Convert weather data to DataFrame
            weather_df = pd.DataFrame([weather_data])
            
            # Merge with location data to get location_id
            weather_with_location = weather_df.merge(
                location_df,
                left_on='location_name',
                right_on='location_name',
                how='left'
            )
            
            # Add timestamp columns
            weather_with_location['ingestion_timestamp'] = pd.Timestamp.now()
            weather_with_location['src_created_at'] = pd.Timestamp.now()
            weather_with_location['src_updated_at'] = pd.Timestamp.now()
            
            # Select final columns for the current weather table
            final_weather_df = weather_with_location[[
                'location_id', 'recorded_at', 'temperature_c', 'apparent_temperature_c',
                'relative_humidity_pct', 'precipitation_mm', 'rain_mm', 'snowfall_cm',
                'weather_code', 'cloud_cover_pct', 'surface_pressure_hpa',
                'wind_speed_kmh', 'wind_direction_deg', 'wind_gusts_kmh', 'is_day',
                'ingestion_run_id', 'ingestion_timestamp', 'src_created_at', 'src_updated_at'
            ]]
            
            # Use merge_dataframe for UPSERT by location_id and recorded_at
            result = snow_conn.merge_dataframe(
                dataframe=final_weather_df,
                target_table='FACT_WEATHER_CURRENT',
                key_columns=['location_id', 'recorded_at'],
                database_name='DE_TEST_DB',
                schema_name='DE_TEST_SCHEMA'
            )
                
            return {
                'status': 'SUCCESS',
                'operation': 'UPSERT current weather',
                'rows_affected': result.get('affected_rows', 1),
                'location_name': weather_data['location_name'],
                'recorded_at': weather_data['recorded_at'],
                'merge_result': result
            }
                
        except Exception as e:
            raise AirflowException(f"Failed to load current weather data: {str(e)}")

    @task()
    def extract_hourly_forecasts(**context):
        """Extract 7-day hourly weather forecasts from Open-Meteo API"""
        
        # Get the run_id from Airflow context
        run_id = context['run_id']
        
        # Define hourly forecast parameters
        hourly_params = [
            'temperature_2m', 'relative_humidity_2m', 'apparent_temperature',
            'precipitation_probability', 'precipitation', 'rain', 'snowfall',
            'weather_code', 'cloud_cover', 'wind_speed_10m', 'wind_direction_10m',
            'wind_gusts_10m', 'surface_pressure', 'is_day'
        ]
        
        params = {
            'hourly': ','.join(hourly_params),
            'forecast_days': 7,  # 7 days ahead
            'temperature_unit': 'celsius',
            'wind_speed_unit': 'kmh',
            'precipitation_unit': 'mm'
        }
        
        api_response = call_open_meteo_api(params)
        
        # Extract and transform hourly data
        hourly_data = api_response.get('hourly', {})
        if not hourly_data or 'time' not in hourly_data:
            raise AirflowException("No hourly forecast data in API response")
        
        forecast_records = []
        forecast_created_at = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        for i, forecast_time in enumerate(hourly_data['time']):
            # Calculate lead time
            forecast_datetime = datetime.fromisoformat(forecast_time.replace('Z', '+00:00'))
            lead_hours = int((forecast_datetime - datetime.now().replace(tzinfo=forecast_datetime.tzinfo)).total_seconds() / 3600)
            
            # Generate efficient hash ID from key components
            hash_input = f"{LONDON_COORDS['location_id']}_{forecast_created_at}_{forecast_time}_{lead_hours}"
            forecast_hash = hashlib.md5(hash_input.encode()).hexdigest()
            
            record = {
                'forecast_hash': forecast_hash,
                'location_name': LONDON_COORDS['location_id'],
                'forecast_created_at': forecast_created_at,
                'forecast_valid_time': forecast_time,
                'forecast_lead_hours': lead_hours,
                'forecast_type': 'hourly',
                'temperature_c': hourly_data.get('temperature_2m', [None])[i],
                'apparent_temperature_c': hourly_data.get('apparent_temperature', [None])[i],
                'relative_humidity_pct': hourly_data.get('relative_humidity_2m', [None])[i],
                'precipitation_mm': hourly_data.get('precipitation', [None])[i],
                'precipitation_probability_pct': hourly_data.get('precipitation_probability', [None])[i],
                'rain_mm': hourly_data.get('rain', [None])[i],
                'snowfall_cm': hourly_data.get('snowfall', [None])[i],
                'weather_code': hourly_data.get('weather_code', [None])[i],
                'cloud_cover_pct': hourly_data.get('cloud_cover', [None])[i],
                'wind_speed_kmh': hourly_data.get('wind_speed_10m', [None])[i],
                'wind_direction_deg': hourly_data.get('wind_direction_10m', [None])[i],
                'wind_gusts_kmh': hourly_data.get('wind_gusts_10m', [None])[i],
                'pressure_msl_hpa': hourly_data.get('surface_pressure', [None])[i],
                'is_day': hourly_data.get('is_day', [None])[i] == 1 if hourly_data.get('is_day', [None])[i] is not None else None,
                'ingestion_run_id': run_id
            }
            
            forecast_records.append(record)
        
        return {
            'status': 'SUCCESS',
            'records_extracted': len(forecast_records),
            'forecast_created_at': forecast_created_at,
            'forecast_records': forecast_records
        }

    @task()
    def load_hourly_forecast(extract_result: Dict[str, Any]):
        """Load hourly forecast data using merge_dataframe for bulk processing"""
        try:
            forecast_records = extract_result['forecast_records']
            
            if not forecast_records:
                return {
                    'status': 'SUCCESS',
                    'operation': 'INSERT hourly forecasts',
                    'rows_affected': 0,
                    'message': 'No forecast records to insert'
                }
            
            snow_conn = get_snowflake_connection()
            
            # Get location mapping first
            location_df = snow_conn.query_to_pandas(
                query="SELECT location_id, location_name FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS"
            )
            
            # Convert forecast records to DataFrame
            forecasts_df = pd.DataFrame(forecast_records)
            
            # Merge with location data to get location_id
            forecasts_with_location = forecasts_df.merge(
                location_df,
                left_on='location_name',
                right_on='location_name',
                how='left'
            )
            
            # Add timestamp columns
            forecasts_with_location['ingestion_timestamp'] = pd.Timestamp.now()
            forecasts_with_location['src_created_at'] = pd.Timestamp.now()
            forecasts_with_location['src_updated_at'] = pd.Timestamp.now()
            
            # Select final columns for the forecast table
            final_forecasts_df = forecasts_with_location[[
                'location_id', 'forecast_hash', 'forecast_created_at', 'forecast_valid_time',
                'forecast_lead_hours', 'forecast_type', 'temperature_c', 'apparent_temperature_c',
                'relative_humidity_pct', 'precipitation_mm', 'precipitation_probability_pct',
                'rain_mm', 'snowfall_cm', 'weather_code', 'cloud_cover_pct', 'wind_speed_kmh',
                'wind_direction_deg', 'wind_gusts_kmh', 'pressure_msl_hpa', 'is_day',
                'ingestion_run_id', 'ingestion_timestamp', 'src_created_at', 'src_updated_at'
            ]]
            
            # Use merge_dataframe for bulk UPSERT (INSERT only for new forecasts by hash)
            # Since forecasts are immutable by hash, we only need INSERT behavior
            result = snow_conn.merge_dataframe(
                dataframe=final_forecasts_df,
                target_table='FACT_WEATHER_FORECAST',
                key_columns=['forecast_hash'],
                database_name='DE_TEST_DB',
                schema_name='DE_TEST_SCHEMA'
            )
            
            return {
                'status': 'SUCCESS',
                'operation': 'INSERT hourly forecasts',
                'rows_affected': result.get('affected_rows', len(forecast_records)),
                'forecast_created_at': extract_result['forecast_created_at'],
                'forecast_range': f"{forecast_records[0]['forecast_valid_time']} to {forecast_records[-1]['forecast_valid_time']}",
                'merge_result': result
            }
                
        except Exception as e:
            raise AirflowException(f"Failed to load forecast data: {str(e)}")

    @task()
    def extract_daily_forecasts(**context):
        """Extract daily weather forecast aggregates from Open-Meteo API"""
        
        # Get the run_id from Airflow context
        run_id = context['run_id']
        
        # Define daily forecast parameters
        daily_params = [
            'temperature_2m_max', 'temperature_2m_min', 'temperature_2m_mean',
            'apparent_temperature_max', 'apparent_temperature_min', 'apparent_temperature_mean',
            'precipitation_sum', 'rain_sum', 'snowfall_sum', 'precipitation_hours',
            'precipitation_probability_max', 'precipitation_probability_mean',
            'weather_code', 'sunshine_duration', 'daylight_duration',
            'wind_speed_10m_max', 'wind_gusts_10m_max', 'wind_direction_10m_dominant',
            'sunrise', 'sunset', 'uv_index_max', 'shortwave_radiation_sum', 
            'et0_fao_evapotranspiration'
        ]
        
        params = {
            'daily': ','.join(daily_params),
            'forecast_days': 16,  # Up to 16 days daily forecast
            'temperature_unit': 'celsius',
            'wind_speed_unit': 'kmh',
            'precipitation_unit': 'mm',
            'timezone': 'Europe/London'
        }
        
        api_response = call_open_meteo_api(params)
        
        # Extract daily data
        daily_data = api_response.get('daily', {})
        if not daily_data or 'time' not in daily_data:
            raise AirflowException("No daily forecast data in API response")
        
        daily_records = []
        
        for i, forecast_date in enumerate(daily_data['time']):
            # Extract sunrise and sunset times (parse ISO datetime and get time only)
            sunrise_iso = daily_data.get('sunrise', [None])[i]
            sunset_iso = daily_data.get('sunset', [None])[i]
            
            # Convert ISO datetime to time-only format for Snowflake TIME columns
            sunrise_time = None
            sunset_time = None
            
            if sunrise_iso:
                try:
                    sunrise_dt = datetime.fromisoformat(sunrise_iso.replace('Z', '+00:00'))
                    sunrise_time = sunrise_dt.strftime('%H:%M:%S')
                except:
                    sunrise_time = None
                    
            if sunset_iso:
                try:
                    sunset_dt = datetime.fromisoformat(sunset_iso.replace('Z', '+00:00'))
                    sunset_time = sunset_dt.strftime('%H:%M:%S')
                except:
                    sunset_time = None
            
            record = {
                'location_name': LONDON_COORDS['location_id'],
                'date_local': forecast_date,
                'temp_max_c': daily_data.get('temperature_2m_max', [None])[i],
                'temp_min_c': daily_data.get('temperature_2m_min', [None])[i],
                'temp_mean_c': daily_data.get('temperature_2m_mean', [None])[i],
                'apparent_temp_max_c': daily_data.get('apparent_temperature_max', [None])[i],
                'apparent_temp_min_c': daily_data.get('apparent_temperature_min', [None])[i],
                'apparent_temp_mean_c': daily_data.get('apparent_temperature_mean', [None])[i],
                'precipitation_sum_mm': daily_data.get('precipitation_sum', [None])[i],
                'rain_sum_mm': daily_data.get('rain_sum', [None])[i],
                'snowfall_sum_cm': daily_data.get('snowfall_sum', [None])[i],
                'precipitation_hours': daily_data.get('precipitation_hours', [None])[i],
                'precipitation_probability_max_pct': daily_data.get('precipitation_probability_max', [None])[i],
                'precipitation_probability_mean_pct': daily_data.get('precipitation_probability_mean', [None])[i],
                'weather_code': daily_data.get('weather_code', [None])[i],
                'sunshine_duration_sec': daily_data.get('sunshine_duration', [None])[i],
                'daylight_duration_sec': daily_data.get('daylight_duration', [None])[i],
                'wind_speed_max_kmh': daily_data.get('wind_speed_10m_max', [None])[i],
                'wind_gusts_max_kmh': daily_data.get('wind_gusts_10m_max', [None])[i],
                'wind_direction_dominant_deg': daily_data.get('wind_direction_10m_dominant', [None])[i],
                'sunrise_time': sunrise_time,
                'sunset_time': sunset_time,
                'uv_index_max': daily_data.get('uv_index_max', [None])[i],
                'shortwave_radiation_sum_mj_m2': daily_data.get('shortwave_radiation_sum', [None])[i],
                'et0_fao_evapotranspiration_mm': daily_data.get('et0_fao_evapotranspiration', [None])[i],
                'ingestion_run_id': run_id
            }
            
            daily_records.append(record)
        
        return {
            'status': 'SUCCESS',
            'records_extracted': len(daily_records),
            'daily_records': daily_records
        }

    @task()
    def load_daily_forecast(extract_result: Dict[str, Any]):
        """Load daily forecast data using merge_dataframe for bulk processing"""
        try:
            daily_records = extract_result['daily_records']
            
            if not daily_records:
                return {
                    'status': 'SUCCESS',
                    'operation': 'UPSERT daily forecasts',
                    'rows_affected': 0,
                    'message': 'No daily records to process'
                }
            
            snow_conn = get_snowflake_connection()
            
            # Get location mapping
            location_df = snow_conn.query_to_pandas(
                query="SELECT location_id, location_name FROM DE_TEST_DB.DE_TEST_SCHEMA.DIM_LOCATIONS"
            )
            
            # Convert daily records to DataFrame
            daily_df = pd.DataFrame(daily_records)
            
            # Merge with location data to get location_id
            daily_with_location = daily_df.merge(
                location_df,
                left_on='location_name',
                right_on='location_name',
                how='left'
            )
            
            # Add timestamp columns
            daily_with_location['ingestion_timestamp'] = pd.Timestamp.now()
            daily_with_location['src_created_at'] = pd.Timestamp.now()
            daily_with_location['src_updated_at'] = pd.Timestamp.now()
            
            # Select final columns for the daily forecast table
            final_daily_df = daily_with_location[[
                'location_id', 'date_local', 'temp_max_c', 'temp_min_c', 'temp_mean_c',
                'apparent_temp_max_c', 'apparent_temp_min_c', 'apparent_temp_mean_c',
                'precipitation_sum_mm', 'rain_sum_mm', 'snowfall_sum_cm', 'precipitation_hours',
                'precipitation_probability_max_pct', 'precipitation_probability_mean_pct',
                'weather_code', 'sunshine_duration_sec', 'daylight_duration_sec',
                'wind_speed_max_kmh', 'wind_gusts_max_kmh', 'wind_direction_dominant_deg',
                'sunrise_time', 'sunset_time', 'uv_index_max', 'shortwave_radiation_sum_mj_m2',
                'et0_fao_evapotranspiration_mm', 'ingestion_run_id', 'ingestion_timestamp',
                'src_created_at', 'src_updated_at'
            ]]
            
            # Use merge_dataframe for bulk UPSERT by location_id and date_local
            result = snow_conn.merge_dataframe(
                dataframe=final_daily_df,
                target_table='FACT_WEATHER_DAILY',
                key_columns=['location_id', 'date_local'],
                database_name='DE_TEST_DB',
                schema_name='DE_TEST_SCHEMA'
            )
            
            return {
                'status': 'SUCCESS',
                'operation': 'UPSERT daily forecasts',
                'rows_affected': result.get('affected_rows', len(daily_records)),
                'records_processed': len(daily_records),
                'date_range': f"{daily_records[0]['date_local']} to {daily_records[-1]['date_local']}",
                'merge_result': result
            }
            
        except Exception as e:
            raise AirflowException(f"Failed to load daily forecast data: {str(e)}")

    # Task definitions
    ddl_setup = create_tables()
    ref_data = populate_reference_data()
    
    # Current weather pipeline
    with TaskGroup("current_weather_pipeline") as current_weather_group:
        extract_current = extract_current_weather()
        load_current = load_current_weather(extract_current)
        
        extract_current >> load_current
    
    # Forecast pipeline
    with TaskGroup("forecast_pipeline") as forecast_group:
        # Hourly forecasts
        extract_hourly = extract_hourly_forecasts()
        load_hourly = load_hourly_forecast(extract_hourly)
        
        # Daily forecasts
        extract_daily = extract_daily_forecasts()
        load_daily = load_daily_forecast(extract_daily)
        
        # Dependencies within forecast group
        extract_hourly >> load_hourly
        extract_daily >> load_daily
    
    # Dependencies
    ddl_setup >> ref_data >> [current_weather_group, forecast_group]

# Instantiate the DAG
weather_pipeline_dag = weather_data_pipeline()