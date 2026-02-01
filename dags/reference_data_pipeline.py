"""
Reference Data Pipeline DAG - London Focus

This DAG extracts and loads static reference data focused on London and UK:
- UK country data from REST Countries API
- Relevant European countries for context
- Other London-relevant reference datasets as needed

Author: Data Engineering Team
Created: 2026-02-01
"""

import logging
import json
import requests
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
from airflow import DAG
from airflow.decorators import task, task_group
from airflow.models import Variable
from airflow.exceptions import AirflowException
from admin.connections.snowflake_connector import SnowflakeDWH

# DAG Configuration
DAG_ID = "london_reference_data_pipeline"
SCHEDULE_INTERVAL = "0 2 * * 0"  # Weekly on Sunday at 2 AM UTC
MAX_ACTIVE_RUNS = 1
CATCHUP = False

# Default arguments
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=30),
}

# Snowflake schema
SCHEMA = 'DE_TEST_DB.DE_TEST_SCHEMA'

# London-focused country codes (UK + key European neighbors for context)
LONDON_RELEVANT_COUNTRIES = [
    'GB',  # United Kingdom (primary focus)
    'IE',  # Ireland
    'FR',  # France
    'NL',  # Netherlands
    'BE',  # Belgium
    'DE',  # Germany
    'NO',  # Norway
    'DK',  # Denmark
    'SE',  # Sweden
    'ES',  # Spain
    'IT',  # Italy
]

# Create DAG
dag = DAG(
    DAG_ID,
    default_args=default_args,
    description='Extract and load London-focused reference data from various APIs',
    schedule_interval=SCHEDULE_INTERVAL,
    max_active_runs=MAX_ACTIVE_RUNS,
    catchup=CATCHUP,
    tags=['london', 'reference_data', 'dimension_tables', 'uk_data'],
)

def get_snowflake_connection():
    """Get Snowflake connection using custom connector"""
    return SnowflakeDWH(
        secret_name='snowflake_credential_secret'
    )

def execute_sql_file(sql_file_path: str) -> Dict[str, Any]:
    """Execute SQL file against Snowflake using snowflake_connector methods"""
    logging.info(f"Executing SQL file: {sql_file_path}")
    
    try:
        with open(sql_file_path, 'r') as file:
            sql_content = file.read()
        
        # Split SQL statements by semicolon and execute each separately
        statements = [stmt.strip() for stmt in sql_content.split(';') if stmt.strip()]
        
        successful_statements = 0
        for i, statement in enumerate(statements, 1):
            logging.info(f"Executing statement {i}/{len(statements)}: {statement[:100]}...")
            
            # Use a fresh connection for each statement to avoid connection state issues
            snow_conn = get_snowflake_connection()
            
            try:
                # Use the engine approach directly since execute_query has issues
                engine = snow_conn.get_engine(database='DE_TEST_DB', schema='DE_TEST_SCHEMA')
                with engine.connect() as connection:
                    from sqlalchemy import text
                    connection.execute(text(statement))
                    # DDL statements are auto-committed, no need for manual commit
                
                successful_statements += 1
                logging.info(f"Successfully executed statement {i}/{len(statements)}")
                
            except Exception as stmt_error:
                logging.error(f"Failed to execute statement {i}/{len(statements)}: {stmt_error}")
                raise AirflowException(f"Statement {i} execution failed: {stmt_error}")
            finally:
                if hasattr(snow_conn, 'engine') and snow_conn.engine:
                    snow_conn.engine.dispose()
        
        logging.info(f"Successfully executed {successful_statements}/{len(statements)} SQL statements from file: {sql_file_path}")
        
        return {'status': 'SUCCESS', 'sql_file': sql_file_path, 'statements_executed': successful_statements}
        
    except Exception as e:
        logging.error(f"Failed to execute SQL file {sql_file_path}: {e}")
        raise AirflowException(f"SQL file execution failed: {e}")

# REST Countries API settings
COUNTRIES_API_BASE_URL = 'https://restcountries.com/v3.1'
# API allows max 10 fields - prioritize most important ones
COUNTRIES_API_FIELDS_BASIC = 'name,cca2,cca3,independent,capital,region,population,area,currencies,flags'
COUNTRIES_API_FIELDS_EXTENDED = 'ccn3,unMember,subregion,languages'

@task(dag=dag)
def create_countries_table() -> Dict[str, Any]:
    """Create DIM_COUNTRIES table and view using DDL file"""
    import os
    
    # Use the same hardcoded path pattern as other DAGs
    ddl_file_path = '/usr/local/airflow/dags/sql/countries_ddl.sql'
    
    if not os.path.exists(ddl_file_path):
        raise AirflowException(f"DDL file not found: {ddl_file_path}")
        
    return execute_sql_file(ddl_file_path)

@task(dag=dag)
def extract_countries_data() -> Dict[str, Any]:
    """
    Extract London-relevant countries data from REST Countries API
    Focuses on UK and key European countries for context
    
    Returns:
        Dict containing countries data and processing metadata
    """
    try:
        # Get current run metadata
        current_timestamp = datetime.utcnow()
        run_id = f"scheduled_{current_timestamp.strftime('%Y%m%d_%H%M%S')}"
        
        logging.info(f"Starting London-focused countries data extraction - Run ID: {run_id}")
        logging.info(f"Extracting {len(LONDON_RELEVANT_COUNTRIES)} London-relevant countries: {', '.join(LONDON_RELEVANT_COUNTRIES)}")
        
        # Call REST Countries API to get London-relevant countries
        country_codes = ','.join(LONDON_RELEVANT_COUNTRIES)
        api_url_basic = f"{COUNTRIES_API_BASE_URL}/alpha?codes={country_codes}&fields={COUNTRIES_API_FIELDS_BASIC}"
        logging.info(f"Calling REST Countries API (basic): {api_url_basic}")
        
        response_basic = requests.get(api_url_basic, timeout=30)
        response_basic.raise_for_status()
        
        countries_basic = response_basic.json()
        logging.info(f"Retrieved {len(countries_basic)} countries (basic data) from API")
        
        # Get extended data for specific fields
        api_url_extended = f"{COUNTRIES_API_BASE_URL}/alpha?codes={country_codes}&fields=cca2,{COUNTRIES_API_FIELDS_EXTENDED}"
        logging.info(f"Calling REST Countries API (extended): {api_url_extended}")
        
        response_extended = requests.get(api_url_extended, timeout=30)
        response_extended.raise_for_status()
        
        countries_extended = response_extended.json()
        logging.info(f"Retrieved {len(countries_extended)} countries (extended data) from API")
        
        # Create lookup for extended data
        extended_lookup = {country.get('cca2'): country for country in countries_extended}
        
        # Process countries data by merging basic and extended info
        processed_countries = []
        
        for country in countries_basic:
            try:
                # Get extended data for this country
                cca2 = country.get('cca2', '')
                extended_data = extended_lookup.get(cca2, {})
                # Extract basic information
                cca3 = country.get('cca3', '')
                ccn3 = extended_data.get('ccn3', '')
                
                # Extract names
                name_info = country.get('name', {})
                common_name = name_info.get('common', '')
                official_name = name_info.get('official', '')
                native_names = json.dumps(name_info.get('nativeName', {}))
                
                # Extract geographic info
                region = country.get('region', '')
                subregion = extended_data.get('subregion', '')
                capitals = country.get('capital', [])
                capital = capitals[0] if capitals else ''
                all_capitals = json.dumps(capitals) if capitals else '[]'
                
                # Extract demographics
                population = country.get('population', 0)
                area = country.get('area', 0.0)
                
                # Extract political status
                is_independent = country.get('independent', False)
                is_un_member = extended_data.get('unMember', False)
                
                # Extract currencies
                currencies = country.get('currencies', {})
                currencies_json = json.dumps(currencies)
                
                # Extract languages (from extended data)
                languages = extended_data.get('languages', {})
                languages_json = json.dumps(languages)
                
                # Extract flag information
                flags = country.get('flags', {})
                flag_png_url = flags.get('png', '')
                flag_svg_url = flags.get('svg', '')
                flag_alt_description = flags.get('alt', '')
                
                # Skip if essential fields are missing
                if not common_name or not cca2:
                    logging.warning(f"Skipping country with missing essential data: {country}")
                    continue
                
                processed_country = {
                    'cca2': cca2,
                    'cca3': cca3,
                    'ccn3': ccn3 if ccn3 else None,
                    'common_name': common_name[:200],
                    'official_name': official_name[:500] if official_name else None,
                    'native_names': native_names,
                    'region': region[:100] if region else None,
                    'subregion': subregion[:100] if subregion else None,
                    'capital': capital[:200] if capital else None,
                    'all_capitals': all_capitals,
                    'population': population if population else None,
                    'area': float(area) if area else None,
                    'is_independent': bool(is_independent),
                    'is_un_member': bool(is_un_member),
                    'currencies': currencies_json,
                    'languages': languages_json,
                    'flag_png_url': flag_png_url[:500] if flag_png_url else None,
                    'flag_svg_url': flag_svg_url[:500] if flag_svg_url else None,
                    'flag_alt_description': flag_alt_description,
                    'ingestion_timestamp': current_timestamp,
                    'src_created_at': current_timestamp,
                    'src_updated_at': current_timestamp
                }
                
                processed_countries.append(processed_country)
                
            except Exception as e:
                logging.error(f"Error processing country {country.get('name', {}).get('common', 'Unknown')}: {e}")
                continue
        
        logging.info(f"Successfully processed {len(processed_countries)} London-relevant countries")
        
        return {
            'status': 'SUCCESS',
            'countries_data': processed_countries,
            'total_countries': len(processed_countries),
            'london_relevant_countries': LONDON_RELEVANT_COUNTRIES,
            'run_id': run_id,
            'extraction_timestamp': current_timestamp.isoformat()
        }
        
    except requests.exceptions.RequestException as e:
        logging.error(f"API request failed: {e}")
        raise AirflowException(f"Failed to fetch countries data from API: {e}")
    except Exception as e:
        logging.error(f"Countries extraction failed: {e}")
        raise AirflowException(f"Countries data extraction failed: {e}")


@task(dag=dag)
def load_countries_to_snowflake(extraction_result: Dict[str, Any]) -> Dict[str, Any]:
    """
    Load London-relevant countries data to Snowflake DIM_COUNTRIES table
    
    Args:
        extraction_result: Result from extract_countries_data task
        
    Returns:
        Dict with loading results
    """
    try:
        countries_data = extraction_result['countries_data']
        total_countries = len(countries_data)
        
        logging.info(f"Loading {total_countries} London-relevant countries to Snowflake")
        
        # Get Snowflake connection using custom connector
        snow_conn = get_snowflake_connection()
        
        # Get location_id for London (to link with UK) using query_to_pandas method
        location_query = "SELECT location_id FROM DIM_LOCATIONS WHERE location_name = 'london_uk'"
        location_df = snow_conn.query_to_pandas(
            query=location_query,
            database='DE_TEST_DB',
            schema='DE_TEST_SCHEMA'
        )
        
        london_location_id = location_df.iloc[0]['location_id'] if not location_df.empty else None
        logging.info(f"London location_id: {london_location_id}")
        # Convert countries data to pandas DataFrame
        import pandas as pd
        
        # Prepare countries data with location_id
        countries_for_df = []
        for country in countries_data:
            # Determine location_id: Only UK gets linked to London (location_id = 1)
            country_location_id = london_location_id if country.get('cca2') == 'GB' else None
            
            # Add location_id to country record
            country_with_location = {**country, 'location_id': country_location_id}
            countries_for_df.append(country_with_location)
            
            if country.get('cca2') == 'GB':
                logging.info(f"Linked UK to London location_id: {country_location_id}")
        
        # Create DataFrame
        countries_df = pd.DataFrame(countries_for_df)
        
        # Use the new merge_dataframe method for efficient UPSERT operation
        # This handles staging table creation, data loading, merge execution, and cleanup automatically
        merge_result = snow_conn.merge_dataframe(
            dataframe=countries_df,
            target_table='DIM_COUNTRIES',
            schema_name='DE_TEST_SCHEMA',
            database_name='DE_TEST_DB', 
            key_columns=['cca2'],  # Primary key for matching records
            update_columns=[  # Columns to update on match
                'location_id', 'cca3', 'ccn3', 'common_name', 'official_name', 
                'native_names', 'region', 'subregion', 'capital', 'all_capitals',
                'population', 'area', 'is_independent', 'is_un_member', 
                'currencies', 'languages', 'flag_png_url', 'flag_svg_url', 
                'flag_alt_description', 'ingestion_timestamp', 'src_updated_at'
            ]
        )
        
        if merge_result.get('success'):
            countries_loaded = merge_result.get('affected_rows', len(countries_df))
            logging.info(f"Successfully merged {countries_loaded} countries using merge_dataframe method")
        else:
            logging.error(f"merge_dataframe failed: {merge_result}")
            raise AirflowException(f"Failed to merge countries data: {merge_result}")
        
        # Get final counts using query_to_pandas method
        count_query = "SELECT COUNT(*) as total_countries FROM DIM_COUNTRIES"
        count_df = snow_conn.query_to_pandas(
            query=count_query,
            database='DE_TEST_DB',
            schema='DE_TEST_SCHEMA'
        )
        final_count = count_df.iloc[0]['total_countries'] if not count_df.empty else 0
        
        return {
            'status': 'SUCCESS',
            'countries_processed': total_countries,
            'countries_loaded': countries_loaded,
            'total_countries_in_db': final_count,
            'load_timestamp': datetime.utcnow().isoformat()
        }
            
    except Exception as e:
        logging.error(f"Failed to load countries data to Snowflake: {e}")
        raise AirflowException(f"Countries data loading failed: {e}")


@task_group(dag=dag)
def london_countries_reference_data():
    """Task group for London-relevant countries reference data processing"""
    
    # Create countries table and view
    ddl_result = create_countries_table()
    
    # Extract London-relevant countries data from REST Countries API
    countries_data = extract_countries_data()
    
    # Load countries data to Snowflake
    load_result = load_countries_to_snowflake(countries_data)
    
    # Set dependencies
    ddl_result >> countries_data >> load_result
    
    return load_result


# Define the main task flow
countries_pipeline = london_countries_reference_data()