"""
London News Data Pipeline DAG

This DAG orchestrates the complete London news ingestion pipeline using NewsAPI:
1. Creates news data tables and reference data
2. Extracts London-related news articles from multiple sources
3. Processes news sources and article metadata
4. Calculates daily news summary statistics
5. Complements the air pollution data with contextual news information

Data Source: NewsAPI (https://newsapi.org/)
Location: London, UK
Warehouse: Snowflake (DE_TEST_DB.DE_TEST_SCHEMA)
"""

import json
import requests
import hashlib
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
import logging

from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup

from admin.connections.snowflake_connector import SnowflakeDWH

# News API Configuration
NEWS_API_BASE_URL = 'https://newsapi.org/v2'

def get_news_api_token():
    """Get News API token from Airflow variable"""
    try:
        from airflow.models import Variable
        return Variable.get("newsapi_secret")
    except Exception as e:
        raise AirflowException(f"Failed to retrieve NewsAPI secret from Airflow variables: {str(e)}")

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=3),
}

@dag(
    default_args=default_args,
    dag_id='london_news_data_pipeline',
    description='Complete London news data ingestion pipeline using NewsAPI',
    schedule_interval='0 */8 * * *',  # Every 8 hours (3 times per day)
    catchup=False,
    tags=['news', 'london', 'newsapi', 'ingestion'],
    max_active_runs=1,
)
def london_news_data_pipeline():
    """
    ### London News Data Ingestion Pipeline
    
    Complete pipeline for London news data ingestion:
    - DDL: Creates news tables and reference data
    - News Extraction: Gets latest London news from multiple sources
    - Source Management: Tracks news sources and metadata
    - Daily Summaries: Calculates news statistics and trends
    """

    def get_snowflake_connection():
        """Get Snowflake connection using custom connector"""
        return SnowflakeDWH(
            source='airflow',
            secret_type='variables',
            secret_name='snowflake_credential_secret'
        )

    def execute_sql_file(file_path: str, description: str) -> Dict[str, Any]:
        """Execute SQL file against Snowflake with transaction handling"""
        try:
            with open(file_path, 'r') as file:
                sql_content = file.read()
            
            # Split SQL statements by semicolon and execute each separately
            statements = [stmt.strip() for stmt in sql_content.split(';') if stmt.strip()]
            
            successful_statements = 0
            for i, statement in enumerate(statements, 1):
                logging.info(f"Executing statement {i}/{len(statements)}: {statement[:100]}...")
                
                # Use a fresh connection for each statement
                snow_conn = get_snowflake_connection()
                
                try:
                    # Use the engine approach directly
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
            
            logging.info(f"Successfully executed {successful_statements}/{len(statements)} SQL statements for {description}")
            
            return {
                "status": "SUCCESS",
                "description": description,
                "statements_executed": successful_statements
            }
                    
        except Exception as e:
            raise AirflowException(f"SQL execution failed for {file_path}: {str(e)}")

    def call_news_api(query: str = 'London', page_size: int = 50) -> Dict[str, Any]:
        """Call News API to get London-related news"""
        try:
            url = f"{NEWS_API_BASE_URL}/everything"
            headers = {
                'X-API-Key': get_news_api_token(),
                'Content-Type': 'application/json',
                'User-Agent': 'London-News-Pipeline/1.0'
            }
            
            # Parameters for London news
            params = {
                'q': query,
                'language': 'en',
                'sortBy': 'publishedAt',
                'pageSize': min(page_size, 100),  # API limit is 100
                'domains': 'bbc.co.uk,theguardian.com,independent.co.uk,standard.co.uk,timeout.com,mylondon.news'
            }
            
            logging.info(f"Calling News API for query: {query}")
            
            response = requests.get(
                url,
                headers=headers,
                params=params,
                timeout=30
            )
            
            response.raise_for_status()
            
            data = response.json()
            
            # Debug: Log API response structure
            logging.info(f"News API response - Status: {data.get('status')}, Total Results: {data.get('totalResults')}, Articles: {len(data.get('articles', []))}")
            
            # Validate response
            if data.get('status') != 'ok':
                raise AirflowException(f"News API returned error status: {data.get('status')}")
            
            if 'articles' not in data:
                raise AirflowException("No articles field in News API response")
            
            return data
            
        except requests.exceptions.RequestException as e:
            raise AirflowException(f"News API request failed: {str(e)}")
        except json.JSONDecodeError as e:
            raise AirflowException(f"Failed to parse News API response as JSON: {str(e)}")

    @task()
    def create_news_tables():
        """Create news data warehouse tables"""
        return execute_sql_file(
            '/usr/local/airflow/dags/sql/news_ddl.sql',
            'Create news data warehouse tables'
        )

    @task()
    def extract_london_news(**context):
        """Extract London news from News API"""
        
        # Get the run_id from Airflow context
        run_id = context['run_id']
        current_timestamp = datetime.now()
        
        article_records = []
        source_records = []
        
        # Different query terms to get comprehensive London news
        queries = [
            'London AND (air quality OR pollution OR environment)',
            'London AND (transport OR traffic OR TfL)',
            'London AND (health OR NHS OR hospitals)',
            'London AND (housing OR property)',
            'London AND (economy OR business OR finance)',
            'London'  # General London news
        ]
        
        for query in queries:
            try:
                # Call News API for this query
                response_data = call_news_api(query, page_size=20)  # 20 articles per query
                
                articles = response_data.get('articles', [])
                
                if not articles:
                    logging.warning(f"No articles found for query: {query}")
                    continue
                
                logging.info(f"Processing {len(articles)} articles for query: {query}")
                
                # Process each article
                for article in articles:
                    try:
                        # Extract article data
                        title = (article.get('title') or '').strip()
                        description = (article.get('description') or '').strip()
                        content = (article.get('content') or '').strip()
                        url = (article.get('url') or '').strip()
                        url_to_image = (article.get('urlToImage') or '').strip()
                        published_at_str = article.get('publishedAt', '')
                        author = (article.get('author') or '').strip()
                        
                        # Skip if essential fields are missing
                        if not title or not url:
                            logging.debug(f"Skipping article with missing title or URL")
                            continue
                        
                        # Skip duplicates by URL
                        if any(record['article_url'] == url for record in article_records):
                            logging.debug(f"Skipping duplicate article: {url}")
                            continue
                        
                        # Parse published timestamp
                        published_at = None
                        if published_at_str:
                            try:
                                # Remove 'Z' and parse
                                published_at = datetime.strptime(published_at_str.replace('Z', ''), '%Y-%m-%dT%H:%M:%S')
                            except ValueError:
                                published_at = current_timestamp
                        else:
                            published_at = current_timestamp
                        
                        # Calculate word count from content
                        word_count = len(content.split()) if content else 0
                        if word_count == 0 and description:
                            word_count = len(description.split())
                        
                        # Process source information
                        source_info = article.get('source', {})
                        source_external_id = (source_info.get('id') or '').strip()
                        source_name = (source_info.get('name') or '').strip()
                        
                        if not source_external_id and source_name:
                            # Create ID from name if not provided
                            source_external_id = source_name.lower().replace(' ', '-').replace('.', '').replace(',', '')
                        
                        # Create URL hash for uniqueness
                        url_hash = hashlib.sha256(url.encode()).hexdigest()[:16]
                        
                        # Create article record
                        article_record = {
                            'article_url': url,
                            'article_url_hash': url_hash,
                            'headline': title[:1000],  # Truncate if too long
                            'description': description[:2000] if description else None,
                            'article_content': content[:5000] if content else None,  # Truncate content
                            'author': author[:500] if author else None,
                            'published_at': published_at,
                            'published_at_local': published_at,  # Same as UTC for now
                            'url_to_image': url_to_image if url_to_image else None,
                            'word_count': word_count,
                            'query_used': query,
                            'ingestion_run_id': run_id,
                            'source_external_id': source_external_id,
                            'source_name': source_name
                        }
                        
                        article_records.append(article_record)
                        
                        # Create source record if not already exists
                        if source_external_id and not any(s['source_external_id'] == source_external_id for s in source_records):
                            # Extract domain from URL for source metadata
                            source_url = None
                            try:
                                from urllib.parse import urlparse
                                parsed = urlparse(url)
                                source_url = f"{parsed.scheme}://{parsed.netloc}" if parsed.netloc else None
                            except Exception:
                                source_url = None
                            
                            source_record = {
                                'source_external_id': source_external_id,
                                'source_name': source_name,
                                'source_description': f"News source: {source_name}",
                                'source_url': source_url,
                                'source_category': 'news',
                                'source_language': 'en',
                                'source_country': 'gb'
                            }
                            source_records.append(source_record)
                        
                    except Exception as e:
                        logging.error(f"Error processing article: {e}")
                        continue
                
                logging.info(f"✅ Processed {len([a for a in article_records if a['query_used'] == query])} articles for query: {query}")
                
            except Exception as e:
                logging.error(f"Failed to extract news for query '{query}': {str(e)}")
                continue
        
        # Remove duplicates by URL
        unique_articles = []
        seen_urls = set()
        for article in article_records:
            if article['article_url'] not in seen_urls:
                unique_articles.append(article)
                seen_urls.add(article['article_url'])
        
        return {
            'status': 'SUCCESS',
            'article_records': unique_articles,
            'source_records': source_records,
            'queries_processed': len(queries),
            'total_articles': len(unique_articles),
            'unique_sources': len(source_records)
        }


    @task()
    def populate_news_sources(extract_result: Dict[str, Any]):
        """Populate DIM_NEWS_SOURCES dimension table"""
        try:
            source_records = extract_result['source_records']
            
            if not source_records:
                return {
                    'status': 'SUCCESS',
                    'operation': 'POPULATE news sources dimension',
                    'rows_affected': 0,
                    'message': 'No source records to process'
                }
            
            snow_conn = get_snowflake_connection()
            
            # Convert source records to DataFrame
            import pandas as pd
            
            # Prepare source data with required fields
            sources_for_df = []
            for record in source_records:
                source_data = {
                    'source_external_id': record['source_external_id'],
                    'source_name': record['source_name'],
                    'source_description': record['source_description'],
                    'source_url': record['source_url'],
                    'source_category': record['source_category'],
                    'source_language': record['source_language'],
                    'source_country': record['source_country'],
                    'is_active': True,
                    'src_created_at': datetime.now(),
                    'src_updated_at': datetime.now()
                }
                sources_for_df.append(source_data)
            
            sources_df = pd.DataFrame(sources_for_df)
            
            # Use merge_dataframe method for efficient UPSERT operation
            merge_result = snow_conn.merge_dataframe(
                dataframe=sources_df,
                target_table='DIM_NEWS_SOURCES',
                schema_name='DE_TEST_SCHEMA',
                database_name='DE_TEST_DB',
                key_columns=['source_external_id'],  # Primary key for matching
                update_columns=[  # Columns to update on match
                    'source_name', 'source_description', 'source_url', 
                    'source_category', 'source_language', 'source_country', 
                    'is_active', 'src_updated_at'
                ]
            )
            
            if merge_result.get('success'):
                rows_affected = merge_result.get('affected_rows', len(sources_df))
                logging.info(f"Successfully merged {rows_affected} news sources using merge_dataframe method")
            else:
                logging.error(f"merge_dataframe failed: {merge_result}")
                raise AirflowException(f"Failed to merge news sources: {merge_result}")
                        
            return {
                'status': 'SUCCESS',
                'operation': 'POPULATE news sources dimension',
                'rows_affected': rows_affected,
                'message': f'Successfully processed {rows_affected} news sources'
            }
                    
        except Exception as e:
            raise AirflowException(f"Failed to populate news sources dimension: {str(e)}")

    @task()
    def load_news_articles(extract_result: Dict[str, Any]):
        """Load news articles to Snowflake"""
        try:
            article_records = extract_result['article_records']
            
            if not article_records:
                return {
                    'status': 'SUCCESS',
                    'operation': 'LOAD news articles',
                    'rows_affected': 0,
                    'message': 'No article records to process'
                }
            
            snow_conn = get_snowflake_connection()
            
            # Get location_id for London using query_to_pandas
            location_query = "SELECT location_id FROM DIM_LOCATIONS WHERE location_name = 'london_uk'"
            location_df = snow_conn.query_to_pandas(
                query=location_query,
                database='DE_TEST_DB',
                schema='DE_TEST_SCHEMA'
            )
            
            if location_df.empty:
                raise ValueError("Location 'london_uk' not found in DIM_LOCATIONS table")
            
            location_id = location_df.iloc[0]['location_id']
            
            # Get source mappings to link articles to source_ids
            source_query = "SELECT source_id, source_external_id FROM DIM_NEWS_SOURCES"
            source_df = snow_conn.query_to_pandas(
                query=source_query,
                database='DE_TEST_DB',
                schema='DE_TEST_SCHEMA'
            )
            
            # Create source mapping dictionary
            source_mapping = dict(zip(source_df['source_external_id'], source_df['source_id']))
            
            # Convert article records to DataFrame with proper source_id linkage
            import pandas as pd
            
            articles_for_df = []
            for record in article_records:
                # Get source_id from mapping
                source_id = source_mapping.get(record['source_external_id'])
                
                if source_id is None:
                    logging.warning(f"Source ID not found for external_id: {record['source_external_id']}")
                    continue
                
                article_data = {
                    'location_id': location_id,
                    'source_id': source_id,
                    'article_url': record['article_url'],
                    'article_url_hash': record['article_url_hash'],
                    'headline': record['headline'],
                    'description': record['description'],
                    'article_content': record['article_content'],
                    'author': record['author'],
                    'published_at': record['published_at'],
                    'published_at_local': record['published_at_local'],
                    'url_to_image': record['url_to_image'],
                    'word_count': record['word_count'],
                    'query_used': record['query_used'],
                    'ingestion_run_id': record['ingestion_run_id'],
                    'ingestion_timestamp': datetime.now(),
                    'src_created_at': datetime.now(),
                    'src_updated_at': datetime.now()
                }
                articles_for_df.append(article_data)
            
            if not articles_for_df:
                return {
                    'status': 'SUCCESS',
                    'operation': 'LOAD news articles',
                    'rows_affected': 0,
                    'message': 'No articles to load after source ID mapping'
                }
            
            articles_df = pd.DataFrame(articles_for_df)
            
            # Use merge_dataframe method for efficient UPSERT operation
            merge_result = snow_conn.merge_dataframe(
                dataframe=articles_df,
                target_table='FACT_NEWS_ARTICLES',
                schema_name='DE_TEST_SCHEMA',
                database_name='DE_TEST_DB',
                key_columns=['article_url'],  # Primary key for matching (avoid duplicates)
                update_columns=[  # Columns to update on match
                    'location_id', 'source_id', 'article_url_hash', 'headline', 
                    'description', 'article_content', 'author', 'published_at',
                    'published_at_local', 'url_to_image', 'word_count', 
                    'query_used', 'ingestion_run_id', 'ingestion_timestamp', 'src_updated_at'
                ]
            )
            
            if merge_result.get('success'):
                rows_affected = merge_result.get('affected_rows', len(articles_df))
                logging.info(f"Successfully merged {rows_affected} news articles using merge_dataframe method")
            else:
                logging.error(f"merge_dataframe failed: {merge_result}")
                raise AirflowException(f"Failed to merge news articles: {merge_result}")
                    
            return {
                'status': 'SUCCESS',
                'operation': 'LOAD news articles',
                'rows_affected': rows_affected,
                'message': f'Successfully loaded {rows_affected} news articles'
            }
                    
        except Exception as e:
            raise AirflowException(f"Failed to load news articles: {str(e)}")

    @task()
    def calculate_daily_news_summary(**context):
        """Calculate daily news summary statistics"""
        try:
            # Get execution date from context
            execution_date = context['execution_date']
            current_date = context['ds']  # Current date in YYYY-MM-DD format
            
            snow_conn = get_snowflake_connection()
            
            # Use execute_custom_merge for complex MERGE operation
            summary_sql = '''
            MERGE INTO {target_table} AS target
            USING (
                SELECT 
                    a.location_id,
                    DATE(a.published_at) AS summary_date,
                    
                    -- Article counts
                    COUNT(*) AS total_articles,
                    COUNT(CASE WHEN LOWER(s.source_name) LIKE '%%bbc%%' THEN 1 END) AS bbc_articles,
                    COUNT(CASE WHEN LOWER(s.source_name) LIKE '%%guardian%%' THEN 1 END) AS guardian_articles,
                    COUNT(CASE WHEN LOWER(s.source_name) LIKE '%%independent%%' THEN 1 END) AS independent_articles,
                    COUNT(CASE WHEN LOWER(s.source_name) LIKE '%%standard%%' THEN 1 END) AS standard_articles,
                    COUNT(CASE WHEN LOWER(s.source_name) NOT LIKE '%%bbc%%' 
                               AND LOWER(s.source_name) NOT LIKE '%%guardian%%' 
                               AND LOWER(s.source_name) NOT LIKE '%%independent%%' 
                               AND LOWER(s.source_name) NOT LIKE '%%standard%%' THEN 1 END) AS other_articles,
                    
                    -- Content analysis
                    ROUND(AVG(a.word_count), 2) AS avg_word_count,
                    SUM(a.word_count) AS total_word_count,
                    COUNT(DISTINCT a.source_id) AS unique_sources,
                    COUNT(DISTINCT a.author) AS unique_authors,
                    
                    -- Topic categorization (basic keyword matching)
                    COUNT(CASE WHEN LOWER(a.headline) LIKE '%%air quality%%' OR LOWER(a.headline) LIKE '%%pollution%%' 
                                   OR LOWER(a.headline) LIKE '%%environment%%' THEN 1 END) AS environmental_articles,
                    COUNT(CASE WHEN LOWER(a.headline) LIKE '%%transport%%' OR LOWER(a.headline) LIKE '%%traffic%%' 
                                   OR LOWER(a.headline) LIKE '%%tfl%%' THEN 1 END) AS transport_articles,
                    COUNT(CASE WHEN LOWER(a.headline) LIKE '%%health%%' OR LOWER(a.headline) LIKE '%%nhs%%' 
                                   OR LOWER(a.headline) LIKE '%%hospital%%' THEN 1 END) AS health_articles,
                    
                    -- Metadata
                    CURRENT_TIMESTAMP() AS ingestion_timestamp,
                    CURRENT_TIMESTAMP() AS src_created_at,
                    CURRENT_TIMESTAMP() AS src_updated_at
                    
                FROM DE_TEST_DB.DE_TEST_SCHEMA.FACT_NEWS_ARTICLES a
                LEFT JOIN DE_TEST_DB.DE_TEST_SCHEMA.DIM_NEWS_SOURCES s ON a.source_id = s.source_id
                WHERE DATE(a.published_at) = '{current_date}'
                GROUP BY a.location_id, DATE(a.published_at)
                
            ) AS source
            ON target.location_id = source.location_id 
                AND target.summary_date = source.summary_date
            WHEN MATCHED THEN
                UPDATE SET
                    total_articles = source.total_articles,
                    bbc_articles = source.bbc_articles,
                    guardian_articles = source.guardian_articles,
                    independent_articles = source.independent_articles,
                    standard_articles = source.standard_articles,
                    other_articles = source.other_articles,
                    avg_word_count = source.avg_word_count,
                    total_word_count = source.total_word_count,
                    unique_sources = source.unique_sources,
                    unique_authors = source.unique_authors,
                    environmental_articles = source.environmental_articles,
                    transport_articles = source.transport_articles,
                    health_articles = source.health_articles,
                    ingestion_timestamp = source.ingestion_timestamp,
                    src_updated_at = source.src_updated_at
            WHEN NOT MATCHED THEN
                INSERT (location_id, summary_date, total_articles, bbc_articles, guardian_articles,
                       independent_articles, standard_articles, other_articles, avg_word_count, total_word_count,
                       unique_sources, unique_authors, environmental_articles, transport_articles, health_articles,
                       ingestion_timestamp, src_created_at, src_updated_at)
                VALUES (source.location_id, source.summary_date, source.total_articles, source.bbc_articles,
                       source.guardian_articles, source.independent_articles, source.standard_articles, 
                       source.other_articles, source.avg_word_count, source.total_word_count,
                       source.unique_sources, source.unique_authors, source.environmental_articles,
                       source.transport_articles, source.health_articles, source.ingestion_timestamp,
                       source.src_created_at, source.src_updated_at)
            '''
            
            # Execute the summary calculation using execute_custom_merge
            merge_result = snow_conn.execute_custom_merge(
                source_data='FACT_NEWS_ARTICLES',  # Using table name as source
                target_table='FACT_NEWS_DAILY_SUMMARY',
                merge_sql=summary_sql,
                schema_name='DE_TEST_SCHEMA',
                database_name='DE_TEST_DB',
                current_date=current_date
            )
            
            if merge_result.get('success'):
                rows_affected = merge_result.get('affected_rows', 0)
                logging.info(f"Successfully calculated daily summary using execute_custom_merge method")
            else:
                logging.error(f"execute_custom_merge failed: {merge_result}")
                raise AirflowException(f"Failed to calculate daily summary: {merge_result}")
                
            return {
                'status': 'SUCCESS',
                'operation': 'CALCULATE daily news summary',
                'rows_affected': rows_affected,
                'date_processed': current_date
            }
        
        except Exception as e:
            raise AirflowException(f"Failed to calculate daily news summary: {str(e)}")

    # Task definitions
    ddl_setup = create_news_tables()
    
    # News ingestion pipeline
    with TaskGroup("london_news_ingestion") as news_ingestion_group:
        extract_news = extract_london_news()
        populate_sources = populate_news_sources(extract_news)
        load_articles = load_news_articles(extract_news)
        
        extract_news >> populate_sources >> load_articles
    
    # Daily summary pipeline
    with TaskGroup("daily_news_summary") as summary_group:
        daily_summary = calculate_daily_news_summary()
    
    # Dependencies  
    ddl_setup >> news_ingestion_group >> summary_group

# Instantiate the DAG
london_news_pipeline_dag = london_news_data_pipeline()