# London Data Integration Platform

[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.3-017cee.svg)](https://airflow.apache.org)
[![Snowflake](https://img.shields.io/badge/Snowflake-Data%20Warehouse-29b5e8.svg)](https://snowflake.com)
[![Python](https://img.shields.io/badge/Python-3.11+-3776ab.svg)](https://python.org)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

## Project Overview
A comprehensive data engineering platform that ingests, processes, and integrates multiple data sources focused on London, UK. The platform demonstrates advanced dimensional modeling, API integration strategies, and cross-pipeline data consistency using Apache Airflow, Snowflake, and modern data engineering best practices.

## Architecture Philosophy

### 1. London-Centric Data Strategy
**Core Decision**: Focus all data pipelines on London, UK as the central geographic entity.

**Strategic Benefits**:
- **Data Coherence**: Single geographic focus enables meaningful cross-dataset analysis
- **Referential Integrity**: All pipelines use `location_id=1` for London as the primary foreign key
- **Business Relevance**: London-focused approach provides actionable insights for a specific market
- **Scalability Framework**: Design patterns can be extended to other cities while maintaining architectural consistency

### 2. Dimensional Modeling Excellence
**Approach**: Proper dimensional modeling with strict separation of dimensions and facts.

**Implementation Highlights**:
- **DIM_LOCATIONS**: Central geographic dimension (`location_id=1` for London)
- **DIM_NEWS_SOURCES**: News source dimension with metadata
- **DIM_COUNTRIES**: European countries dimension with London integration
- **FACT_AIR_QUALITY**: Air quality measurements linked to location
- **FACT_NEWS_ARTICLES**: News articles with source and location references
- **FACT_DAILY_NEWS_SUMMARY**: Pre-aggregated daily news metrics

**Key Insight**: Removed temporal attributes from dimension tables to maintain dimensional modeling purity - dimensions contain only descriptive attributes, not temporal data.

## Platform Components

### 1. Air Pollution Pipeline (`air_pollution_pipeline.py`)
**Purpose**: Real-time air quality monitoring for London using OpenAQ API with advanced bulk processing.

**Key Features**:
- **Dimensional Foundation**: Establishes DIM_LOCATIONS as the central geographic dimension
- **Multi-Parameter Tracking**: PM2.5, PM10, NO2, SO2, O3, CO measurements
- **Temporal Precision**: Both date and timestamp for flexible time-series analysis
- **Data Quality**: Coordinate validation and null handling for API responses
- **Advanced Processing**: Uses `merge_dataframe()` for bulk station registration and sensor data
- **Efficient Aggregations**: Leverages `execute_custom_merge()` for complex daily calculations

**Schedule**: Every 6 hours (captures diurnal air quality patterns)
**Documentation**: [README_air_pollution_pipeline.md](dags/README_air_pollution_pipeline.md)

### 2. London News Pipeline (`london_news_pipeline.py`) 
**Purpose**: Comprehensive London news aggregation using NewsAPI with advanced filtering and bulk processing.

**Key Features**:
- **Multi-Query Strategy**: 6 targeted queries for comprehensive coverage
- **Source Management**: Normalized dimension for news source analytics using `merge_dataframe()`
- **Content Processing**: Advanced null handling and SQL injection prevention
- **Daily Aggregations**: Pre-calculated summary metrics using `execute_custom_merge()`
- **Bulk Operations**: Efficient DataFrame-based article loading with automatic deduplication

**Schedule**: Every 8 hours (captures news cycle patterns)
**Documentation**: [README_london_news_pipeline.md](dags/README_london_news_pipeline.md)

### 3. Weather Data Pipeline (`weather_data_pipeline.py`)
**Purpose**: Comprehensive weather data ingestion using Open-Meteo API with advanced bulk processing for forecasts and aggregates.

**Key Features**:
- **Three-Stream Architecture**: Current conditions, hourly forecasts, and daily summaries
- **Comprehensive Parameters**: 25+ weather metrics including specialized environmental data
- **No API Key Required**: Uses Open-Meteo's free professional-grade service
- **Forecast Analytics**: Built-in capability for forecast accuracy analysis
- **Environmental Metrics**: Agricultural and solar data for advanced analysis
- **Bulk Forecast Loading**: Uses `merge_dataframe()` for efficient hourly and daily forecast processing
- **Smart Deduplication**: Forecast hash-based duplicate prevention with bulk operations

**Schedule**: Every 6 hours (aligned with air quality for cross-correlation analysis)
**Documentation**: [README_weather_data_pipeline.md](dags/README_weather_data_pipeline.md)

### 4. Reference Data Pipeline (`reference_data_pipeline.py`)
**Purpose**: European countries reference data with London geographic integration using efficient bulk processing.

**Key Features**:
- **Strategic Geography**: UK + 10 European countries relevant to London
- **Complex Data Handling**: JSON storage for multilingual and currency data
- **Integration Logic**: Links UK to London (location_id=1) for cross-pipeline analysis
- **Multi-Statement SQL**: Custom execution handling for Snowflake compatibility
- **Bulk Country Loading**: Uses `merge_dataframe()` for efficient country data processing

**Schedule**: Weekly (reference data changes infrequently)
**Documentation**: [README_reference_data_pipeline.md](dags/README_reference_data_pipeline.md)

## Technical Architecture

### 0. SnowflakeDWH Connector Enhancements
**Modern Data Processing**: All pipelines now use the advanced `SnowflakeDWH` connector class with sophisticated merge capabilities.

**Key Improvements**:
- **Bulk DataFrame Operations**: `merge_dataframe()` for efficient UPSERT operations
- **Custom Merge Logic**: `execute_custom_merge()` for complex aggregations
- **Query Integration**: `query_to_pandas()` for seamless data retrieval
- **Bulk Loading**: `pandas_to_dwh()` for high-performance data ingestion
- **Automatic Staging**: Built-in temporary table management and cleanup
- **Transaction Safety**: Proper error handling and rollback capabilities

**Performance Benefits**:
- Eliminates row-by-row processing in favor of bulk operations
- Automatic staging table optimization for large datasets
- Built-in connection pooling and resource management
- Advanced error handling with proper transaction boundaries

### 1. Data Warehouse Design (Snowflake)
**Database**: `DE_TEST_DB.DE_TEST_SCHEMA`

**Dimensional Schema**:
```
DIM_LOCATIONS (Central Hub)
├── location_id (PK) = 1 for London
├── city, country, coordinates
├── timezone, audit fields

DIM_NEWS_SOURCES
├── source_id (PK) 
├── source_api_id (Natural Key)
├── name, description, category
├── language, country metadata

DIM_COUNTRIES  
├── country_id (PK)
├── location_id (FK to DIM_LOCATIONS) 
├── ISO codes (cca2, cca3, ccn3)
├── names, geography, demographics
├── JSON fields for complex data

DIM_WEATHER_CODES
├── code (PK) - WMO weather codes
├── description, icon_day, icon_night
├── weather condition metadata

FACT_AIR_QUALITY
├── measurement_id (PK)
├── location_id (FK) = 1 for London
├── parameter, value, unit
├── measurement timestamps

FACT_NEWS_ARTICLES  
├── article_id (PK)
├── location_id (FK) = 1 for London  
├── source_id (FK to DIM_NEWS_SOURCES)
├── title, content, URL
├── publication timestamps

FACT_WEATHER_CURRENT
├── weather_current_id (PK)
├── location_id (FK) = 1 for London
├── temperature, humidity, pressure
├── wind, precipitation data
├── recorded_at timestamp

FACT_WEATHER_FORECAST
├── weather_forecast_id (PK)
├── location_id (FK) = 1 for London
├── forecast_hash (unique deduplication)
├── forecast_created_at, valid_time
├── weather parameters, lead_hours

FACT_WEATHER_DAILY
├── weather_daily_id (PK) 
├── location_id (FK) = 1 for London
├── date_local (PK)
├── temp_max/min/mean, precipitation
├── sunrise/sunset, UV index

FACT_DAILY_NEWS_SUMMARY
├── summary_date (PK)
├── location_id (FK) = 1 for London
├── total_articles, unique_sources
├── aggregated metrics
```

### 2. API Integration Strategy

**OpenAQ API (Air Quality)**:
- **Version**: v3
- **Endpoint**: `/v3/latest` with location filtering
- **Authentication**: API key via Airflow Variables
- **Rate Handling**: Pagination and timeout management

**NewsAPI (News Articles)**:
- **Version**: v2  
- **Endpoint**: `/v2/everything` with multi-query strategy
- **Authentication**: API key via Airflow Variables
- **Content Processing**: Null handling and wildcard escaping

**Open-Meteo API (Weather Data)**:
- **Version**: v1
- **Endpoints**: `/v1/forecast` for current, hourly, and daily data
- **Authentication**: None required (free professional service)
- **Data Processing**: Three-stream architecture with comprehensive parameters

**REST Countries API (Reference Data)**:
- **Version**: v3.1
- **Endpoint**: `/v3.1/alpha/{code}` for targeted countries
- **Authentication**: None required (public API)
- **Data Processing**: JSON flattening and transformation

### 3. Security Framework
**Credential Management**: All secrets managed via Airflow Variables.

**Implementation**:
```python
# Secure credential retrieval patterns
openaq_key = Variable.get("openaq_key_secret")
newsapi_key = Variable.get("newsapi_secret") 
snowflake_creds = Variable.get("snowflake_credential_secret")
```

## Cross-Pipeline Integration

### Geographic Consistency
**Central Principle**: All pipelines use `location_id=1` for London data.

**Integration Example**:
```sql
-- Cross-pipeline analysis with weather context
SELECT 
    dl.city,
    COUNT(DISTINCT fna.article_id) as daily_articles,
    AVG(faq.value) as avg_pm25,
    w.temp_mean_c,
    w.precipitation_sum_mm,
    dc.common_name as country
FROM DIM_LOCATIONS dl
LEFT JOIN FACT_NEWS_ARTICLES fna ON dl.location_id = fna.location_id
LEFT JOIN FACT_AIR_QUALITY faq ON dl.location_id = faq.location_id 
    AND faq.parameter = 'pm25'
LEFT JOIN FACT_WEATHER_DAILY w ON dl.location_id = w.location_id
    AND w.date_local = CURRENT_DATE()
LEFT JOIN DIM_COUNTRIES dc ON dc.location_id = dl.location_id
WHERE dl.location_id = 1
    AND fna.article_date = CURRENT_DATE()
    AND faq.measurement_date = CURRENT_DATE()
GROUP BY dl.city, w.temp_mean_c, w.precipitation_sum_mm, dc.common_name;
```

## Key Design Decisions

### 1. Dimensional Modeling Purity
- **Issue**: Initial design included temporal data in dimension tables
- **Resolution**: Moved temporal attributes to fact tables
- **Impact**: Enables proper dimensional analysis and prevents schema evolution issues

### 2. Multi-Query Strategy for News
- **Decision**: 6 focused queries instead of single broad search
- **Reasoning**: Better coverage, relevance, and API efficiency

### 3. European Focus for Countries
- **Decision**: 11 European countries instead of global dataset
- **Reasoning**: Relevance to London, performance, and data quality

### 4. Advanced Snowflake Connector
- **Decision**: Use modern `SnowflakeDWH` connector class
- **Benefits**: Bulk processing, merge operations, and advanced data handling

## Setup and Deployment

### Prerequisites
- Docker and Colima
- Apache Airflow 2.10.3
- Snowflake account
- API keys for NewsAPI and OpenAQ

### Environment Setup

#### 1. Prerequisites
- Docker and Colima (or Docker Desktop)
- Python 3.11+
- Git
- Snowflake account
- API keys for NewsAPI and OpenAQ

#### 2. Clone and Setup
```bash
# Clone the repository
git clone https://github.com/YOUR_USERNAME/london-data-integration-platform.git
cd london-data-integration-platform

# Set up MWAA local environment
./mwaa-local-env start

# Wait for Airflow to be ready (usually 2-3 minutes)
# Access Airflow UI at http://localhost:8080
# Default credentials: admin/test
```

#### 3. Configure API Credentials
Set the following Airflow Variables through the UI (Admin > Variables):

```json
{
  "newsapi_secret": "your_newsapi_key_here",
  "openaq_key_secret": "your_openaq_key_here",
  "snowflake_credential_secret": "{
    \"user\": \"your_snowflake_user\",
    \"account\": \"your_snowflake_account\",
    \"warehouse\": \"your_warehouse\",
    \"database\": \"DE_TEST_DB\",
    \"schema\": \"DE_TEST_SCHEMA\",
    \"role\": \"your_role\",
    \"rsa_key\": \"your_rsa_private_key_or_password\"
  }"
}
```

#### 4. Database Setup
Create the required Snowflake database and schema:
```sql
CREATE DATABASE DE_TEST_DB;
CREATE SCHEMA DE_TEST_DB.DE_TEST_SCHEMA;
```

#### 5. Deploy and Run
- DAGs are automatically loaded from the `dags/` directory
- Access Airflow UI at http://localhost:8080
- Enable and trigger the pipelines in order:
  1. `reference_data_pipeline` (creates location dimension)
  2. `air_pollution_data_pipeline`
  3. `london_news_data_pipeline` 
  4. `weather_data_ingestion_pipeline`

### Configuration
- **Database**: Configure Snowflake connection (`SnowflakeDWH` class)
- **API Keys**: Set in Airflow Variables:
  - `newsapi_secret`
  - `openaq_key_secret` 
  - `snowflake_credential_secret`

## Monitoring and Maintenance

### Data Quality Validation
- Cross-pipeline referential integrity checks
- Daily data freshness monitoring
- API error rate tracking
- Record volume anomaly detection

### Performance Metrics
- Pipeline execution times
- API response times
- Database query performance
- Data processing volumes

---

# Original MWAA Setup Instructions

# Docker-Colima: Getting Started

__1. Remove Docker Desktop cache__

First of all, we have to be sure that we don't have Docker Desktop on our systems, I we were users of that App before. If you have the app, you can uninstall following the steps described [here](https://docs.docker.com/desktop/uninstall/).

Then you have to run the following command inside the folder of the project to remove any previous existe of cache from Docker Desktop:

```
2.8.1/docker/script/remove-cache-docker.sh
```

__2. Update/Clean Homebrew installation__

Verify that your Homebrew installation is updated:

```bash
brew outdated
```

If the previous command shows you any outdated package, you can upgrade them with the folliwing command:

```bash
brew upgrade
```

Then, clean any cached files:

```bash
brew cleanup
```

__3. Installing Docker Client__

You need to install a Docker Client to interact with Colima that will provide the Docker Engine. Install the client with the following command:

```bash
brew install docker
```

Then execute the following command to verify the installation:

```bash
docker --version
docker version
```

Notice that only the Docker Client info is displayed, as we have not installed the Docker Engine yet:

```bash
username@SUMUP-WNX2LNXGN4 airflow-tribe-latam % docker --version
Docker version 27.3.1, build ce1223035a
username@SUMUP-WNX2LNXGN4 airflow-tribe-latam % docker version
Client: Docker Engine - Community
 Version:           27.3.1
 API version:       1.47
 Go version:        go1.23.1
 Git commit:        ce1223035a
 Built:             Fri Sep 20 11:01:47 2024
 OS/Arch:           darwin/arm64
 Context:           default
Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?
username@SUMUP-WNX2LNXGN4 airflow-tribe-latam % 
```

__4. Installing Colima Core dependencies__

If you install Colima directly using the `brew` command, it will download the required dependencies. Still it's a good idea to install some core dependencies independently.

The first dependecy is **QEMU**, an open-source software virtualization tool that performs hardware emulation. In the container space, QEMU is essential in running containers on hardware platforms other than the host. This is especially relevant in environments where containers run on multiple processor architectures.

```bash
brew install qemu
```

The other dependency is **Lima**, a tool that allows us to run Linux virtual machines on macOS, acting as a container environment similar to Docker Desktop. It benefits developers working on macOS who need a Linux environment for developing, testing, or running containerized applications.

```bash
brew install lima
```

If you find any trouble, try to solve them before continuing.

__5. Installing Docker Engine through Colima__

Now execute the following command:

```bash
brew install colima
```

If the installation was correctly, try to run it:

```bash
colima start
```

The service began using the default values. So try to stop the service, and start it again but using the following param to edit the default values;

```bash
colima stop
colima start --edit
```
Adjust the CPU, Memory and Disk space, setting as follow:

```bash
# ============================================================================================ #
# To abort, delete the contents of this file including the comments and save as an empty file
# ============================================================================================ #

# Number of CPUs to be allocated to the virtual machine.
# Default: 2
cpu: 2

# Size of the disk in GiB to be allocated to the virtual machine.
# NOTE: value can only be increased after virtual machine has been created.
#
# Default: 100
disk: 64

# Size of the memory in GiB to be allocated to the virtual machine.
# Default: 2
memory: 3
```

To edit, you have to move the curso with the arrows to the character you want to change pess `r + new_character`, or to edit everything you want press `R` and then `ESC` once you are finished.

After that, press `Ctrl + c` and write `:wq!` to write (save) and quit tab

You can follow this table that describes how you should configure the start to replicate distinct environments in AWS:

![/2.8.1/images/aws_code_build.png|50x50"](/2.8.1/images/aws_code_build.png)

If everything is ok, the Colima service must be started successfully:

```bash
username@SUMUP-WNX2LNXGN4 airflow-tribe-latam % colima start --edit
INFO[0000] editing in vim                               
INFO[0464] starting colima                              
INFO[0464] runtime: docker                              
INFO[0464] preparing network ...                         context=vm
INFO[0466] resizing disk to 64GiB...                     context=vm
INFO[0466] starting ...                                  context=vm
INFO[0478] provisioning ...                              context=docker
INFO[0489] starting ...                                  context=docker
INFO[0490] done
```

Now you can run `docker version` command one more time to see the results:

```bash
username@SUMUP-WNX2LNXGN4 airflow-tribe-latam % docker version     
Client: Docker Engine - Community
 Version:           27.3.1
 API version:       1.46 (downgraded from 1.47)
 Go version:        go1.23.1
 Git commit:        ce1223035a
 Built:             Fri Sep 20 11:01:47 2024
 OS/Arch:           darwin/arm64
 Context:           colima

Server: Docker Engine - Community
 Engine:
  Version:          27.1.1
  API version:      1.46 (minimum version 1.24)
  Go version:       go1.21.12
  Git commit:       cc13f95
  Built:            Tue Jul 23 20:00:07 2024
  OS/Arch:          linux/arm64
  Experimental:     false
 containerd:
  Version:          1.7.19
  GitCommit:        2bf793ef6dc9a18e00cb12efb64355c2c9d5eb41
 runc:
  Version:          1.7.19
  GitCommit:        v1.1.13-0-g58aa920
 docker-init:
  Version:          0.19.0
  GitCommit:        de40ad0
```

Now we have information about the Docker Enginer (server), try to use `docker context ls` to see which context is using the Docker client.

```bash
username@SUMUP-WNX2LNXGN4 airflow-tribe-latam % docker context ls
NAME       DESCRIPTION                               DOCKER ENDPOINT                                          ERROR
colima *   colima                                    unix:///Users/username/.colima/default/docker.sock   
default    Current DOCKER_HOST based configuration   unix:///var/run/docker.sock  
```

The Docker client uses the Colima context, which uses Unix socker to interact with the Docker Engine through REST APIs.

__6. Installing Docker Compose plugin__

According to the official Docker documentation, we have to run the following commands:

```bash
DOCKER_CONFIG=${DOCKER_CONFIG:-$HOME/.docker}
mkdir -p $DOCKER_CONFIG/cli-plugins
curl -SL https://github.com/docker/compose/releases/download/v2.30.3/docker-compose-darwin-aarch64 -o $DOCKER_CONFIG/cli-plugins/docker-compose
```

**Important:** Navigate to the [releases](https://github.com/docker/compose/releases) Git page, and select the latest version with the appropiate microprocessor version for your system.

Then, we need to add execution permissions to the downloaded binary:

```bash
chmod +x $DOCKER_CONFIG/cli-plugins/docker-compose
```

Finally, test in the Compose plugin installation was successful:

```bash
docker compose version
```

You will see the output:

```bash
username@SUMUP-WNX2LNXGN4 airflow-tribe-latam % docker compose version 
Docker Compose version v2.30.3
```

# Airflow: Getting Started

We run an Amazon hosted Airflow cluster (MWAA) in production and a Dockerized version of the environment for local development. In order to get the credentials for your local environment, reach to a member of the team in order to obtain the credentials and connections files needed in order to setup your local environment.

__1. Build the Docker Image__

First, ensure Docker is installed and running. Then open your project folder in your terminal, and run `cd 2.8.1` to enter the Airflow directory. Run the docker setup script:

```
scripts/mwaa-local-env build-image
```

This will build the official Docker image provided by Amazon ([here](https://github.com/aws/aws-mwaa-local-runner)).

**Note**: it takes several minutes to build the Docker image locally.

__2. Boot up the Docker container__

Once the image is build, you have to start the container, to do it run the following command:

```
scripts/mwaa-local-env start
```

This will run Airflow on <http://localhost:8080>. To stop the local environment, Ctrl+C on the terminal and wait till the local runner and the postgres containers are stopped.

__3. Accessing the Airflow UI__

By default, the `bootstrap.sh` script creates a username and password for your local Airflow environment.

- Username: `admin`
- Password: `test`

__4. DAGs and Requirements__

#### DAGs

Changes to code in `2.8.1/dags` will be propagated to the container automatically via a mount volume.

#### Requirements.txt

1. Add Python dependencies to `requirements/requirements.txt`.  
2. If you want to add new install tour new packages without rebuilding the image you can use the following command to install new packages inside the current container:

```
scripts/mwaa-local-env test-requirements
```

Let's say you add `aws-batch==0.6` to your `requirements/requirements.txt` file. You should see an output similar to:

```bash
Installing requirements.txt
Collecting aws-batch (from -r /usr/local/airflow/dags/requirements.txt (line 1))
  Downloading https://files.pythonhosted.org/packages/5d/11/3aedc6e150d2df6f3d422d7107ac9eba5b50261cf57ab813bb00d8299a34/aws_batch-0.6.tar.gz
Collecting awscli (from aws-batch->-r /usr/local/airflow/dags/requirements.txt (line 1))
  Downloading https://files.pythonhosted.org/packages/07/4a/d054884c2ef4eb3c237e1f4007d3ece5c46e286e4258288f0116724af009/awscli-1.19.21-py2.py3-none-any.whl (3.6MB)
    100% |████████████████████████████████| 3.6MB 365kB/s 
...
...
...
Installing collected packages: botocore, docutils, pyasn1, rsa, awscli, aws-batch
  Running setup.py install for aws-batch ... done
Successfully installed aws-batch-0.6 awscli-1.19.21 botocore-1.20.21 docutils-0.15.2 pyasn1-0.4.8 rsa-4.7.2
```

__5. Troubleshooting__

- If you encountered an issue, for example:

1. You can't see the Connections page.
2. You get an error like: `process fails with "dag_stats_table already exists"`, you will need to reset your database using the following command:

```
scripts/mwaa-local-env reset-db
```

# Airflow: Credentials Local, Dev & Prod Environments

To test credentials in the test environment, you must load a credentials json, with the example format. To protect the privacy of the credentials, it is necessary to call each one ending them with a _secret, so that when loading them in the Airflow UI, they look like this:


![/2.8.1/images/credentials_ui.png|50x50"](/2.8.1/images/credentials_ui.png)

```
{
    "payments_gs_credentials_secret": {
        "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "client_email": "client_email",
        "client_id": "client_id",
        "client_x509_cert_url": "client_x609",
        "private_key": "private_key",
        "private_key_id": "private_key_id",
        "project_id": "project_id",
        "token_uri": "https://oauth2.googleapis.com/token",
        "type": "service_account"
    },
    "payments_main_credentials_secret": {

        "sftp_name": {
            "host": "host_id",
            "password": "password",
            "port": 22,
            "user": "username"
        },

        "slack_channel": {
            "payops_team_channel": "channel_code_1",
            "support_payops_channel": "chanel_code_2",
            "test_channel": "channel_code_3",
            "token": "token_slack"
        },

        "snowflake_dbt_payments": {
            "account": "ui58164.eu-west-1",
            "host": "ui58164.eu-west-1.snowflakecomputing.com",
            "user": "PAYOPS_LATAM_DBT",
            "database": "PAYOPS_LATAM_PROD",
            "schema": "AIRFLOW_LATAM_PAYOPS",
            "warehouse": "PAYOPS_LATAM_DBT_WH_PROD",
            "role": "SNOWFLAKE_PAYOPS_LATAM_DBT",
            "rsa_key": "rsa_private_key"
        },

        "aws_s3": {
            "aws_access_key_id" : "aws_key_id",
            "aws_secret_access_key" : "aws_secret_access_key"
        }

    },

    "slack_channel_webhook_url_secret": "webhook_url"

}
```