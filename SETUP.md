# Setup Guide

## Prerequisites

1. **Python 3.8+** - Ensure you have Python 3.8 or higher installed
2. **Snowflake Trial Account** - Sign up for a free Snowflake trial at [snowflake.com](https://www.snowflake.com/)
3. **GitHub Account** (optional) - For higher API rate limits

## Installation Steps

### 1. Clone the Repository

```bash
git clone <your-repository-url>
cd data_processing_architecture
```

### 2. Create Virtual Environment

```bash
# Create virtual environment
python -m venv venv

# Activate virtual environment
# On Windows:
venv\Scripts\activate
# On macOS/Linux:
source venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure Environment Variables

Create a `.env` file in the project root with the following content:

```env
# Snowflake Configuration
SNOWFLAKE_ACCOUNT=your_account_identifier
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=DATA_ENGINEERING_TECH
SNOWFLAKE_SCHEMA=PUBLIC
SNOWFLAKE_ROLE=ACCOUNTADMIN

# GitHub API Configuration (optional)
GITHUB_TOKEN=your_github_token

# Data Pipeline Configuration
DATA_DIR=data
RAW_DATA_DIR=data/raw
PROCESSED_DATA_DIR=data/processed

# Logging Configuration
LOG_LEVEL=INFO
LOG_FORMAT=json

# Data Collection Configuration
BATCH_SIZE=10
RETRY_ATTEMPTS=3
RETRY_DELAY=5
```

### 5. Setup Snowflake

Run the Snowflake setup script:

```bash
python scripts/setup_snowflake.py
```

This script will:
- Test the Snowflake connection
- Create the database and tables
- Verify the setup

### 6. Test the Pipeline

Run the complete pipeline:

```bash
python scripts/run_pipeline.py
```

## Snowflake Setup Details

### Getting Snowflake Credentials

1. Sign up for a free trial at [snowflake.com](https://www.snowflake.com/)
2. After account creation, note your:
   - Account identifier (e.g., `xy12345.us-east-1`)
   - Username
   - Password

### Snowflake Account Identifier Format

Your account identifier can be found in the Snowflake URL:
- URL: `https://xy12345.us-east-1.snowflakecomputing.com`
- Account identifier: `xy12345.us-east-1`

## GitHub Token Setup (Optional)

For higher API rate limits, create a GitHub personal access token:

1. Go to GitHub Settings → Developer settings → Personal access tokens
2. Generate a new token with `public_repo` scope
3. Add the token to your `.env` file

## Running Individual Components

### GitHub Data Collection

```bash
python -m src.collectors.github_collector
```

### PyPI Data Collection

```bash
python -m src.collectors.pypi_collector
```

### Test Snowflake Connection

```bash
python -m src.storage.snowflake_client
```

## Airflow Setup (Optional)

For production orchestration:

1. Install Airflow:
```bash
pip install apache-airflow
```

2. Initialize Airflow database:
```bash
airflow db init
```

3. Create admin user:
```bash
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com
```

4. Start Airflow webserver:
```bash
airflow webserver --port 8080
```

5. Start Airflow scheduler:
```bash
airflow scheduler
```

6. Copy the DAG to Airflow DAGs folder:
```bash
cp dags/data_collection_dag.py ~/airflow/dags/
```

## Troubleshooting

### Common Issues

1. **Snowflake Connection Failed**
   - Verify account identifier format
   - Check username and password
   - Ensure network connectivity

2. **GitHub API Rate Limit**
   - Add GitHub token to `.env` file
   - Wait for rate limit reset

3. **Missing Dependencies**
   - Reinstall requirements: `pip install -r requirements.txt`
   - Check Python version compatibility

4. **Permission Errors**
   - Ensure write permissions to data directories
   - Check file paths in configuration

### Getting Help

- Check the logs in the console output
- Review the generated pipeline reports in `data/reports/`
- Verify configuration in `.env` file

## Next Steps

After successful setup:

1. **Monitor the Pipeline**: Check generated reports and logs
2. **Customize Technologies**: Modify `config/settings.py` to add/remove technologies
3. **Extend Analytics**: Add custom SQL queries in `src/storage/snowflake_client.py`
4. **Production Deployment**: Set up proper monitoring and alerting
5. **Data Visualization**: Connect to BI tools like Tableau or Power BI


