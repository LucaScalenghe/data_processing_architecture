#!/usr/bin/env python3
"""
Setup script for Snowflake database and tables.
"""
import os
import sys
from pathlib import Path

# Add project root to Python path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from config.settings import settings
from src.storage.snowflake_client import SnowflakeClient
from src.utils.logger import logger
from src.utils.helpers import ensure_directory_exists


def setup_snowflake():
    """Setup Snowflake database and tables."""
    logger.info("Starting Snowflake setup")
    
    # Check if required environment variables are set
    required_vars = [
        'SNOWFLAKE_ACCOUNT',
        'SNOWFLAKE_USER', 
        'SNOWFLAKE_PASSWORD'
    ]
    
    missing_vars = []
    for var in required_vars:
        if not getattr(settings, var.lower(), None):
            missing_vars.append(var)
    
    if missing_vars:
        logger.error(f"Missing required environment variables: {missing_vars}")
        logger.info("Please set the following environment variables:")
        for var in missing_vars:
            logger.info(f"  {var}")
        return False
    
    # Create data directories
    ensure_directory_exists(settings.data_dir)
    ensure_directory_exists(settings.raw_data_dir)
    ensure_directory_exists(settings.processed_data_dir)
    ensure_directory_exists(settings.reports_dir)
    
    # Initialize Snowflake client
    client = SnowflakeClient()
    
    try:
        # Test connection
        logger.info("Testing Snowflake connection...")
        if not client.connect():
            logger.error("Failed to connect to Snowflake")
            return False
        
        # Create database and tables
        logger.info("Creating database and tables...")
        if not client.create_database_and_tables():
            logger.error("Failed to create database and tables")
            return False
        
        # Get table information
        logger.info("Getting table information...")
        tables = ["GITHUB_REPOSITORY_DATA", "PYPI_PACKAGE_DATA", "TECHNOLOGY_SUMMARY"]
        
        for table in tables:
            table_info = client.get_table_info(table)
            if table_info:
                logger.info(f"Table {table}: {table_info['column_count']} columns")
            else:
                logger.warning(f"Could not get info for table {table}")
        
        # Test sample queries
        logger.info("Testing sample queries...")
        queries = client.create_sample_queries()
        for query_name, query in queries.items():
            logger.info(f"Testing query: {query_name}")
            try:
                result = client.execute_query(query)
                if result is not None:
                    logger.info(f"  Query {query_name} executed successfully")
                else:
                    logger.warning(f"  Query {query_name} returned no results")
            except Exception as e:
                logger.warning(f"  Query {query_name} failed: {e}")
        
        logger.info("Snowflake setup completed successfully!")
        return True
        
    except Exception as e:
        logger.error(f"Snowflake setup failed: {e}")
        return False
        
    finally:
        client.disconnect()


def create_env_template():
    """Create .env template file."""
    env_template = """# Snowflake Configuration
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
REPORTS_DIR=data/reports

# Logging Configuration
LOG_LEVEL=INFO

# Data Collection Configuration
BATCH_SIZE=10
RETRY_ATTEMPTS=3
RETRY_DELAY=5
"""
    
    env_file = project_root / ".env"
    if not env_file.exists():
        with open(env_file, 'w') as f:
            f.write(env_template)
        logger.info(f"Created .env template file: {env_file}")
        logger.info("Please update the .env file with your actual credentials")
    else:
        logger.info(".env file already exists")


def main():
    """Main function."""
    logger.info("Data Engineering Technologies Pipeline - Snowflake Setup")
    
    # Create .env template if it doesn't exist
    create_env_template()
    
    # Setup Snowflake
    if setup_snowflake():
        logger.info("Setup completed successfully!")
        logger.info("You can now run the data pipeline")
    else:
        logger.error("Setup failed!")
        sys.exit(1)


if __name__ == "__main__":
    main()


