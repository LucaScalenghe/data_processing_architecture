"""
Snowflake configuration and connection utilities.
"""
import os
from typing import Dict, Any
from snowflake.connector import connect
from snowflake.connector.connection import SnowflakeConnection
from config.settings import settings


class SnowflakeConfig:
    """Snowflake configuration and connection management."""
    
    def __init__(self):
        self.connection_params = {
            "account": settings.snowflake_account,
            "user": settings.snowflake_user,
            "password": settings.snowflake_password,
            "warehouse": settings.snowflake_warehouse,
            "database": settings.snowflake_database,
            "schema": settings.snowflake_schema,
            "role": settings.snowflake_role,
        }
    
    def get_connection(self) -> SnowflakeConnection:
        """Get Snowflake connection."""
        return connect(**self.connection_params)
    
    def test_connection(self) -> bool:
        """Test Snowflake connection."""
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT CURRENT_VERSION()")
                result = cursor.fetchone()
                print(f"Connected to Snowflake version: {result[0]}")
                return True
        except Exception as e:
            print(f"Failed to connect to Snowflake: {e}")
            return False

# Snowflake table schemas
GITHUB_DATA_SCHEMA = {
    "technology_name": "VARCHAR(1000)",
    "repository_name": "VARCHAR(2000)",
    "stars_count": "INTEGER",
    "forks_count": "INTEGER",
    "open_issues_count": "INTEGER",
    "language": "VARCHAR(50)",
    "description": "TEXT",
    "last_updated": "TIMESTAMP_NTZ",
    "created_at": "TIMESTAMP_NTZ",
    "updated_at": "TIMESTAMP_NTZ",
    "size": "INTEGER",
    "default_branch": "VARCHAR(1000)",
    "license": "VARCHAR(1000)",
    "homepage": "VARCHAR(5000)",
    "archived": "BOOLEAN",
    "disabled": "BOOLEAN",
    "private": "BOOLEAN",
    "fork": "BOOLEAN",
    "network_count": "INTEGER",
    "subscribers_count": "INTEGER",
    "watchers_count": "INTEGER",
    "collected_at": "TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()",
    "topics": "VARIANT"
}

PYPI_DATA_SCHEMA = {
    "technology_name": "VARCHAR(1000)",
    "package_name": "VARCHAR(1000)",
    "total_downloads": "INTEGER",
    "downloads_last_month": "INTEGER",
    "downloads_last_week": "INTEGER",
    "latest_version": "VARCHAR(50)",
    "release_date": "DATE",
    "package_description": "TEXT",
    "python_versions": "VARCHAR(200)",
    "version_count": "INTEGER",
    "author": "VARCHAR(2000)",
    "license": "VARCHAR(1000)",
    "home_page": "VARCHAR(1000)",
    "project_url": "VARCHAR(1000)",
    "dependencies": "VARIANT",
    "classifiers": "VARIANT",
    "collected_at": "TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()"
}

TECHNOLOGY_SUMMARY_SCHEMA = {
    "technology_name": "VARCHAR(1000)",
    "github_stars": "INTEGER",
    "github_forks": "INTEGER",
    "github_issues": "INTEGER",
    "pypi_downloads_total": "INTEGER",
    "pypi_downloads_monthly": "INTEGER",
    "popularity_score": "FLOAT",
    "activity_score": "FLOAT",
    "last_updated": "TIMESTAMP_NTZ",
    "collected_at": "TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()"
}


def create_tables(connection: SnowflakeConnection) -> None:
    """Create Snowflake tables if they don't exist."""
    
    # Create GitHub data table
    github_columns = ", ".join([f"{col} {dtype}" for col, dtype in GITHUB_DATA_SCHEMA.items()])
    github_create_sql = f"""
    CREATE TABLE IF NOT EXISTS github_repository_data (
        {github_columns}
    )
    """
    
    # Create PyPI data table
    pypi_columns = ", ".join([f"{col} {dtype}" for col, dtype in PYPI_DATA_SCHEMA.items()])
    pypi_create_sql = f"""
    CREATE TABLE IF NOT EXISTS pypi_package_data (
        {pypi_columns}
    )
    """
    
    # Create summary table
    summary_columns = ", ".join([f"{col} {dtype}" for col, dtype in TECHNOLOGY_SUMMARY_SCHEMA.items()])
    summary_create_sql = f"""
    CREATE TABLE IF NOT EXISTS technology_summary (
        {summary_columns}
    )
    """
    
    try:
        cursor = connection.cursor()
        
        # Create tables
        cursor.execute(github_create_sql)
        cursor.execute(pypi_create_sql)
        cursor.execute(summary_create_sql)
        
        print("Snowflake tables created successfully")
        
    except Exception as e:
        print(f"Error creating tables: {e}")
        raise


def get_snowflake_config() -> Dict[str, Any]:
    """Get Snowflake configuration dictionary."""
    return {
        "account": settings.snowflake_account,
        "user": settings.snowflake_user,
        "password": settings.snowflake_password,
        "warehouse": settings.snowflake_warehouse,
        "database": settings.snowflake_database,
        "schema": settings.snowflake_schema,
        "role": settings.snowflake_role,
    }


