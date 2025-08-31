"""
Configuration settings for the data pipeline.
"""
import os
from typing import Dict, List
from pydantic import Field
from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    """Application settings."""
    
    # GitHub API Configuration
    github_token: str = Field(default="", env="GITHUB_TOKEN")
    github_api_base_url: str = Field(default="https://api.github.com", env="GITHUB_API_BASE_URL")
    github_rate_limit_per_hour: int = Field(default=5000, env="GITHUB_RATE_LIMIT")
    
    # PyPI API Configuration
    pypi_api_base_url: str = Field(default="https://pypi.org/pypi", env="PYPI_API_BASE_URL")
    pypi_stats_api_url: str = Field(default="https://pypistats.org/api", env="PYPI_STATS_API_URL")
    
    # Snowflake Configuration
    snowflake_account: str = Field(env="SNOWFLAKE_ACCOUNT")
    snowflake_user: str = Field(env="SNOWFLAKE_USER")
    snowflake_password: str = Field(env="SNOWFLAKE_PASSWORD")
    snowflake_warehouse: str = Field(default="COMPUTE_WH", env="SNOWFLAKE_WAREHOUSE")
    snowflake_database: str = Field(default="DATA_ENGINEERING_TECH", env="SNOWFLAKE_DATABASE")
    snowflake_schema: str = Field(default="PUBLIC", env="SNOWFLAKE_SCHEMA")
    snowflake_role: str = Field(default="ACCOUNTADMIN", env="SNOWFLAKE_ROLE")
    
    # Data Pipeline Configuration
    data_dir: str = Field(default="data", env="DATA_DIR")
    raw_data_dir: str = Field(default="data/raw", env="RAW_DATA_DIR")
    processed_data_dir: str = Field(default="data/processed", env="PROCESSED_DATA_DIR")
    reports_dir: str = Field(default="data/reports", env="REPORTS_DIR")
    
    # Logging Configuration
    log_level: str = Field(default="INFO", env="LOG_LEVEL")
   
    
    # Data Collection Configuration
    batch_size: int = Field(default=10, env="BATCH_SIZE")
    retry_attempts: int = Field(default=3, env="RETRY_ATTEMPTS")
    retry_delay: int = Field(default=5, env="RETRY_DELAY")
    
    # Technologies to track
    technologies: Dict[str, Dict[str, str]] = {
        "apache-airflow": {
            "github_repo": "apache/airflow",
            "pypi_package": "apache-airflow"
        },
        "dbt": {
            "github_repo": "dbt-labs/dbt-core",
            "pypi_package": "dbt-core"
        },
        "apache-spark": {
            "github_repo": "apache/spark",
            "pypi_package": "pyspark"
        },
        "pandas": {
            "github_repo": "pandas-dev/pandas",
            "pypi_package": "pandas"
        },
        "sqlalchemy": {
            "github_repo": "sqlalchemy/sqlalchemy",
            "pypi_package": "SQLAlchemy"
        },
        "great-expectations": {
            "github_repo": "great-expectations/great_expectations",
            "pypi_package": "great-expectations"
        },
        "prefect": {
            "github_repo": "PrefectHQ/prefect",
            "pypi_package": "prefect"
        },
        "apache-kafka": {
            "github_repo": "apache/kafka",
            "pypi_package": "kafka-python"
        },
        "snowflake-connector-python": {
            "github_repo": "snowflakedb/snowflake-connector-python",
            "pypi_package": "snowflake-connector-python"
        },
        "duckdb": {
            "github_repo": "duckdb/duckdb",
            "pypi_package": "duckdb"
        }
    }
    
    class Config:
        env_file = ".env"
        case_sensitive = False


# Global settings instance
settings = Settings()


def get_technology_list() -> List[str]:
    """Get list of technology names."""
    return list(settings.technologies.keys())


def get_github_repos() -> Dict[str, str]:
    """Get mapping of technology names to GitHub repositories."""
    return {tech: config["github_repo"] for tech, config in settings.technologies.items()}


def get_pypi_packages() -> Dict[str, str]:
    """Get mapping of technology names to PyPI packages."""
    return {tech: config["pypi_package"] for tech, config in settings.technologies.items()}


