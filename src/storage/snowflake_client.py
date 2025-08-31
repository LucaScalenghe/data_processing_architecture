"""
Snowflake client for storing and managing processed data.
"""
import pandas as pd
from typing import Dict, List, Any, Optional
from datetime import datetime
import json

from snowflake.connector import connect
from snowflake.connector.connection import SnowflakeConnection
from snowflake.connector.pandas_tools import write_pandas

from config.settings import settings
from config.snowflake_config import SnowflakeConfig, create_tables, get_snowflake_config
from src.utils.logger import logger
from src.utils.helpers import get_current_timestamp


class SnowflakeClient:
    """Client for Snowflake data warehouse operations."""
    
    def __init__(self):
        self.config = SnowflakeConfig()
        self.connection = None
    
    def connect(self) -> bool:
        """
        Establish connection to Snowflake.
        
        Returns:
            True if connection successful
        """
        try:
            self.connection = self.config.get_connection()
            
            # Test connection
            cursor = self.connection.cursor()
            cursor.execute("SELECT CURRENT_VERSION()")
            version = cursor.fetchone()[0]
            
            logger.info(f"Connected to Snowflake version: {version}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to connect to Snowflake: {e}")
            return False
    
    def disconnect(self) -> None:
        """Close Snowflake connection."""
        if self.connection:
            self.connection.close()
            logger.info("Disconnected from Snowflake")
    
    def create_database_and_tables(self) -> bool:
        """
        Create database and tables if they don't exist.
        
        Returns:
            True if successful
        """
        try:
            if not self.connection:
                if not self.connect():
                    return False
            
            # Create database
            cursor = self.connection.cursor()
            cursor.execute(f"CREATE DATABASE IF NOT EXISTS {settings.snowflake_database}")
            cursor.execute(f"USE DATABASE {settings.snowflake_database}")
            cursor.execute(f"USE SCHEMA {settings.snowflake_schema}")
            
            # Create tables
            create_tables(self.connection)
            
            logger.info("Database and tables created successfully")
            return True
            
        except Exception as e:
            logger.error(f"Error creating database and tables: {e}")
            return False
    
    def load_github_data(self, df: pd.DataFrame) -> bool:
        """
        Load GitHub data into Snowflake.
        
        Args:
            df: GitHub DataFrame to load
            
        Returns:
            True if successful
        """
        try:
            if df.empty:
                logger.warning("No GitHub data to load")
                return True
            
            # Prepare data for Snowflake
            df_clean = self._prepare_github_dataframe(df)
            
            # Load data using write_pandas
            success, nchunks, nrows, _ = write_pandas(
                self.connection,
                df_clean,
                "GITHUB_REPOSITORY_DATA",
                auto_create_table=False,
                overwrite=False
            )
            
            if success:
                logger.info(f"Successfully loaded {nrows} GitHub records in {nchunks} chunks")
                return True
            else:
                logger.error("Failed to load GitHub data")
                return False
                
        except Exception as e:
            logger.error(f"Error loading GitHub data: {e}")
            return False
    
    def load_pypi_data(self, df: pd.DataFrame) -> bool:
        """
        Load PyPI data into Snowflake.
        
        Args:
            df: PyPI DataFrame to load
            
        Returns:
            True if successful
        """
        try:
            if df.empty:
                logger.warning("No PyPI data to load")
                return True
            
            # Prepare data for Snowflake
            df_clean = self._prepare_pypi_dataframe(df)
            
            # Load data using write_pandas
            success, nchunks, nrows, _ = write_pandas(
                self.connection,
                df_clean,
                "PYPI_PACKAGE_DATA",
                auto_create_table=False,
                overwrite=False
            )
            
            if success:
                logger.info(f"Successfully loaded {nrows} PyPI records in {nchunks} chunks")
                return True
            else:
                logger.error("Failed to load PyPI data")
                return False
                
        except Exception as e:
            logger.error(f"Error loading PyPI data: {e}")
            return False
    
    def load_summary_data(self, df: pd.DataFrame) -> bool:
        """
        Load summary data into Snowflake.
        
        Args:
            df: Summary DataFrame to load
            
        Returns:
            True if successful
        """
        try:
            if df.empty:
                logger.warning("No summary data to load")
                return True
            
            # Prepare data for Snowflake
            df_clean = self._prepare_summary_dataframe(df)
            
            # Load data using write_pandas
            success, nchunks, nrows, _ = write_pandas(
                self.connection,
                df_clean,
                "TECHNOLOGY_SUMMARY",
                auto_create_table=False,
                overwrite=False
            )
            
            if success:
                logger.info(f"Successfully loaded {nrows} summary records in {nchunks} chunks")
                return True
            else:
                logger.error("Failed to load summary data")
                return False
                
        except Exception as e:
            logger.error(f"Error loading summary data: {e}")
            return False
    
    def _prepare_github_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Prepare GitHub DataFrame for Snowflake loading.
        
        Args:
            df: GitHub DataFrame
            
        Returns:
            Prepared DataFrame
        """
        df_clean = df.copy()
        
        # Handle NaN values for GitHub schema
        df_clean = df_clean.fillna({
            'technology_name': '',
            'repository_name': '',
            'description': '',
            'language': '',
            'license': '',
            'default_branch': '',
            'homepage': '',
            'stars_count': 0,
            'forks_count': 0,
            'open_issues_count': 0,
            'size': 0,
            'network_count': 0,
            'subscribers_count': 0,
            'watchers_count': 0,
        })

        # Convert boolean columns
        boolean_columns = ['archived', 'disabled', 'private', 'fork']
        for col in boolean_columns:
            if col in df_clean.columns:
                df_clean[col] = df_clean[col].astype(bool)
        
        # Ensure timestamp columns are strings
        timestamp_columns = ['last_updated', 'created_at', 'updated_at', 'collected_at']
        for col in timestamp_columns:
            if col in df_clean.columns:
                df_clean[col] = df_clean[col].astype(str)

        # Handle VARIANT columns (topics)
        if 'topics' in df_clean.columns:
            df_clean['topics'] = df_clean['topics'].apply(
                lambda x: json.dumps(x) if isinstance(x, (list, dict)) else x
            )

        # Make all column names uppercase
        df_clean.columns = [col.upper() for col in df_clean.columns]

        return df_clean

    def _prepare_pypi_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Prepare PyPI DataFrame for Snowflake loading.
        
        Args:
            df: PyPI DataFrame
            
        Returns:
            Prepared DataFrame
        """
        df_clean = df.copy()
        
        # Handle NaN values for PyPI schema
        df_clean = df_clean.fillna({
            'technology_name': '',
            'package_name': '',
            'package_description': '',
            'latest_version': '',
            'python_versions': '',
            'author': '',
            'license': '',
            'home_page': '',
            'project_url': '',
            'total_downloads': 0,
            'downloads_last_month': 0,
            'downloads_last_week': 0,
            'version_count': 0,
        })

        # Handle release_date specifically (DATE type)
        if 'release_date' in df_clean.columns:
            # Convert to proper date format or None for Snowflake
            df_clean['release_date'] = df_clean['release_date'].apply(
                lambda x: x if pd.notna(x) and x is not None and x != 'None' else None
            )

        # Ensure timestamp columns are strings
        timestamp_columns = ['collected_at']
        for col in timestamp_columns:
            if col in df_clean.columns:
                df_clean[col] = df_clean[col].astype(str)

        # Handle VARIANT columns (dependencies, classifiers)
        variant_columns = ['dependencies', 'classifiers']
        for col in variant_columns:
            if col in df_clean.columns:
                df_clean[col] = df_clean[col].apply(
                    lambda x: json.dumps(x) if isinstance(x, (list, dict)) else x
                )

        # Make all column names uppercase
        df_clean.columns = [col.upper() for col in df_clean.columns]

        return df_clean

    def _prepare_summary_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Prepare Technology Summary DataFrame for Snowflake loading.
        
        Args:
            df: Summary DataFrame
            
        Returns:
            Prepared DataFrame
        """
        df_clean = df.copy()
        
        # Handle NaN values for Summary schema
        df_clean = df_clean.fillna({
            'technology_name': '',
            'github_stars': 0,
            'github_forks': 0,
            'github_issues': 0,
            'pypi_downloads_total': 0,
            'pypi_downloads_monthly': 0,
            'popularity_score': 0.0,
            'activity_score': 0.0,
        })

        # Ensure timestamp columns are strings
        timestamp_columns = ['last_updated', 'collected_at']
        for col in timestamp_columns:
            if col in df_clean.columns:
                df_clean[col] = df_clean[col].astype(str)

        # Make all column names uppercase
        df_clean.columns = [col.upper() for col in df_clean.columns]

        return df_clean
    
    def execute_query(self, query: str) -> Optional[pd.DataFrame]:
        """
        Execute a SQL query and return results as DataFrame.
        
        Args:
            query: SQL query to execute
            
        Returns:
            Query results as DataFrame or None if failed
        """
        try:
            if not self.connection:
                if not self.connect():
                    return None
            
            df = pd.read_sql(query, self.connection)
            logger.info(f"Query executed successfully, returned {len(df)} rows")
            return df
            
        except Exception as e:
            logger.error(f"Error executing query: {e}")
            return None
    
    def get_table_info(self, table_name: str) -> Optional[Dict[str, Any]]:
        """
        Get information about a table.
        
        Args:
            table_name: Name of the table
            
        Returns:
            Table information dictionary
        """
        try:
            query = f"""
            SELECT 
                COLUMN_NAME,
                DATA_TYPE,
                IS_NULLABLE,
                COLUMN_DEFAULT
            FROM INFORMATION_SCHEMA.COLUMNS 
            WHERE TABLE_NAME = '{table_name.upper()}'
            AND TABLE_SCHEMA = '{settings.snowflake_schema}'
            AND TABLE_CATALOG = '{settings.snowflake_database}'
            ORDER BY ORDINAL_POSITION
            """
            
            df = self.execute_query(query)
            if df is not None:
                return {
                    "table_name": table_name,
                    "columns": df.to_dict('records'),
                    "column_count": len(df)
                }
            return None
            
        except Exception as e:
            logger.error(f"Error getting table info for {table_name}: {e}")
            return None
    
    def get_table_row_count(self, table_name: str) -> Optional[int]:
        """
        Get row count for a table.
        
        Args:
            table_name: Name of the table
            
        Returns:
            Row count or None if failed
        """
        try:
            query = f"SELECT COUNT(*) as row_count FROM {table_name.upper()}"
            df = self.execute_query(query)
            
            if df is not None and not df.empty:
                # Debug: Log the DataFrame info
                logger.debug(f"DataFrame columns for {table_name}: {list(df.columns)}")
                logger.debug(f"DataFrame shape for {table_name}: {df.shape}")
                logger.debug(f"DataFrame head for {table_name}: {df.head()}")
                
                # Get the first column value regardless of column name
                # This handles cases where Snowflake might return column names in different case
                first_column = df.columns[0]
                logger.debug(f"Using column '{first_column}' for row count")
                return int(df.iloc[0][first_column])
            else:
                logger.warning(f"Empty DataFrame returned for {table_name}")
            return None
            
        except Exception as e:
            logger.error(f"Error getting row count for {table_name}: {e}")
            return None
    
    def get_data_quality_metrics(self) -> Dict[str, Any]:
        """
        Get data quality metrics for all tables.
        
        Returns:
            Data quality metrics dictionary
        """
        metrics = {
            "timestamp": get_current_timestamp().isoformat(),
            "tables": {}
        }
        
        tables = ["GITHUB_REPOSITORY_DATA", "PYPI_PACKAGE_DATA", "TECHNOLOGY_SUMMARY"]
        
        for table in tables:
            try:
                row_count = self.get_table_row_count(table)
                table_info = self.get_table_info(table)
                
                metrics["tables"][table] = {
                    "row_count": row_count,
                    "column_count": table_info["column_count"] if table_info else None,
                    "columns": table_info["columns"] if table_info else None
                }
                
            except Exception as e:
                logger.error(f"Error getting metrics for {table}: {e}")
                metrics["tables"][table] = {"error": str(e)}
        
        return metrics
    
    def create_sample_queries(self) -> Dict[str, str]:
        """
        Create sample SQL queries for analytics.
        
        Returns:
            Dictionary of sample queries
        """
        queries = {
            "top_technologies_by_popularity": """
                SELECT 
                    technology_name,
                    github_stars,
                    github_forks,
                    pypi_downloads_total,
                    popularity_score,
                    activity_score
                FROM TECHNOLOGY_SUMMARY
                ORDER BY popularity_score DESC
                LIMIT 10
            """,
            
            "most_active_technologies": """
                SELECT 
                    technology_name,
                    github_issues,
                    pypi_downloads_monthly,
                    activity_score
                FROM TECHNOLOGY_SUMMARY
                ORDER BY activity_score DESC
                LIMIT 10
            """,
            
            "github_vs_pypi_comparison": """
                SELECT 
                    technology_name,
                    github_stars,
                    pypi_downloads_total,
                    CASE 
                        WHEN github_stars > 10000 AND pypi_downloads_total > 1000000 
                        THEN 'High Popularity'
                        WHEN github_stars > 5000 AND pypi_downloads_total > 500000 
                        THEN 'Medium Popularity'
                        ELSE 'Low Popularity'
                    END as popularity_category
                FROM TECHNOLOGY_SUMMARY
                ORDER BY (github_stars + pypi_downloads_total/1000) DESC
            """,
            
            "technology_trends": """
                SELECT 
                    technology_name,
                    github_stars,
                    github_forks,
                    github_issues,
                    pypi_downloads_total,
                    pypi_downloads_monthly,
                    popularity_score,
                    activity_score,
                    collected_at
                FROM TECHNOLOGY_SUMMARY
                ORDER BY collected_at DESC, popularity_score DESC
            """
        }
        
        return queries
    
    def run_sample_analytics(self) -> Dict[str, Any]:
        """
        Run sample analytics queries.
        
        Returns:
            Analytics results
        """
        results = {
            "timestamp": get_current_timestamp().isoformat(),
            "analytics": {}
        }
        
        queries = self.create_sample_queries()
        
        for query_name, query in queries.items():
            try:
                df = self.execute_query(query)
                if df is not None:
                    results["analytics"][query_name] = {
                        "row_count": len(df),
                        "data": df.to_dict('records')
                    }
                else:
                    results["analytics"][query_name] = {"error": "Query failed"}
                    
            except Exception as e:
                logger.error(f"Error running analytics query {query_name}: {e}")
                results["analytics"][query_name] = {"error": str(e)}
        
        return results


def main():
    """Main function to test Snowflake client."""
    client = SnowflakeClient()
    
    try:
        # Test connection
        if client.connect():
            logger.info("Snowflake connection test successful")
            
            # Create database and tables
            if client.create_database_and_tables():
                logger.info("Database and tables created successfully")
                
                # Get data quality metrics
                metrics = client.get_data_quality_metrics()
                logger.info("Data quality metrics", **metrics)
                
                # Run sample analytics
                analytics = client.run_sample_analytics()
                logger.info("Sample analytics completed")
                
            else:
                logger.error("Failed to create database and tables")
        else:
            logger.error("Failed to connect to Snowflake")
            
    finally:
        client.disconnect()


if __name__ == "__main__":
    main()


