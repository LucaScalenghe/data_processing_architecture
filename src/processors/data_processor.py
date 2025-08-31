"""
Data processor for cleaning, transforming, and preparing collected data.
"""
import pandas as pd
from typing import Dict, List, Any, Optional
from datetime import datetime
import json

from config.settings import settings
from src.utils.logger import logger, log_data_processing
from src.utils.helpers import (
    clean_text, truncate_text, safe_int, safe_float,
    get_current_timestamp, calculate_popularity_score,
    calculate_activity_score, parse_timestamp
)


class DataProcessor:
    """Processor for cleaning and transforming collected data."""
    
    def __init__(self):
        self.processed_data = {}
    
    def process_github_data(self, github_data: List[Dict[str, Any]]) -> pd.DataFrame:
        """
        Process GitHub repository data.
        
        Args:
            github_data: Raw GitHub data
            
        Returns:
            Processed DataFrame
        """
        logger.info(f"Processing {len(github_data)} GitHub records")
        
        processed_records = []
        
        for record in github_data:
            processed_record = self._process_github_record(record)
            if processed_record:
                processed_records.append(processed_record)
        
        df = pd.DataFrame(processed_records)
        
        log_data_processing(
            logger, 
            stage="github_processing", 
            input_records=len(github_data), 
            output_records=len(processed_records)
        )
        
        return df
    
    def _process_github_record(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Process individual GitHub record."""
        try:
            # Clean and validate required fields
            technology_name = record.get("technology_name", "")
            repository_name = record.get("repository_name", "")
            
            if not technology_name or not repository_name:
                logger.warning(f"Skipping record with missing required fields: {record}")
                return None
            
            # Clean text fields
            description = clean_text(record.get("description"))
            description = truncate_text(description, 1000)
            
            # Convert numeric fields
            stars_count = safe_int(record.get("stars_count", 0))
            forks_count = safe_int(record.get("forks_count", 0))
            open_issues_count = safe_int(record.get("open_issues_count", 0))
            
            # Parse timestamps
            last_updated = self._parse_timestamp_safe(record.get("last_updated"))
            created_at = self._parse_timestamp_safe(record.get("created_at"))
            updated_at = self._parse_timestamp_safe(record.get("updated_at"))
            
            processed_record = {
                "technology_name": technology_name,
                "repository_name": repository_name,
                "stars_count": stars_count,
                "forks_count": forks_count,
                "open_issues_count": open_issues_count,
                "language": clean_text(record.get("language")),
                "description": description,
                "last_updated": last_updated,
                "created_at": created_at,
                "updated_at": updated_at,
                "size": safe_int(record.get("size", 0)),
                "default_branch": clean_text(record.get("default_branch")),
                "license": truncate_text(clean_text(record.get("license")), 1000), # could be also removed probably
                "homepage": clean_text(record.get("homepage")),
                "archived": bool(record.get("archived", False)),
                "disabled": bool(record.get("disabled", False)),
                "private": bool(record.get("private", False)),
                "fork": bool(record.get("fork", False)),
                "network_count": safe_int(record.get("network_count", 0)),
                "subscribers_count": safe_int(record.get("subscribers_count", 0)),
                "watchers_count": safe_int(record.get("watchers_count", 0)),
                "collected_at": get_current_timestamp().isoformat(),
            }
            
            # Add topics if available
            if "topics" in record and isinstance(record["topics"], list):
                processed_record["topics"] = json.dumps(record["topics"])
            
            return processed_record
            
        except Exception as e:
            logger.error(f"Error processing GitHub record: {e}")
            return None
    
    def process_pypi_data(self, pypi_data: List[Dict[str, Any]]) -> pd.DataFrame:
        """
        Process PyPI package data.
        
        Args:
            pypi_data: Raw PyPI data
            
        Returns:
            Processed DataFrame
        """
        logger.info(f"Processing {len(pypi_data)} PyPI records")
        
        processed_records = []
        
        for record in pypi_data:
            processed_record = self._process_pypi_record(record)
            if processed_record:
                processed_records.append(processed_record)
        
        df = pd.DataFrame(processed_records)
        
        log_data_processing(
            logger, 
            stage="pypi_processing", 
            input_records=len(pypi_data), 
            output_records=len(processed_records)
        )
        
        return df
    
    def _process_pypi_record(self, record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Process individual PyPI record."""
        try:
            # Clean and validate required fields
            technology_name = record.get("technology_name", "")
            package_name = record.get("package_name", "")
            
            if not technology_name or not package_name:
                logger.warning(f"Skipping record with missing required fields: {record}")
                return None
            
            # Clean text fields
            package_description = clean_text(record.get("package_description"))
            package_description = truncate_text(package_description, 1000)
            
            # Convert numeric fields
            total_downloads = safe_int(record.get("total_downloads", 0))
            downloads_last_month = safe_int(record.get("downloads_last_month", 0))
            downloads_last_week = safe_int(record.get("downloads_last_week", 0))
            version_count = safe_int(record.get("version_count", 0))
            
            # Parse release date
            release_date = self._parse_date_safe(record.get("release_date"))
            
            processed_record = {
                "technology_name": technology_name,
                "package_name": package_name,
                "total_downloads": total_downloads,
                "downloads_last_month": downloads_last_month,
                "downloads_last_week": downloads_last_week,
                "latest_version": clean_text(record.get("latest_version")),
                "release_date": release_date,
                "package_description": package_description,
                "python_versions": clean_text(record.get("python_versions")),
                "version_count": version_count,
                "author": clean_text(record.get("author")),
                "license": truncate_text(clean_text(record.get("license")), 1000),
                "home_page": clean_text(record.get("home_page")),
                "project_url": clean_text(record.get("project_url")),
                "collected_at": get_current_timestamp().isoformat(),
            }
            
            # Add dependencies if available
            if "dependencies" in record and isinstance(record["dependencies"], list):
                processed_record["dependencies"] = json.dumps(record["dependencies"])
            
            # Add classifiers if available
            if "classifiers" in record and isinstance(record["classifiers"], list):
                processed_record["classifiers"] = json.dumps(record["classifiers"])
            
            return processed_record
            
        except Exception as e:
            logger.error(f"Error processing PyPI record: {e}")
            return None
    
    def create_summary_data(self, github_df: pd.DataFrame, 
                          pypi_df: pd.DataFrame) -> pd.DataFrame:
        """
        Create summary data combining GitHub and PyPI metrics.
        
        Args:
            github_df: Processed GitHub data
            pypi_df: Processed PyPI data
            
        Returns:
            Summary DataFrame
        """
        logger.info("Creating summary data")
        
        summary_records = []
        
        # Get unique technologies
        technologies = set(github_df["technology_name"].unique()) | set(pypi_df["technology_name"].unique())
        
        for technology in technologies:
            summary_record = self._create_technology_summary(technology, github_df, pypi_df)
            if summary_record:
                summary_records.append(summary_record)
        
        df = pd.DataFrame(summary_records)
        
        log_data_processing(
            logger, 
            stage="summary_creation", 
            input_records=len(technologies), 
            output_records=len(summary_records)
        )
        
        return df
    
    def _create_technology_summary(self, technology: str, 
                                 github_df: pd.DataFrame, 
                                 pypi_df: pd.DataFrame) -> Optional[Dict[str, Any]]:
        """Create summary record for a technology."""
        try:
            # Get GitHub data
            github_data = github_df[github_df["technology_name"] == technology]
            github_record = github_data.iloc[0] if not github_data.empty else None
            
            # Get PyPI data
            pypi_data = pypi_df[pypi_df["technology_name"] == technology]
            pypi_record = pypi_data.iloc[0] if not pypi_data.empty else None
            
            # Extract metrics
            github_stars = github_record["stars_count"] if github_record is not None else 0
            github_forks = github_record["forks_count"] if github_record is not None else 0
            github_issues = github_record["open_issues_count"] if github_record is not None else 0
            github_last_updated = github_record["last_updated"] if github_record is not None else None
            
            pypi_downloads_total = pypi_record["total_downloads"] if pypi_record is not None else 0
            pypi_downloads_monthly = pypi_record["downloads_last_month"] if pypi_record is not None else 0
            
            # Calculate scores
            popularity_score = calculate_popularity_score(
                github_stars, github_forks, pypi_downloads_total
            )
            
            activity_score = 0.0
            if github_last_updated:
                activity_score = calculate_activity_score(
                    github_issues, parse_timestamp(github_last_updated)
                )
            
            summary_record = {
                "technology_name": technology,
                "github_stars": github_stars,
                "github_forks": github_forks,
                "github_issues": github_issues,
                "pypi_downloads_total": pypi_downloads_total,
                "pypi_downloads_monthly": pypi_downloads_monthly,
                "popularity_score": popularity_score,
                "activity_score": activity_score,
                "last_updated": get_current_timestamp().isoformat(),
                "collected_at": get_current_timestamp().isoformat(),
            }
            
            return summary_record
            
        except Exception as e:
            logger.error(f"Error creating summary for {technology}: {e}")
            return None
    
    def _parse_timestamp_safe(self, timestamp_str: Any) -> Optional[str]:
        """Safely parse timestamp string."""
        if not timestamp_str:
            return None
        
        try:
            if isinstance(timestamp_str, str):
                # Parse and re-format to ensure consistency
                parsed = parse_timestamp(timestamp_str)
                return parsed.isoformat()
            return None
        except Exception:
            return None
    
    def _parse_date_safe(self, date_str: Any) -> Optional[str]:
        """Safely parse date string."""
        if not date_str:
            return None
        
        try:
            if isinstance(date_str, str):
                # Parse and return date only
                parsed = datetime.fromisoformat(date_str.replace('Z', '+00:00'))
                return parsed.date().isoformat()
            return None
        except Exception:
            return None
    
    def validate_processed_data(self, df: pd.DataFrame, 
                              required_columns: List[str]) -> bool:
        """
        Validate processed data.
        
        Args:
            df: DataFrame to validate
            required_columns: List of required columns
            
        Returns:
            True if validation passes
        """
        # Check required columns
        missing_columns = set(required_columns) - set(df.columns)
        if missing_columns:
            logger.error(f"Missing required columns: {missing_columns}")
            return False
        
        # Check for null values in required columns
        for column in required_columns:
            null_count = df[column].isnull().sum()
            if null_count > 0:
                logger.warning(f"Column {column} has {null_count} null values")
        
        # Check data types
        logger.info(f"DataFrame shape: {df.shape}")
        logger.info(f"DataFrame columns: {list(df.columns)}")
        
        return True
    
    def get_processing_stats(self) -> Dict[str, Any]:
        """Get processing statistics."""
        return {
            "processed_data_keys": list(self.processed_data.keys()),
            "timestamp": get_current_timestamp().isoformat(),
        }


