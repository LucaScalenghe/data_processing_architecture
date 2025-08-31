#!/usr/bin/env python3
"""
Main pipeline runner for data engineering technologies data collection.
"""
import os
import sys
import time
from pathlib import Path

# Add project root to Python path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from config.settings import settings

from src.collectors.github_collector import GitHubCollector
from src.collectors.pypi_collector import PyPICollector
from src.processors.data_processor import DataProcessor
from src.processors.data_validator import DataValidator
from src.storage.snowflake_client import SnowflakeClient
from src.utils.logger import logger, log_pipeline_start, log_pipeline_end
from src.utils.helpers import (
    get_current_timestamp, ensure_directory_exists, 
    save_json_data, load_json_data
)


def validate_environment():
    """Validate that required environment variables are set."""
    # Check if .env file exists
    env_file = project_root / ".env"
    if not env_file.exists():
        logger.error(".env file not found in project root")
        logger.error("Please run 'python scripts/setup_snowflake.py' to create the .env template")
        return False
    
    # Validate required environment variables
    required_vars = [
        'snowflake_account',
        'snowflake_user', 
        'snowflake_password'
    ]
    
    missing_vars = []
    for var in required_vars:
        if not getattr(settings, var, None):
            missing_vars.append(var.upper())
    
    if missing_vars:
        logger.error(f"Missing required environment variables: {', '.join(missing_vars)}")
        logger.error("Please update your .env file with the required variables. See SETUP.md for details.")
        return False
    
    logger.info("Environment validation passed")
    return True


class DataPipeline:
    """Main data pipeline orchestrator."""
    
    def __init__(self):
        self.start_time = None
        self.end_time = None
        self.pipeline_results = {}
    
    def run_pipeline(self) -> bool:
        """
        Run the complete data pipeline.
        
        Returns:
            True if pipeline completed successfully
        """
        self.start_time = get_current_timestamp()
        log_pipeline_start(logger, "complete_data_pipeline")
        
        try:
            logger.info("Starting Data Engineering Technologies Pipeline")
            
            # Step 1: Collect GitHub data
            logger.info("Step 1: Collecting GitHub data")
            github_data = self._collect_github_data()
            if not github_data:
                raise Exception("GitHub data collection failed")
            
            # Step 2: Collect PyPI data
            logger.info("Step 2: Collecting PyPI data")
            pypi_data = self._collect_pypi_data()
            if not pypi_data:
                raise Exception("PyPI data collection failed")
            
            # Step 3: Process and validate data
            logger.info("Step 3: Processing and validating data")
            processed_data = self._process_and_validate_data(github_data, pypi_data)
            if not processed_data:
                raise Exception("Data processing and validation failed")
            
            # Step 4: Load data to Snowflake
            logger.info("Step 4: Loading data to Snowflake")
            snowflake_success = self._load_to_snowflake(processed_data)
            if not snowflake_success:
                raise Exception("Snowflake data loading failed")
            
            # Step 5: Run analytics
            logger.info("Step 5: Running analytics")
            analytics_results = self._run_analytics()
            
            # Step 6: Generate report
            logger.info("Step 6: Generating pipeline report")
            self._generate_report(analytics_results)
            
            self.end_time = get_current_timestamp()
            duration = (self.end_time - self.start_time).total_seconds()
            
            log_pipeline_end(logger, "complete_data_pipeline", duration, 
                           len(github_data) + len(pypi_data))
            
            logger.info(f"Pipeline completed successfully in {duration:.2f} seconds")
            return True
            
        except Exception as e:
            logger.error(f"Pipeline failed: {e}")
            self.end_time = get_current_timestamp()
            if self.start_time:
                duration = (self.end_time - self.start_time).total_seconds()
                log_pipeline_end(logger, "complete_data_pipeline", duration, 0)
            return False
    
    def _collect_github_data(self) -> list:
        """Collect GitHub repository data."""
        try:
            collector = GitHubCollector()
            
            # Log rate limit info
            rate_limit = collector.get_rate_limit_info()
            logger.info("GitHub rate limit info", **rate_limit)
            
            # Collect data
            data = collector.collect_all_repositories()
            
            if data:
                # Save raw data
                filepath = collector.save_collected_data(data)
                self.pipeline_results['github_data_file'] = filepath
                self.pipeline_results['github_records_count'] = len(data)
                
                logger.info(f"GitHub data collection completed: {len(data)} records")
                return data
            else:
                logger.error("No GitHub data collected")
                return []
                
        except Exception as e:
            logger.error(f"GitHub data collection failed: {e}")
            return []
    
    def _collect_pypi_data(self) -> list:
        """Collect PyPI package data."""
        try:
            collector = PyPICollector()
            
            # Log API status
            api_status = collector.get_api_status()
            logger.info("PyPI API status", **api_status)
            
            # Collect data
            data = collector.collect_all_packages()
            
            if data:
                # Save raw data
                filepath = collector.save_collected_data(data)
                self.pipeline_results['pypi_data_file'] = filepath
                self.pipeline_results['pypi_records_count'] = len(data)
                
                logger.info(f"PyPI data collection completed: {len(data)} records")
                return data
            else:
                logger.error("No PyPI data collected")
                return []
                
        except Exception as e:
            logger.error(f"PyPI data collection failed: {e}")
            return []
    
    def _process_and_validate_data(self, github_data: list, pypi_data: list) -> dict:
        """Process and validate collected data."""
        try:
            # Process data
            processor = DataProcessor()
            github_df = processor.process_github_data(github_data)
            pypi_df = processor.process_pypi_data(pypi_data)
            summary_df = processor.create_summary_data(github_df, pypi_df)
            
            # Validate data
            validator = DataValidator()
            github_validation = validator.validate_github_data(github_df)
            pypi_validation = validator.validate_pypi_data(pypi_df)
            summary_validation = validator.validate_summary_data(summary_df)
            
            # Save processed data
            from src.utils.helpers import save_csv_data
            github_csv = self.pipeline_results['github_data_file'].replace('.json', '_processed.csv')
            pypi_csv = self.pipeline_results['pypi_data_file'].replace('.json', '_processed.csv')
            summary_csv = self.pipeline_results['pypi_data_file'].replace('.json', '_summary.csv')
            
            save_csv_data(github_df.to_dict('records'), github_csv)
            save_csv_data(pypi_df.to_dict('records'), pypi_csv)
            save_csv_data(summary_df.to_dict('records'), summary_csv)
            
            # Store results
            self.pipeline_results.update({
                'github_processed_file': github_csv,
                'pypi_processed_file': pypi_csv,
                'summary_file': summary_csv,
                'validation_results': {
                    'github': github_validation,
                    'pypi': pypi_validation,
                    'summary': summary_validation
                }
            })
            
            logger.info("Data processing and validation completed")
            return {
                'github_df': github_df,
                'pypi_df': pypi_df,
                'summary_df': summary_df
            }
            
        except Exception as e:
            logger.error(f"Data processing and validation failed: {e}")
            return {}
    
    def _load_to_snowflake(self, processed_data: dict) -> bool:
        """Load processed data to Snowflake."""
        try:
            client = SnowflakeClient()
            
            if not client.connect():
                logger.error("Failed to connect to Snowflake")
                return False
            
            if not client.create_database_and_tables():
                logger.error("Failed to create Snowflake database and tables")
                return False
            
            # Load data
            github_success = client.load_github_data(processed_data['github_df'])
            pypi_success = client.load_pypi_data(processed_data['pypi_df'])
            summary_success = client.load_summary_data(processed_data['summary_df'])
            
            if github_success and pypi_success and summary_success:
                # Get data quality metrics
                metrics = client.get_data_quality_metrics()
                self.pipeline_results['snowflake_metrics'] = metrics
                
                logger.info("Data loaded to Snowflake successfully")
                return True
            else:
                logger.error("Failed to load data to Snowflake")
                return False
                
        except Exception as e:
            logger.error(f"Snowflake data loading failed: {e}")
            return False
        finally:
            if 'client' in locals():
                client.disconnect()
    
    def _run_analytics(self) -> dict:
        """Run analytics queries."""
        try:
            client = SnowflakeClient()
            
            if not client.connect():
                logger.error("Failed to connect to Snowflake for analytics")
                return {}
            
            # Run sample analytics
            analytics_results = client.run_sample_analytics()
            self.pipeline_results['analytics_results'] = analytics_results
            
            logger.info("Analytics execution completed")
            return analytics_results
            
        except Exception as e:
            logger.error(f"Analytics execution failed: {e}")
            return {}
        finally:
            if 'client' in locals():
                client.disconnect()
    
    def _generate_report(self, analytics_results: dict):
        """Generate pipeline execution report."""
        try:
            # Create comprehensive report
            report = {
                "pipeline_execution_time": get_current_timestamp().isoformat(),
                "pipeline_duration_seconds": (self.end_time - self.start_time).total_seconds() if self.end_time else None,
                "data_collection": {
                    "github_records_collected": self.pipeline_results.get('github_records_count', 0),
                    "pypi_records_collected": self.pipeline_results.get('pypi_records_count', 0),
                    "total_records_collected": (
                        self.pipeline_results.get('github_records_count', 0) + 
                        self.pipeline_results.get('pypi_records_count', 0)
                    )
                },
                "data_validation": self.pipeline_results.get('validation_results', {}),
                "snowflake_metrics": self.pipeline_results.get('snowflake_metrics', {}),
                "analytics_results": analytics_results,
                "pipeline_status": "completed",
                "files_generated": {
                    "github_raw": self.pipeline_results.get('github_data_file'),
                    "pypi_raw": self.pipeline_results.get('pypi_data_file'),
                    "github_processed": self.pipeline_results.get('github_processed_file'),
                    "pypi_processed": self.pipeline_results.get('pypi_processed_file'),
                    "summary": self.pipeline_results.get('summary_file'),
                }
            }
            
            # Save report
            ensure_directory_exists("data/reports")
            report_file = f"data/reports/pipeline_report_{get_current_timestamp().strftime('%Y%m%d_%H%M%S')}.json"
            save_json_data(report, report_file)
            
            logger.info(f"Pipeline report generated: {report_file}")
            
        except Exception as e:
            logger.error(f"Pipeline report generation failed: {e}")


def main():
    """Main function."""
    logger.info("Data Engineering Technologies Pipeline Runner")
    
    # Validate environment
    if not validate_environment():
        sys.exit(1)
    
    # Log configuration info (without sensitive data)
    logger.info(f"Snowflake Account: {settings.snowflake_account}")
    logger.info(f"Snowflake Database: {settings.snowflake_database}")
    logger.info(f"GitHub Token configured: {'Yes' if settings.github_token else 'No'}")

    # Create pipeline instance
    pipeline = DataPipeline()
    
    # Run pipeline
    success = pipeline.run_pipeline()
    
    if success:
        logger.info("Pipeline completed successfully!")
        sys.exit(0)
    else:
        logger.error("Pipeline failed!")
        sys.exit(1)


if __name__ == "__main__":
    main()


