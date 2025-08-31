"""
Apache Airflow DAG for data engineering technologies data collection pipeline.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.snowflake.transfers.s3_to_snowflake import S3ToSnowflakeOperator

from src.collectors.github_collector import GitHubCollector
from src.collectors.pypi_collector import PyPICollector
from src.processors.data_processor import DataProcessor
from src.processors.data_validator import DataValidator
from src.storage.snowflake_client import SnowflakeClient
from src.utils.logger import logger, log_pipeline_start, log_pipeline_end
from src.utils.helpers import get_current_timestamp


# Default arguments for the DAG
default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
dag = DAG(
    'data_engineering_technologies_pipeline',
    default_args=default_args,
    description='Collect and process data engineering technologies data',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    catchup=False,
    tags=['data-engineering', 'github', 'pypi', 'snowflake'],
)


def collect_github_data(**context):
    """Collect GitHub repository data."""
    log_pipeline_start(logger, "github_data_collection")
    
    try:
        collector = GitHubCollector()
        data = collector.collect_all_repositories()
        
        if data:
            filepath = collector.save_collected_data(data)
            context['task_instance'].xcom_push(key='github_data_file', value=filepath)
            context['task_instance'].xcom_push(key='github_records_count', value=len(data))
            
            log_pipeline_end(logger, "github_data_collection", 0, len(data))
            return f"Successfully collected {len(data)} GitHub records"
        else:
            raise Exception("No GitHub data collected")
            
    except Exception as e:
        logger.error(f"GitHub data collection failed: {e}")
        raise


def collect_pypi_data(**context):
    """Collect PyPI package data."""
    log_pipeline_start(logger, "pypi_data_collection")
    
    try:
        collector = PyPICollector()
        data = collector.collect_all_packages()
        
        if data:
            filepath = collector.save_collected_data(data)
            context['task_instance'].xcom_push(key='pypi_data_file', value=filepath)
            context['task_instance'].xcom_push(key='pypi_records_count', value=len(data))
            
            log_pipeline_end(logger, "pypi_data_collection", 0, len(data))
            return f"Successfully collected {len(data)} PyPI records"
        else:
            raise Exception("No PyPI data collected")
            
    except Exception as e:
        logger.error(f"PyPI data collection failed: {e}")
        raise


def process_and_validate_data(**context):
    """Process and validate collected data."""
    log_pipeline_start(logger, "data_processing_and_validation")
    
    try:
        # Get file paths from previous tasks
        github_file = context['task_instance'].xcom_pull(task_ids='collect_github_data', key='github_data_file')
        pypi_file = context['task_instance'].xcom_pull(task_ids='collect_pypi_data', key='pypi_data_file')
        
        # Load raw data
        from src.utils.helpers import load_json_data
        github_data = load_json_data(github_file)
        pypi_data = load_json_data(pypi_file)
        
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
        
        # Store processed data
        from src.utils.helpers import save_csv_data
        github_csv = github_file.replace('.json', '_processed.csv')
        pypi_csv = pypi_file.replace('.json', '_processed.csv')
        summary_csv = pypi_file.replace('.json', '_summary.csv')
        
        save_csv_data(github_df.to_dict('records'), github_csv)
        save_csv_data(pypi_df.to_dict('records'), pypi_csv)
        save_csv_data(summary_df.to_dict('records'), summary_csv)
        
        # Push results to XCom
        context['task_instance'].xcom_push(key='github_processed_file', value=github_csv)
        context['task_instance'].xcom_push(key='pypi_processed_file', value=pypi_csv)
        context['task_instance'].xcom_push(key='summary_file', value=summary_csv)
        context['task_instance'].xcom_push(key='validation_results', value={
            'github': github_validation,
            'pypi': pypi_validation,
            'summary': summary_validation
        })
        
        log_pipeline_end(logger, "data_processing_and_validation", 
                        len(github_data) + len(pypi_data), 
                        len(github_df) + len(pypi_df) + len(summary_df))
        
        return "Data processing and validation completed successfully"
        
    except Exception as e:
        logger.error(f"Data processing and validation failed: {e}")
        raise


def load_data_to_snowflake(**context):
    """Load processed data to Snowflake."""
    log_pipeline_start(logger, "snowflake_data_loading")
    
    try:
        # Get file paths from previous task
        github_csv = context['task_instance'].xcom_pull(task_ids='process_and_validate_data', key='github_processed_file')
        pypi_csv = context['task_instance'].xcom_pull(task_ids='process_and_validate_data', key='pypi_processed_file')
        summary_csv = context['task_instance'].xcom_pull(task_ids='process_and_validate_data', key='summary_file')
        
        # Load CSV data
        from src.utils.helpers import load_csv_data
        github_df = load_csv_data(github_csv)
        pypi_df = load_csv_data(pypi_csv)
        summary_df = load_csv_data(summary_csv)
        
        # Load to Snowflake
        client = SnowflakeClient()
        
        if client.connect():
            if client.create_database_and_tables():
                github_success = client.load_github_data(github_df)
                pypi_success = client.load_pypi_data(pypi_df)
                summary_success = client.load_summary_data(summary_df)
                
                if github_success and pypi_success and summary_success:
                    # Get data quality metrics
                    metrics = client.get_data_quality_metrics()
                    context['task_instance'].xcom_push(key='snowflake_metrics', value=metrics)
                    
                    log_pipeline_end(logger, "snowflake_data_loading", 
                                   len(github_df) + len(pypi_df) + len(summary_df), 
                                   len(github_df) + len(pypi_df) + len(summary_df))
                    
                    return "Data loaded to Snowflake successfully"
                else:
                    raise Exception("Failed to load data to Snowflake")
            else:
                raise Exception("Failed to create Snowflake database and tables")
        else:
            raise Exception("Failed to connect to Snowflake")
            
    except Exception as e:
        logger.error(f"Snowflake data loading failed: {e}")
        raise
    finally:
        if 'client' in locals():
            client.disconnect()


def run_analytics(**context):
    """Run analytics queries on loaded data."""
    log_pipeline_start(logger, "analytics_execution")
    
    try:
        client = SnowflakeClient()
        
        if client.connect():
            # Run sample analytics
            analytics_results = client.run_sample_analytics()
            context['task_instance'].xcom_push(key='analytics_results', value=analytics_results)
            
            log_pipeline_end(logger, "analytics_execution", 0, len(analytics_results.get('analytics', {})))
            
            return "Analytics execution completed successfully"
        else:
            raise Exception("Failed to connect to Snowflake for analytics")
            
    except Exception as e:
        logger.error(f"Analytics execution failed: {e}")
        raise
    finally:
        if 'client' in locals():
            client.disconnect()


def generate_pipeline_report(**context):
    """Generate pipeline execution report."""
    try:
        # Collect metrics from all tasks
        github_records = context['task_instance'].xcom_pull(task_ids='collect_github_data', key='github_records_count', default=0)
        pypi_records = context['task_instance'].xcom_pull(task_ids='collect_pypi_data', key='pypi_records_count', default=0)
        validation_results = context['task_instance'].xcom_pull(task_ids='process_and_validate_data', key='validation_results', default={})
        snowflake_metrics = context['task_instance'].xcom_pull(task_ids='load_data_to_snowflake', key='snowflake_metrics', default={})
        analytics_results = context['task_instance'].xcom_pull(task_ids='run_analytics', key='analytics_results', default={})
        
        # Generate report
        report = {
            "pipeline_execution_time": get_current_timestamp().isoformat(),
            "data_collection": {
                "github_records_collected": github_records,
                "pypi_records_collected": pypi_records,
                "total_records_collected": github_records + pypi_records
            },
            "data_validation": validation_results,
            "snowflake_metrics": snowflake_metrics,
            "analytics_results": analytics_results,
            "pipeline_status": "completed"
        }
        
        # Save report
        from src.utils.helpers import save_json_data
        report_file = f"data/reports/pipeline_report_{get_current_timestamp().strftime('%Y%m%d_%H%M%S')}.json"
        save_json_data(report, report_file)
        
        logger.info(f"Pipeline report generated: {report_file}")
        return f"Pipeline report generated successfully: {report_file}"
        
    except Exception as e:
        logger.error(f"Pipeline report generation failed: {e}")
        raise


# Task definitions
collect_github_task = PythonOperator(
    task_id='collect_github_data',
    python_callable=collect_github_data,
    dag=dag,
)

collect_pypi_task = PythonOperator(
    task_id='collect_pypi_data',
    python_callable=collect_pypi_data,
    dag=dag,
)

process_validate_task = PythonOperator(
    task_id='process_and_validate_data',
    python_callable=process_and_validate_data,
    dag=dag,
)

load_snowflake_task = PythonOperator(
    task_id='load_data_to_snowflake',
    python_callable=load_data_to_snowflake,
    dag=dag,
)

run_analytics_task = PythonOperator(
    task_id='run_analytics',
    python_callable=run_analytics,
    dag=dag,
)

generate_report_task = PythonOperator(
    task_id='generate_pipeline_report',
    python_callable=generate_pipeline_report,
    dag=dag,
)

# Task dependencies
[collect_github_task, collect_pypi_task] >> process_validate_task
process_validate_task >> load_snowflake_task
load_snowflake_task >> run_analytics_task
run_analytics_task >> generate_report_task


