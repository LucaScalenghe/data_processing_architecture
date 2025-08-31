"""
Logging utilities for the data pipeline using Loguru.
"""
import sys
from pathlib import Path
from typing import Any, Dict
from loguru import logger
from config.settings import settings


def setup_logger(name: str = "data_pipeline") -> logger:
    """
    Setup Loguru logger with consistent formatting.
    
    Args:
        name: Logger name
        
    Returns:
        Configured Loguru logger
    """
    # Remove default handler
    logger.remove()
    
    # Create logs directory if it doesn't exist
    logs_dir = Path("logs")
    logs_dir.mkdir(exist_ok=True)
    
    # Configure loguru
    log_format = (
        "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
        "<level>{level: <8}</level> | "
        "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> | "
        "<level>{message}</level>"
    )
    
    # Add console handler
    logger.add(
        sys.stdout,
        format=log_format,
        level=settings.log_level.upper(),
        colorize=True
    )
    
    # Add file handler for all logs
    logger.add(
        logs_dir / "pipeline.log",
        format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name}:{function}:{line} | {message}",
        level="DEBUG",
        rotation="10 MB",
        retention="30 days",
        compression="zip"
    )
    
    # Add file handler for errors only
    logger.add(
        logs_dir / "errors.log",
        format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name}:{function}:{line} | {message}",
        level="ERROR",
        rotation="5 MB",
        retention="60 days",
        compression="zip"
    )
    
    return logger


def log_pipeline_start(logger: logger, pipeline_name: str, **kwargs) -> None:
    """Log pipeline start with metadata."""
    extra_info = f" | {kwargs}" if kwargs else ""
    logger.info(f"Pipeline started: {pipeline_name}{extra_info}")


def log_pipeline_end(logger: logger, pipeline_name: str, 
                    duration: float, records_processed: int = 0, **kwargs) -> None:
    """Log pipeline completion with metrics."""
    extra_info = f" | {kwargs}" if kwargs else ""
    logger.info(
        f"Pipeline completed: {pipeline_name} | "
        f"Duration: {duration:.2f}s | "
        f"Records: {records_processed}{extra_info}"
    )


def log_data_collection(logger: logger, source: str, 
                       technology: str, records: int, **kwargs) -> None:
    """Log data collection events."""
    extra_info = f" | {kwargs}" if kwargs else ""
    logger.info(
        f"Data collected | Source: {source} | "
        f"Technology: {technology} | "
        f"Records: {records}{extra_info}"
    )


def log_data_processing(logger: logger, stage: str, 
                       input_records: int, output_records: int, **kwargs) -> None:
    """Log data processing events."""
    extra_info = f" | {kwargs}" if kwargs else ""
    logger.info(
        f"Data processed | Stage: {stage} | "
        f"Input: {input_records} | "
        f"Output: {output_records}{extra_info}"
    )


def log_error(logger: logger, error: Exception, 
              context: Dict[str, Any] = None) -> None:
    """Log error events with context."""
    context_str = f" | Context: {context}" if context else ""
    logger.error(
        f"Error occurred | Type: {type(error).__name__} | "
        f"Message: {str(error)}{context_str}"
    )


def log_validation_result(logger: logger, validation_name: str,
                         passed: bool, details: Dict[str, Any] = None) -> None:
    """Log data validation results."""
    status = "PASSED" if passed else "FAILED"
    details_str = f" | Details: {details}" if details else ""
    logger.info(
        f"Validation {status} | Name: {validation_name}{details_str}"
    )


# Global logger instance
logger = setup_logger()
