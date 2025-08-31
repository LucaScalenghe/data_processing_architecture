"""
Helper utilities for the data pipeline.
"""
import os
import json
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import pandas as pd
from tenacity import retry, stop_after_attempt, wait_exponential
from src.utils.logger import logger


def ensure_directory_exists(directory_path: str) -> None:
    """Ensure directory exists, create if it doesn't."""
    os.makedirs(directory_path, exist_ok=True)


def save_json_data(data: Dict[str, Any], filepath: str) -> None:
    """Save data to JSON file."""
    ensure_directory_exists(os.path.dirname(filepath))
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2, ensure_ascii=False, default=str)


def load_json_data(filepath: str) -> Dict[str, Any]:
    """Load data from JSON file."""
    with open(filepath, 'r', encoding='utf-8') as f:
        return json.load(f)


def save_csv_data(data: List[Dict[str, Any]], filepath: str) -> None:
    """Save data to CSV file."""
    ensure_directory_exists(os.path.dirname(filepath))
    df = pd.DataFrame(data)
    df.to_csv(filepath, index=False)


def load_csv_data(filepath: str) -> pd.DataFrame:
    """Load data from CSV file."""
    return pd.read_csv(filepath)


def get_current_timestamp() -> datetime:
    """Get current timestamp in UTC."""
    return datetime.now(timezone.utc)


def format_timestamp(timestamp: datetime) -> str:
    """Format timestamp for storage."""
    return timestamp.isoformat()


def parse_timestamp(timestamp_str: str) -> datetime:
    """Parse timestamp string."""
    return datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=10))
def retry_api_call(func, *args, **kwargs):
    """Retry API calls with exponential backoff."""
    try:
        return func(*args, **kwargs)
    except Exception as e:
        logger.warning(f"API call failed, retrying: {e}")
        raise


def calculate_popularity_score(stars: int, forks: int, downloads: int) -> float:
    """
    Calculate popularity score based on GitHub and PyPI metrics.
    
    Args:
        stars: GitHub stars count
        forks: GitHub forks count
        downloads: PyPI downloads count
        
    Returns:
        Normalized popularity score (0-1)
    """
    # Normalize each metric to 0-1 range
    star_score = min(stars / 10000, 1.0)  # Cap at 10k stars
    fork_score = min(forks / 1000, 1.0)   # Cap at 1k forks
    download_score = min(downloads / 1000000, 1.0)  # Cap at 1M downloads
    
    # Weighted average
    popularity_score = (star_score * 0.4 + fork_score * 0.3 + download_score * 0.3)
    
    return round(popularity_score, 4)


def calculate_activity_score(issues: int, last_updated: datetime) -> float:
    """
    Calculate activity score based on issues and last update.
    
    Args:
        issues: Open issues count
        last_updated: Last repository update timestamp
        
    Returns:
        Normalized activity score (0-1)
    """
    # Days since last update
    days_since_update = (get_current_timestamp() - last_updated).days
    
    # Normalize issues (more issues = more activity, but cap at reasonable level)
    issue_score = min(issues / 100, 1.0)
    
    # Time decay factor (recent updates get higher scores)
    time_decay = max(0, 1 - (days_since_update / 365))  # Decay over 1 year
    
    # Combined activity score
    activity_score = (issue_score * 0.6 + time_decay * 0.4)
    
    return round(activity_score, 4)


def validate_required_fields(data: Dict[str, Any], required_fields: List[str]) -> bool:
    """
    Validate that required fields are present and not None.
    
    Args:
        data: Data dictionary to validate
        required_fields: List of required field names
        
    Returns:
        True if all required fields are present and not None
    """
    for field in required_fields:
        if field not in data or data[field] is None:
            return False
    return True


def clean_text(text: Optional[str]) -> Optional[str]:
    """
    Clean text data by removing extra whitespace and special characters.
    
    Args:
        text: Text to clean
        
    Returns:
        Cleaned text or None if input is None
    """
    if text is None:
        return None
    
    # Remove extra whitespace and normalize
    cleaned = ' '.join(text.split())
    
    # Remove or replace problematic characters
    cleaned = cleaned.replace('\x00', '')  # Remove null bytes
    
    return cleaned if cleaned else None


def truncate_text(text: Optional[str], max_length: int = 1000) -> Optional[str]:
    """
    Truncate text to maximum length.
    
    Args:
        text: Text to truncate
        max_length: Maximum allowed length
        
    Returns:
        Truncated text or None if input is None
    """
    if text is None:
        return None
    
    if len(text) <= max_length:
        return text
    
    return text[:max_length-3] + "..."


def safe_int(value: Any, default: int = 0) -> int:
    """Safely convert value to integer with default fallback."""
    try:
        return int(value) if value is not None else default
    except (ValueError, TypeError):
        return default


def safe_float(value: Any, default: float = 0.0) -> float:
    """Safely convert value to float with default fallback."""
    try:
        return float(value) if value is not None else default
    except (ValueError, TypeError):
        return default


def generate_filename(prefix: str, extension: str = "json") -> str:
    """
    Generate filename with timestamp.
    
    Args:
        prefix: Filename prefix
        extension: File extension
        
    Returns:
        Generated filename
    """
    timestamp = get_current_timestamp().strftime("%Y%m%d_%H%M%S")
    return f"{prefix}_{timestamp}.{extension}"


def get_file_size_mb(filepath: str) -> float:
    """Get file size in megabytes."""
    try:
        size_bytes = os.path.getsize(filepath)
        return size_bytes / (1024 * 1024)
    except OSError:
        return 0.0


def log_memory_usage() -> Dict[str, float]:
    """Log current memory usage."""
    try:
        import psutil
        process = psutil.Process()
        memory_info = process.memory_info()
        
        memory_usage = {
            "rss_mb": memory_info.rss / (1024 * 1024),  # Resident Set Size
            "vms_mb": memory_info.vms / (1024 * 1024),  # Virtual Memory Size
        }
        
        logger.info("Memory usage", **memory_usage)
        return memory_usage
        
    except ImportError:
        logger.warning("psutil not available, cannot log memory usage")
        return {}


