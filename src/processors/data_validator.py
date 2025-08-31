"""
Data validator for ensuring data quality and consistency.
"""
import pandas as pd
from typing import Dict, List, Any, Optional
from datetime import datetime
import json

from config.settings import settings
from src.utils.logger import logger, log_validation_result
from src.utils.helpers import get_current_timestamp


class DataValidator:
    """Validator for ensuring data quality and consistency."""
    
    def __init__(self):
        self.validation_results = {}
    
    def validate_github_data(self, df: pd.DataFrame) -> Dict[str, Any]:
        """
        Validate GitHub data quality.
        
        Args:
            df: GitHub DataFrame to validate
            
        Returns:
            Validation results dictionary
        """
        logger.info(f"Validating GitHub data with {len(df)} records")
        
        validation_results = {
            "validation_name": "github_data_validation",
            "timestamp": get_current_timestamp().isoformat(),
            "total_records": len(df),
            "checks": {}
        }
        
        # Required columns check
        required_columns = [
            "technology_name", "repository_name", "stars_count", 
            "forks_count", "open_issues_count"
        ]
        validation_results["checks"]["required_columns"] = self._check_required_columns(
            df, required_columns
        )
        
        # Data type checks
        validation_results["checks"]["data_types"] = self._check_github_data_types(df)
        
        # Value range checks
        validation_results["checks"]["value_ranges"] = self._check_github_value_ranges(df)
        
        # Uniqueness checks
        validation_results["checks"]["uniqueness"] = self._check_github_uniqueness(df)
        
        # Completeness checks
        validation_results["checks"]["completeness"] = self._check_github_completeness(df)
        
        # Overall validation result
        all_passed = all(check["passed"] for check in validation_results["checks"].values())
        validation_results["passed"] = all_passed
        
        self.validation_results["github"] = validation_results
        log_validation_result(logger, "github_data_validation", all_passed, validation_results)
        
        return validation_results
    
    def validate_pypi_data(self, df: pd.DataFrame) -> Dict[str, Any]:
        """
        Validate PyPI data quality.
        
        Args:
            df: PyPI DataFrame to validate
            
        Returns:
            Validation results dictionary
        """
        logger.info(f"Validating PyPI data with {len(df)} records")
        
        validation_results = {
            "validation_name": "pypi_data_validation",
            "timestamp": get_current_timestamp().isoformat(),
            "total_records": len(df),
            "checks": {}
        }
        
        # Required columns check
        required_columns = [
            "technology_name", "package_name", "total_downloads", 
            "downloads_last_month", "latest_version"
        ]
        validation_results["checks"]["required_columns"] = self._check_required_columns(
            df, required_columns
        )
        
        # Data type checks
        validation_results["checks"]["data_types"] = self._check_pypi_data_types(df)
        
        # Value range checks
        validation_results["checks"]["value_ranges"] = self._check_pypi_value_ranges(df)
        
        # Uniqueness checks
        validation_results["checks"]["uniqueness"] = self._check_pypi_uniqueness(df)
        
        # Completeness checks
        validation_results["checks"]["completeness"] = self._check_pypi_completeness(df)
        
        # Overall validation result
        all_passed = all(check["passed"] for check in validation_results["checks"].values())
        validation_results["passed"] = all_passed
        
        self.validation_results["pypi"] = validation_results
        log_validation_result(logger, "pypi_data_validation", all_passed, validation_results)
        
        return validation_results
    
    def validate_summary_data(self, df: pd.DataFrame) -> Dict[str, Any]:
        """
        Validate summary data quality.
        
        Args:
            df: Summary DataFrame to validate
            
        Returns:
            Validation results dictionary
        """
        logger.info(f"Validating summary data with {len(df)} records")
        
        validation_results = {
            "validation_name": "summary_data_validation",
            "timestamp": get_current_timestamp().isoformat(),
            "total_records": len(df),
            "checks": {}
        }
        
        # Required columns check
        required_columns = [
            "technology_name", "github_stars", "github_forks", 
            "pypi_downloads_total", "popularity_score", "activity_score"
        ]
        validation_results["checks"]["required_columns"] = self._check_required_columns(
            df, required_columns
        )
        
        # Data type checks
        validation_results["checks"]["data_types"] = self._check_summary_data_types(df)
        
        # Score range checks
        validation_results["checks"]["score_ranges"] = self._check_summary_score_ranges(df)
        
        # Uniqueness checks
        validation_results["checks"]["uniqueness"] = self._check_summary_uniqueness(df)
        
        # Overall validation result
        all_passed = all(check["passed"] for check in validation_results["checks"].values())
        validation_results["passed"] = all_passed
        
        self.validation_results["summary"] = validation_results
        log_validation_result(logger, "summary_data_validation", all_passed, validation_results)
        
        return validation_results
    
    def _check_required_columns(self, df: pd.DataFrame, required_columns: List[str]) -> Dict[str, Any]:
        """Check if required columns are present."""
        missing_columns = set(required_columns) - set(df.columns)
        
        return {
            "passed": len(missing_columns) == 0,
            "missing_columns": list(missing_columns),
            "expected_columns": required_columns,
            "actual_columns": list(df.columns)
        }
    
    def _check_github_data_types(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check GitHub data types."""
        type_checks = {}
        
        # Check numeric columns
        numeric_columns = ["stars_count", "forks_count", "open_issues_count", "size"]
        for col in numeric_columns:
            if col in df.columns:
                type_checks[col] = {
                    "expected": "numeric",
                    "actual": str(df[col].dtype),
                    "passed": pd.api.types.is_numeric_dtype(df[col])
                }
        
        # Check string columns
        string_columns = ["technology_name", "repository_name", "language", "description"]
        for col in string_columns:
            if col in df.columns:
                type_checks[col] = {
                    "expected": "string",
                    "actual": str(df[col].dtype),
                    "passed": pd.api.types.is_string_dtype(df[col]) or pd.api.types.is_object_dtype(df[col])
                }
        
        # Check boolean columns
        boolean_columns = ["archived", "disabled", "private", "fork"]
        for col in boolean_columns:
            if col in df.columns:
                type_checks[col] = {
                    "expected": "boolean",
                    "actual": str(df[col].dtype),
                    "passed": pd.api.types.is_bool_dtype(df[col])
                }
        
        all_passed = all(check["passed"] for check in type_checks.values())
        
        return {
            "passed": all_passed,
            "type_checks": type_checks
        }
    
    def _check_pypi_data_types(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check PyPI data types."""
        type_checks = {}
        
        # Check numeric columns
        numeric_columns = ["total_downloads", "downloads_last_month", "downloads_last_week", "version_count"]
        for col in numeric_columns:
            if col in df.columns:
                type_checks[col] = {
                    "expected": "numeric",
                    "actual": str(df[col].dtype),
                    "passed": pd.api.types.is_numeric_dtype(df[col])
                }
        
        # Check string columns
        string_columns = ["technology_name", "package_name", "latest_version", "package_description"]
        for col in string_columns:
            if col in df.columns:
                type_checks[col] = {
                    "expected": "string",
                    "actual": str(df[col].dtype),
                    "passed": pd.api.types.is_string_dtype(df[col]) or pd.api.types.is_object_dtype(df[col])
                }
        
        all_passed = all(check["passed"] for check in type_checks.values())
        
        return {
            "passed": all_passed,
            "type_checks": type_checks
        }
    
    def _check_summary_data_types(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check summary data types."""
        type_checks = {}
        
        # Check numeric columns
        numeric_columns = ["github_stars", "github_forks", "github_issues", 
                          "pypi_downloads_total", "pypi_downloads_monthly"]
        for col in numeric_columns:
            if col in df.columns:
                type_checks[col] = {
                    "expected": "numeric",
                    "actual": str(df[col].dtype),
                    "passed": pd.api.types.is_numeric_dtype(df[col])
                }
        
        # Check float columns (scores)
        float_columns = ["popularity_score", "activity_score"]
        for col in float_columns:
            if col in df.columns:
                type_checks[col] = {
                    "expected": "float",
                    "actual": str(df[col].dtype),
                    "passed": pd.api.types.is_float_dtype(df[col])
                }
        
        all_passed = all(check["passed"] for check in type_checks.values())
        
        return {
            "passed": all_passed,
            "type_checks": type_checks
        }
    
    def _check_github_value_ranges(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check GitHub value ranges."""
        range_checks = {}
        
        # Check non-negative values
        numeric_columns = ["stars_count", "forks_count", "open_issues_count", "size"]
        for col in numeric_columns:
            if col in df.columns:
                negative_count = (df[col] < 0).sum()
                range_checks[col] = {
                    "check": "non_negative",
                    "negative_count": int(negative_count),
                    "passed": negative_count == 0
                }
        
        # Check reasonable upper bounds
        if "stars_count" in df.columns:
            extreme_stars = (df["stars_count"] > 100000).sum()
            range_checks["stars_count_extreme"] = {
                "check": "reasonable_upper_bound",
                "extreme_count": int(extreme_stars),
                "passed": extreme_stars == 0
            }
        
        all_passed = all(check["passed"] for check in range_checks.values())
        
        return {
            "passed": all_passed,
            "range_checks": range_checks
        }
    
    def _check_pypi_value_ranges(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check PyPI value ranges."""
        range_checks = {}
        
        # Check non-negative values
        numeric_columns = ["total_downloads", "downloads_last_month", "downloads_last_week", "version_count"]
        for col in numeric_columns:
            if col in df.columns:
                negative_count = (df[col] < 0).sum()
                range_checks[col] = {
                    "check": "non_negative",
                    "negative_count": int(negative_count),
                    "passed": negative_count == 0
                }
        
        all_passed = all(check["passed"] for check in range_checks.values())
        
        return {
            "passed": all_passed,
            "range_checks": range_checks
        }
    
    def _check_summary_score_ranges(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check summary score ranges."""
        range_checks = {}
        
        # Check score ranges (0-1)
        score_columns = ["popularity_score", "activity_score"]
        for col in score_columns:
            if col in df.columns:
                out_of_range = ((df[col] < 0) | (df[col] > 1)).sum()
                range_checks[col] = {
                    "check": "score_range_0_to_1",
                    "out_of_range_count": int(out_of_range),
                    "passed": out_of_range == 0
                }
        
        all_passed = all(check["passed"] for check in range_checks.values())
        
        return {
            "passed": all_passed,
            "range_checks": range_checks
        }
    
    def _check_github_uniqueness(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check GitHub data uniqueness."""
        uniqueness_checks = {}
        
        # Check technology name uniqueness
        if "technology_name" in df.columns:
            duplicate_tech = df["technology_name"].duplicated().sum()
            uniqueness_checks["technology_name"] = {
                "check": "unique",
                "duplicate_count": int(duplicate_tech),
                "passed": duplicate_tech == 0
            }
        
        # Check repository name uniqueness
        if "repository_name" in df.columns:
            duplicate_repo = df["repository_name"].duplicated().sum()
            uniqueness_checks["repository_name"] = {
                "check": "unique",
                "duplicate_count": int(duplicate_repo),
                "passed": duplicate_repo == 0
            }
        
        all_passed = all(check["passed"] for check in uniqueness_checks.values())
        
        return {
            "passed": all_passed,
            "uniqueness_checks": uniqueness_checks
        }
    
    def _check_pypi_uniqueness(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check PyPI data uniqueness."""
        uniqueness_checks = {}
        
        # Check technology name uniqueness
        if "technology_name" in df.columns:
            duplicate_tech = df["technology_name"].duplicated().sum()
            uniqueness_checks["technology_name"] = {
                "check": "unique",
                "duplicate_count": int(duplicate_tech),
                "passed": duplicate_tech == 0
            }
        
        # Check package name uniqueness
        if "package_name" in df.columns:
            duplicate_package = df["package_name"].duplicated().sum()
            uniqueness_checks["package_name"] = {
                "check": "unique",
                "duplicate_count": int(duplicate_package),
                "passed": duplicate_package == 0
            }
        
        all_passed = all(check["passed"] for check in uniqueness_checks.values())
        
        return {
            "passed": all_passed,
            "uniqueness_checks": uniqueness_checks
        }
    
    def _check_summary_uniqueness(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check summary data uniqueness."""
        uniqueness_checks = {}
        
        # Check technology name uniqueness
        if "technology_name" in df.columns:
            duplicate_tech = df["technology_name"].duplicated().sum()
            uniqueness_checks["technology_name"] = {
                "check": "unique",
                "duplicate_count": int(duplicate_tech),
                "passed": duplicate_tech == 0
            }
        
        all_passed = all(check["passed"] for check in uniqueness_checks.values())
        
        return {
            "passed": all_passed,
            "uniqueness_checks": uniqueness_checks
        }
    
    def _check_github_completeness(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check GitHub data completeness."""
        completeness_checks = {}
        
        # Check for null values in key columns
        key_columns = ["technology_name", "repository_name", "stars_count", "forks_count"]
        for col in key_columns:
            if col in df.columns:
                null_count = df[col].isnull().sum()
                completeness_checks[col] = {
                    "check": "no_null_values",
                    "null_count": int(null_count),
                    "completeness_rate": float(1 - (null_count / len(df))),
                    "passed": null_count == 0
                }
        
        all_passed = all(check["passed"] for check in completeness_checks.values())
        
        return {
            "passed": all_passed,
            "completeness_checks": completeness_checks
        }
    
    def _check_pypi_completeness(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check PyPI data completeness."""
        completeness_checks = {}
        
        # Check for null values in key columns
        key_columns = ["technology_name", "package_name", "total_downloads", "latest_version"]
        for col in key_columns:
            if col in df.columns:
                null_count = df[col].isnull().sum()
                completeness_checks[col] = {
                    "check": "no_null_values",
                    "null_count": int(null_count),
                    "completeness_rate": float(1 - (null_count / len(df))),
                    "passed": null_count == 0
                }
        
        all_passed = all(check["passed"] for check in completeness_checks.values())
        
        return {
            "passed": all_passed,
            "completeness_checks": completeness_checks
        }
    
    def get_validation_summary(self) -> Dict[str, Any]:
        """Get summary of all validation results."""
        summary = {
            "total_validations": len(self.validation_results),
            "passed_validations": sum(1 for result in self.validation_results.values() 
                                    if result.get("passed", False)),
            "failed_validations": sum(1 for result in self.validation_results.values() 
                                    if not result.get("passed", True)),
            "validation_details": self.validation_results,
            "timestamp": get_current_timestamp().isoformat()
        }
        
        return summary


