"""
Tests for data collectors.
"""
import pytest
import pandas as pd
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime

from src.collectors.github_collector import GitHubCollector
from src.collectors.pypi_collector import PyPICollector


class TestGitHubCollector:
    """Test GitHub collector functionality."""
    
    def setup_method(self):
        """Setup test fixtures."""
        self.collector = GitHubCollector()
    
    def test_init(self):
        """Test collector initialization."""
        assert self.collector is not None
        assert hasattr(self.collector, 'github')
        assert hasattr(self.collector, 'session')
    
    @patch('src.collectors.github_collector.Github')
    def test_get_repository_data_with_token(self, mock_github):
        """Test repository data collection with GitHub token."""
        # Mock GitHub API response
        mock_repo = Mock()
        mock_repo.full_name = "apache/airflow"
        mock_repo.stargazers_count = 30000
        mock_repo.forks_count = 12000
        mock_repo.open_issues_count = 500
        mock_repo.language = "Python"
        mock_repo.description = "Apache Airflow"
        mock_repo.updated_at = datetime(2024, 1, 1)
        mock_repo.created_at = datetime(2015, 1, 1)
        mock_repo.size = 1000000
        mock_repo.default_branch = "main"
        mock_repo.license = Mock()
        mock_repo.license.name = "Apache License 2.0"
        mock_repo.homepage = "https://airflow.apache.org"
        mock_repo.archived = False
        mock_repo.disabled = False
        mock_repo.private = False
        mock_repo.fork = False
        mock_repo.network_count = 1000
        mock_repo.subscribers_count = 500
        mock_repo.watchers_count = 30000
        
        mock_github_instance = Mock()
        mock_github_instance.get_repo.return_value = mock_repo
        mock_github.return_value = mock_github_instance
        
        # Test with token
        with patch.dict('os.environ', {'GITHUB_TOKEN': 'test_token'}):
            collector = GitHubCollector()
            result = collector.get_repository_data("apache/airflow")
        
        assert result is not None
        assert result["repository_name"] == "apache/airflow"
        assert result["stars_count"] == 30000
        assert result["forks_count"] == 12000
        assert result["language"] == "Python"
    
    @patch('requests.Session.get')
    def test_get_repository_data_without_token(self, mock_get):
        """Test repository data collection without GitHub token."""
        # Mock API response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "full_name": "apache/airflow",
            "stargazers_count": 30000,
            "forks_count": 12000,
            "open_issues_count": 500,
            "language": "Python",
            "description": "Apache Airflow",
            "updated_at": "2024-01-01T00:00:00Z",
            "created_at": "2015-01-01T00:00:00Z",
            "size": 1000000,
            "default_branch": "main",
            "license": {"name": "Apache License 2.0"},
            "homepage": "https://airflow.apache.org",
            "archived": False,
            "disabled": False,
            "private": False,
            "fork": False,
            "network_count": 1000,
            "subscribers_count": 500,
            "watchers_count": 30000
        }
        mock_get.return_value = mock_response
        
        # Test without token
        with patch.dict('os.environ', {}, clear=True):
            collector = GitHubCollector()
            result = collector.get_repository_data("apache/airflow")
        
        assert result is not None
        assert result["repository_name"] == "apache/airflow"
        assert result["stars_count"] == 30000
    
    def test_collect_all_repositories(self):
        """Test collection of all repositories."""
        with patch.object(self.collector, 'get_repository_data') as mock_get_data:
            mock_get_data.return_value = {
                "repository_name": "test/repo",
                "stars_count": 1000,
                "forks_count": 500,
                "open_issues_count": 50,
                "language": "Python",
                "description": "Test repository",
                "last_updated": "2024-01-01T00:00:00Z",
                "created_at": "2020-01-01T00:00:00Z",
                "updated_at": "2024-01-01T00:00:00Z"
            }
            
            result = self.collector.collect_all_repositories()
            
            assert len(result) > 0
            assert all("technology_name" in record for record in result)
            assert all("collected_at" in record for record in result)


class TestPyPICollector:
    """Test PyPI collector functionality."""
    
    def setup_method(self):
        """Setup test fixtures."""
        self.collector = PyPICollector()
    
    def test_init(self):
        """Test collector initialization."""
        assert self.collector is not None
        assert hasattr(self.collector, 'session')
    
    @patch('requests.Session.get')
    def test_get_package_metadata(self, mock_get):
        """Test package metadata collection."""
        # Mock PyPI API response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "info": {
                "name": "pandas",
                "version": "2.1.4",
                "summary": "Powerful data structures for data analysis",
                "home_page": "https://pandas.pydata.org",
                "author": "The pandas development team",
                "license": "BSD-3-Clause",
                "requires_python": ">=3.9",
                "requires_dist": ["numpy>=1.24.3", "python-dateutil>=2.8.2"],
                "classifiers": [
                    "Development Status :: 5 - Production/Stable",
                    "Programming Language :: Python :: 3"
                ]
            },
            "releases": {
                "2.1.4": [{
                    "upload_time": "2024-01-01T00:00:00Z"
                }]
            }
        }
        mock_get.return_value = mock_response
        
        result = self.collector.get_package_metadata("pandas")
        
        assert result is not None
        assert result["package_name"] == "pandas"
        assert result["latest_version"] == "2.1.4"
        assert result["package_description"] == "Powerful data structures for data analysis"
        assert "numpy" in result["dependencies"]
    
    @patch('requests.Session.get')
    def test_get_package_downloads(self, mock_get):
        """Test package download statistics collection."""
        # Mock PyPI Stats API response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "data": [
                {"date": "2024-01-01", "downloads": 1000000},
                {"date": "2024-01-02", "downloads": 1100000},
                {"date": "2023-12-01", "downloads": 900000}
            ]
        }
        mock_get.return_value = mock_response
        
        result = self.collector.get_package_downloads("pandas")
        
        assert result is not None
        assert result["total_downloads"] == 3000000
        assert "daily_downloads" in result
    
    def test_collect_all_packages(self):
        """Test collection of all packages."""
        with patch.object(self.collector, 'get_package_data') as mock_get_data:
            mock_get_data.return_value = {
                "package_name": "test-package",
                "latest_version": "1.0.0",
                "total_downloads": 100000,
                "downloads_last_month": 10000,
                "downloads_last_week": 1000,
                "package_description": "Test package",
                "release_date": "2024-01-01T00:00:00Z",
                "python_versions": ">=3.8",
                "dependencies": ["requests"],
                "author": "Test Author",
                "license": "MIT"
            }
            
            result = self.collector.collect_all_packages()
            
            assert len(result) > 0
            assert all("technology_name" in record for record in result)
            assert all("collected_at" in record for record in result)
    
    def test_extract_package_metadata(self):
        """Test metadata extraction from PyPI response."""
        test_data = {
            "info": {
                "name": "test-package",
                "version": "1.0.0",
                "summary": "Test package description",
                "home_page": "https://test.com",
                "author": "Test Author",
                "license": "MIT",
                "requires_python": ">=3.8",
                "requires_dist": ["requests>=2.25.0"]
            },
            "releases": {
                "1.0.0": [{"upload_time": "2024-01-01T00:00:00Z"}]
            }
        }
        
        result = self.collector._extract_package_metadata(test_data)
        
        assert result["package_name"] == "test-package"
        assert result["latest_version"] == "1.0.0"
        assert result["package_description"] == "Test package description"
        assert result["dependencies"] == ["requests>=2.25.0"]
    
    def test_extract_download_stats(self):
        """Test download statistics extraction."""
        overall_data = {
            "data": [
                {"date": "2024-01-01", "downloads": 1000},
                {"date": "2024-01-02", "downloads": 2000},
                {"date": "2023-12-01", "downloads": 500}
            ]
        }
        monthly_data = {
            "data": [
                {"date": "2024-01", "downloads": 30000}
            ]
        }
        
        result = self.collector._extract_download_stats(overall_data, monthly_data)
        
        assert result["total_downloads"] == 3500
        assert "daily_downloads" in result
        assert "monthly_breakdown" in result


if __name__ == "__main__":
    pytest.main([__file__])


