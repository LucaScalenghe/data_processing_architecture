"""
PyPI API data collector for package metrics.
"""
import time
from typing import Dict, List, Optional, Any
from datetime import datetime, timedelta
import requests
from config.settings import settings, get_pypi_packages
from src.utils.logger import logger, log_data_collection
from src.utils.helpers import (
    retry_api_call, get_current_timestamp, save_json_data,
    generate_filename, ensure_directory_exists
)


class PyPICollector:
    """Collector for PyPI package data."""
    
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'DataEngineeringTechCollector/1.0',
            'Accept': 'application/json'
        })
    
    def get_package_data(self, package_name: str) -> Optional[Dict[str, Any]]:
        """
        Fetch package data from PyPI API.
        
        Args:
            package_name: Package name on PyPI
            
        Returns:
            Package data dictionary or None if failed
        """
        try:
            # Get basic package info
            package_info = self._fetch_package_info(package_name)
            if not package_info:
                return None
            
            # Get download statistics
            download_stats = self._fetch_download_stats(package_name)
            
            # Combine data
            combined_data = {**package_info}
            if download_stats:
                combined_data.update(download_stats)
            
            return combined_data
                
        except Exception as e:
            logger.error(f"Unexpected error fetching {package_name}: {e}")
            return None
    
    def _fetch_package_info(self, package_name: str) -> Optional[Dict[str, Any]]:
        """Fetch basic package information from PyPI."""
        url = f"{settings.pypi_api_base_url}/{package_name}/json"
        
        try:
            response = retry_api_call(self.session.get, url)
            response.raise_for_status()
            data = response.json()
            
            # Get latest version info
            latest_version = data.get('info', {}).get('version', '')
            latest_release = data.get('releases', {}).get(latest_version, [{}])[0] if latest_version else {}
            
            return {
                "package_name": data['info']['name'],
                "version": latest_version,
                "summary": data['info'].get('summary', ''),
                "description": data['info'].get('description', ''),
                "author": data['info'].get('author', ''),
                "author_email": data['info'].get('author_email', ''),
                "maintainer": data['info'].get('maintainer', ''),
                "maintainer_email": data['info'].get('maintainer_email', ''),
                "home_page": data['info'].get('home_page', ''),
                "project_url": data['info'].get('project_url', ''),
                "package_url": data['info'].get('package_url', ''),
                "release_url": data['info'].get('release_url', ''),
                "requires_python": data['info'].get('requires_python', ''),
                "license": data['info'].get('license', ''),
                "keywords": data['info'].get('keywords', []),
                "classifiers": data['info'].get('classifiers', []),
                "platform": data['info'].get('platform', []),
                "requires_dist": data['info'].get('requires_dist', []),
                "provides_extra": data['info'].get('provides_extra', []),
                "upload_time": latest_release.get('upload_time', ''),
                "upload_time_iso_8601": latest_release.get('upload_time_iso_8601', ''),
                "filename": latest_release.get('filename', ''),
                "size": latest_release.get('size', 0),
                "md5_digest": latest_release.get('md5_digest', ''),
                "sha256_digest": latest_release.get('sha256_digest', ''),
                "url": latest_release.get('url', ''),
                "total_versions": len(data.get('releases', {})),
                "total_releases": sum(len(releases) for releases in data.get('releases', {}).values()),
            }
            
        except requests.RequestException as e:
            logger.error(f"Request failed for {package_name}: {e}")
            return None
    
    def _fetch_download_stats(self, package_name: str) -> Optional[Dict[str, Any]]:
        """Fetch download statistics from PyPI Stats API."""
        try:
            # Get stats for last 30 days
            end_date = datetime.now()
            start_date = end_date - timedelta(days=30)
            
            url = f"{settings.pypi_stats_api_url}/packages/{package_name}/overall"
            params = {
                'start_date': start_date.strftime('%Y-%m-%d'),
                'end_date': end_date.strftime('%Y-%m-%d')
            }
            
            response = retry_api_call(self.session.get, url, params=params)
            response.raise_for_status()
            data = response.json()
            
            # Calculate totals
            total_downloads = sum(day.get('downloads', 0) for day in data.get('data', []))
            avg_daily_downloads = total_downloads / 30 if data.get('data') else 0
            
            return {
                "downloads_last_30_days": total_downloads,
                "avg_daily_downloads": round(avg_daily_downloads, 2),
                "download_stats_data": data.get('data', []),
            }
            
        except requests.RequestException as e:
            logger.warning(f"Could not fetch download stats for {package_name}: {e}")
            return None
    
    def collect_all_packages(self) -> List[Dict[str, Any]]:
        """
        Collect data for all configured packages.
        
        Returns:
            List of package data dictionaries
        """
        packages = get_pypi_packages()
        collected_data = []
        
        logger.info(f"Starting PyPI data collection for {len(packages)} packages")
        
        for technology, package_name in packages.items():
            logger.info(f"Collecting data for {technology} ({package_name})")
            
            package_data = self.get_package_data(package_name)
            
            if package_data:
                # Add technology name and collection timestamp
                package_data["technology_name"] = technology
                package_data["collected_at"] = get_current_timestamp().isoformat()
                
                collected_data.append(package_data)
                
                log_data_collection(
                    logger, 
                    source="pypi", 
                    technology=technology, 
                    records=1
                )
                
                # Rate limiting - be respectful to PyPI API
                time.sleep(1)
            else:
                logger.warning(f"Failed to collect data for {technology}")
        
        logger.info(f"PyPI collection completed. Collected {len(collected_data)} records")
        return collected_data
    
    def save_collected_data(self, data: List[Dict[str, Any]], 
                          output_dir: str = None) -> str:
        """
        Save collected data to file.
        
        Args:
            data: Collected data
            output_dir: Output directory (defaults to settings)
            
        Returns:
            Path to saved file
        """
        if output_dir is None:
            output_dir = settings.raw_data_dir
        
        ensure_directory_exists(output_dir)
        filename = generate_filename("pypi_data", "json")
        filepath = f"{output_dir}/{filename}"
        
        save_json_data(data, filepath)
        logger.info(f"PyPI data saved to {filepath}")
        
        return filepath
    
    def get_package_versions(self, package_name: str) -> List[str]:
        """Get all available versions for a package."""
        url = f"{settings.pypi_api_base_url}/{package_name}/json"
        
        try:
            response = retry_api_call(self.session.get, url)
            response.raise_for_status()
            data = response.json()
            
            return list(data.get('releases', {}).keys())
            
        except requests.RequestException as e:
            logger.error(f"Request failed for {package_name}: {e}")
            return []
    
    def get_package_dependencies(self, package_name: str, version: str = None) -> List[str]:
        """Get package dependencies for a specific version."""
        url = f"{settings.pypi_api_base_url}/{package_name}/json"
        
        try:
            response = retry_api_call(self.session.get, url)
            response.raise_for_status()
            data = response.json()
            
            if version:
                releases = data.get('releases', {}).get(version, [])
            else:
                # Get latest version
                latest_version = data.get('info', {}).get('version', '')
                releases = data.get('releases', {}).get(latest_version, [])
            
            if releases:
                # Parse requires_dist from the release info
                requires_dist = releases[0].get('requires_dist', [])
                return requires_dist
            
            return []
            
        except requests.RequestException as e:
            logger.error(f"Request failed for {package_name}: {e}")
            return []

    def get_api_status(self) -> Dict[str, Any]:
        """
        Check the status and health of PyPI API endpoints.
        
        Returns:
            Dictionary containing API status information
        """
        status_info = {
            "timestamp": get_current_timestamp().isoformat(),
            "api_base_url": settings.pypi_api_base_url,
            "stats_api_url": settings.pypi_stats_api_url,
            "endpoints": {},
            "overall_status": "unknown"
        }
        
        # Test main PyPI API
        try:
            # Test with a well-known package
            test_package = "requests"
            url = f"{settings.pypi_api_base_url}/{test_package}/json"
            
            start_time = time.time()
            response = retry_api_call(self.session.get, url)
            response_time = time.time() - start_time
            
            status_info["endpoints"]["main_api"] = {
                "status": "healthy" if response.status_code == 200 else "degraded",
                "status_code": response.status_code,
                "response_time": round(response_time, 3),
                "test_package": test_package
            }
            
        except Exception as e:
            status_info["endpoints"]["main_api"] = {
                "status": "unhealthy",
                "error": str(e),
                "test_package": test_package
            }
        
        # Test PyPI Stats API
        try:
            end_date = datetime.now()
            start_date = end_date - timedelta(days=1)
            
            url = f"{settings.pypi_stats_api_url}/packages/{test_package}/overall"
            params = {
                'start_date': start_date.strftime('%Y-%m-%d'),
                'end_date': end_date.strftime('%Y-%m-%d')
            }
            
            start_time = time.time()
            response = retry_api_call(self.session.get, url, params=params)
            response_time = time.time() - start_time
            
            status_info["endpoints"]["stats_api"] = {
                "status": "healthy" if response.status_code == 200 else "degraded",
                "status_code": response.status_code,
                "response_time": round(response_time, 3),
                "test_package": test_package
            }
            
        except Exception as e:
            status_info["endpoints"]["stats_api"] = {
                "status": "unhealthy",
                "error": str(e),
                "test_package": test_package
            }
        
        # Determine overall status
        endpoint_statuses = [endpoint.get("status") for endpoint in status_info["endpoints"].values()]
        
        if all(status == "healthy" for status in endpoint_statuses):
            status_info["overall_status"] = "healthy"
        elif any(status == "unhealthy" for status in endpoint_statuses):
            status_info["overall_status"] = "unhealthy"
        elif any(status == "degraded" for status in endpoint_statuses):
            status_info["overall_status"] = "degraded"
        
        logger.info(f"PyPI API status check completed: {status_info['overall_status']}")
        return status_info


def main():
    """Main function to run PyPI data collection."""
    collector = PyPICollector()
    
    # Collect data
    data = collector.collect_all_packages()
    
    # Save data
    if data:
        filepath = collector.save_collected_data(data)
        logger.info(f"Successfully collected and saved {len(data)} PyPI records to {filepath}")
    else:
        logger.error("No data collected from PyPI")


if __name__ == "__main__":
    main()
