"""
GitHub API data collector for repository metrics.
"""
import time
from typing import Dict, List, Optional, Any
from datetime import datetime
import requests
from github import Github, GithubException
from config.settings import settings, get_github_repos
from src.utils.logger import logger, log_data_collection
from src.utils.helpers import (
    retry_api_call, get_current_timestamp, save_json_data,
    generate_filename, ensure_directory_exists
)


class GitHubCollector:
    """Collector for GitHub repository data."""
    
    def __init__(self):
        self.github = Github(settings.github_token) if settings.github_token else None
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'DataEngineeringTechCollector/1.0',
            'Accept': 'application/vnd.github.v3+json'
        })
        logger.info(f"GitHub token: {settings.github_token}") 
        if settings.github_token:
            self.session.headers.update({
                'Authorization': f'token {settings.github_token}'
            })
    
    def get_repository_data(self, repo_name: str) -> Optional[Dict[str, Any]]:
        """
        Fetch repository data from GitHub API.
        
        Args:
            repo_name: Repository name in format 'owner/repo'
            
        Returns:
            Repository data dictionary or None if failed
        """
        try:
            if self.github:
                # Use PyGithub for authenticated requests
                repo = self.github.get_repo(repo_name)
                return self._extract_repo_data(repo)
            else:
                # Use requests for unauthenticated requests
                return self._fetch_repo_data_unauth(repo_name)
                
        except GithubException as e:
            logger.error(f"GitHub API error for {repo_name}: {e}")
            return None
        except Exception as e:
            logger.error(f"Unexpected error fetching {repo_name}: {e}")
            return None
    
    def _extract_repo_data(self, repo) -> Dict[str, Any]:
        """Extract data from PyGithub repository object."""
        return {
            "repository_name": repo.full_name,
            "stars_count": repo.stargazers_count,
            "forks_count": repo.forks_count,
            "open_issues_count": repo.open_issues_count,
            "language": repo.language,
            "description": repo.description,
            "last_updated": repo.updated_at.isoformat(),
            "created_at": repo.created_at.isoformat(),
            "updated_at": repo.updated_at.isoformat(),
            "size": repo.size,
            "default_branch": repo.default_branch,
            "license": repo.license.name if repo.license else None,
            "topics": list(repo.get_topics()),
            "homepage": repo.homepage,
            "archived": repo.archived,
            "disabled": repo.disabled,
            "private": repo.private,
            "fork": repo.fork,
            "network_count": repo.network_count,
            "subscribers_count": repo.subscribers_count,
            "watchers_count": repo.watchers_count,
        }
    
    def _fetch_repo_data_unauth(self, repo_name: str) -> Optional[Dict[str, Any]]:
        """Fetch repository data using unauthenticated requests."""
        url = f"{settings.github_api_base_url}/repos/{repo_name}"
        
        try:
            response = retry_api_call(self.session.get, url)
            response.raise_for_status()
            data = response.json()
            
            return {
                "repository_name": data["full_name"],
                "stars_count": data["stargazers_count"],
                "forks_count": data["forks_count"],
                "open_issues_count": data["open_issues_count"],
                "language": data["language"],
                "description": data["description"],
                "last_updated": data["updated_at"],
                "created_at": data["created_at"],
                "updated_at": data["updated_at"],
                "size": data["size"],
                "default_branch": data["default_branch"],
                "license": data["license"]["name"] if data["license"] else None,
                "homepage": data["homepage"],
                "archived": data["archived"],
                "disabled": data["disabled"],
                "private": data["private"],
                "fork": data["fork"],
                "network_count": data["network_count"],
                "subscribers_count": data["subscribers_count"],
                "watchers_count": data["watchers_count"],
            }
            
        except requests.RequestException as e:
            logger.error(f"Request failed for {repo_name}: {e}")
            return None
    
    def collect_all_repositories(self) -> List[Dict[str, Any]]:
        """
        Collect data for all configured repositories.
        
        Returns:
            List of repository data dictionaries
        """
        repos = get_github_repos()
        collected_data = []
        
        logger.info(f"Starting GitHub data collection for {len(repos)} repositories")
        
        for technology, repo_name in repos.items():
            logger.info(f"Collecting data for {technology} ({repo_name})")
            
            repo_data = self.get_repository_data(repo_name)
            
            if repo_data:
                # Add technology name and collection timestamp
                repo_data["technology_name"] = technology
                repo_data["collected_at"] = get_current_timestamp().isoformat()
                
                collected_data.append(repo_data)
                
                log_data_collection(
                    logger, 
                    source="github", 
                    technology=technology, 
                    records=1
                )
                
                # Rate limiting - be respectful to GitHub API
                time.sleep(1 if settings.github_token else 2)
            else:
                logger.warning(f"Failed to collect data for {technology}")
        
        logger.info(f"GitHub collection completed. Collected {len(collected_data)} records")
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
        filename = generate_filename("github_data", "json")
        filepath = f"{output_dir}/{filename}"
        
        save_json_data(data, filepath)
        logger.info(f"GitHub data saved to {filepath}")
        
        return filepath

    def get_rate_limit_info(self) -> Dict[str, Any]:
        """Get current GitHub API rate limit information."""
        try:
            if self.github:
                rate_limit = self.github.get_rate_limit()
                logger.debug(f"GitHub rate limit info: {rate_limit}")
                
                # Extract all available rate limit information
                rate_info = {}
                
                # Core API rate limit
                if hasattr(rate_limit, 'core'):
                    rate_info["core"] = {
                        "limit": rate_limit.core.limit,
                        "used": rate_limit.core.remaining,  # Note: PyGithub doesn't expose 'used'
                        "remaining": rate_limit.core.remaining,
                        "reset": rate_limit.core.reset.isoformat(),
                    }
                
                # Search API rate limit
                if hasattr(rate_limit, 'search'):
                    rate_info["search"] = {
                        "limit": rate_limit.search.limit,
                        "used": rate_limit.search.limit - rate_limit.search.remaining,
                        "remaining": rate_limit.search.remaining,
                        "reset": rate_limit.search.reset.isoformat(),
                    }
                
                # GraphQL API rate limit
                if hasattr(rate_limit, 'graphql'):
                    rate_info["graphql"] = {
                        "limit": rate_limit.graphql.limit,
                        "used": rate_limit.graphql.limit - rate_limit.graphql.remaining,
                        "remaining": rate_limit.graphql.remaining,
                        "reset": rate_limit.graphql.reset.isoformat(),
                    }
                
                return rate_info
                
            else:  # Raw REST API
                headers = {}
                if self.token:
                    headers["Authorization"] = f"token {self.token}"

                response = self.session.get(f"{self.api_base_url}/rate_limit", headers=headers)
                logger.debug(f"GitHub response: {response}")

                response.raise_for_status()
                data = response.json()
                logger.info(f"GitHub rate limit info: {data}")
                
                # Return all resource categories with proper structure
                return {
                    category: {
                        "limit": res["limit"],
                        "used": res["used"],
                        "remaining": res["remaining"],
                        "reset": datetime.fromtimestamp(res["reset"]).isoformat()
                    }
                    for category, res in data["resources"].items()
                }

        except Exception as e:
            logger.error(f"Error fetching rate limit info: {e}")
            return {"error": str(e)}
    
    def should_pause_for_rate_limit(self, resource_type: str = "core", threshold: int = 100) -> bool:
        """
        Check if we should pause due to approaching rate limits.
        
        Args:
            resource_type: Type of resource to check (core, search, graphql, etc.)
            threshold: Minimum remaining requests before pausing
            
        Returns:
            True if we should pause, False otherwise
        """
        try:
            rate_info = self.get_rate_limit_info()
            
            if "error" in rate_info:
                logger.warning(f"Could not check rate limit: {rate_info['error']}")
                return False
            
            if resource_type in rate_info:
                remaining = rate_info[resource_type]["remaining"]
                if remaining <= threshold:
                    logger.warning(f"Rate limit for {resource_type} is low: {remaining} remaining")
                    return True
            
            return False
            
        except Exception as e:
            logger.error(f"Error checking rate limit: {e}")
            return False


def main():
    """Main function to run GitHub data collection."""
    collector = GitHubCollector()
    
    # Log rate limit info
    rate_limit = collector.get_rate_limit_info()
    logger.info(f"GitHub rate limit info: {rate_limit}")
    
    # Collect data
    data = collector.collect_all_repositories()
    
    # Save data
    if data:
        filepath = collector.save_collected_data(data)
        logger.info(f"Successfully collected and saved {len(data)} GitHub records to {filepath}")
    else:
        logger.error("No data collected from GitHub")


if __name__ == "__main__":
    main()


