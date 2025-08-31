# Data Engineering Technologies Data Pipeline

A comprehensive data pipeline to collect and prepare data about data engineering technologies for downstream analytics teams.

## Overview

This project collects data on 10 key data engineering technologies from multiple sources:
- **GitHub API**: Repository metrics (stars, forks, issues, etc.)
- **PyPI API**: Python package download statistics

### Technologies Tracked
1. Apache Airflow
2. dbt
3. Apache Spark
4. Pandas
5. SQLAlchemy
6. Great Expectations
7. Prefect
8. Apache Kafka
9. Snowflake-connector-python
10. DuckDB

## Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Data Sources  │    │  Data Pipeline  │    │   Data Storage  │
│                 │    │                 │    │                 │
│ • GitHub API    │───▶│ • Collection    │───▶│ • Snowflake     │
│ • PyPI API      │    │ • Processing    │    │ • Analytics     │
│                 │    │ • Validation    │    │ • Reporting     │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## Project Structure

```
data_processing_architecture/
├── README.md
├── requirements.txt
├── config/
│   ├── __init__.py
│   ├── settings.py
│   └── snowflake_config.py
├── src/
│   ├── __init__.py
│   ├── collectors/
│   │   ├── __init__.py
│   │   ├── github_collector.py
│   │   └── pypi_collector.py
│   ├── processors/
│   │   ├── __init__.py
│   │   ├── data_processor.py
│   │   └── data_validator.py
│   ├── storage/
│   │   ├── __init__.py
│   │   └── snowflake_client.py
│   └── utils/
│       ├── __init__.py
│       ├── logger.py
│       └── helpers.py
├── dags/
│   ├── __init__.py
│   └── data_collection_dag.py
├── data/
│   ├── raw/
│   ├── processed/
│   └── schemas/
├── tests/
│   ├── __init__.py
│   ├── test_collectors.py
│   ├── test_processors.py
│   └── test_storage.py
└── scripts/
    ├── setup_snowflake.py
    └── run_pipeline.py
```

## Setup Instructions

### 1. Prerequisites
- Python 3.8+
- Snowflake trial account
- GitHub API token (optional, for higher rate limits)
- Apache Airflow (for orchestration)

### 2. Installation
```bash
# Clone the repository
git clone <repository-url>
cd data_processing_architecture

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 3. Configuration
1. Copy `config/settings.py.example` to `config/settings.py`
2. Update the configuration with your API keys and Snowflake credentials
3. Run the Snowflake setup script:
```bash
python scripts/setup_snowflake.py
```

### 4. Running the Pipeline
```bash
# Run the complete pipeline
python scripts/run_pipeline.py

# Or run individual components
python -m src.collectors.github_collector
python -m src.collectors.pypi_collector
```

## Data Schema

### GitHub Data
- Repository name
- Stars count
- Forks count
- Open issues count
- Last updated date
- Language
- Description

### PyPI Data
- Package name
- Total downloads
- Downloads by version
- Last release date
- Package description
- Dependencies

## Monitoring and Logging

The pipeline includes comprehensive logging and monitoring:
- Structured logging with different levels
- Data quality metrics
- Pipeline execution status
- Error handling and retry mechanisms

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## License

MIT License - see LICENSE file for details.


