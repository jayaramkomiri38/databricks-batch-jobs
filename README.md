# Databricks Batch Jobs

This repository contains batch job implementations for Databricks using PySpark.

## Overview

Production-ready batch processing jobs that run on Databricks clusters. Includes utilities, configurations, and job definitions for processing large-scale data in batch mode.

## Directory Structure

```
databricks-batch-jobs/
├── jobs/                          # Batch job definitions
│   ├── etl_jobs/                 # ETL job implementations
│   │   ├── __init__.py
│   │   ├── customer_etl.py
│   │   └── product_etl.py
│   ├── aggregation_jobs/         # Data aggregation jobs
│   │   ├── __init__.py
│   │   └── sales_aggregation.py
│   └── export_jobs/              # Data export jobs
│       ├── __init__.py
│       └── data_export.py
├── src/
│   ├── config/                   # Configuration management
│   │   ├── __init__.py
│   │   ├── config.py
│   │   ├── dev.yaml
│   │   ├── staging.yaml
│   │   └── prod.yaml
│   ├── transformations/          # Data transformation logic
│   │   ├── __init__.py
│   │   ├── data_cleaner.py
│   │   └── validators.py
│   ├── utils/                    # Utility functions
│   │   ├── __init__.py
│   │   ├── spark_utils.py
│   │   └── file_utils.py
│   └── logging/                  # Logging setup
│       ├── __init__.py
│       └── logger.py
├── tests/                        # Unit and integration tests
│   ├── __init__.py
│   ├── test_transformations.py
│   └── test_utils.py
├── notebooks/                    # Databricks notebooks
│   ├── batch_etl_notebook.py
│   └── validation_notebook.py
├── requirements.txt              # Python dependencies
├── setup.py                      # Package setup
├── .gitignore
└── README.md                     # This file
```

## Features

- **Modular Job Structure**: Organized job definitions for easy maintenance
- **Configuration Management**: Environment-based configuration handling
- **Logging & Monitoring**: Comprehensive logging setup
- **Testing**: Unit tests for transformations and utilities
- **Databricks Integration**: Native support for Databricks clusters and workspaces

## Installation

```bash
pip install -r requirements.txt
```

## Usage

### Running a Batch Job

Jobs can be submitted to Databricks using the Jobs API:

```bash
databricks jobs run-now --job-id <job-id>
```

Or run locally:

```bash
python -m jobs.etl_jobs.customer_etl
```

## Configuration

Configuration files are in `src/config/`:
- `dev.yaml` - Development environment
- `staging.yaml` - Staging environment  
- `prod.yaml` - Production environment

Set environment variable:
```bash
export ENV=prod
```

## Contributing

1. Create a feature branch
2. Add tests for new functionality
3. Ensure all tests pass: `pytest`
4. Submit a pull request

## License

MIT