# Real-Time Hybrid Cloud Data Streaming Platform

## Overview

An advanced Data Engineering platform designed to ingest,
process, validate, store and analyze real-time streaming data
using an open-source technology stack.

The project follows a hybrid-cloud architecture with a
local-first development environment.

## Engineering Focus

- 70% Data Engineering
- 30% Cloud Engineering

## Architecture

Data Sources
    |
Apache Kafka
    |
Python Stream Processing
    |
Bronze -> Silver -> Gold
    |
PostgreSQL Data Warehouse
    |
Power BI Analytics

Hybrid Cloud Integration provides the cloud connectivity layer.

## Technology Stack

- Python
- Apache Kafka
- PostgreSQL
- Apache Airflow
- Parquet
- Docker
- Prometheus
- Grafana
- GitHub Actions
- Power BI

## Data Architecture

- Bronze: Raw streaming data
- Silver: Cleaned and validated data
- Gold: Analytics-ready data

## Development Environment

- Ubuntu / WSL2
- Python virtual environment
- Docker
- Git and GitHub

## Project Phases

1. Project Foundation
2. Real-Time Data Generation
3. Kafka Data Ingestion
4. Stream Processing
5. Data Lake Architecture
6. Data Quality
7. PostgreSQL Warehouse
8. Airflow Orchestration
9. Hybrid Cloud Integration
10. Containerization and Deployment
11. Monitoring and CI/CD
12. Testing and Documentation

## Execution

Activate the environment:

    source .venv/bin/activate

Run the health check:

    python -m src.healthcheck

Run automated tests:

    pytest -v

## License

MIT License
