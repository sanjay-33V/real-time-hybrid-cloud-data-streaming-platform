# Real-Time Hybrid Cloud Data Streaming Platform

An advanced, local-first Data Engineering platform designed to ingest,
process, validate, store and analyze transaction data through a
streaming-oriented architecture.

The platform combines event streaming, data lake processing,
orchestration, data quality, analytics and cloud-native infrastructure
using open-source technologies.

## Engineering Focus

| Engineering Area | Focus |
|---|---:|
| Data Engineering | 70% |
| Cloud Engineering | 30% |

## Architecture

```mermaid
flowchart TD
    A[Transaction Generator] --> B[Apache Kafka]
    B --> C[Python Kafka Consumer]
    C --> D[Bronze Layer - Raw Data]
    D --> E[Silver Layer - Cleaned and Validated Data]
    E --> F[Gold Layer - Analytics Ready Data]
    F --> G[PostgreSQL Data Warehouse]
    G --> H[Power BI Analytics]

    I[Apache Airflow] -. Orchestration .-> C
    I -. Orchestration .-> E
    I -. Orchestration .-> F

    J[Data Quality and Schema Validation] -.-> E
    K[Data Lineage Tracking] -.-> D
    K -.-> E
    K -.-> F

    L[Prometheus and Grafana] -. Monitoring .-> B
    M[Docker and Local Infrastructure] -. Runtime .-> B
    M -. Runtime .-> I
```

The architecture represents the platform's intended end-to-end data flow.
Individual integrations and services are documented in their respective
project modules.

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python |
| Event Streaming | Apache Kafka 4.1.1 |
| Workflow Orchestration | Apache Airflow 3.1.7 |
| Data Processing | Python, Pandas, Apache Spark |
| Data Lake | Bronze, Silver and Gold layers |
| Storage Formats | Parquet |
| Data Warehouse | PostgreSQL |
| Data Validation | PyYAML, Pydantic, custom validation |
| Containerization | Docker, Docker Compose |
| Monitoring | Prometheus, Grafana, Loki, Grafana Alloy |
| CI | GitHub Actions |
| Analytics | Power BI |
| Testing | Pytest, Ruff |

## Data Engineering Pipeline

### 1. Data Generation

- Generate transaction events using Python.
- Produce structured transaction records.
- Stream events into Apache Kafka.

### 2. Kafka Ingestion

- Use Kafka as the event streaming layer.
- Separate producers and consumers.
- Support internal Docker networking and external local access.
- Use persistent Kafka storage.

### 3. Bronze Layer

- Capture raw transaction events.
- Preserve incoming records for downstream processing.
- Store raw data in the data lake.

### 4. Silver Layer

- Validate incoming transaction records.
- Clean and transform data.
- Apply schema and data quality checks.
- Prepare standardized datasets.

### 5. Gold Layer

- Generate analytics-ready datasets.
- Apply aggregation and business transformations.
- Prepare data for warehouse and reporting workflows.

### 6. Data Quality and Governance

- Transaction validation.
- Schema registry.
- Data quality checks.
- Data lineage tracking.

### 7. Analytics and Warehouse

- Organize processed data for analytical consumption.
- Integrate with PostgreSQL and Power BI where configured.

## Workflow Orchestration

Apache Airflow is used to manage data pipeline workflows.

The project includes an Airflow DAG under:

```text
orchestration/dags/transaction_pipeline.py
```

Airflow runs through Docker Compose using standalone mode.

Local Airflow UI:

```text
http://localhost:8080
```

## Project Structure

```text
real-time-hybrid-cloud-data-streaming-platform/
│
├── config/
│   ├── app_config.yaml
│   ├── generator_config.yaml
│   └── logging_config.yaml
│
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── docs/
│   └── monitoring/
│       ├── README.md
│       ├── architecture.mmd
│       └── screenshots/
│
├── infrastructure/
│   └── monitoring/
│
├── orchestration/
│   └── dags/
│       └── transaction_pipeline.py
│
├── src/
│   ├── analytics/
│   ├── consumers/
│   ├── lineage/
│   ├── producers/
│   ├── processors/
│   ├── spark/
│   ├── storage/
│   ├── transformations/
│   ├── validation/
│   └── healthcheck.py
│
├── tests/
│   ├── integration/
│   └── unit/
│
├── Dockerfile
├── Dockerfile.airflow
├── docker-compose.yml
├── docker-compose.airflow.yml
├── requirements.txt
└── README.md
```

## Local Development Environment

### Prerequisites

- Ubuntu / WSL2 or Linux
- Python 3.12+
- Docker Engine or Docker Desktop with WSL integration
- Docker Compose
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/sanjay-33V/real-time-hybrid-cloud-data-streaming-platform.git

cd real-time-hybrid-cloud-data-streaming-platform
```

### 2. Create a Virtual Environment

```bash
python3 -m venv .venv

source .venv/bin/activate

python -m pip install --upgrade pip

pip install -r requirements.txt
```

### 3. Validate Project Configuration

```bash
python -m src.healthcheck
```

### 4. Start Kafka

```bash
docker compose up -d kafka
```

Check Kafka health:

```bash
docker compose ps
```

Inspect Kafka logs:

```bash
docker compose logs -f kafka
```

### 5. Start Airflow

```bash
docker compose -f docker-compose.airflow.yml up -d --build
```

Open the Airflow interface:

```text
http://localhost:8080
```

Airflow uses local persistent state and project-mounted DAGs.

### 6. Run Automated Tests

```bash
python -m pytest -v
```

### 7. Run Lint Checks

```bash
ruff check src tests
```

**Note:** The commands above start the infrastructure and run
the available validation checks. Follow the individual module
documentation and configuration for the complete pipeline execution.

## Monitoring and Observability

The project includes a local monitoring and logging implementation.

Monitoring technologies include:

- **Prometheus:** Metrics collection.
- **Grafana:** Dashboards and alerting.
- **Loki:** Centralized log aggregation.
- **Grafana Alloy:** Log collection.
- **Blackbox Exporter:** Endpoint probing.
- **Alertmanager:** Alert routing where configured.

### Monitoring Screenshots

![Grafana Monitoring Overview](docs/monitoring/screenshots/grafana-monitoring-collage.png)

### Monitoring Documentation

- [Monitoring and Observability Guide](docs/monitoring/README.md)
- [Monitoring Architecture Diagram](docs/monitoring/architecture.mmd)

The monitoring stack is designed to run locally with open-source
components, avoiding mandatory paid cloud monitoring services.

## Continuous Integration

GitHub Actions provides automated validation on pushes and pull
requests targeting the `main` branch.

The CI workflow performs:

1. Repository checkout.
2. Python 3.12 setup.
3. Dependency installation.
4. Pytest execution.
5. Ruff lint checks.

Workflow definition:

```text
.github/workflows/ci.yml
```

## Local Resource Configuration

Docker Compose resource limits are configured to support local development.

| Service | Memory Limit | CPU Limit |
|---|---:|---:|
| Foundation Check | 512 MB | 1 CPU |
| Kafka | 1 GB | 1.5 CPUs |
| Airflow | 2 GB | 2 CPUs |

These are container limits, not estimates of total host resource usage.

## Project Goals

- Build practical real-time Data Engineering skills.
- Demonstrate event-driven data ingestion.
- Implement multi-layer data lake architecture.
- Develop reliable data validation and transformation workflows.
- Orchestrate pipelines with Apache Airflow.
- Integrate analytics and warehouse technologies.
- Demonstrate monitoring, containerization and CI practices.
- Keep development reproducible and cost-conscious.

## Future Enhancements

- Expand automated end-to-end pipeline testing.
- Improve streaming processing and recovery handling.
- Strengthen data quality reporting.
- Extend warehouse analytics and dashboard integration.
- Add cloud deployment adapters while retaining local development.

## License

This project is licensed under the MIT License.
See [LICENSE](LICENSE).
