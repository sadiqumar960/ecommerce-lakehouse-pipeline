
# Real-Time E-Commerce Data Lakehouse & Analytics Pipeline

A local-first data engineering project that simulates an e-commerce event ecosystem and processes real-time order and payment events using Apache Kafka, Apache Spark Structured Streaming, and a multi-layer data lakehouse architecture.

The project demonstrates event-driven data ingestion, stream processing, data quality validation, and analytical data preparation using modern data engineering technologies.

## Architecture Overview

![Animated E-Commerce Data Pipeline](docs/diagrams/ecommerce_pipeline_workflow.gif)

The pipeline follows an event-driven architecture:

1. **Event Generation:** Python generates correlated e-commerce order and payment events.
2. **Event Streaming:** Kafka receives and distributes events through dedicated order and payment topics.
3. **Stream Processing:** Spark Structured Streaming consumes, parses, validates, and transforms incoming events.
4. **Lakehouse Storage:** Processed data is organised into Bronze, Silver, and Gold layers using Parquet.
5. **Data Quality:** Apache Airflow provides a manually triggered data quality validation workflow for the recovery dataset.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Event generation and producer implementation |
| Apache Kafka 3.9.1 | Event streaming and message distribution |
| Apache Spark 3.5.3 | Structured streaming and data transformation |
| Apache Airflow 3.4.0 | Data quality workflow management |
| PyArrow | Parquet dataset inspection and validation |
| Docker Compose | Local containerised infrastructure |
| Parquet | Columnar lakehouse storage |

## Data Architecture

### Bronze Layer — Raw Ingestion

- Preserves raw Kafka event payloads.
- Retains source topic, partition, offset, key, and ingestion metadata.
- Provides traceability back to the original messages.

### Silver Layer — Cleansed and Validated Data

- Parses order and payment event payloads.
- Applies schema and business-rule validation.
- Handles event-time processing and watermarking.
- Removes duplicate events using event identifiers.
- Standardises selected fields and data types.

### Gold Layer — Analytical Data

- Produces one-minute payment metrics.
- Aggregates payment counts and transaction amounts.
- Groups metrics by payment status.
- Stores analytical output in Parquet format.

## Data Quality Validation

The project includes an Apache Airflow DAG named `lakehouse_data_quality`.

It performs advanced validation checks across:

- Bronze event structure and source metadata.
- Silver order and payment records.
- Duplicate records and identifiers.
- Required fields and null values.
- Order and payment business rules.
- Referential integrity between orders and payments.
- Gold aggregation keys and payment metrics.

The DAG is manually triggered and validates the V3 recovery dataset. It does not currently orchestrate the launch of Kafka or Spark streaming jobs.

## Project Structure

```text
ecommerce-lakehouse-pipeline/
├── airflow/
│   └── docker-compose.yml
├── dags/
│   ├── first_airflow_dag.py
│   └── lakehouse_data_quality_dag.py
├── docker/
│   └── docker-compose.yml
├── docs/
│   ├── architecture.md
│   ├── pipeline-workflow.md
│   └── diagrams/
│       ├── ecommerce_pipeline_workflow.gif
│       └── ecommerce_pipeline_workflow_optimized.gif
├── scripts/
│   ├── create_workflow_gif.py
│   └── optimize_workflow_gif.py
├── src/
│   ├── __init__.py
│   ├── producer/
│   │   ├── __init__.py
│   │   ├── events.py
│   │   └── kafka_producer.py
│   ├── streaming/
│   │   ├── ecommerce_stream.py
│   │   └── ecommerce_stream_v3.py
│   └── verify_lakehouse.py
├── .env.example
├── .gitignore
└── requirements.txt
```

## Getting Started

### Prerequisites

- Docker and Docker Compose
- Python 3.10 or later
- Git
- WSL 2 or a compatible Linux environment

### 1. Clone the repository

```bash
git clone https://github.com/sadiqumar960/ecommerce-lakehouse-pipeline.git
cd ecommerce-lakehouse-pipeline
```

### 2. Configure the Python environment

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Configure environment variables

Review `.env.example` and configure the Kafka producer environment variables as required.

### 4. Start the Kafka and Spark infrastructure

```bash
docker compose -f docker/docker-compose.yml up -d
```

### 5. Generate and publish sample events

```bash
PYTHONPATH=. python src/producer/kafka_producer.py --count 20 --interval 0.1
```

The producer publishes correlated order and payment event pairs to their respective Kafka topics.

> Note: The Spark streaming jobs and Airflow validation environment are separate execution components. Refer to the technical documentation for their configuration and execution details.

## Technical Documentation

- [System Architecture](docs/architecture.md)
- [Pipeline Workflow](docs/pipeline-workflow.md)

## Current Project Status

The core producer, Kafka infrastructure, Spark Structured Streaming transformations, lakehouse storage logic, and Airflow data quality validation DAG have been implemented.

The project has been exercised locally, with generated Parquet datasets retained in local runtime directories. Runtime containers were not running during the latest documentation review.

AWS deployment and cloud infrastructure automation are planned as a future extension.

## Future Enhancements

- AWS-based lakehouse deployment.
- Cloud storage integration.
- Automated pipeline orchestration.
- Expanded analytical datasets and reporting.
- Automated integration and end-to-end testing.

## Author

**Sadiq Umar**

Data Science | Data Engineering | Analytics
