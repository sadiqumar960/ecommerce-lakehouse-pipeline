# System Architecture

## 1. Overview

The Real-Time E-Commerce Data Lakehouse & Analytics Pipeline is a local-first data engineering solution that simulates e-commerce transactions, streams correlated order and payment events through Apache Kafka, processes them using Apache Spark Structured Streaming, and stores the resulting datasets in a Bronze, Silver and Gold lakehouse architecture.

The project also includes Apache Airflow for advanced data-quality validation of the V3 recovery dataset.

The architecture demonstrates event-driven ingestion, stream processing, data standardisation, deduplication, analytical aggregation, checkpointing, recovery processing and data-quality controls.

## 2. High-Level Architecture

```mermaid
flowchart TD
    A["Python Event Generator"] --> B["Kafka Producer"]
    B --> C["Apache Kafka - KRaft"]

    C --> D["Orders Topic"]
    C --> E["Payments Topic"]

    D --> F["Spark Structured Streaming"]
    E --> F

    F --> G["Bronze - Raw Events"]
    F --> H["Silver - Cleansed Orders"]
    F --> I["Silver - Cleansed Payments"]

    I --> J["Gold - One-Minute Payment Metrics"]

    G --> K["Parquet Lakehouse"]
    H --> K
    I --> K
    J --> K

    K --> L["Airflow Data Quality DAG"]
    L --> M["Validation Report"]
```

Airflow validates an existing V3 recovery dataset. The current DAG does not launch or schedule the Kafka and Spark streaming jobs.

## 3. Technology Stack

| Component | Technology | Responsibility |
|---|---|---|
| Event generation | Python | Generates simulated e-commerce transactions |
| Event publishing | Confluent Kafka Python client | Publishes correlated events |
| Message broker | Apache Kafka 3.9.1 | Event transport and buffering |
| Stream processing | Apache Spark 3.5.3 | Streaming transformations |
| Storage | Apache Parquet | Columnar dataset storage |
| Validation | Apache Airflow 3.4.0 | Runs data-quality checks |
| Metadata database | PostgreSQL 16 | Airflow metadata storage |
| Containerisation | Docker Compose | Defines local services |

## 4. Event Generation and Ingestion

The Python producer generates correlated order and payment events. Each pair shares an order identifier and customer context, allowing downstream processing to associate the records.

The simulated data includes product and customer identifiers, quantities, monetary values, payment methods, payment outcomes, sales channels and UTC timestamps.

The generator uses five product categories and a simulated payment success probability of 92%.

The producer publishes events to two Kafka topics:

- `ecommerce.orders.v1`
- `ecommerce.payments.v1`

Events are keyed by `order_id`. The producer supports configurable duplicate-event simulation and uses Kafka producer acknowledgements and retries.

Kafka runs in single-node KRaft mode in the local Docker environment.

## 5. Stream Processing and Lakehouse Layers

Apache Spark Structured Streaming consumes the Kafka topics using explicit JSON schemas.

### 5.1 Bronze Layer

The Bronze layer preserves raw Kafka records and ingestion metadata, including:

- Topic, partition and offset.
- Kafka message key and timestamp.
- Original event payload.
- Ingestion timestamp.

Records are written as Parquet using append-mode streaming writes and checkpoint locations.

### 5.2 Silver Layer

The Silver layer contains structured order and payment datasets.

Order processing includes JSON parsing, required-field validation, positive-quantity checks, non-negative monetary checks, event-time watermarking, event-ID deduplication, status normalisation and decimal conversion.

Payment processing includes JSON parsing, required-field validation, non-negative payment checks, event-time watermarking, event-ID deduplication, status normalisation and decimal conversion.

The streaming implementations use a two-minute event-time watermark.

### 5.3 Gold Layer

The Gold layer aggregates payment activity over one-minute event-time windows, grouped by payment status.

The output includes payment counts, total payment amounts, payment status and window information.

This dataset provides a business-oriented foundation for reporting and analytics.

## 6. Storage and Recovery Design

The primary streaming implementation writes to:

`/app/data/lakehouse`

Its checkpoint root is:

`/app/data/checkpoints/v2`

The separate V3 implementation writes to:

`/app/data/recovery/v3`

Its checkpoint root is:

`/app/data/checkpoints/v3`

The primary implementation starts Kafka consumption from the latest available offsets. V3 starts from the earliest available offsets.

Separate output and checkpoint paths isolate the execution state of the two implementations. The V3 output is the dataset referenced by the Airflow quality DAG.

The V3 implementation is documented as a separate recovery/replay processing path, not as an independently orchestrated production pipeline.

## 7. Data Quality and Airflow

The Airflow DAG `lakehouse_data_quality` validates the V3 recovery dataset.

Implemented checks include:

- Dataset availability, Parquet schemas and record counts.
- Null values and duplicate Kafka records.
- Duplicate order, payment and Gold aggregation identifiers.
- Required order and payment fields.
- Order quantity and monetary business rules.
- Payment status and payment method rules.
- Order-to-payment referential integrity.
- Customer consistency between related records.
- Bronze JSON validity and event-type consistency.
- Gold aggregation and time-window rules.

The DAG collects validation failures and raises an exception if checks fail. Its success condition prints:

`ALL ADVANCED DATA QUALITY CHECKS PASSED!`

This describes the code's success condition, not a verified result for the current datasets.

The DAG is manually triggered (`schedule=None`). It does not currently demonstrate automatic orchestration of the Kafka and Spark streaming jobs.

## 8. Lakehouse Verification Utility

`src/verify_lakehouse.py` uses Spark to inspect the primary lakehouse output. It checks expected Bronze, Silver and Gold paths, displays record counts and schemas, and samples records.

Its default path is `/app/data/lakehouse`, distinct from the V3 recovery path used by Airflow.

## 9. Container Architecture

The main Docker Compose configuration defines a single-node Kafka KRaft service and a Spark container with a local master and worker. It also defines persistent Kafka storage, project volume mounts and Kafka health checking.

The separate Airflow Compose configuration defines the Airflow API server, scheduler, DAG processor, initialisation service and PostgreSQL metadata database. Airflow uses LocalExecutor.

These are separate Compose projects and their services must be started and verified independently.

## 10. Current Scope and Limitations

The verified project scope is a local development implementation.

- Kafka is configured as a single-node broker, not a multi-broker cluster.
- Spark runs in a local container environment.
- Airflow quality validation is manually triggered.
- The Airflow DAG validates an existing V3 dataset rather than orchestrating streaming jobs.
- Parquet is used for storage; a transactional table format such as Apache Iceberg or Delta Lake is not currently demonstrated.
- AWS deployment and cloud infrastructure are outside the current implementation scope.
- Runtime services were stopped during this documentation review. A fresh end-to-end execution remains to be verified.

## 11. Future Enhancements

Potential improvements include:

- AWS deployment and cloud object storage.
- Automated orchestration of ingestion and processing.
- Unit and integration test coverage.
- Monitoring, alerting and operational dashboards.
- A transactional lakehouse table format.
- Expanded analytical models and business reporting.