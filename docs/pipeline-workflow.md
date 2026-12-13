code docs/pipeline-workflow.md
# E-Commerce Pipeline Workflow

## 1. Workflow Overview

The Real-Time E-Commerce Data Lakehouse & Analytics Pipeline implements an event-driven data processing workflow using Python, Apache Kafka, Apache Spark Structured Streaming, Apache Parquet and Apache Airflow.

The workflow simulates e-commerce orders and associated payment events, streams them through Kafka, processes the incoming records into structured lakehouse layers and applies data-quality validation to the V3 recovery dataset.

The pipeline is designed to demonstrate real-time ingestion, distributed stream processing, data transformation, event deduplication, analytical aggregation and data-quality controls.

## 2. End-to-End Data Flow

```mermaid
flowchart TD
    A["Generate E-Commerce Transactions"]
    B["Create Correlated Order and Payment Events"]
    C["Publish Events to Kafka"]
    D["Orders Topic"]
    E["Payments Topic"]
    F["Spark Structured Streaming"]

    G["Bronze Layer - Raw Kafka Events"]
    H["Silver Layer - Orders"]
    I["Silver Layer - Payments"]
    J["Gold Layer - Payment Metrics"]

    K["Parquet Lakehouse"]
    L["Airflow Data Quality Validation"]
    M["Validation Report"]

    A --> B
    B --> C
    C --> D
    C --> E

    D --> F
    E --> F

    F --> G
    F --> H
    F --> I

    I --> J

    G --> K
    H --> K
    I --> K
    J --> K

    K --> L
    L --> M
```

## 3. Stage One: Event Generation

The Python event generator creates simulated e-commerce transactions.

Each transaction generates a correlated order event and payment event. Both events share relevant identifiers, including the order ID and customer ID, allowing downstream processing to associate the records.

Generated event attributes include:

- Event and transaction identifiers.
- Customer and product identifiers.
- Product categories.
- Order quantities and monetary values.
- Payment methods and outcomes.
- Sales channels.
- UTC event timestamps.

The generator simulates successful and failed payment outcomes and supports configurable duplicate-event generation.

## 4. Stage Two: Kafka Ingestion

The Kafka producer publishes the generated events to two dedicated Kafka topics:

| Kafka Topic | Description |
|---|---|
| `ecommerce.orders.v1` | Order creation events |
| `ecommerce.payments.v1` | Payment settlement and failure events |

Events are keyed by `order_id` to maintain transaction-level correlation.

The producer uses delivery callbacks, acknowledgements, retries and message flushing to support reliable event publishing.

Apache Kafka runs in KRaft mode within the local Docker environment.

## 5. Stage Three: Spark Structured Streaming

Apache Spark Structured Streaming consumes records from both Kafka topics.

The streaming application uses explicit JSON schemas to interpret the incoming messages and executes separate processing queries for the Bronze, Silver Orders, Silver Payments and Gold Payment Metrics datasets.

The processing logic uses checkpoint locations to maintain streaming execution state and support recovery.

A two-minute event-time watermark is applied to the Silver processing streams.

## 6. Stage Four: Bronze Layer

The Bronze layer captures raw Kafka records with their original event payloads and ingestion metadata.

The stored information includes:

- Kafka topic.
- Partition and offset.
- Message key.
- Original JSON payload.
- Kafka timestamp.
- Ingestion timestamp.

The records are stored as Parquet files in append mode.

This layer preserves the raw ingestion evidence for downstream processing and investigation.

## 7. Stage Five: Silver Layer

The Silver layer converts incoming JSON events into structured datasets.

### 7.1 Silver Orders

The order processing workflow performs:

1. JSON parsing using an explicit schema.
2. Required-field validation.
3. Positive quantity validation.
4. Non-negative monetary validation.
5. Event-time watermarking.
6. Event-ID-based deduplication.
7. Order status normalisation.
8. Monetary decimal conversion.

The resulting dataset contains structured and standardised order records.

### 7.2 Silver Payments

The payment processing workflow performs:

1. JSON parsing using an explicit schema.
2. Required-field validation.
3. Payment amount validation.
4. Event-time watermarking.
5. Event-ID-based deduplication.
6. Payment status normalisation.
7. Monetary decimal conversion.

The resulting dataset contains structured payment records suitable for downstream aggregation and quality validation.

## 8. Stage Six: Gold Layer

The Gold layer produces aggregated payment metrics from the payment processing stream.

Payment activity is grouped into one-minute event-time windows and categorised by payment status.

The aggregation calculates:

- Payment counts.
- Total payment amounts.
- Payment status.
- Window start and end timestamps.

The resulting dataset provides a foundation for analytical reporting and business performance monitoring.

## 9. Stage Seven: Parquet Lakehouse Storage

The pipeline persists the Bronze, Silver and Gold datasets in Parquet format.

The primary streaming implementation writes to:

`/app/data/lakehouse`

The V3 recovery implementation writes to:

`/app/data/recovery/v3`

Each implementation uses separate checkpoint locations to isolate streaming execution state.

The primary implementation uses the V2 checkpoint root, while V3 uses its own checkpoint root and starts consuming from the earliest available Kafka offsets.

The V3 recovery dataset is the source used by the Airflow data-quality DAG.

## 10. Stage Eight: Airflow Data Quality Validation

Apache Airflow provides a manually triggered data-quality validation workflow through the `lakehouse_data_quality` DAG.

The DAG reads the V3 Parquet datasets and executes validation checks covering:

- Dataset availability and schema validation.
- Record counts and null values.
- Duplicate Kafka records.
- Duplicate order and payment identifiers.
- Order and payment business rules.
- Payment method and status validity.
- Order-to-payment referential integrity.
- Customer consistency.
- Bronze JSON validity.
- Gold aggregation consistency.

Validation failures are collected and reported. The DAG raises an exception when validation checks fail.

A successful execution prints:

`ALL ADVANCED DATA QUALITY CHECKS PASSED!`

The DAG validates existing datasets; it does not currently launch or schedule the Kafka producer or Spark streaming applications.

## 11. Verification and Operational Considerations

The utility `src/verify_lakehouse.py` provides an additional way to inspect the primary lakehouse output.

It uses Spark to check the expected dataset paths, display schemas, count records and retrieve sample records.

Its default output location is `/app/data/lakehouse`, whereas the Airflow quality DAG validates `/app/data/recovery/v3`.

The local environment uses separate Docker Compose configurations for Kafka/Spark and Airflow/PostgreSQL.

The services must be started independently.

## 12. Workflow Summary

The complete data journey is:

1. Python generates correlated e-commerce order and payment events.
2. Kafka receives and distributes the events through dedicated topics.
3. Spark Structured Streaming consumes the incoming records.
4. Bronze preserves raw event data and ingestion metadata.
5. Silver produces standardised order and payment datasets.
6. Gold generates one-minute payment metrics.
7. Parquet stores the resulting lakehouse datasets.
8. Airflow validates the V3 recovery dataset and publishes a validation report.

This workflow demonstrates an end-to-end local data engineering architecture covering event ingestion, stream processing, lakehouse storage, recovery design and data-quality validation.

## 13. Future Workflow Enhancements

Potential enhancements include:

- Automated orchestration of Kafka and Spark execution through Airflow.
- Cloud deployment using AWS storage and processing services.
- Expanded monitoring and operational alerting.
- Additional analytical datasets and business KPIs.
- Automated integration and data-quality testing.
- Adoption of a transactional lakehouse table format.