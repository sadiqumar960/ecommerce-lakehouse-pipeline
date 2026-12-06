# Real-Time E-Commerce Data Lakehouse & Analytics Pipeline

A local-first data engineering pipeline built with **Apache Kafka (KRaft)**, **Apache Spark Structured Streaming**, and **Docker Compose**, designed to stream correlated e-commerce order and payment events through a multi-layer lakehouse architecture.

## Current Architecture & Status

- **Producer (`src/producer/`)**: Generates correlated `order.created` and `payment.settled` / `payment.failed` events with simulated duplicates and publishes them to Kafka.
- **Message Broker (`docker/docker-compose.yml`)**: Single-node Apache Kafka (KRaft mode) with `ecommerce.orders.v1` and `ecommerce.payments.v1` topics.
- **Stream Processing (`src/streaming/`)**: Apache Spark Structured Streaming job for Bronze, Silver, and Gold processing (in progress).

## Quick Start (WSL + Docker Compose)

```bash
docker compose -f docker/docker-compose.yml up -d
python3 -m venv .venv
source .venv/bin/activate
pip install confluent-kafka
PYTHONPATH=. python src/producer/kafka_producer.py --count 20 --interval 0.1
