from collections import Counter
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from pprint import pformat
import json

import pyarrow.dataset as ds

from airflow.sdk import dag, task


LAKEHOUSE_PATH = Path("/opt/airflow/data/recovery/v3")

DATASETS = {
    "bronze_events": "bronze/events",
    "silver_orders": "silver/orders",
    "silver_payments": "silver/payments",
    "gold_payment_metrics": "gold/payment_metrics_1m",
}

EXPECTED_SCHEMAS = {
    "bronze_events": {
        "topic": "string",
        "partition": "int32",
        "offset": "int64",
        "kafka_timestamp": "timestamp[ns]",
        "message_key": "string",
        "raw_payload": "string",
        "ingested_at": "timestamp[ns]",
    },
    "silver_orders": {
        "order_id": "string",
        "customer_id": "string",
        "sku": "string",
        "product_name": "string",
        "category": "string",
        "quantity": "int32",
        "unit_price": "double",
        "order_amount": "decimal128(12, 2)",
        "currency": "string",
        "channel": "string",
        "order_status": "string",
        "event_ts": "timestamp[ns]",
    },
    "silver_payments": {
        "payment_id": "string",
        "order_id": "string",
        "customer_id": "string",
        "payment_amount": "decimal128(12, 2)",
        "currency": "string",
        "payment_method": "string",
        "payment_status": "string",
        "payment_ts": "timestamp[ns]",
    },
    "gold_payment_metrics": {
        "window_start": "timestamp[ns]",
        "window_end": "timestamp[ns]",
        "payment_status": "string",
        "payment_count": "int64",
        "total_amount": "decimal128(22, 2)",
    },
}


def duplicate_count(values):
    counts = Counter(values)
    return sum(count - 1 for count in counts.values() if count > 1)


@dag(
    dag_id="lakehouse_data_quality",
    description="Advanced Bronze, Silver and Gold data-quality validation",
    schedule=None,
    start_date=datetime(2026, 12, 9),
    catchup=False,
    tags=["ecommerce", "lakehouse", "data-quality"],
)
def lakehouse_data_quality():

    @task
    def inspect_lakehouse():
        report = {
            "datasets": {},
            "checks": {},
            "failures": [],
        }

        tables = {}
        rows = {}

        # 1. Read datasets and inspect schemas and null values.
        for name, relative_path in DATASETS.items():
            path = LAKEHOUSE_PATH / relative_path
            files = sorted(path.glob("*.parquet")) if path.exists() else []

            if not path.exists():
                report["failures"].append(f"{name}: missing directory")
                continue

            if not files:
                report["failures"].append(f"{name}: no Parquet files")
                continue

            try:
                table = ds.dataset(str(path), format="parquet").to_table()
                tables[name] = table
                rows[name] = table.to_pylist()

                actual_schema = {
                    field.name: str(field.type)
                    for field in table.schema
                }
                expected_schema = EXPECTED_SCHEMAS[name]

                schema_ok = actual_schema == expected_schema

                if not schema_ok:
                    report["failures"].append(
                        f"{name}: schema does not match expected columns/types"
                    )

                null_counts = {
                    column: table.column(column).null_count
                    for column in table.column_names
                }
                null_total = sum(null_counts.values())

                if null_total:
                    report["failures"].append(
                        f"{name}: found {null_total} null values"
                    )

                if table.num_rows <= 0:
                    report["failures"].append(f"{name}: zero records")

                report["datasets"][name] = {
                    "parquet_files": len(files),
                    "records": table.num_rows,
                    "columns": len(table.column_names),
                    "schema_valid": schema_ok,
                    "null_values": null_total,
                    "null_counts": null_counts,
                }

            except Exception as error:
                report["failures"].append(
                    f"{name}: could not read or inspect dataset: {error}"
                )

        # Stop dependent checks if a dataset could not be loaded.
        if len(rows) != len(DATASETS):
            return report

        bronze = rows["bronze_events"]
        orders = rows["silver_orders"]
        payments = rows["silver_payments"]
        gold = rows["gold_payment_metrics"]

        # 2. Duplicate checks.
        duplicate_checks = {
            "bronze_kafka_records": duplicate_count(
                [(r["topic"], r["partition"], r["offset"]) for r in bronze]
            ),
            "silver_order_ids": duplicate_count(
                [r["order_id"] for r in orders]
            ),
            "silver_payment_ids": duplicate_count(
                [r["payment_id"] for r in payments]
            ),
            "gold_aggregation_keys": duplicate_count(
                [
                    (r["window_start"], r["window_end"], r["payment_status"])
                    for r in gold
                ]
            ),
        }

        report["checks"]["duplicates"] = duplicate_checks

        for check, count in duplicate_checks.items():
            if count:
                report["failures"].append(
                    f"{check}: found {count} duplicate records/keys"
                )

        # 3. Order business rules and financial calculation.
        order_checks = {
            "non_positive_quantities": sum(r["quantity"] <= 0 for r in orders),
            "negative_unit_prices": sum(r["unit_price"] < 0 for r in orders),
            "negative_order_amounts": sum(r["order_amount"] < 0 for r in orders),
            "amount_calculation_mismatches": 0,
            "invalid_statuses": sum(
                r["order_status"] not in {"created"} for r in orders
            ),
            "invalid_channels": sum(
                r["channel"] not in {"mobile_app", "web"} for r in orders
            ),
            "non_usd_currencies": sum(r["currency"] != "USD" for r in orders),
        }

        for record in orders:
            expected_amount = (
                Decimal(str(record["quantity"]))
                * Decimal(str(record["unit_price"]))
            ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

            if expected_amount != record["order_amount"]:
                order_checks["amount_calculation_mismatches"] += 1

        report["checks"]["orders"] = order_checks

        # 4. Payment business rules and referential integrity.
        order_lookup = {r["order_id"]: r for r in orders}

        payment_checks = {
            "non_positive_amounts": sum(
                r["payment_amount"] <= 0 for r in payments
            ),
            "invalid_statuses": sum(
                r["payment_status"] not in {"failed", "succeeded"}
                for r in payments
            ),
            "invalid_methods": sum(
                r["payment_method"]
                not in {"bank_transfer", "card", "mobile_wallet"}
                for r in payments
            ),
            "non_usd_currencies": sum(
                r["currency"] != "USD" for r in payments
            ),
            "missing_order_references": 0,
            "customer_id_mismatches": 0,
        }

        for payment in payments:
            matching_order = order_lookup.get(payment["order_id"])

            if matching_order is None:
                payment_checks["missing_order_references"] += 1
            elif payment["customer_id"] != matching_order["customer_id"]:
                payment_checks["customer_id_mismatches"] += 1

        report["checks"]["payments"] = payment_checks

        # 5. Bronze raw-event checks.
        bronze_checks = {
            "invalid_json_payloads": 0,
            "topic_event_type_mismatches": 0,
        }

        for record in bronze:
            try:
                payload = json.loads(record["raw_payload"])
                event_type = payload.get("event_type")

                if (
                    record["topic"] == "ecommerce.orders.v1"
                    and event_type != "order.created"
                ) or (
                    record["topic"] == "ecommerce.payments.v1"
                    and event_type not in {"payment.settled", "payment.failed"}
                ):
                    bronze_checks["topic_event_type_mismatches"] += 1

            except (TypeError, json.JSONDecodeError):
                bronze_checks["invalid_json_payloads"] += 1

        report["checks"]["bronze"] = bronze_checks

        # 6. Gold aggregate business rules.
        gold_checks = {
            "non_positive_payment_counts": sum(
                r["payment_count"] <= 0 for r in gold
            ),
            "negative_total_amounts": sum(
                r["total_amount"] < 0 for r in gold
            ),
            "invalid_time_windows": sum(
                r["window_end"] <= r["window_start"] for r in gold
            ),
            "invalid_statuses": sum(
                r["payment_status"] not in {"failed", "succeeded"}
                for r in gold
            ),
        }

        report["checks"]["gold"] = gold_checks

        # 7. Convert every non-zero check into a DAG failure.
        for section, checks in report["checks"].items():
            for check, count in checks.items():
                if count:
                    report["failures"].append(
                        f"{section}.{check}: {count} records failed"
                    )

        report["total_records_across_layers"] = sum(
            item["records"] for item in report["datasets"].values()
        )

        return report

    @task
    def validate_and_publish_report(report):
        print("\n========== LAKEHOUSE DATA QUALITY REPORT ==========")
        print(pformat(report, sort_dicts=False))

        if report["failures"]:
            raise ValueError(
                "LAKEHOUSE DATA QUALITY VALIDATION FAILED:\n"
                + "\n".join(report["failures"])
            )

        print("\nALL ADVANCED DATA QUALITY CHECKS PASSED!")

    inspection = inspect_lakehouse()
    validation = validate_and_publish_report(inspection)

    inspection >> validation


lakehouse_data_quality()
