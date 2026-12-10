
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

from airflow.sdk import dag, task


LAKEHOUSE_PATH = Path("/opt/airflow/data/recovery/v3")

DATASETS = {
    "bronze_events": "bronze/events",
    "silver_orders": "silver/orders",
    "silver_payments": "silver/payments",
    "gold_payment_metrics": "gold/payment_metrics_1m",
}


@dag(
    dag_id="lakehouse_data_quality",
    description="Record-level validation of Bronze, Silver and Gold",
    schedule=None,
    start_date=datetime(2026, 12, 9),
    catchup=False,
    tags=["ecommerce", "lakehouse", "data-quality"],
)
def lakehouse_data_quality():

    @task
    def inspect_parquet_datasets():
        report = {}

        for dataset_name, relative_path in DATASETS.items():

            dataset_path = LAKEHOUSE_PATH / relative_path
            files = sorted(dataset_path.glob("*.parquet")) \
                if dataset_path.exists() else []

            total_records = 0
            readable_files = 0
            unreadable_files = []

            for file in files:
                try:
                    metadata = pq.read_metadata(file)
                    total_records += metadata.num_rows
                    readable_files += 1

                except Exception as error:
                    unreadable_files.append({
                        "file": file.name,
                        "error": str(error),
                    })

            report[dataset_name] = {
                "exists": dataset_path.exists(),
                "parquet_files": len(files),
                "readable_files": readable_files,
                "unreadable_files": unreadable_files,
                "total_records": total_records,
            }

        return report

    @task
    def validate_record_counts(report):

        failures = []

        print("LAKEHOUSE RECORD-LEVEL QUALITY REPORT")

        for dataset_name, result in report.items():

            print(f"\n=== {dataset_name.upper()} ===")
            print(f"Files: {result['parquet_files']}")
            print(f"Readable files: {result['readable_files']}")
            print(f"Total records: {result['total_records']:,}")

            if not result["exists"]:
                failures.append(f"{dataset_name}: missing directory")

            if result["parquet_files"] == 0:
                failures.append(f"{dataset_name}: no Parquet files")

            if result["unreadable_files"]:
                failures.append(f"{dataset_name}: unreadable Parquet files")

            if result["total_records"] <= 0:
                failures.append(f"{dataset_name}: zero records")

        if failures:
            raise ValueError(
                f"Lakehouse validation failed: {failures}"
            )

        print("\nALL FOUR DATASETS PASSED RECORD-LEVEL VALIDATION!")

    inspection = inspect_parquet_datasets()
    validation = validate_record_counts(inspection)

    inspection >> validation


lakehouse_data_quality()
