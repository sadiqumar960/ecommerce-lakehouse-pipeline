
from datetime import datetime
import sys

from airflow.sdk import dag, task


@dag(
    dag_id="first_airflow_dag",
    description="My first practical Airflow workflow",
    schedule=None,
    start_date=datetime(2026, 12, 7),
    catchup=False,
    tags=["learning", "ecommerce"],
)
def first_airflow_dag():

    @task
    def start_pipeline():
        print("Starting the e-commerce data pipeline.")

    @task
    def validate_environment():
        print(f"Python version: {sys.version}")

        if sys.version_info < (3, 10):
            raise ValueError("Python version is too old.")

        print("Environment validation successful.")

    @task
    def finish_pipeline():
        print("First Airflow workflow completed successfully!")

    start = start_pipeline()
    validation = validate_environment()
    finish = finish_pipeline()

    start >> validation >> finish


first_airflow_dag()
