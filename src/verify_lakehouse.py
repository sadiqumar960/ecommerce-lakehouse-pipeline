import os

from pyspark.sql import SparkSession


def main():
    lakehouse_dir = os.getenv(
        "LAKEHOUSE_DIR",
        "/app/data/lakehouse"
    )

    spark = (
        SparkSession.builder
        .appName("EcommerceLakehouseVerification")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    datasets = {
        "BRONZE EVENTS": f"{lakehouse_dir}/bronze/events",
        "SILVER ORDERS": f"{lakehouse_dir}/silver/orders",
        "SILVER PAYMENTS": f"{lakehouse_dir}/silver/payments",
        "GOLD PAYMENT METRICS": (
            f"{lakehouse_dir}/gold/payment_metrics_1m"
        ),
    }

    print("\n" + "=" * 65)
    print("       E-COMMERCE LAKEHOUSE DATA VERIFICATION")
    print("=" * 65)

    for name, path in datasets.items():
        print(f"\n{'-' * 65}")
        print(f"DATASET: {name}")
        print(f"PATH: {path}")

        if not os.path.exists(path):
            print("STATUS: Dataset directory does not exist yet.")
            continue

        try:
            df = spark.read.parquet(path)
            count = df.count()

            print(f"STATUS: {'DATA AVAILABLE' if count > 0 else 'EMPTY'}")
            print(f"RECORD COUNT: {count}")
            print("SCHEMA:")
            df.printSchema()

            if count > 0:
                print("SAMPLE RECORDS:")
                df.show(5, truncate=False)

        except Exception as error:
            print(f"STATUS: Unable to read dataset")
            print(f"ERROR: {error}")

    print("\n" + "=" * 65)
    print("LAKEHOUSE VERIFICATION COMPLETED")
    print("=" * 65)

    spark.stop()


if __name__ == "__main__":
    main()
