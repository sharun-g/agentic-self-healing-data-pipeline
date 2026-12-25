
import os
from functools import reduce

from airflow.sdk import dag, task
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


RAW_PATH = "/opt/airflow/data/raw"
SILVER_PATH = "/opt/airflow/data/silver"
QUARANTINE_PATH = "/opt/airflow/data/quarantine"


# Cleaning configuration for each Olist CSV
TABLES = [
    {
        "file": "olist_customers_dataset.csv",
        "name": "customers",
        "keys": ["customer_id"],
        "casts": {},
        "timestamps": [],
        "checks": []
    },
    {
        "file": "olist_geolocation_dataset.csv",
        "name": "geolocation",
        "keys": [],
        "casts": {
            "geolocation_lat": "double",
            "geolocation_lng": "double"
        },
        "timestamps": [],
        "checks": [
            ("geolocation_lat < -90 OR geolocation_lat > 90",
             "invalid_latitude"),
            ("geolocation_lng < -180 OR geolocation_lng > 180",
             "invalid_longitude")
        ]
    },
    {
        "file": "olist_order_items_dataset.csv",
        "name": "order_items",
        "keys": ["order_id", "order_item_id"],
        "casts": {
            "order_item_id": "integer",
            "price": "double",
            "freight_value": "double"
        },
        "timestamps": ["shipping_limit_date"],
        "checks": [
            ("price < 0", "negative_price"),
            ("freight_value < 0", "negative_freight")
        ]
    },
    {
        "file": "olist_order_payments_dataset.csv",
        "name": "order_payments",
        "keys": ["order_id", "payment_sequential"],
        "casts": {
            "payment_sequential": "integer",
            "payment_installments": "integer",
            "payment_value": "double"
        },
        "timestamps": [],
        "checks": [
            ("payment_value <= 0", "invalid_payment_value")
        ]
    },
    {
        "file": "olist_order_reviews_dataset.csv",
        "name": "order_reviews",
        "keys": ["review_id"],
        "casts": {
            "review_score": "integer"
        },
        "timestamps": [
            "review_creation_date",
            "review_answer_timestamp"
        ],
        "checks": [
            ("review_score < 1 OR review_score > 5",
             "invalid_review_score")
        ]
    },
    {
        "file": "olist_orders_dataset.csv",
        "name": "orders",
        "keys": ["order_id"],
        "casts": {},
        "timestamps": [
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        ],
        "checks": []
    },
    {
        "file": "olist_products_dataset.csv",
        "name": "products",
        "keys": ["product_id"],
        "casts": {
            "product_name_lenght": "integer",
            "product_description_lenght": "integer",
            "product_photos_qty": "integer",
            "product_weight_g": "double",
            "product_length_cm": "double",
            "product_height_cm": "double",
            "product_width_cm": "double"
        },
        "timestamps": [],
        "checks": []
    },
    {
        "file": "olist_sellers_dataset.csv",
        "name": "sellers",
        "keys": ["seller_id"],
        "casts": {},
        "timestamps": [],
        "checks": []
    },
    {
        "file": "product_category_name_translation.csv",
        "name": "category_translation",
        "keys": ["product_category_name"],
        "casts": {},
        "timestamps": [],
        "checks": []
    }
]


@dag(
    dag_id="olist_silver_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["olist", "pyspark", "silver"]
)
def olist_silver_pipeline():

    @task
    def clean_table(config):

        spark = (
            SparkSession.builder
            .appName(f"Silver_{config['name']}")
            .master("local[2]")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )

        try:
            file_path = os.path.join(RAW_PATH, config["file"])

            print(f"Reading: {file_path}")

            df = (
                spark.read
                .option("header", True)
                .option("inferSchema", True)
                .csv(file_path)
            )

            input_count = df.count()
            print(f"Input records: {input_count}")

            # Remove duplicate records
            if config["keys"]:
                df = df.dropDuplicates(config["keys"])
            else:
                df = df.dropDuplicates()

            # Convert columns to required data types
            for column, data_type in config["casts"].items():
                if column in df.columns:
                    df = df.withColumn(
                        column,
                        F.col(column).cast(data_type)
                    )

            # Convert date columns to timestamps
            for column in config["timestamps"]:
                if column in df.columns:
                    df = df.withColumn(
                        column,
                        F.to_timestamp(F.col(column))
                    )

            # Build data-quality validation rules
            validation_rules = []

            # Required key columns cannot be null
            for key in config["keys"]:
                validation_rules.append(
                    (F.col(key).isNull(), f"missing_{key}")
                )

            # Table-specific validation rules
            for condition, reason in config["checks"]:
                validation_rules.append(
                    (F.expr(condition), reason)
                )

            if validation_rules:
                invalid_condition = reduce(
                    lambda a, b: a | b,
                    [condition for condition, _ in validation_rules]
                )

                reason_expression = F.concat_ws(
                    "|",
                    *[
                        F.when(condition, F.lit(reason))
                        for condition, reason in validation_rules
                    ]
                )

                invalid_df = (
                    df.filter(invalid_condition)
                    .withColumn("_dq_reason", reason_expression)
                )

                valid_df = df.filter(~invalid_condition)

            else:
                invalid_df = df.limit(0).withColumn(
                    "_dq_reason", F.lit(None).cast("string")
                )
                valid_df = df

            # Save valid records
            silver_output = os.path.join(
                SILVER_PATH, config["name"]
            )

            valid_df.write.mode("overwrite").parquet(silver_output)

            # Save invalid records separately
            quarantine_output = os.path.join(
                QUARANTINE_PATH, config["name"]
            )

            invalid_df.write.mode("overwrite").parquet(
                quarantine_output
            )

            valid_count = valid_df.count()
            invalid_count = invalid_df.count()

            print(f"Table: {config['name']}")
            print(f"Input: {input_count}")
            print(f"Valid: {valid_count}")
            print(f"Quarantined: {invalid_count}")
            print(f"Silver output: {silver_output}")

            return {
                "table": config["name"],
                "input": input_count,
                "valid": valid_count,
                "quarantined": invalid_count,
                "silver_path": silver_output
            }

        finally:
            spark.stop()

    clean_table.expand(config=TABLES)


olist_silver_pipeline()
