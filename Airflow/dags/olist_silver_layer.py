
import os
from functools import reduce
from datetime import datetime

from airflow.sdk import dag, task

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BRONZE_PATH = "/opt/airflow/data/bronze"
SILVER_PATH = "/opt/airflow/data/silver"
QUARANTINE_PATH = "/opt/airflow/data/quarantine"


# --------------------------------------------------
# COMMON HELPER FUNCTIONS
# --------------------------------------------------

def create_spark_session(app_name):

    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_bronze(spark, table_name):

    input_path = os.path.join(BRONZE_PATH, table_name)

    print(f"Reading Bronze: {input_path}")

    df = spark.read.parquet(input_path)

    print(f"Input records: {df.count()}")

    return df


def safe_cast(df, column, data_type):

    if column not in df.columns:
        return df, None, None

    invalid_column = f"__dq_invalid_{column}"

    converted_column = F.expr(
        f"try_cast(`{column}` AS {data_type})"
    )

    invalid_condition = (
        F.col(column).isNotNull() &
        converted_column.isNull()
    )

    df = df.withColumn(
        invalid_column,
        invalid_condition
    )

    df = df.withColumn(
        column,
        converted_column
    )

    return (
        df,
        (F.col(invalid_column), f"invalid_{column}"),
        invalid_column
    )


def parse_timestamps(df, columns):

    rules = []
    temporary_columns = []

    for column in columns:

        if column not in df.columns:
            continue

        invalid_column = f"__dq_invalid_{column}"

        converted_column = F.expr(
            f"try_cast(`{column}` AS TIMESTAMP)"
        )

        invalid_condition = (
            F.col(column).isNotNull() &
            converted_column.isNull()
        )

        df = df.withColumn(
            invalid_column,
            invalid_condition
        )

        df = df.withColumn(
            column,
            converted_column
        )

        rules.append(
            (F.col(invalid_column), f"invalid_{column}")
        )

        temporary_columns.append(invalid_column)

    return df, rules, temporary_columns


def save_results(
    df,
    table_name,
    validation_rules,
    temporary_columns=None
):

    if temporary_columns is None:
        temporary_columns = []

    # Treat unknown conditions as not invalid
    normalized_rules = [
        (F.coalesce(condition, F.lit(False)), reason)
        for condition, reason in validation_rules
    ]

    if normalized_rules:

        invalid_condition = reduce(
            lambda a, b: a | b,
            [condition for condition, reason in normalized_rules]
        )

        reason_expression = F.concat_ws(
            "|",
            *[
                F.when(condition, F.lit(reason))
                for condition, reason in normalized_rules
            ]
        )

        invalid_df = (
            df.filter(invalid_condition)
            .withColumn("_dq_reason", reason_expression)
        )

        valid_df = df.filter(~invalid_condition)

    else:

        invalid_df = df.limit(0).withColumn(
            "_dq_reason",
            F.lit(None).cast("string")
        )

        valid_df = df

    # Remove temporary validation columns
    valid_df = valid_df.drop(*temporary_columns)
    invalid_df = invalid_df.drop(*temporary_columns)

    # Save Silver data
    silver_output = os.path.join(
        SILVER_PATH, table_name
    )

    valid_df.write.mode("overwrite").parquet(silver_output)

    # Save Quarantined data
    quarantine_output = os.path.join(
        QUARANTINE_PATH, table_name
    )

    invalid_df.write.mode("overwrite").parquet(quarantine_output)

    valid_count = valid_df.count()
    invalid_count = invalid_df.count()

    print(f"\nCompleted: {table_name}")
    print(f"Valid records: {valid_count}")
    print(f"Quarantined records: {invalid_count}")
    print(f"Silver path: {silver_output}")
    print(f"Quarantine path: {quarantine_output}")

    return {
        "table": table_name,
        "valid": valid_count,
        "quarantined": invalid_count
    }


# --------------------------------------------------
# SILVER LAYER DAG
# --------------------------------------------------

@dag(
    dag_id="olist_silver_layer",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["olist", "pyspark", "silver"]
)
def olist_silver_layer():

    # ----------------------------------------------
    # 1. CUSTOMERS
    # ----------------------------------------------

    @task
    def clean_customers():

        spark = create_spark_session("Silver_Customers")

        try:

            df = read_bronze(
                spark, "olist_customers_dataset"
            )

            # Remove duplicate customer IDs
            df = df.dropDuplicates(["customer_id"])

            # Required fields
            validation_rules = []

            for column in [
                "customer_id",
                "customer_unique_id",
                "customer_zip_code_prefix",
                "customer_city",
                "customer_state"
            ]:

                validation_rules.append(
                    (
                        F.col(column).isNull(),
                        f"missing_{column}"
                    )
                )

            return save_results(
                df,
                "olist_customers_dataset",
                validation_rules
            )

        finally:
            spark.stop()

    # ----------------------------------------------
    # 2. GEOLOCATION
    # ----------------------------------------------

    @task
    def clean_geolocation():

        spark = create_spark_session("Silver_Geolocation")

        try:

            df = read_bronze(
                spark, "olist_geolocation_dataset"
            )

            # Remove exact duplicate records
            df = df.dropDuplicates()

            # Convert coordinates
            df, rule1, temp1 = safe_cast(
                df, "geolocation_lat", "DOUBLE"
            )

            df, rule2, temp2 = safe_cast(
                df, "geolocation_lng", "DOUBLE"
            )

            validation_rules = [
                (
                    F.col("geolocation_zip_code_prefix").isNull(),
                    "missing_zip_code"
                ),
                (
                    F.col("geolocation_lat").isNull(),
                    "missing_or_invalid_latitude"
                ),
                (
                    F.col("geolocation_lng").isNull(),
                    "missing_or_invalid_longitude"
                ),
                (
                    (F.col("geolocation_lat") < -90) |
                    (F.col("geolocation_lat") > 90),
                    "invalid_latitude_range"
                ),
                (
                    (F.col("geolocation_lng") < -180) |
                    (F.col("geolocation_lng") > 180),
                    "invalid_longitude_range"
                )
            ]

            validation_rules.extend(
                [rule for rule in [rule1, rule2] if rule]
            )

            temporary_columns = [
                column for column in [temp1, temp2] if column
            ]

            print("Distinct ZIP codes:")
            df.select(
                "geolocation_zip_code_prefix"
            ).distinct().count()

            return save_results(
                df,
                "olist_geolocation_dataset",
                validation_rules,
                temporary_columns
            )

        finally:
            spark.stop()

    # ----------------------------------------------
    # 3. ORDER ITEMS
    # ----------------------------------------------

    @task
    def clean_order_items():

        spark = create_spark_session("Silver_Order_Items")

        try:

            df = read_bronze(
                spark, "olist_order_items_dataset"
            )

            # Remove duplicate order items
            df = df.dropDuplicates(
                ["order_id", "order_item_id"]
            )

            validation_rules = []
            temporary_columns = []

            # Type conversions
            for column, data_type in [
                ("order_item_id", "INT"),
                ("price", "DOUBLE"),
                ("freight_value", "DOUBLE")
            ]:

                df, rule, temp = safe_cast(
                    df, column, data_type
                )

                if rule:
                    validation_rules.append(rule)

                if temp:
                    temporary_columns.append(temp)

            # Required fields
            for column in [
                "order_id",
                "order_item_id",
                "product_id",
                "seller_id",
                "price",
                "freight_value"
            ]:

                validation_rules.append(
                    (
                        F.col(column).isNull(),
                        f"missing_or_invalid_{column}"
                    )
                )

            # Business validations
            validation_rules.extend([
                (
                    F.col("price") <= 0,
                    "invalid_price"
                ),
                (
                    F.col("freight_value") < 0,
                    "negative_freight"
                )
            ])

            # Convert shipping timestamp
            df, timestamp_rules, timestamp_temps = parse_timestamps(
                df, ["shipping_limit_date"]
            )

            validation_rules.extend(timestamp_rules)
            temporary_columns.extend(timestamp_temps)

            return save_results(
                df,
                "olist_order_items_dataset",
                validation_rules,
                temporary_columns
            )

        finally:
            spark.stop()

    # ----------------------------------------------
    # 4. PAYMENTS
    # ----------------------------------------------

    @task
    def clean_payments():

        spark = create_spark_session("Silver_Payments")

        try:

            df = read_bronze(
                spark, "olist_order_payments_dataset"
            )

            # Remove duplicate payments
            df = df.dropDuplicates(
                ["order_id", "payment_sequential"]
            )

            validation_rules = []
            temporary_columns = []

            # Type conversions
            for column, data_type in [
                ("payment_sequential", "INT"),
                ("payment_installments", "INT"),
                ("payment_value", "DOUBLE")
            ]:

                df, rule, temp = safe_cast(
                    df, column, data_type
                )

                if rule:
                    validation_rules.append(rule)

                if temp:
                    temporary_columns.append(temp)

            # Required fields
            for column in [
                "order_id",
                "payment_sequential",
                "payment_type",
                "payment_value"
            ]:

                validation_rules.append(
                    (
                        F.col(column).isNull(),
                        f"missing_or_invalid_{column}"
                    )
                )

            validation_rules.extend([
                (
                    F.col("payment_value") <= 0,
                    "invalid_payment_value"
                ),
                (
                    F.col("payment_installments") < 0,
                    "invalid_installments"
                )
            ])

            print("Payment type distribution:")
            df.groupBy("payment_type").count().show()

            return save_results(
                df,
                "olist_order_payments_dataset",
                validation_rules,
                temporary_columns
            )

        finally:
            spark.stop()

    # ----------------------------------------------
    # 5. REVIEWS
    # ----------------------------------------------

    @task
    def clean_reviews():

        spark = create_spark_session("Silver_Reviews")

        try:

            df = read_bronze(
                spark, "olist_order_reviews_dataset"
            )

            # Remove duplicate reviews
            df = df.dropDuplicates(["review_id"])

            validation_rules = []
            temporary_columns = []

            # Convert review score
            df, rule, temp = safe_cast(
                df, "review_score", "INT"
            )

            if rule:
                validation_rules.append(rule)

            if temp:
                temporary_columns.append(temp)

            # Required fields
            validation_rules.extend([
                (
                    F.col("review_id").isNull(),
                    "missing_review_id"
                ),
                (
                    F.col("order_id").isNull(),
                    "missing_order_id"
                ),
                (
                    F.col("review_score").isNull(),
                    "missing_or_invalid_review_score"
                ),
                (
                    (F.col("review_score") < 1) |
                    (F.col("review_score") > 5),
                    "review_score_out_of_range"
                )
            ])

            # Convert review timestamps
            df, timestamp_rules, timestamp_temps = parse_timestamps(
                df,
                [
                    "review_creation_date",
                    "review_answer_timestamp"
                ]
            )

            validation_rules.extend(timestamp_rules)
            temporary_columns.extend(timestamp_temps)

            print("Review score distribution:")
            df.groupBy("review_score").count().show()

            return save_results(
                df,
                "olist_order_reviews_dataset",
                validation_rules,
                temporary_columns
            )

        finally:
            spark.stop()

    # ----------------------------------------------
    # 6. ORDERS
    # ----------------------------------------------

    @task
    def clean_orders():

        spark = create_spark_session("Silver_Orders")

        try:

            df = read_bronze(
                spark, "olist_orders_dataset"
            )

            # Remove duplicate orders
            df = df.dropDuplicates(["order_id"])

            validation_rules = []
            temporary_columns = []

            # Required fields
            for column in [
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp"
            ]:

                validation_rules.append(
                    (
                        F.col(column).isNull(),
                        f"missing_{column}"
                    )
                )

            # Convert order timestamps
            timestamp_columns = [
                "order_purchase_timestamp",
                "order_approved_at",
                "order_delivered_carrier_date",
                "order_delivered_customer_date",
                "order_estimated_delivery_date"
            ]

            df, timestamp_rules, timestamp_temps = parse_timestamps(
                df, timestamp_columns
            )

            validation_rules.extend(timestamp_rules)
            temporary_columns.extend(timestamp_temps)

            # Delivery should not occur before purchase
            validation_rules.append(
                (
                    F.col("order_delivered_customer_date") <
                    F.col("order_purchase_timestamp"),
                    "delivery_before_purchase"
                )
            )

            print("Order status distribution:")
            df.groupBy("order_status").count().show()

            return save_results(
                df,
                "olist_orders_dataset",
                validation_rules,
                temporary_columns
            )

        finally:
            spark.stop()

    # ----------------------------------------------
    # 7. PRODUCTS
    # ----------------------------------------------

    @task
    def clean_products():

        spark = create_spark_session("Silver_Products")

        try:

            df = read_bronze(
                spark, "olist_products_dataset"
            )

            # Remove duplicate products
            df = df.dropDuplicates(["product_id"])

            validation_rules = []
            temporary_columns = []

            # Convert numeric columns
            numeric_columns = {
                "product_name_lenght": "INT",
                "product_description_lenght": "INT",
                "product_photos_qty": "INT",
                "product_weight_g": "DOUBLE",
                "product_length_cm": "DOUBLE",
                "product_height_cm": "DOUBLE",
                "product_width_cm": "DOUBLE"
            }

            for column, data_type in numeric_columns.items():

                df, rule, temp = safe_cast(
                    df, column, data_type
                )

                if rule:
                    validation_rules.append(rule)

                if temp:
                    temporary_columns.append(temp)

            validation_rules.append(
                (
                    F.col("product_id").isNull(),
                    "missing_product_id"
                )
            )

            # Product weight and dimensions must be positive
            for column in [
                "product_weight_g",
                "product_length_cm",
                "product_height_cm",
                "product_width_cm"
            ]:

                validation_rules.append(
                    (
                        F.col(column) <= 0,
                        f"invalid_{column}"
                    )
                )

            return save_results(
                df,
                "olist_products_dataset",
                validation_rules,
                temporary_columns
            )

        finally:
            spark.stop()

    # ----------------------------------------------
    # 8. SELLERS
    # ----------------------------------------------

    @task
    def clean_sellers():

        spark = create_spark_session("Silver_Sellers")

        try:

            df = read_bronze(
                spark, "olist_sellers_dataset"
            )

            # Remove duplicate seller IDs
            df = df.dropDuplicates(["seller_id"])

            validation_rules = []

            for column in [
                "seller_id",
                "seller_zip_code_prefix",
                "seller_city",
                "seller_state"
            ]:

                validation_rules.append(
                    (
                        F.col(column).isNull(),
                        f"missing_{column}"
                    )
                )

            return save_results(
                df,
                "olist_sellers_dataset",
                validation_rules
            )

        finally:
            spark.stop()

    # ----------------------------------------------
    # 9. CATEGORY TRANSLATION
    # ----------------------------------------------

    @task
    def clean_category_translation():

        spark = create_spark_session("Silver_Category_Translation")

        try:

            df = read_bronze(
                spark, "product_category_name_translation"
            )

            # Remove duplicate category names
            df = df.dropDuplicates(
                ["product_category_name"]
            )

            validation_rules = [
                (
                    F.col("product_category_name").isNull(),
                    "missing_category_name"
                ),
                (
                    F.col("product_category_name_english").isNull(),
                    "missing_english_translation"
                )
            ]

            return save_results(
                df,
                "product_category_name_translation",
                validation_rules
            )

        finally:
            spark.stop()

    # Execute all nine tasks
    clean_customers()
    clean_geolocation()
    clean_order_items()
    clean_payments()
    clean_reviews()
    clean_orders()
    clean_products()
    clean_sellers()
    clean_category_translation()


olist_silver_layer()
