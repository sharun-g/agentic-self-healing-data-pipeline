
import os
from datetime import datetime

from airflow.sdk import dag, task


SILVER_PATH = "/opt/airflow/data/silver"
GOLD_PATH = "/opt/airflow/data/gold"


def create_spark(app_name):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_silver(spark, table_name):
    path = os.path.join(SILVER_PATH, table_name)
    return spark.read.parquet(path)


def save_gold(df, table_name):
    path = os.path.join(GOLD_PATH, table_name)

    (
        df.write
        .mode("overwrite")
        .parquet(path)
    )


@dag(
    dag_id="olist_gold_layer",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1
)
def olist_gold_pipeline():

    # GOLD TABLE 1: FACT SALES

    @task
    def create_fact_sales():

        from pyspark.sql import functions as F

        spark = create_spark("Gold Fact Sales")

        try:
            orders = read_silver(
                spark, "olist_orders_dataset"
            )

            items = read_silver(
                spark, "olist_order_items_dataset"
            )

            customers = read_silver(
                spark, "olist_customers_dataset"
            )

            products = read_silver(
                spark, "olist_products_dataset"
            )

            sellers = read_silver(
                spark, "olist_sellers_dataset"
            )

            # Aggregate payments to one row per order
            payments = read_silver(
                spark, "olist_order_payments_dataset"
            )

            payment_summary = (
                payments
                .groupBy("order_id")
                .agg(
                    F.sum("payment_value").alias("total_payment"),
                    F.count("*").alias("payment_count")
                )
            )

            # Aggregate reviews to one row per order
            reviews = read_silver(
                spark, "olist_order_reviews_dataset"
            )

            review_summary = (
                reviews
                .groupBy("order_id")
                .agg(
                    F.avg("review_score").alias("avg_review_score")
                )
            )

            # Join the datasets
            fact_sales = (
                items
                .join(orders, "order_id", "inner")
                .join(customers, "customer_id", "left")
                .join(products, "product_id", "left")
                .join(sellers, "seller_id", "left")
                .join(payment_summary, "order_id", "left")
                .join(review_summary, "order_id", "left")
            )

            # Calculate item-level revenue
            fact_sales = fact_sales.withColumn(
                "item_revenue",
                F.col("price") + F.col("freight_value")
            )

            fact_sales = fact_sales.select(
                "order_id",
                "order_item_id",
                "customer_id",
                "customer_unique_id",
                "product_id",
                "seller_id",
                "product_category_name",
                "order_status",
                "order_purchase_timestamp",
                "price",
                "freight_value",
                "item_revenue",
                "total_payment",
                "payment_count",
                "avg_review_score"
            )

            save_gold(fact_sales, "fact_sales")

            print("Fact sales table created successfully")

        finally:
            spark.stop()


    # GOLD TABLE 2: CUSTOMER SUMMARY

    @task
    def create_customer_summary():

        from pyspark.sql import functions as F

        spark = create_spark("Gold Customer Summary")

        try:
            orders = read_silver(
                spark, "olist_orders_dataset"
            )

            items = read_silver(
                spark, "olist_order_items_dataset"
            )

            customers = read_silver(
                spark, "olist_customers_dataset"
            )

            # Calculate total value of each order
            order_totals = (
                items
                .groupBy("order_id")
                .agg(
                    F.sum(
                        F.col("price") + F.col("freight_value")
                    ).alias("order_total")
                )
            )

            # Attach customer information
            customer_orders = (
                orders
                .join(order_totals, "order_id", "inner")
                .join(customers, "customer_id", "left")
            )

            # Calculate customer-level metrics
            customer_summary = (
                customer_orders
                .groupBy(
                    "customer_unique_id",
                    "customer_state"
                )
                .agg(
                    F.countDistinct("order_id").alias("total_orders"),
                    F.sum("order_total").alias("total_spending"),
                    F.avg("order_total").alias("avg_order_value")
                )
            )

            save_gold(
                customer_summary,
                "customer_summary"
            )

            print("Customer summary created successfully")

        finally:
            spark.stop()


    # GOLD TABLE 3: PRODUCT PERFORMANCE

    @task
    def create_product_performance():

        from pyspark.sql import functions as F

        spark = create_spark("Gold Product Performance")

        try:
            items = read_silver(
                spark, "olist_order_items_dataset"
            )

            products = read_silver(
                spark, "olist_products_dataset"
            )

            product_data = items.join(
                products,
                "product_id",
                "left"
            )

            product_performance = (
                product_data
                .groupBy(
                    "product_id",
                    "product_category_name"
                )
                .agg(
                    F.count("*").alias("units_sold"),
                    F.countDistinct("order_id").alias("total_orders"),
                    F.sum("price").alias("product_revenue"),
                    F.avg("price").alias("average_price")
                )
                .orderBy(
                    F.desc("product_revenue")
                )
            )

            save_gold(
                product_performance,
                "product_performance"
            )

            print("Product performance created successfully")

        finally:
            spark.stop()


    # Execute the three Gold tasks
    fact = create_fact_sales()
    customer = create_customer_summary()
    product = create_product_performance()


olist_gold_pipeline()
