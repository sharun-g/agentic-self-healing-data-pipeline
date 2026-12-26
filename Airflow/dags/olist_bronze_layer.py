# from airflow.sdk import dag, task
# from pyspark.sql import SparkSession
# from pyspark.sql.functions import col
# from datetime import datetime

# @dag(
#     dag_id="csv_pipeline"
# )

# def csv_pipeline():

#     @task.pyspark
#     def data_extraction_cleaning():
#         spark = (
#             SparkSession.builder.appName("OlistPipeline")
#             .master("local[2]")
#             .config("spark.driver.memory", "1g")
#             .config("spark.sql.shuffle.partitions", "4")
#             .getOrCreate()
#         )

#         customer_df = spark.read.csv(
#                 "/opt/airflow/data/raw/olist_customers_dataset.csv",
#                 header=True,
#                 inferSchema=True
#             ).limit(10000)
#         payments_df = spark.read.csv(
#             "/opt/airflow/data/raw/olist_order_payments_dataset.csv",
#             header=True,
#             inferSchema=True
#             ).limit(10000)
#         orders_df = spark.read.csv(
#                 "/opt/airflow/data/raw/olist_orders_dataset.csv",
#                 header=True,
#                 inferSchema=True
#             ).limit(10000)
#         products_df = spark.read.csv(
#                 "/opt/airflow/data/raw/olist_products_dataset.csv",
#                 header=True,
#                 inferSchema=True
#             ).limit(10000)
#         sellers_df = spark.read.csv(
#                 "/opt/airflow/data/raw/olist_sellers_dataset.csv",
#                 header=True,
#                 inferSchema=True
#             ).limit(10000)
#         order_items_df = spark.read.csv(
#                 "/opt/airflow/data/raw/olist_order_items_dataset.csv",
#                 header=True,
#                 inferSchema=True
#             ).limit(10000)
#         reviews_df = spark.read.csv(
#                 "/opt/airflow/data/raw/olist_order_reviews_dataset.csv",
#                 header=True,
#                 inferSchema=True
#             ).limit(10000)
#         geolocation_df = spark.read.csv(
#                 "/opt/airflow/data/raw/olist_order_geolocation_dataset.csv",
#                 header=True,
#                 inferSchema=True
#             ).limit(10000)
#         product_name_translation_df = spark.read.csv(
#                 "/opt/airflow/data/raw/product_category_name_translation_dataset.csv",
#                 header=True,
#                 inferSchema=True
#             ).limit(10000)
    
#         customers_df=customers_df.dropDuplicates()
#         customers_df=customers_df.dropna()
#         customer_df.write.mode("overwrite").parquet(
#                 "/opt/airflow/data/processed/customer_summary"
#             )

#         orders_df=orders_df.dropDuplicates()
#         orders_df=orders_df.dropna()
#         orders_df.write.mode("overwrite").parquet(
#                 "/opt/airflow/data/processed/orders_cleaned"
#             )

#         payments_df=payments_df.dropDuplicates()
#         payments_df=payments_df.dropna()
#         payments_df.write.mode("overwrite").parquet(
#                 "/opt/airflow/data/processed/payments_cleaned"
#             )

#         products_df=products_df.dropDuplicates()
#         products_df=products_df.dropna()
#         products_df.write.mode("overwrite").parquet(
#                 "/opt/airflow/data/processed/products_cleaned"
#             )

#         sellers_df=sellers_df.dropDuplicates()
#         sellers_df=sellers_df.dropna()
#         sellers_df.write.mode("overwrite").parquet(
#                 "/opt/airflow/data/processed/sellers_cleaned"
#             )

#         reviews_df=reviews_df.dropDuplicates()
#         reviews_df=reviews_df.dropna()
#         reviews_df.write.mode("overwrite").parquet(
#                 "/opt/airflow/data/processed/reviews_cleaned"
#             )
        
#         order_items_df=order_items_df.dropDuplicates()
#         order_items_df=order_items_df.dropna()
#         order_items_df.write.mode("overwrite").parquet(
#                 "/opt/airflow/data/processed/order_items_cleaned"
#             )
#         geolocation_df=geolocation_df.dropDuplicates()
#         geolocation_df=geolocation_df.dropna()
#         geolocation_df.write.mode("overwrite").parquet(
#                 "/opt/airflow/data/processed/geolocation_cleaned"
#             )
#         product_name_translation_df=product_name_translation_df.dropDuplicates()
#         product_name_translation_df=product_name_translation_df.dropna()
#         product_name_translation_df.write.mode("overwrite").parquet(
#                 "/opt/airflow/data/processed/product_name_translation_cleaned"
#             )

        


from datetime import datetime
import os

from airflow.sdk import dag, task


# All nine input CSV files
CSV_FILES = [
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv"
]


@dag(
    dag_id="olist_csv_ingestion",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_tasks=1,
    max_active_runs=1,
    tags=["olist", "pyspark", "ingestion"]
)
def olist_pipeline():

    @task
    def process_csv(file_name):

        # Import PySpark inside the task
        from pyspark.sql import SparkSession

        # Create Spark session
        spark = (
            SparkSession.builder
            .appName(f"Processing_{file_name}")
            .master("local[2]")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )

        try:
            input_path = f"/opt/airflow/data/raw/{file_name}"

            # Read CSV file
            df = (
                spark.read
                .option("header", True)
                .option("inferSchema", True)
                .csv(input_path)
            )

            print(f"Processing: {file_name}")

            # Display schema and sample records
            df.printSchema()
            df.show(5, truncate=False)

            # Save as Parquet
            table_name = os.path.splitext(file_name)[0]

            output_path = (
                f"/opt/airflow/data/processed/{table_name}"
            )

            df.write.mode("overwrite").parquet(output_path)

            print(f"Completed: {file_name}")
            print(f"Output: {output_path}")

            # Return output path through XCom
            return output_path

        finally:
            spark.stop()

    # Dynamically create nine task instances
    processed_paths = process_csv.expand(
        file_name=CSV_FILES
    )

    return processed_paths


olist_pipeline()
