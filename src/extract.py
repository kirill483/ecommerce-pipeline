from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


REQUIRED_COLUMNS = {
    "orders": [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
    ],
    "order_items": [
        "order_id",
        "product_id",
        "price",
        "freight_value",
    ],
    "customers": [
        "customer_id",
        "customer_unique_id",
        "customer_state",
    ],
    "products": [
        "product_id",
        "product_category_name",
    ],
}


def extract_data(
    spark: SparkSession,
    data_dir: str = "/opt/airflow/data",
) -> dict[str, DataFrame]:
    """
    Reads source CSV files into Spark DataFrames
    and validates their required columns.
    """

    data_path = Path(data_dir)

    datasets = {
        "orders": "olist_orders_dataset.csv",
        "order_items": "olist_order_items_dataset.csv",
        "customers": "olist_customers_dataset.csv",
        "products": "olist_products_dataset.csv",
    }

    result = {}

    for dataset_name, filename in datasets.items():
        file_path = data_path / filename

        # Check that the source file exists
        if not file_path.is_file():
            raise FileNotFoundError(
                f"Source file not found: {file_path}"
            )

        # Read CSV into Spark DataFrame
        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(str(file_path))
        )

        # Validate required columns
        missing_columns = set(REQUIRED_COLUMNS[dataset_name]) - set(df.columns)

        if missing_columns:
            raise ValueError(
                f"Dataset '{dataset_name}' is missing columns: "
                f"{sorted(missing_columns)}"
            )

        result[dataset_name] = df

    return result
