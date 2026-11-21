from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def clean_data(data: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """
    Cleans source DataFrames before joining and aggregation.
    """

    orders = data["orders"]
    order_items = data["order_items"]
    customers = data["customers"]
    products = data["products"]

    # Keep only delivered orders with required identifiers
    orders = (
        orders
        .filter(F.col("order_status") == "delivered")
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("customer_id").isNotNull())
        .filter(F.col("order_purchase_timestamp").isNotNull())
        .dropDuplicates(["order_id"])
        .withColumn(
            "order_month",
            F.date_format(
                F.to_timestamp("order_purchase_timestamp"),
                "yyyy-MM"
            )
        )
    )

    # Keep order items with valid identifiers and non-negative amounts
    order_items = (
        order_items
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("product_id").isNotNull())
        .filter(F.col("price").isNotNull())
        .filter(F.col("freight_value").isNotNull())
        .filter(F.col("price") >= 0)
        .filter(F.col("freight_value") >= 0)
    )

    # Keep customers with valid identifiers
    customers = (
        customers
        .filter(F.col("customer_id").isNotNull())
        .filter(F.col("customer_unique_id").isNotNull())
        .dropDuplicates(["customer_id"])
    )

    # Replace missing product categories with "unknown"
    products = (
        products
        .filter(F.col("product_id").isNotNull())
        .withColumn(
            "product_category_name",
            F.coalesce(
                F.trim(F.col("product_category_name")),
                F.lit("unknown")
            )
        )
        .withColumn(
            "product_category_name",
            F.when(
                F.col("product_category_name") == "",
                F.lit("unknown")
            ).otherwise(F.col("product_category_name"))
        )
        .dropDuplicates(["product_id"])
    )

    return {
        "orders": orders,
        "order_items": order_items,
        "customers": customers,
        "products": products,
    }


def join_data(data: dict[str, DataFrame]) -> DataFrame:
    """
    Joins cleaned datasets into one dataset
    with one row per order item.
    """

    orders = data["orders"].alias("o")
    order_items = data["order_items"].alias("oi")
    customers = data["customers"].alias("c")
    products = data["products"].alias("p")

    joined = (
        orders
        .join(
            order_items,
            on="order_id",
            how="inner"
        )
        .join(
            customers,
            F.col("o.customer_id") == F.col("c.customer_id"),
            how="left"
        )
        .join(
            products,
            F.col("oi.product_id") == F.col("p.product_id"),
            how="left"
        )
        .select(
            F.col("o.order_id").alias("order_id"),
            F.col("c.customer_unique_id").alias("customer_unique_id"),
            F.col("o.order_month").alias("order_month"),
            F.col("oi.product_id").alias("product_id"),
            F.coalesce(
                F.col("p.product_category_name"),
                F.lit("unknown")
            ).alias("product_category"),
            F.col("oi.price").alias("price"),
            F.col("oi.freight_value").alias("freight_value")
        )
    )

    return joined



def aggregate_data(joined: DataFrame) -> dict[str, DataFrame]:
    """
    Creates monthly sales and product category marts.
    """

    # Monthly sales aggregation
    sales_by_month = (
        joined
        .groupBy("order_month")
        .agg(
            F.countDistinct("order_id").alias("orders_count"),
            F.countDistinct("customer_unique_id").alias("customers_count"),
            F.sum("price").cast("decimal(12,2)").alias("revenue"),
            F.sum("freight_value").cast("decimal(12,2)").alias("freight_revenue")
        )
        .withColumnRenamed("order_month", "month")
        .orderBy("month")
    )

    # Product category aggregation
    sales_by_category = (
        joined
        .groupBy("product_category")
        .agg(
            F.count("*").alias("items_sold"),
            F.countDistinct("order_id").alias("orders_count"),
            F.sum("price").cast("decimal(12,2)").alias("revenue")
        )
        .orderBy("product_category")
    )

    return {
        "sales_by_month": sales_by_month,
        "sales_by_category": sales_by_category,
    }


def save_marts(
    marts: dict,
    output_dir: str = "/opt/airflow/data/processed",
) -> None:
    """
    Saves aggregated DataFrames as Parquet files.
    """

    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    for mart_name, df in marts.items():
        mart_path = output_path / mart_name

        (
            df.write
            .mode("overwrite")
            .parquet(str(mart_path))
        )
