import sys
from pathlib import Path

import pytest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.transform import clean_data

@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("transform-tests")
        .getOrCreate()
    )

    yield session

    session.stop()


def test_clean_data_filters_non_delivered_orders(spark):
    orders = spark.createDataFrame(
        [
            ("order_1", "customer_1", "delivered", "2018-01-10 10:00:00"),
            ("order_2", "customer_2", "canceled", "2018-01-11 10:00:00"),
        ],
        [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
        ],
    )

    order_items = spark.createDataFrame(
        [
            ("order_1", "product_1", 100.0, 10.0),
        ],
        ["order_id", "product_id", "price", "freight_value"],
    )

    customers = spark.createDataFrame(
        [
            ("customer_1", "unique_1", "SP"),
        ],
        ["customer_id", "customer_unique_id", "customer_state"],
    )

    products = spark.createDataFrame(
        [
            ("product_1", "health_beauty"),
        ],
        ["product_id", "product_category_name"],
    )

    result = clean_data({
        "orders": orders,
        "order_items": order_items,
        "customers": customers,
        "products": products,
    })

    assert result["orders"].count() == 1

    statuses = [
        row["order_status"]
        for row in result["orders"].collect()
    ]

    assert statuses == ["delivered"]

    assert (
        result["orders"]
        .first()["order_month"]
        == "2018-01"
    )


from src.transform import aggregate_data


def test_aggregate_data_calculates_revenue(spark):
    data = spark.createDataFrame(
        [
            ("order_1", "unique_1", "2018-01", "product_1",
             "health_beauty", 100.0, 10.0),
            ("order_1", "unique_1", "2018-01", "product_2",
             "electronics", 200.0, 20.0),
            ("order_2", "unique_2", "2018-01", "product_1",
             "health_beauty", 50.0, 5.0),
        ],
        [
            "order_id",
            "customer_unique_id",
            "order_month",
            "product_id",
            "product_category",
            "price",
            "freight_value",
        ],
    )

    marts = aggregate_data(data)

    monthly = marts["sales_by_month"].first()

    assert monthly["orders_count"] == 2
    assert monthly["customers_count"] == 2
    assert monthly["revenue"] == 350.00
    assert monthly["freight_revenue"] == 35.00

    categories = {
        row["product_category"]: row
        for row in marts["sales_by_category"].collect()
    }

    assert categories["health_beauty"]["items_sold"] == 2
    assert categories["health_beauty"]["orders_count"] == 2
    assert categories["health_beauty"]["revenue"] == 150.00

    assert categories["electronics"]["items_sold"] == 1
    assert categories["electronics"]["revenue"] == 200.00


from src.transform import join_data


def test_join_data_preserves_orders_and_handles_missing_data(spark):
    cleaned_data = {
        "orders": spark.createDataFrame(
            [
                ("order_1", "customer_1", "delivered",
                 "2018-01-10 10:00:00", "2018-01"),
                ("order_2", "customer_2", "delivered",
                 "2018-01-11 10:00:00", "2018-01"),
            ],
            [
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp",
                "order_month",
            ],
        ),
        "order_items": spark.createDataFrame(
            [
                ("order_1", "product_1", 100.0, 10.0),
                ("order_2", "product_2", 200.0, 20.0),
            ],
            ["order_id", "product_id", "price", "freight_value"],
        ),
        "customers": spark.createDataFrame(
            [
                ("customer_1", "unique_1", "SP"),
            ],
            ["customer_id", "customer_unique_id", "customer_state"],
        ),
        "products": spark.createDataFrame(
            [
                ("product_1", "health_beauty"),
            ],
            ["product_id", "product_category_name"],
        ),
    }

    result = join_data(cleaned_data)

    rows = {
        row["order_id"]: row
        for row in result.collect()
    }

    assert result.count() == 2

    assert rows["order_1"]["customer_unique_id"] == "unique_1"
    assert rows["order_1"]["product_category"] == "health_beauty"

    assert rows["order_2"]["customer_unique_id"] is None
    assert rows["order_2"]["product_category"] == "unknown"


def test_clean_data_removes_duplicates_and_invalid_rows(spark):
    raw_data = {
        "orders": spark.createDataFrame(
            [
                ("order_1", "customer_1", "delivered",
                 "2018-01-10 10:00:00"),
                ("order_1", "customer_1", "delivered",
                 "2018-01-10 10:00:00"),
                ("order_2", None, "delivered",
                 "2018-01-11 10:00:00"),
            ],
            [
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp",
            ],
        ),
        "order_items": spark.createDataFrame(
            [
                ("order_1", "product_1", 100.0, 10.0),
                ("order_2", "product_2", -50.0, 5.0),
            ],
            ["order_id", "product_id", "price", "freight_value"],
        ),
        "customers": spark.createDataFrame(
            [
                ("customer_1", "unique_1", "SP"),
                ("customer_1", "unique_1", "SP"),
            ],
            ["customer_id", "customer_unique_id", "customer_state"],
        ),
        "products": spark.createDataFrame(
            [
                ("product_1", "health_beauty"),
                ("product_2", " "),
            ],
            ["product_id", "product_category_name"],
        ),
    }

    result = clean_data(raw_data)

    assert result["orders"].count() == 1
    assert result["order_items"].count() == 1
    assert result["customers"].count() == 1

    product = (
        result["products"]
        .filter("product_id = 'product_2'")
        .first()
    )

    assert product["product_category_name"] == "unknown"



from src.extract import extract_data


def test_extract_data_reads_csv_files(spark, tmp_path):
    datasets = {
        "olist_orders_dataset.csv": (
            "order_id,customer_id,order_status,"
            "order_purchase_timestamp\n"
            "order_1,customer_1,delivered,2018-01-10 10:00:00\n"
        ),
        "olist_order_items_dataset.csv": (
            "order_id,product_id,price,freight_value\n"
            "order_1,product_1,100.0,10.0\n"
        ),
        "olist_customers_dataset.csv": (
            "customer_id,customer_unique_id,customer_state\n"
            "customer_1,unique_1,SP\n"
        ),
        "olist_products_dataset.csv": (
            "product_id,product_category_name\n"
            "product_1,health_beauty\n"
        ),
    }

    for filename, content in datasets.items():
        (tmp_path / filename).write_text(content)

    result = extract_data(spark, str(tmp_path))

    assert set(result.keys()) == {
        "orders",
        "order_items",
        "customers",
        "products",
    }

    assert result["orders"].count() == 1
    assert result["order_items"].count() == 1


def test_extract_data_raises_error_for_missing_columns(spark, tmp_path):
    datasets = {
        "olist_orders_dataset.csv": (
            "order_id,customer_id,order_status\n"
            "order_1,customer_1,delivered\n"
        ),
        "olist_order_items_dataset.csv": (
            "order_id,product_id,price,freight_value\n"
            "order_1,product_1,100.0,10.0\n"
        ),
        "olist_customers_dataset.csv": (
            "customer_id,customer_unique_id,customer_state\n"
            "customer_1,unique_1,SP\n"
        ),
        "olist_products_dataset.csv": (
            "product_id,product_category_name\n"
            "product_1,health_beauty\n"
        ),
    }

    for filename, content in datasets.items():
        (tmp_path / filename).write_text(content)

    with pytest.raises(ValueError, match="missing columns"):
        extract_data(spark, str(tmp_path))
