
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


# Make project modules available to Airflow
sys.path.insert(0, "/opt/airflow")


def extract_transform():
    from pyspark.sql import SparkSession

    from src.extract import extract_data
    from src.transform import (
        clean_data,
        join_data,
        aggregate_data,
        save_marts,
    )

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("olist-etl")
        .getOrCreate()
    )

    try:
        raw_data = extract_data(spark)
        cleaned_data = clean_data(raw_data)
        joined_data = join_data(cleaned_data)
        marts = aggregate_data(joined_data)

        save_marts(marts)

    finally:
        spark.stop()


def load():
    from pyspark.sql import SparkSession

    from src.load import load_data

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("olist-load")
        .getOrCreate()
    )

    try:
        marts = {
            "sales_by_month": spark.read.parquet(
                "/opt/airflow/data/processed/sales_by_month"
            ),
            "sales_by_category": spark.read.parquet(
                "/opt/airflow/data/processed/sales_by_category"
            ),
        }

        load_data(marts)

    finally:
        spark.stop()


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    dag_id="olist_ecommerce_etl",
    default_args=default_args,
    description="ETL pipeline for Olist Brazilian E-commerce data",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["olist", "pyspark", "postgres"],
) as dag:

    extract_transform_task = PythonOperator(
        task_id="extract_transform",
        python_callable=extract_transform,
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    extract_transform_task >> load_task
