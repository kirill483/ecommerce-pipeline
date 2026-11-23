
import os

import psycopg2
from psycopg2.extras import execute_values


def load_data(marts: dict) -> None:
    """
    Loads aggregated Spark DataFrames into PostgreSQL.
    Replaces existing mart data in a single transaction.
    """

    connection = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "ecommerce"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=os.getenv("POSTGRES_PASSWORD", "airflow"),
    )

    try:
        with connection:
            with connection.cursor() as cursor:

                cursor.execute("""
                    TRUNCATE TABLE
                        sales_by_month,
                        sales_by_category;
                """)

                monthly_rows = [
                    tuple(row)
                    for row in marts["sales_by_month"].collect()
                ]

                category_rows = [
                    tuple(row)
                    for row in marts["sales_by_category"].collect()
                ]

                execute_values(
                    cursor,
                    """
                    INSERT INTO sales_by_month (
                        month,
                        orders_count,
                        customers_count,
                        revenue,
                        freight_revenue
                    ) VALUES %s
                    """,
                    monthly_rows,
                )

                execute_values(
                    cursor,
                    """
                    INSERT INTO sales_by_category (
                        product_category,
                        items_sold,
                        orders_count,
                        revenue
                    ) VALUES %s
                    """,
                    category_rows,
                )

    finally:
        connection.close()
