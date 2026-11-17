CREATE TABLE IF NOT EXISTS sales_by_month (
    month VARCHAR(7) PRIMARY KEY,
    orders_count BIGINT NOT NULL,
    customers_count BIGINT NOT NULL,
    revenue NUMERIC(12, 2),
    freight_revenue NUMERIC(12, 2)
);

CREATE TABLE IF NOT EXISTS sales_by_category (
    product_category VARCHAR(100) PRIMARY KEY,
    items_sold BIGINT NOT NULL,
    orders_count BIGINT NOT NULL,
    revenue NUMERIC(12, 2)
);

